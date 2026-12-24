//! The engine task.
//!
//! One task owns the [`Engine`]. It selects, biased in this order, over:
//! 1. control (stop, halt, reconcile results);
//! 2. venue reports (order updates, account events, data replies);
//! 3. the earliest engine timer;
//! 4. market events (bars, trades, sessions; a bounded queue, dropped and
//!    counted when full);
//! 5. quotes, conflated per symbol (the latest wins).
//!
//! Each input is stamped `max(clock, engine time)`, journaled, applied, and
//! its commands journaled (synced when they touch orders) before they go to
//! the execution actor.
//!
//! An order report on an id the engine does not hold is another bot's on the
//! same account (or a late word on an order long closed and forgotten). The
//! engine could only ignore it, so it is neither stamped nor journaled: the
//! first of a session is logged, and all are counted
//! ([`Summary::foreign_order_events`]).

use std::{
    collections::BTreeMap,
    io,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use stratwright_core::{
    ClientOrderId, Command, DataEvent, DataPayload, DataRequest, EventKind, LogLevel, Money, Price,
    Quote, StrategyId, SymbolId, Timestamp,
};
use stratwright_engine::{Engine, EngineError, HaltKind, Stats};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
    time::{sleep_until, timeout},
};

use crate::{
    clock::Clock,
    exec::{self, ExecConfig, ExecMsg, ExecStats, Pending},
    journal::{self, Input, Journal, Record, ReplayError, ReplayReport},
    recon::{self, Reconciler},
    venue::{Snapshot, Venue},
};

/// Receives each `Log` command: (stamp, strategy, level, message).
pub type LogSink = fn(Timestamp, Option<StrategyId>, LogLevel, &str);

#[derive(Debug, Clone)]
pub struct LiveConfig {
    /// The engine's id seed. A journal replays only with the same seed.
    pub seed: u64,
    pub journal: PathBuf,
    pub exec: ExecConfig,
    /// Halt when equity falls this far below the UTC day's first reading.
    pub max_daily_loss: Option<Money>,
    /// Bars, trades and sessions buffered before new ones are dropped.
    pub market_buffer: usize,
    /// How long a data request may wait for the venue's answer, by kind.
    pub data_timeouts: DataTimeouts,
    /// Halt when a subscribed symbol that should be trading (crypto always,
    /// anything else while the session is open) has had no quote, trade or
    /// bar for this long: strategies must not act on a dead feed.
    pub stale_after: Option<Duration>,
    /// How often to compare the engine with the venue's account.
    pub reconcile_every: Option<Duration>,
    /// How long a position mismatch on an option, or on the shares of an
    /// underlying the engine holds options on, may last before it halts
    /// (see [`crate::recon`]): venues book expiries and assignments before
    /// they report them. Meanwhile the venue is asked for its account
    /// activity at each reconciliation.
    pub reconcile_grace: Duration,
    /// Journal a checkpoint (the engine's whole state) once this much
    /// engine time has passed since the last, at the next input, and at a
    /// clean stop; a restart then replays only what follows the latest.
    /// Written only when every strategy saves its state: one that declines
    /// (say, mid-task) is asked again at each input until it does. `None`:
    /// never.
    pub checkpoint_every: Option<Duration>,
    /// `[[adopt]]` rules: on a journal's first start, the positions the
    /// venue holds that they cover are taken into the books (see
    /// [`crate::adopt`]), or the start is refused. Empty: nothing is.
    pub adopt: Vec<crate::adopt::AdoptRule>,
    /// On a journal's first start, take the engine's cash from the account
    /// adopted from ([`Venue::adoption_account`]), in place of its
    /// configured cash, and journal it in that first `Start`. For a dry run
    /// seeded from a recorded account: a real account's cash is not one
    /// engine's alone. The account must report its cash.
    pub adopt_cash: bool,
    /// On a journal's first start, give these strategies these states
    /// ([`Engine::seed_state`]) before the engine starts and before
    /// anything is adopted, and journal them in that first `Start`. A
    /// journal that began refuses them: its strategies' states are its own.
    pub seed_state: Vec<crate::journal::Seeded>,
    /// Called with each `Log` command (they are journaled regardless), and
    /// with the runtime's own notes (strategy `None`): how a restart
    /// resumed.
    pub log: Option<LogSink>,
    /// Refuse to start on a journal whose last session ended under the
    /// operator's kill switch, crashed or stopped cleanly, before anything
    /// is sent or journaled ([`LiveError::Refused`]). Otherwise a clean
    /// stop clears it, and a new session starts trading: for a start no
    /// person makes, which must leave the kill switch to one. An automatic
    /// halt is not refused: a crash resumes it, as ever.
    pub keep_kill_switch: bool,
}

impl LiveConfig {
    pub fn new(seed: u64, journal: PathBuf) -> Self {
        Self {
            seed,
            journal,
            exec: ExecConfig::default(),
            max_daily_loss: None,
            market_buffer: 65_536,
            data_timeouts: DataTimeouts::default(),
            stale_after: Some(Duration::from_secs(300)),
            reconcile_every: Some(Duration::from_secs(60)),
            reconcile_grace: Duration::from_secs(300),
            checkpoint_every: Some(Duration::from_secs(15 * 60)),
            adopt: Vec::new(),
            adopt_cash: false,
            seed_state: Vec::new(),
            log: None,
            keep_kill_switch: false,
        }
    }
}

/// How long the runtime waits for a venue to answer each kind of
/// [`DataRequest`]. Past it, the strategy is answered with an error that
/// names the kind and the limit. A late answer is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataTimeouts {
    pub bars: Duration,
    pub quotes: Duration,
    /// A chain can take many round trips: on Alpaca, the snapshots and
    /// the contract list (open interest), page by page.
    pub option_chain: Duration,
    /// Also the account read that adopts positions at a journal's first
    /// start.
    pub account: Duration,
}

impl DataTimeouts {
    /// The same limit for every kind.
    pub const fn all(limit: Duration) -> Self {
        Self {
            bars: limit,
            quotes: limit,
            option_chain: limit,
            account: limit,
        }
    }

    /// The limit for `request`'s kind, and the kind's name.
    pub fn of(&self, request: &DataRequest) -> (Duration, &'static str) {
        match request {
            DataRequest::Bars { .. } => (self.bars, "bars"),
            DataRequest::Quotes { .. } => (self.quotes, "quotes"),
            DataRequest::OptionChain(_) => (self.option_chain, "option chain"),
            DataRequest::Account => (self.account, "account"),
        }
    }
}

impl Default for DataTimeouts {
    /// 15 s each, but 60 s for an option chain.
    fn default() -> Self {
        Self {
            option_chain: Duration::from_secs(60),
            ..Self::all(Duration::from_secs(15))
        }
    }
}

#[derive(Debug, Clone)]
pub enum Control {
    /// The operator's kill switch: stop new orders, closes included;
    /// cancels still go out. Journaled.
    Halt(String),
    /// An automatic halt: stop new orders except closes that only reduce.
    /// Journaled.
    AutoHalt(String),
    /// Run `on_stop`, flush, and return. Open orders stay open.
    Stop,
    Reconcile(Snapshot),
}

/// Live counters, readable from any task.
#[derive(Debug, Default)]
pub struct Health {
    /// The stamp of the last input the engine finished, in ns.
    pub last_step_ns: AtomicI64,
    /// When the current step began (clock ns), or 0 between steps.
    pub busy_since_ns: AtomicI64,
    pub inputs: AtomicU64,
    pub dropped_market: AtomicU64,
    pub conflated_quotes: AtomicU64,
    pub halted: AtomicBool,
    /// Halts for a dead market feed.
    pub stale_halts: AtomicU64,
}

/// What adapters push market data into.
#[derive(Debug, Clone)]
pub struct MarketTx {
    slots: Arc<Mutex<BTreeMap<SymbolId, Quote>>>,
    notify: Arc<Notify>,
    tx: mpsc::Sender<EventKind>,
    health: Arc<Health>,
}

impl MarketTx {
    /// Never blocks: replaces any quote for the symbol not yet consumed.
    pub fn quote(&self, q: Quote) {
        let replaced = self
            .slots
            .lock()
            .expect("slot lock")
            .insert(q.sym, q)
            .is_some();
        if replaced {
            self.health.conflated_quotes.fetch_add(1, Relaxed);
        }
        self.notify.notify_one();
    }

    /// Never blocks: a full queue drops the event and counts it.
    pub fn event(&self, k: EventKind) {
        if self.tx.try_send(k).is_err() {
            self.health.dropped_market.fetch_add(1, Relaxed);
        }
    }
}

/// Everything outside the engine task holds.
#[derive(Debug, Clone)]
pub struct Handles {
    ctrl: mpsc::Sender<Control>,
    /// Set by [`Handles::kill`]; the execution actor refuses new orders
    /// while it is on, before the engine has even seen the halt.
    pub kill_flag: Arc<AtomicBool>,
    /// Order updates, account events and data replies. Unbounded: a report
    /// is never dropped.
    pub reports: mpsc::UnboundedSender<EventKind>,
    pub market: MarketTx,
    pub health: Arc<Health>,
    pub exec_stats: Arc<ExecStats>,
}

impl Handles {
    /// The kill switch: no new orders for the rest of this session (it is
    /// journaled, so a crash-resume keeps it; a new session after a clean
    /// stop starts unhalted).
    pub fn kill(&self, reason: impl Into<String>) {
        self.kill_flag.store(true, Relaxed);
        let _ = self.ctrl.try_send(Control::Halt(reason.into()));
    }

    /// An automatic halt (see [`Control::AutoHalt`]): closes that only
    /// reduce still go out. It never softens the kill switch.
    pub fn halt_automatic(&self, reason: impl Into<String>) {
        let _ = self.ctrl.try_send(Control::AutoHalt(reason.into()));
    }

    pub async fn stop(&self) {
        let _ = self.ctrl.send(Control::Stop).await;
    }

    pub async fn control(&self, c: Control) {
        let _ = self.ctrl.send(c).await;
    }
}

/// The receiving ends, for [`run`].
#[derive(Debug)]
pub struct Inputs {
    ctrl: mpsc::Receiver<Control>,
    reports: mpsc::UnboundedReceiver<EventKind>,
    market: mpsc::Receiver<EventKind>,
    slots: Arc<Mutex<BTreeMap<SymbolId, Quote>>>,
    notify: Arc<Notify>,
}

pub fn channels(cfg: &LiveConfig) -> (Handles, Inputs) {
    let (ctrl_tx, ctrl) = mpsc::channel(64);
    let (rep_tx, reports) = mpsc::unbounded_channel();
    let (mkt_tx, market) = mpsc::channel(cfg.market_buffer.max(1));
    let slots = Arc::new(Mutex::new(BTreeMap::new()));
    let notify = Arc::new(Notify::new());
    let health = Arc::new(Health::default());
    let h = Handles {
        ctrl: ctrl_tx,
        kill_flag: Arc::new(AtomicBool::new(false)),
        reports: rep_tx,
        market: MarketTx {
            slots: slots.clone(),
            notify: notify.clone(),
            tx: mkt_tx,
            health: health.clone(),
        },
        health,
        exec_stats: Arc::new(ExecStats::default()),
    };
    let i = Inputs {
        ctrl,
        reports,
        market,
        slots,
        notify,
    };
    (h, i)
}

impl Inputs {
    /// Takes the market input waiting now, without running an engine: the
    /// queued events, then the latest quote per symbol. For adapter tests
    /// that check what an adapter feeds the runtime.
    pub fn drain_market(&mut self) -> Vec<EventKind> {
        let mut out = vec![];
        while let Ok(k) = self.market.try_recv() {
            out.push(k);
        }
        let quotes = std::mem::take(&mut *self.slots.lock().expect("slot lock"));
        out.extend(quotes.into_values().map(EventKind::Quote));
        out
    }
}

#[derive(Debug)]
pub enum LiveError {
    Journal(io::Error),
    Engine(EngineError),
    /// The venue's account does not allow the `[[adopt]]` rules: every
    /// reason. Nothing was journaled.
    Adopt(Vec<String>),
    /// The venue could not take over the engine's books at startup (see
    /// [`Venue::seed`]). Nothing was sent.
    Seed(String),
    /// The journal does not replay through this engine: different
    /// strategies, config or code. Start a new journal file.
    Replay(String),
    /// A start the config refuses (see [`LiveConfig::keep_kill_switch`]).
    /// Nothing was sent or journaled.
    Refused(String),
}

impl std::fmt::Display for LiveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Journal(e) => write!(f, "journal: {e}"),
            Self::Adopt(why) => write!(f, "adoption refused:\n  - {}", why.join("\n  - ")),
            Self::Engine(e) => write!(f, "engine: {e}"),
            Self::Replay(s) => write!(f, "journal replay: {s}"),
            Self::Seed(s) => write!(f, "the venue could not take the engine's books: {s}"),
            Self::Refused(s) => write!(f, "refusing: {s}"),
        }
    }
}

impl std::error::Error for LiveError {}

impl From<io::Error> for LiveError {
    fn from(e: io::Error) -> Self {
        Self::Journal(e)
    }
}

impl From<EngineError> for LiveError {
    fn from(e: EngineError) -> Self {
        Self::Engine(e)
    }
}

#[derive(Debug)]
pub struct Summary {
    /// The session continued a journal that ended mid-session.
    pub resumed: bool,
    /// The inputs replayed on startup: after the checkpoint restored, if
    /// one was.
    pub replayed_inputs: u64,
    /// The checkpoint (journal record index) the engine was restored from
    /// on startup.
    pub restored_from: Option<usize>,
    /// The journal's latest checkpoint was not used, and why: the whole
    /// journal was replayed instead.
    pub checkpoint_skipped: Option<String>,
    /// Checkpoints this session journaled.
    pub checkpoints: u64,
    /// Positions this session took in from the venue: only a journal's
    /// first.
    pub adopted: usize,
    pub inputs: u64,
    pub commands: u64,
    /// Order reports on ids the engine does not hold, dropped unjournaled.
    pub foreign_order_events: u64,
    pub halted: Option<String>,
    pub journal_records: u64,
    pub engine: Stats,
    pub reconcile: recon::Counts,
    /// The engine, stopped, for inspection.
    pub final_engine: Engine,
}

struct Core<V: Venue> {
    engine: Engine,
    journal: Journal,
    venue: Arc<V>,
    exec: mpsc::UnboundedSender<ExecMsg>,
    reports: mpsc::UnboundedSender<EventKind>,
    health: Arc<Health>,
    cfg: LiveConfig,
    inputs: u64,
    commands: u64,
    /// (UTC day number, first equity that day).
    day: Option<(i64, Money)>,
    last_loss_check: i64,
    recon: Reconciler,
    /// Symbols subscribed at the venue by this process, and the last time
    /// each had market data (or was subscribed).
    feeds: BTreeMap<SymbolId, Timestamp>,
    /// When the session opened, if it is open.
    open_since: Option<Timestamp>,
    /// Engine time of the last checkpoint written (or of the session's
    /// start).
    last_checkpoint: Timestamp,
    checkpoints: u64,
    foreign_order_events: u64,
}

impl<V: Venue> Core<V> {
    fn stamp(&self, clock: &Clock) -> Timestamp {
        clock.now().max(self.engine.now())
    }

    /// A venue report: journaled and applied, unless it is on an order that
    /// is not ours. Ours are in the engine before they leave for the venue,
    /// and a restart rebuilds them before it hears from it.
    fn report(&mut self, clock: &Clock, k: EventKind) -> Result<(), LiveError> {
        if let EventKind::Order(o) = &k
            && self.engine.order(o.cid).is_none()
        {
            self.foreign_order_events += 1;
            if self.foreign_order_events == 1
                && let Some(log) = self.cfg.log
            {
                log(
                    self.stamp(clock),
                    None,
                    LogLevel::Warn,
                    &format!(
                        "ignoring a report on order {}, which this engine does not hold: another bot trades this account? Further ones are only counted",
                        o.cid
                    ),
                );
            }
            return Ok(());
        }
        match Input::from_event(&stratwright_core::Event::new(Timestamp::EPOCH, k)) {
            Some(i) => self.input(clock, i),
            None => Ok(()),
        }
    }

    fn input(&mut self, clock: &Clock, input: Input) -> Result<(), LiveError> {
        let ts = self.stamp(clock);
        self.health
            .busy_since_ns
            .store(clock.now().as_nanos().max(1), Relaxed);
        let check_loss = matches!(
            input,
            Input::Order(_) | Input::Account(_) | Input::Quote(_) | Input::Trade(_) | Input::Bar(_)
        );
        let data_for = match &input {
            Input::Quote(q) => Some(q.sym),
            Input::Trade(t) => Some(t.sym),
            Input::Bar(b) => Some(b.sym),
            Input::Session(e) => {
                self.open_since = (e.phase == stratwright_core::SessionPhase::Open).then_some(ts);
                None
            }
            _ => None,
        };
        if let Some(sym) = data_for
            && let Some(t) = self.feeds.get_mut(&sym)
        {
            *t = ts;
        }
        self.journal.write(&Record::In {
            ts,
            input: input.clone(),
        })?;
        if (data_for.is_some() || matches!(input, Input::Session(_)))
            && let Some(k) = input.event_kind()
        {
            self.venue.observe(ts, &k);
        }
        let cmds = journal::apply(&mut self.engine, ts, &input)?;
        self.inputs += 1;
        self.emit(ts, cmds)?;
        if check_loss {
            self.check_loss(clock, ts)?;
        }
        if let Some(every) = self.cfg.checkpoint_every
            && ts.since(self.last_checkpoint).unwrap_or_default() >= every
        {
            self.checkpoint(ts)?;
        }
        self.health.last_step_ns.store(ts.as_nanos(), Relaxed);
        self.health.inputs.fetch_add(1, Relaxed);
        self.health.busy_since_ns.store(0, Relaxed);
        Ok(())
    }

    /// Journals a checkpoint of the engine, if it can be restored from one
    /// now; if not, the next input asks again. Not synced: losing it to a
    /// crash only lengthens the next replay.
    fn checkpoint(&mut self, ts: Timestamp) -> Result<(), LiveError> {
        if let Some(r) = journal::checkpoint(&self.engine, ts) {
            self.journal.write(&r)?;
            self.journal.flush()?;
            self.checkpoints += 1;
            self.last_checkpoint = ts;
        }
        Ok(())
    }

    /// Journals a batch of commands, then carries them out.
    fn emit(&mut self, ts: Timestamp, cmds: Vec<Command>) -> Result<(), LiveError> {
        if !cmds.is_empty() {
            self.journal.write(&Record::Out { cmds: cmds.clone() })?;
        }
        if journal::touches_orders(&cmds) {
            self.journal.sync()?;
        } else {
            self.journal.flush()?;
        }
        self.commands += cmds.len() as u64;
        for c in cmds {
            self.dispatch(ts, c);
        }
        Ok(())
    }

    fn dispatch(&mut self, ts: Timestamp, c: Command) {
        match c {
            Command::Request { req, request, .. } => {
                let venue = self.venue.clone();
                let tx = self.reports.clone();
                let (limit, kind) = self.cfg.data_timeouts.of(&request);
                tokio::spawn(async move {
                    let payload =
                        timeout(limit, venue.answer(&request))
                            .await
                            .unwrap_or_else(|_| {
                                DataPayload::Error(format!(
                                    "{kind} request timed out after {limit:?}"
                                ))
                            });
                    let _ = tx.send(EventKind::Data(DataEvent {
                        req,
                        payload: Arc::new(payload),
                    }));
                });
            }
            Command::Log {
                strategy,
                level,
                msg,
            } => {
                if let Some(f) = self.cfg.log {
                    f(ts, strategy, level, &msg);
                }
            }
            // Already in the journal with the step's other commands.
            Command::Decision { .. } => {}
            c => {
                if let Command::Subscribe { sym } = &c {
                    self.feeds.insert(*sym, ts);
                }
                let _ = self.exec.send(ExecMsg::Cmd(c));
            }
        }
    }

    /// Halts on a dead feed: see [`LiveConfig::stale_after`].
    fn check_stale(&mut self, clock: &Clock) -> Result<(), LiveError> {
        let Some(limit) = self.cfg.stale_after else {
            return Ok(());
        };
        if self.engine.halted().is_some() {
            return Ok(());
        }
        let now = self.stamp(clock);
        let mut dead = None;
        for (&sym, &last) in &self.feeds {
            let crypto = matches!(
                self.engine.instruments().get(sym).map(|i| &i.id),
                Some(stratwright_core::InstrumentId::Crypto { .. })
            );
            let since = match (crypto, self.open_since) {
                (true, _) => last,
                (false, Some(open)) => last.max(open),
                (false, None) => continue,
            };
            let silent = now.since(since).unwrap_or_default();
            if silent > limit {
                let name = self
                    .engine
                    .instruments()
                    .get(sym)
                    .map_or_else(|| sym.to_string(), |i| i.id.to_string());
                dead = Some(format!(
                    "market data stale: {name} silent for {}s",
                    silent.as_secs()
                ));
                break;
            }
        }
        if let Some(why) = dead {
            self.health.stale_halts.fetch_add(1, Relaxed);
            self.halt_automatic(clock, why)?;
        }
        Ok(())
    }

    /// The daily loss limit, checked at most once a second of stamp time.
    fn check_loss(&mut self, clock: &Clock, ts: Timestamp) -> Result<(), LiveError> {
        let Some(max) = self.cfg.max_daily_loss else {
            return Ok(());
        };
        let sec = ts.as_nanos() / 1_000_000_000;
        if sec == self.last_loss_check || self.engine.halted().is_some() {
            return Ok(());
        }
        self.last_loss_check = sec;
        let market = self.engine.market();
        let Ok(eq) = self
            .engine
            .ledger()
            .equity(|s| market.mark(s).and_then(Price::from_f64))
        else {
            return Ok(());
        };
        let day = sec.div_euclid(86_400);
        let first = match self.day {
            Some((d, first)) if d == day => first,
            _ => {
                self.day = Some((day, eq));
                eq
            }
        };
        let loss = first - eq;
        if loss > max {
            let why = format!("daily loss {} exceeds {}", loss.0, max.0);
            self.halt_automatic(clock, why)?;
        }
        Ok(())
    }

    /// The operator's kill switch; it replaces an automatic halt.
    fn halt(&mut self, clock: &Clock, why: String) -> Result<(), LiveError> {
        if self.engine.halt_kind() == Some(HaltKind::Operator) {
            return Ok(());
        }
        self.health.halted.store(true, Relaxed);
        self.input(clock, Input::Halt(why))
    }

    /// An automatic halt; nothing to do if any halt is on.
    fn halt_automatic(&mut self, clock: &Clock, why: String) -> Result<(), LiveError> {
        if self.engine.halted().is_some() {
            return Ok(());
        }
        self.health.halted.store(true, Relaxed);
        self.input(clock, Input::AutoHalt(why))
    }
}

#[derive(Debug, Default)]
struct Resume {
    /// The journal held records: the engine was rebuilt from them.
    replayed: bool,
    resumed: bool,
    rep: ReplayReport,
    torn: Vec<Command>,
    /// The last session's data requests with no reply journaled: asked
    /// again when it is resumed.
    unanswered: Vec<Command>,
    valid: Option<u64>,
    /// Whether the resumed session's market was open, as last journaled.
    session_open: bool,
}

/// What the engine is waiting to hear about an open order.
fn pending_of(engine: &Engine, cid: ClientOrderId) -> Pending {
    match engine.order(cid).map(|o| o.status()) {
        Some(stratwright_core::OrderStatus::PendingCancel) => Pending::Cancel,
        Some(stratwright_core::OrderStatus::PendingReplace) => engine
            .orders()
            .find(|o| o.replaces == Some(cid))
            .map_or(Pending::New, |n| Pending::Replace { new_cid: n.cid }),
        _ => Pending::New,
    }
}

/// How the session begins.
fn open_journal(engine: &mut Engine, cfg: &LiveConfig) -> Result<Resume, LiveError> {
    // Data requests in the last session with no reply journaled, and
    // whether its market was open, as last journaled.
    let mut asked = BTreeMap::new();
    let mut session_open = false;
    let observe = |_: usize, r: &Record| match r {
        Record::Start { .. } => {
            asked.clear();
            session_open = false;
        }
        Record::Out { cmds } => {
            for c in cmds {
                if let Command::Request { req, .. } = c {
                    asked.insert(*req, c.clone());
                }
            }
        }
        Record::In {
            input: Input::Data { req, .. },
            ..
        } => {
            asked.remove(req);
        }
        Record::In {
            input: Input::Session(e),
            ..
        } => session_open = e.phase == stratwright_core::SessionPhase::Open,
        _ => {}
    };
    let resumed = journal::resume_path(engine, cfg.seed, &cfg.journal, journal::KEEP, observe)
        .map_err(|e| match e {
            ReplayError::Engine(e) => LiveError::Replay(e.to_string()),
            ReplayError::Header(s) | ReplayError::Checkpoint(s) => LiveError::Replay(s),
            ReplayError::Io(e) => LiveError::Journal(e),
        })?;
    let Some(journal::Resumed {
        report: rep,
        records,
        valid,
    }) = resumed
    else {
        return Ok(Resume::default());
    };
    if records == 0 {
        return Ok(Resume {
            valid: Some(valid),
            ..Resume::default()
        });
    }
    if let Some(log) = cfg.log {
        let ts = engine.now();
        if let Some(at) = rep.restored_from {
            log(
                ts,
                None,
                LogLevel::Info,
                &format!(
                    "restored the checkpoint at journal record {at}, then replayed {} inputs",
                    rep.inputs
                ),
            );
        }
        if let Some((at, why)) = &rep.checkpoint_skipped {
            log(
                ts,
                None,
                LogLevel::Warn,
                &format!(
                    "checkpoint at journal record {at} not used ({why}): replayed the whole journal"
                ),
            );
        }
        if let Some(at) = rep.checkpoint_mismatch {
            let why = if rep.restored_from == Some(at) {
                "a strategy's state does not survive save, load, save"
            } else {
                "the replay does not rebuild the state it recorded"
            };
            log(
                ts,
                None,
                LogLevel::Warn,
                &format!("checkpoint at journal record {at}: {why}"),
            );
        }
        if let Some((at, ..)) = &rep.first_log_mismatch {
            log(
                ts,
                None,
                LogLevel::Info,
                &format!(
                    "the engine's log lines are worded otherwise from journal record {at} on: another version wrote it"
                ),
            );
        }
    }
    if let Some((at, want, got)) = &rep.first_mismatch {
        return Err(LiveError::Replay(format!(
            "record {at}: journal has {} commands, this engine makes {}; start a new journal",
            want.len(),
            got.len()
        )));
    }
    // After a crash, the replies died with the process: they are asked
    // again, with the torn tail's requests, which were never sent.
    for c in &rep.torn {
        if let Command::Request { req, .. } = c {
            asked.insert(*req, c.clone());
        }
    }
    Ok(Resume {
        session_open,
        replayed: true,
        resumed: !rep.stopped,
        torn: rep.torn.clone(),
        unanswered: asked.into_values().collect(),
        rep,
        valid: Some(valid),
    })
}

/// The venue's account, for adoption (see [`crate::adopt`]).
async fn venue_account<V: Venue>(
    venue: &V,
    limit: Duration,
) -> Result<stratwright_core::AccountSnapshot, LiveError> {
    let refuse = |why: &str| {
        Err(LiveError::Adopt(vec![format!(
            "the venue's account: {why}"
        )]))
    };
    match timeout(limit, venue.adoption_account()).await {
        Ok(DataPayload::Account(a)) => Ok(a),
        Ok(DataPayload::Error(e)) => refuse(&e),
        Ok(_) => refuse("another kind of reply"),
        Err(_) => refuse("no reply in time"),
    }
}

/// Runs a live session until [`Control::Stop`] or until every handle is
/// dropped.
///
/// `engine` is built (strategies added) but not started. If the journal
/// exists it is replayed first: after a clean stop the session starts
/// again; after a crash it resumes, and every order the engine thinks is
/// open is resynced with the venue.
pub async fn run<V: Venue>(
    mut engine: Engine,
    venue: Arc<V>,
    handles: Handles,
    mut inputs: Inputs,
    clock: Clock,
    cfg: LiveConfig,
) -> Result<Summary, LiveError> {
    let Resume {
        replayed,
        resumed,
        rep,
        torn,
        unanswered,
        valid,
        session_open,
    } = open_journal(&mut engine, &cfg)?;
    if cfg.keep_kill_switch && engine.halt_kind() == Some(HaltKind::Operator) {
        return Err(LiveError::Refused(format!(
            "the kill switch was on when {} last ran ({}); only an attended start clears it",
            cfg.journal.display(),
            engine.halted().unwrap_or_default()
        )));
    }
    if replayed && !cfg.seed_state.is_empty() {
        return Err(LiveError::Engine(EngineError::SeedState(format!(
            "{} has begun: only a journal's first start takes a seeded state",
            cfg.journal.display()
        ))));
    }
    // The states first, so a state a strategy refuses costs no venue call.
    for s in &cfg.seed_state {
        engine.seed_state(s.strategy, &s.state)?;
    }
    // A journal's first start takes in what the venue holds, before
    // anything is written: a refusal leaves the journal as it was.
    let (adopted, cash) = if replayed || (cfg.adopt.is_empty() && !cfg.adopt_cash) {
        (vec![], None)
    } else {
        let account = venue_account(venue.as_ref(), cfg.data_timeouts.account).await?;
        let names: Vec<String> = (0..)
            .map_while(|i| engine.strategy_name(StrategyId(i)).map(str::to_owned))
            .collect();
        let adopted = crate::adopt::plan(&cfg.adopt, &account, engine.instruments(), &names)
            .map_err(LiveError::Adopt)?;
        let cash = match (cfg.adopt_cash, account.cash) {
            (false, _) => None,
            (true, Some(c)) => Some(c),
            (true, None) => {
                return Err(LiveError::Adopt(vec![
                    "the venue's account: no cash to take".into(),
                ]));
            }
        };
        (adopted, cash)
    };
    // A rebuilt engine's books, to a venue that keeps its own in-process.
    if replayed {
        venue
            .seed(engine.ledger(), engine.instruments())
            .map_err(LiveError::Seed)?;
    }
    let journal = Journal::open(&cfg.journal, valid)?;
    let (exec_tx, exec_rx) = mpsc::unbounded_channel();
    let exec_task: JoinHandle<()> = tokio::spawn(exec::run(
        venue.clone(),
        cfg.exec.clone(),
        exec_rx,
        handles.reports.clone(),
        handles.kill_flag.clone(),
        handles.exec_stats.clone(),
    ));
    let recon_task = cfg.reconcile_every.map(|every| {
        let venue = venue.clone();
        let h = handles.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                if let Ok(s) = venue.snapshot().await {
                    h.control(Control::Reconcile(s)).await;
                }
            }
        })
    });
    let grace = cfg.reconcile_grace;
    let mut core = Core {
        engine,
        journal,
        venue: venue.clone(),
        exec: exec_tx,
        reports: handles.reports.clone(),
        health: handles.health.clone(),
        cfg,
        inputs: 0,
        commands: 0,
        day: None,
        last_loss_check: i64::MIN,
        recon: Reconciler::with_grace(grace),
        feeds: BTreeMap::new(),
        open_since: None,
        last_checkpoint: Timestamp::MIN,
        checkpoints: 0,
        foreign_order_events: 0,
    };
    let kill_flag = handles.kill_flag.clone();
    drop(handles);

    if replayed {
        // A venue built by this process knows only the instruments the
        // engine was built with. The journal registered more (contracts
        // strategies added as they ran), and rebuilding the engine from it
        // sent the venue nothing. Register every instrument again, in
        // order: the venue keeps those it has and numbers the rest as the
        // engine did, before anything trades or subscribes.
        let ts = core.stamp(&clock);
        let all: Vec<(SymbolId, stratwright_core::Instrument)> = core
            .engine
            .instruments()
            .iter()
            .map(|(sym, i)| (sym, i.clone()))
            .collect();
        for (sym, instrument) in all {
            core.dispatch(ts, Command::Register { sym, instrument });
        }
    }

    if resumed {
        // Commands the crashed process computed but never wrote were never
        // sent; journal them now so the journal stays replayable, then let
        // resync settle them like every other open order.
        if !torn.is_empty() {
            core.journal.write(&Record::Out { cmds: torn })?;
            core.journal.sync()?;
        }
        if core.engine.halted().is_some() {
            core.health.halted.store(true, Relaxed);
        }
        let ts = core.stamp(&clock);
        // This process holds no venue subscriptions yet, but the replayed
        // engine will not emit them again: subscribe here (dispatching
        // also starts the stale-feed watch on each).
        let subs: Vec<SymbolId> = core.engine.subscribed().collect();
        for sym in subs {
            core.dispatch(ts, Command::Subscribe { sym });
        }
        if session_open {
            core.open_since = Some(ts);
        }
        for c in unanswered {
            core.dispatch(ts, c);
        }
        core.last_checkpoint = ts;
    } else {
        let ts = core.stamp(&clock);
        core.last_checkpoint = ts;
        // Booked, and taken by the venue, before anything is journaled:
        // a refusal leaves the journal as it was.
        let configured = core.engine.ledger().cash();
        if let Some(c) = cash {
            core.engine.set_cash(c)?;
        }
        let mut cmds = vec![];
        for a in &adopted {
            cmds.extend(core.engine.adopt(a)?);
        }
        venue
            .seed(core.engine.ledger(), core.engine.instruments())
            .map_err(LiveError::Seed)?;
        core.journal.write(&Record::Start {
            ts,
            seed: core.cfg.seed,
            target: Some(crate::journal::build_target()),
            adopted: adopted.clone(),
            cash,
            seeded: core.cfg.seed_state.clone(),
        })?;
        cmds.extend_from_slice(core.engine.start(ts)?);
        if let Some(log) = core.cfg.log
            && !core.cfg.seed_state.is_empty()
        {
            let list: Vec<String> = core
                .cfg
                .seed_state
                .iter()
                .map(|s| {
                    let name = core.engine.strategy_name(s.strategy).unwrap_or("?");
                    format!("{} ({name}, {} bytes)", s.strategy, s.state.len())
                })
                .collect();
            log(
                ts,
                None,
                LogLevel::Info,
                &format!("seeded the state of strategies {}", list.join(", ")),
            );
        }
        if let (Some(log), Some(c)) = (core.cfg.log, cash) {
            let note = if c == configured {
                String::new()
            } else {
                format!(", not the configured {}", configured.0)
            };
            log(
                ts,
                None,
                LogLevel::Info,
                &format!("cash {} from the account adopted from{note}", c.0),
            );
        }
        if let Some(log) = core.cfg.log
            && !adopted.is_empty()
        {
            let list: Vec<String> = adopted
                .iter()
                .map(|a| format!("{} {} to {}", a.instrument.id, a.qty.0, a.strategy))
                .collect();
            log(
                ts,
                None,
                LogLevel::Info,
                &format!("adopted {} positions: {}", adopted.len(), list.join(", ")),
            );
        }
        core.emit(ts, cmds)?;
    }
    // Whatever the last process left open, after a crash or a clean stop:
    // learn its state now rather than at the first reconcile.
    let open: Vec<ClientOrderId> = core
        .engine
        .orders()
        .filter(|o| o.status().is_open())
        .map(|o| o.cid)
        .collect();
    for cid in open {
        let why = pending_of(&core.engine, cid);
        let _ = core.exec.send(ExecMsg::Resync(cid, why));
    }

    let mut stale_tick =
        tokio::time::interval(core.cfg.stale_after.map_or(Duration::from_secs(3600), |d| {
            (d / 10).clamp(Duration::from_millis(100), Duration::from_secs(5))
        }));
    stale_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        // A kill whose message a full queue lost. (`halt` does nothing
        // once the kill switch is on.)
        if kill_flag.load(Relaxed) {
            core.halt(&clock, "kill switch".into())?;
        }
        let due = core.engine.next_timer_at();
        let wake = due.map(|t| clock.instant_at(t));
        tokio::select! {
            biased;
            c = inputs.ctrl.recv() => match c {
                Some(Control::Halt(why)) => core.halt(&clock, why)?,
                Some(Control::AutoHalt(why)) => core.halt_automatic(&clock, why)?,
                Some(Control::Reconcile(snap)) => {
                    let out = core.recon.check(&core.engine, &snap, clock.now());
                    if out.poll_activity {
                        core.venue.poll_activity();
                    }
                    for cid in out.resync {
                        let why = pending_of(&core.engine, cid);
                        let _ = core.exec.send(ExecMsg::Resync(cid, why));
                    }
                    if let Some(why) = out.halt {
                        core.halt_automatic(&clock, why)?;
                    }
                }
                Some(Control::Stop) | None => break,
            },
            // Before the data branches: a busy feed must not starve it.
            _ = stale_tick.tick() => core.check_stale(&clock)?,
            Some(k) = inputs.reports.recv() => core.report(&clock, k)?,
            () = async { sleep_until(wake.expect("guarded")).await }, if wake.is_some() => {
                core.input(&clock, Input::Advance)?;
            }
            Some(k) = inputs.market.recv() => {
                if let Some(i) = Input::from_event(&stratwright_core::Event::new(Timestamp::EPOCH, k)) {
                    core.input(&clock, i)?;
                }
            }
            () = inputs.notify.notified() => {
                let batch = std::mem::take(&mut *inputs.slots.lock().expect("slot lock"));
                for q in batch.into_values() {
                    core.input(&clock, Input::Quote(q))?;
                }
            }
        }
    }

    // Shutdown: strategies' on_stop, then let the execution actor finish
    // what it has. Nothing is cancelled on the way out.
    let ts = core.stamp(&clock);
    core.journal.write(&Record::Stop { ts })?;
    let cmds = core.engine.stop(ts)?.to_vec();
    core.emit(ts, cmds)?;
    if core.cfg.checkpoint_every.is_some() {
        core.checkpoint(ts)?;
    }
    core.journal.sync()?;
    if let Some(t) = recon_task {
        t.abort();
    }
    let Core {
        engine,
        journal,
        exec,
        inputs: n_inputs,
        commands,
        recon,
        checkpoints,
        foreign_order_events,
        ..
    } = core;
    drop(exec);
    let _ = timeout(Duration::from_secs(30), exec_task).await;
    Ok(Summary {
        resumed,
        adopted: adopted.len(),
        replayed_inputs: rep.inputs,
        restored_from: rep.restored_from,
        checkpoint_skipped: rep.checkpoint_skipped.map(|(_, why)| why),
        checkpoints,
        inputs: n_inputs,
        commands,
        foreign_order_events,
        halted: engine.halted().map(str::to_owned),
        journal_records: journal.records(),
        engine: engine.stats(),
        reconcile: recon.counts(),
        final_engine: engine,
    })
}

/// Halts automatically when one engine step runs longer than `max_busy`
/// (a strategy stuck in a loop). The step itself cannot be interrupted, and
/// a stuck step sends nothing; once it ends, only closes that reduce go
/// out.
pub fn spawn_watchdog(handles: Handles, clock: Clock, max_busy: Duration) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1).min(max_busy));
        loop {
            tick.tick().await;
            let since = handles.health.busy_since_ns.load(Relaxed);
            if since != 0 && clock.now().as_nanos() - since > max_busy.as_nanos() as i64 {
                handles.halt_automatic(format!("watchdog: one engine step ran over {max_busy:?}"));
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{
        Instrument, InstrumentId, Instruments, Money, OrderEvent, OrderIntent, OrderKind,
        OrderUpdate, Price, Qty, Side, TimeInForce, Trade, VenueCapabilities,
    };
    use stratwright_engine::{Ctx, EngineConfig, Strategy};

    use super::*;

    /// Bids three times on its first quote; on its second, cancels the
    /// first bid and replaces the second.
    struct Mover {
        quotes: u32,
    }

    impl Strategy for Mover {
        fn name(&self) -> &str {
            "mover"
        }
        fn on_start(&mut self, ctx: &mut Ctx<'_>) {
            ctx.subscribe(SymbolId(0));
        }
        fn on_event(&mut self, ev: &stratwright_core::Event, ctx: &mut Ctx<'_>) {
            let EventKind::Quote(q) = &ev.kind else {
                return;
            };
            self.quotes += 1;
            let limit = |px| OrderKind::Limit { limit: Price(px) };
            if self.quotes == 1 {
                for _ in 0..3 {
                    ctx.submit(OrderIntent {
                        sym: q.sym,
                        side: Side::Buy,
                        qty: Qty(dec!(1)),
                        kind: limit(dec!(400)),
                        tif: TimeInForce::Day,
                        extended_hours: false,
                        position_intent: None,
                    });
                }
            } else if self.quotes == 2 {
                let open: Vec<ClientOrderId> = ctx.open_orders().map(|o| o.cid).collect();
                ctx.cancel(open[0]);
                ctx.replace(open[1], Qty(dec!(2)), limit(dec!(401)));
            }
        }
    }

    /// What a resync asks the venue about: a cancel or a replace still
    /// unanswered (with the replacement's id), else what is there.
    #[test]
    fn a_resync_asks_about_what_the_engine_still_waits_for() {
        let mut inst = Instruments::new();
        inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        let cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
        let mut e = Engine::new(cfg, inst);
        e.add_strategy(Box::new(Mover { quotes: 0 })).unwrap();
        let t = |s: i64| Timestamp::from_secs(1_800_000_000 + s);
        e.start(t(0)).unwrap();
        let quote = Input::Quote(Quote {
            sym: SymbolId(0),
            bid: 400.0,
            ask: 400.02,
            bid_size: 10.0,
            ask_size: 10.0,
        });
        journal::apply(&mut e, t(1), &quote).unwrap();
        let cids: Vec<ClientOrderId> = e.orders().map(|o| o.cid).collect();
        assert_eq!(cids.len(), 3);
        for cid in &cids {
            let acked = Input::Order(OrderEvent {
                cid: *cid,
                update: OrderUpdate::Accepted,
            });
            journal::apply(&mut e, t(2), &acked).unwrap();
        }
        assert!(cids.iter().all(|c| pending_of(&e, *c) == Pending::New));
        journal::apply(&mut e, t(3), &quote).unwrap();
        let new_cid = e
            .orders()
            .find(|o| o.replaces == Some(cids[1]))
            .expect("the replacement")
            .cid;
        assert_eq!(pending_of(&e, cids[0]), Pending::Cancel);
        assert_eq!(pending_of(&e, cids[1]), Pending::Replace { new_cid });
        assert_eq!(pending_of(&e, cids[2]), Pending::New);
        assert_eq!(pending_of(&e, new_cid), Pending::New);
        let unknown = ClientOrderId::from_random_bits(1);
        assert_eq!(pending_of(&e, unknown), Pending::New);
    }

    /// An adapter's test sees what it fed: the queued events in order, then
    /// the latest quote of each symbol; then nothing.
    #[test]
    fn drain_market_takes_the_events_then_the_latest_quotes() {
        let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
        let (h, mut inputs) = channels(&lc);
        let q = |sym, bid| Quote {
            sym: SymbolId(sym),
            bid,
            ask: bid + 0.02,
            bid_size: 1.0,
            ask_size: 1.0,
        };
        let trade = |price| {
            EventKind::Trade(Trade {
                sym: SymbolId(0),
                price,
                size: 1.0,
            })
        };
        h.market.quote(q(1, 10.0));
        h.market.event(trade(1.0));
        h.market.quote(q(0, 20.0));
        h.market.quote(q(1, 11.0));
        h.market.event(trade(2.0));
        let shown = |ks: Vec<EventKind>| format!("{ks:?}");
        assert_eq!(
            shown(inputs.drain_market()),
            shown(vec![
                trade(1.0),
                trade(2.0),
                EventKind::Quote(q(0, 20.0)),
                EventKind::Quote(q(1, 11.0)),
            ])
        );
        assert!(inputs.drain_market().is_empty());
    }

    /// A stuck step halts automatically: closes can still go out once it
    /// ends, and the kill switch stays off.
    #[tokio::test]
    async fn the_watchdog_halts_automatically_not_by_the_kill_switch() {
        let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
        let (h, mut inputs) = channels(&lc);
        let clock = Clock::starting_at(Timestamp::from_secs(1_800_000_000));
        let stuck_since = clock.now().as_nanos() - 10_000_000_000;
        h.health.busy_since_ns.store(stuck_since, Relaxed);
        let dog = spawn_watchdog(h.clone(), clock, Duration::from_millis(100));
        let got = timeout(Duration::from_secs(5), inputs.ctrl.recv()).await;
        dog.abort();
        match got {
            Ok(Some(Control::AutoHalt(why))) => assert!(why.starts_with("watchdog"), "{why}"),
            other => panic!("{other:?}"),
        }
        assert!(!h.kill_flag.load(Relaxed));
    }

    /// No halt while idle, nor while a step has run exactly its allowance;
    /// at the first tick past it, a halt.
    #[tokio::test(start_paused = true)]
    async fn the_watchdog_halts_only_a_step_that_runs_over() {
        let lc = LiveConfig::new(0, std::env::temp_dir().join("unused.jsonl"));
        let (h, mut inputs) = channels(&lc);
        let clock = Clock::starting_at(Timestamp::from_secs(1_800_000_000));
        let dog = spawn_watchdog(h.clone(), clock, Duration::from_secs(2));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(inputs.ctrl.try_recv().is_err(), "idle: no step runs");
        // A step begins on one of the watchdog's ticks (once a second):
        // the tick 2 s later sees exactly 2 s.
        h.health
            .busy_since_ns
            .store(clock.now().as_nanos(), Relaxed);
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        assert!(inputs.ctrl.try_recv().is_err(), "2 s is not over 2 s");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let got = inputs.ctrl.try_recv();
        dog.abort();
        assert!(
            matches!(&got, Ok(Control::AutoHalt(why)) if why == "watchdog: one engine step ran over 2s"),
            "{got:?}"
        );
    }
}
