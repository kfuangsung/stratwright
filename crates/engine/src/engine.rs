//! `Engine::step`: one event in, commands out.

use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    sync::Arc,
    time::Duration,
};

use indexmap::{IndexMap, IndexSet};
use rand_chacha::ChaCha8Rng;
use rand_core::{Rng, SeedableRng};
use rust_decimal::Decimal;
use stratwright_core::{
    AccountId, ClientOrderId, ComboIntent, Command, CustomEvent, DataPayload, DataRequest, Event,
    EventKind, Fill, FillDelta, Instrument, InstrumentId, Instruments, Ledger, LogLevel, Money,
    Order, OrderEvent, OrderIntent, OrderKind, OrderStatus, OrderUpdate, Qty, RejectReason,
    RequestId, Side, StrategyId, SymbolId, Timer, TimerEvent, TimerId, Timestamp, UpdateOutcome,
    VenueCapabilities,
};

use crate::{
    Strategy,
    cache::MarketCache,
    risk::{self, RiskInput, RiskLimits},
    strategy::Ctx,
};

/// Everything an engine needs besides its strategies and instruments.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Seeds the ChaCha RNG that draws order ids. Same seed, same ids.
    pub seed: u64,
    pub account: AccountId,
    pub initial_cash: Money,
    /// The venue's profile; the risk gate checks every intent against it.
    pub capabilities: VenueCapabilities,
    pub risk: RiskLimits,
    /// Completed bars kept per symbol for `Ctx::bars`.
    pub bar_history: usize,
    /// Internal events (risk rejections, bus messages) allowed in one step
    /// before the engine assumes a feedback loop and halts.
    pub max_internal_events: usize,
    /// How long a closed order (filled, cancelled, rejected, expired,
    /// replaced) stays in the books after its last update. After that the
    /// engine forgets it, so its state, and every checkpoint, stays the size
    /// of recent activity rather than of all history. Until then `order()`
    /// finds it, and a late fill on it is booked. `None`: never forgotten.
    /// Default 24 hours.
    pub forget_closed_after: Option<Duration>,
}

impl EngineConfig {
    /// A config with the default limits. Capabilities and cash have no
    /// sensible default, so they are required.
    pub fn new(capabilities: VenueCapabilities, initial_cash: Money) -> Self {
        Self {
            seed: 0,
            account: AccountId(0),
            initial_cash,
            capabilities,
            risk: RiskLimits::default(),
            bar_history: 500,
            max_internal_events: 10_000,
            forget_closed_after: Some(Duration::from_secs(24 * 60 * 60)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    /// Events must arrive in non-decreasing time.
    TimeWentBackwards {
        now: Timestamp,
        got: Timestamp,
    },
    NotStarted,
    AlreadyStarted,
    TooManyStrategies,
    /// [`Engine::adopt`] refused a position.
    Adoption(String),
    /// [`Engine::seed_state`] refused a strategy's state.
    SeedState(String),
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimeWentBackwards { now, got } => {
                write!(f, "event at {got} is before engine time {now}")
            }
            Self::NotStarted => f.write_str("engine is not running: call start first"),
            Self::AlreadyStarted => f.write_str("strategies must be added before start"),
            Self::TooManyStrategies => f.write_str("more than 65535 strategies"),
            Self::Adoption(why) => write!(f, "adoption: {why}"),
            Self::SeedState(why) => write!(f, "seed state: {why}"),
        }
    }
}

impl std::error::Error for EngineError {}

/// Counters for observability. Live, these feed the metrics; in tests they
/// make the silent paths visible.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Stats {
    pub steps: u64,
    pub deliveries: u64,
    pub risk_rejects: u64,
    pub duplicate_order_updates: u64,
    pub invalid_order_updates: u64,
    pub unknown_order_events: u64,
    pub late_fills: u64,
    pub unknown_data_replies: u64,
    /// Times two strategies came to hold opposite positions in a symbol.
    pub conflicts: u64,
    /// Option expiries not applied: already applied (same venue id), or for
    /// a position the account does not hold as reported (foreign).
    pub ignored_expiries: u64,
    /// Closed orders forgotten ([`EngineConfig::forget_closed_after`]).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "crate::engine::is_zero")
    )]
    pub forgotten_orders: u64,
}

#[cfg(feature = "serde")]
fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// Positions from the latest `Account` reply, by instrument, and the
/// signed quantity this engine's own fills have moved each since.
#[derive(Debug, Default)]
pub(crate) struct VenuePositions {
    pub reported: BTreeMap<InstrumentId, Decimal>,
    pub fills_since: BTreeMap<InstrumentId, Decimal>,
}

/// Who halted trading, and so what still goes out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum HaltKind {
    /// The engine or its runtime (a loss limit, a dead feed, a reconcile
    /// mismatch, a stuck step, a broken invariant): closes that pass the
    /// reduce-only check, and their replaces, still go out.
    Automatic,
    /// The operator's kill switch: nothing new goes out.
    Operator,
}

/// What strategies read through `Ctx`.
#[derive(Debug)]
pub(crate) struct Book {
    pub instruments: Instruments,
    pub ledger: Ledger,
    /// Per strategy, what its own orders did (and its share of account
    /// events on symbols it holds), from zero cash: attribution only. They
    /// sum to the account ledger except for unattributed cash (interest).
    pub strategy_ledgers: Vec<Ledger>,
    /// Symbols two strategies hold opposite positions in, already reported.
    pub conflicted: BTreeSet<SymbolId>,
    /// The venue's view of the whole account, which can hold what this
    /// engine never traded (a shared account, an earlier program, an
    /// assignment): every position in the latest `Account` reply, and this
    /// engine's own fills since. `None` until a reply arrives.
    pub venue_positions: Option<VenuePositions>,
    /// Every order seen, but closed ones forgotten. Insertion-ordered, so
    /// iteration is deterministic.
    pub orders: IndexMap<ClientOrderId, Order>,
    /// The ids in `orders` whose status is open, oldest first. Risk checks
    /// and `Ctx::open_orders` walk this, not the full history, so their cost
    /// does not grow with the number of orders a run has placed.
    pub open: IndexSet<ClientOrderId>,
    /// The closed orders in `orders`, by last update: the next to forget
    /// first. An entry older than its order's last update (a late fill) is
    /// stale; the newer one stands.
    pub closed: BTreeSet<(Timestamp, ClientOrderId)>,
    pub cache: MarketCache,
}

impl Book {
    /// Adds an order (always open: it starts `PendingNew`).
    pub(crate) fn insert(&mut self, o: Order) {
        self.open.insert(o.cid);
        self.orders.insert(o.cid, o);
    }

    /// Re-files `cid` after a status change.
    pub(crate) fn refile(&mut self, cid: ClientOrderId) {
        match self.orders.get(&cid) {
            Some(o) if o.status().is_open() => {}
            Some(o) => {
                self.open.shift_remove(&cid);
                self.closed.insert((o.updated(), cid));
            }
            None => {
                self.open.shift_remove(&cid);
            }
        }
    }

    /// Forgets the closed orders last updated `after` or longer before
    /// `now`. Returns how many.
    pub(crate) fn forget_closed(&mut self, now: Timestamp, after: Duration) -> usize {
        let mut due = vec![];
        while let Some(&(t, cid)) = self.closed.first() {
            if t.saturating_add(after) > now {
                break;
            }
            self.closed.pop_first();
            if self
                .orders
                .get(&cid)
                .is_some_and(|o| !o.status().is_open() && o.updated() == t)
            {
                due.push(cid);
            }
        }
        match due[..] {
            [] => {}
            [cid] => {
                self.orders.shift_remove(&cid);
            }
            _ => {
                let due: BTreeSet<ClientOrderId> = due.iter().copied().collect();
                self.orders.retain(|cid, _| !due.contains(cid));
            }
        }
        due.len()
    }

    /// The index of closed orders for `orders`.
    pub(crate) fn closed_index(
        orders: &IndexMap<ClientOrderId, Order>,
    ) -> BTreeSet<(Timestamp, ClientOrderId)> {
        orders
            .values()
            .filter(|o| !o.status().is_open())
            .map(|o| (o.updated(), o.cid))
            .collect()
    }

    /// Debug builds (and so every test) verify the open-order index against
    /// the full history after each step.
    fn debug_check_open_index(&self) {
        if cfg!(debug_assertions) {
            let want: Vec<ClientOrderId> = self
                .orders
                .values()
                .filter(|o| o.status().is_open())
                .map(|o| o.cid)
                .collect();
            let got: Vec<ClientOrderId> = self.open.iter().copied().collect();
            assert_eq!(got, want, "open-order index out of sync");
            for (t, cid) in Self::closed_index(&self.orders) {
                assert!(
                    self.closed.contains(&(t, cid)),
                    "closed order {cid} (last updated {t}) not indexed"
                );
            }
        }
    }

    pub(crate) fn open_orders(&self) -> impl Iterator<Item = &Order> {
        self.open.iter().filter_map(|c| self.orders.get(c))
    }
}

#[derive(Debug)]
pub(crate) struct IdGen {
    /// What `rng` was seeded with.
    pub(crate) seed: u64,
    pub(crate) rng: ChaCha8Rng,
    pub(crate) next_timer: u64,
    pub(crate) next_req: u64,
    /// Instruments registered during the current callback, not yet interned.
    pub(crate) pending: Vec<Instrument>,
}

impl IdGen {
    pub fn cid(&mut self) -> ClientOrderId {
        let hi = u128::from(self.rng.next_u64());
        let lo = u128::from(self.rng.next_u64());
        ClientOrderId::from_random_bits((hi << 64) | lo)
    }

    pub fn timer(&mut self) -> TimerId {
        self.next_timer += 1;
        TimerId(self.next_timer)
    }

    pub fn request(&mut self) -> RequestId {
        self.next_req += 1;
        RequestId(self.next_req)
    }
}

/// A strategy's queued request, applied when its callback returns.
pub(crate) enum Action {
    Submit {
        cid: ClientOrderId,
        intent: OrderIntent,
    },
    SubmitCombo {
        cids: Vec<ClientOrderId>,
        combo: ComboIntent,
    },
    Register {
        sym: SymbolId,
        instrument: Instrument,
    },
    Cancel {
        cid: ClientOrderId,
    },
    Replace {
        cid: ClientOrderId,
        new_cid: ClientOrderId,
        qty: Qty,
        kind: OrderKind,
    },
    Schedule {
        id: TimerId,
        at: Timestamp,
        tag: u64,
    },
    CancelTimer {
        id: TimerId,
    },
    Subscribe {
        sym: SymbolId,
    },
    Request {
        req: RequestId,
        request: DataRequest,
    },
    Publish {
        topic: u32,
        payload: Arc<dyn Any + Send + Sync>,
    },
    Log {
        level: LogLevel,
        msg: String,
    },
    Decision(stratwright_core::Decision),
}

/// The single writer of all trading state. Single-threaded and
/// deterministic: see the crate docs.
pub struct Engine {
    pub(crate) strategies: Vec<Box<dyn Strategy>>,
    pub(crate) st: State,
}

pub(crate) struct State {
    pub(crate) account: AccountId,
    pub(crate) caps: VenueCapabilities,
    pub(crate) risk: RiskLimits,
    pub(crate) max_internal: usize,
    pub(crate) forget_closed_after: Option<Duration>,
    pub(crate) now: Timestamp,
    pub(crate) started: bool,
    pub(crate) book: Book,
    pub(crate) ids: IdGen,
    pub(crate) actions: Vec<Action>,
    /// Per strategy: symbols it receives market events for.
    pub(crate) subs: Vec<BTreeSet<SymbolId>>,
    /// Symbols a `Subscribe` command has already been emitted for.
    pub(crate) subscribed: BTreeSet<SymbolId>,
    pub(crate) timers: BTreeMap<(Timestamp, TimerId), Timer>,
    pub(crate) timer_at: BTreeMap<TimerId, Timestamp>,
    pub(crate) requests: BTreeMap<RequestId, StrategyId>,
    pub(crate) internal: VecDeque<Event>,
    pub(crate) out: Vec<Command>,
    pub(crate) halted: Option<(HaltKind, String)>,
    pub(crate) stats: Stats,
    /// Venue ids of the option expiries applied.
    pub(crate) applied_expiries: BTreeSet<String>,
}

impl fmt::Debug for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.strategies.iter().map(|s| s.name()).collect();
        f.debug_struct("Engine")
            .field("strategies", &names)
            .field("now", &self.st.now)
            .field("halted", &self.st.halted)
            .field("stats", &self.st.stats)
            .finish_non_exhaustive()
    }
}

impl Engine {
    pub fn new(cfg: EngineConfig, instruments: Instruments) -> Self {
        Self {
            strategies: Vec::new(),
            st: State {
                account: cfg.account,
                caps: cfg.capabilities,
                risk: cfg.risk,
                max_internal: cfg.max_internal_events,
                forget_closed_after: cfg.forget_closed_after,
                now: Timestamp::MIN,
                started: false,
                book: Book {
                    instruments,
                    ledger: Ledger::new(cfg.initial_cash),
                    strategy_ledgers: Vec::new(),
                    conflicted: BTreeSet::new(),
                    venue_positions: None,
                    orders: IndexMap::new(),
                    open: IndexSet::new(),
                    closed: BTreeSet::new(),
                    cache: MarketCache::new(cfg.bar_history),
                },
                ids: IdGen {
                    seed: cfg.seed,
                    rng: ChaCha8Rng::seed_from_u64(cfg.seed),
                    next_timer: 0,
                    next_req: 0,
                    pending: Vec::new(),
                },
                actions: Vec::new(),
                subs: Vec::new(),
                subscribed: BTreeSet::new(),
                timers: BTreeMap::new(),
                timer_at: BTreeMap::new(),
                requests: BTreeMap::new(),
                internal: VecDeque::new(),
                out: Vec::new(),
                halted: None,
                stats: Stats::default(),
                applied_expiries: BTreeSet::new(),
            },
        }
    }

    /// Registers a strategy. Ids follow registration order.
    pub fn add_strategy(&mut self, s: Box<dyn Strategy>) -> Result<StrategyId, EngineError> {
        if self.st.started {
            return Err(EngineError::AlreadyStarted);
        }
        let id =
            u16::try_from(self.strategies.len()).map_err(|_| EngineError::TooManyStrategies)?;
        self.strategies.push(s);
        self.st.subs.push(BTreeSet::new());
        self.st.book.strategy_ledgers.push(Ledger::new(Money::ZERO));
        Ok(StrategyId(id))
    }

    /// Sets the account's cash, in place of [`EngineConfig::initial_cash`],
    /// before the engine first starts and before anything is adopted: a
    /// journal's first start may take it from the account it adopts from.
    /// Refused, changing nothing, for an engine that has run or already
    /// holds a position.
    pub fn set_cash(&mut self, cash: Money) -> Result<(), EngineError> {
        let refuse = |why: &str| Err(EngineError::Adoption(why.into()));
        let st = &self.st;
        if st.started || st.now != Timestamp::MIN {
            return refuse("cash is set only before the engine first starts");
        }
        if st.book.ledger.positions().next().is_some() {
            return refuse("cash is set before anything is adopted");
        }
        self.st.book.ledger = Ledger::new(cash);
        Ok(())
    }

    /// Gives strategy `id` a state to start from, as its
    /// [`Strategy::load`] takes it, before the engine first starts: what
    /// another program or an earlier journal kept (counters, latches, an
    /// indicator's history), for a journal's first start. Its
    /// `on_start` then sees it.
    ///
    /// Refused for an engine that has run, an id that is no strategy's, a
    /// strategy that saves no state, and a state the strategy did not take:
    /// one its `load` panics on (as a restore's would: the panic hook still
    /// reports it), or after which it reports a [`Strategy::load_error`] or
    /// saves nothing. A refusal after the load leaves the strategy as the
    /// load left it: build the engine anew.
    pub fn seed_state(&mut self, id: StrategyId, state: &str) -> Result<(), EngineError> {
        let refuse = |why: String| Err(EngineError::SeedState(why));
        if self.st.started || self.st.now != Timestamp::MIN {
            return refuse("only before the engine first starts".into());
        }
        let Some(s) = self.strategies.get_mut(usize::from(id.0)) else {
            return refuse(format!("there is no strategy {id}"));
        };
        let who = format!("strategy {id} ({})", s.name());
        if s.save().is_none() {
            return refuse(format!("{who} saves no state"));
        }
        let loaded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| s.load(state)));
        if let Err(p) = loaded {
            let why = p
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| p.downcast_ref::<&str>().copied())
                .unwrap_or("a panic");
            return refuse(format!("{who} did not take its seeded state: {why}"));
        }
        if let Some(why) = s.load_error() {
            return refuse(format!("{who} did not take its seeded state: {why}"));
        }
        if s.save().is_none() {
            return refuse(format!("{who} did not take its seeded state"));
        }
        Ok(())
    }

    /// Takes a position the venue already holds into the books, for the
    /// strategy `a.strategy` names: into the account's ledger and that
    /// strategy's, at `a.avg_cost`, without moving cash (a transfer, not a
    /// trade). Only before the engine first starts, so strategies see the
    /// position from `on_start`.
    ///
    /// Registers the instrument if it is new: the returned `Register` goes
    /// to the venue like any other. Refused, changing nothing, for an
    /// engine that has run, a name that is not exactly one strategy's, a
    /// known instrument with another multiplier, or what
    /// [`Ledger::adopt`] refuses.
    pub fn adopt(&mut self, a: &stratwright_core::Adoption) -> Result<Vec<Command>, EngineError> {
        let refuse = |why: String| Err(EngineError::Adoption(why));
        let st = &self.st;
        if st.started || st.now != Timestamp::MIN {
            return refuse("only before the engine first starts".into());
        }
        let named: Vec<usize> = (0..self.strategies.len())
            .filter(|&i| self.strategies[i].name() == a.strategy)
            .collect();
        let owner = match named[..] {
            [i] => i,
            [] => return refuse(format!("no strategy is named {:?}", a.strategy)),
            _ => {
                return refuse(format!(
                    "{} strategies are named {:?}",
                    named.len(),
                    a.strategy
                ));
            }
        };
        let multiplier = a.instrument.multiplier;
        let known = st.book.instruments.lookup(&a.instrument.id);
        // Checked on a copy first, so a refusal changes nothing.
        let sym = known.unwrap_or(SymbolId(st.book.instruments.len() as u32));
        if let Some(s) = known
            && let Some(i) = st.book.instruments.get(s)
            && i.multiplier != multiplier
        {
            return refuse(format!(
                "{} has multiplier {}, not {multiplier}",
                a.instrument.id, i.multiplier
            ));
        }
        let mut ledger = st.book.ledger.clone();
        let mut mine = st.book.strategy_ledgers[owner].clone();
        for l in [&mut ledger, &mut mine] {
            if let Err(why) = l.adopt(sym, a.qty, a.avg_cost, multiplier) {
                return refuse(format!("{}: {why}", a.instrument.id));
            }
        }
        let st = &mut self.st;
        let mut out = vec![];
        if known.is_none() {
            let got = st.book.instruments.intern(a.instrument.clone());
            debug_assert_eq!(got, sym);
            out.push(Command::Register {
                sym,
                instrument: a.instrument.clone(),
            });
        }
        st.book.ledger = ledger;
        st.book.strategy_ledgers[owner] = mine;
        st.check_conflict(sym);
        Ok(out)
    }

    /// Registers an instrument after construction (e.g. an option contract
    /// discovered in a chain). Deterministic as long as replays register the
    /// same instruments in the same order.
    pub fn register_instrument(&mut self, inst: Instrument) -> SymbolId {
        self.st.book.instruments.intern(inst)
    }

    /// Runs every strategy's `on_start` at `ts`. A halt from an earlier
    /// session (before a `stop`) is cleared: a session starts trading.
    pub fn start(&mut self, ts: Timestamp) -> Result<&[Command], EngineError> {
        if self.st.started {
            return Err(EngineError::AlreadyStarted);
        }
        self.st.started = true;
        self.st.halted = None;
        self.begin(ts)?;
        for i in 0..self.strategies.len() {
            self.call(i, |s, ctx| s.on_start(ctx));
        }
        self.run_internal();
        Ok(&self.st.out)
    }

    /// Processes one event and returns the commands it produced. The slice
    /// is valid until the next call.
    pub fn step(&mut self, ev: &Event) -> Result<&[Command], EngineError> {
        self.begin(ev.ts)?;
        self.process(ev);
        self.run_internal();
        self.st.book.debug_check_open_index();
        Ok(&self.st.out)
    }

    /// Fires every timer due strictly before `ts`, in time order, then moves
    /// engine time to `ts`. Drivers call this before stepping an event at
    /// `ts`, so a timer at exactly `ts` fires after that instant's events
    /// (timers sort last).
    pub fn advance_to(&mut self, ts: Timestamp) -> Result<&[Command], EngineError> {
        // Validate without moving time yet: each timer fires at its own
        // instant, so engine time only ever moves forward.
        self.prepare(ts)?;
        while let Some((&(at, id), _)) = self.st.timers.first_key_value() {
            if at >= ts {
                break;
            }
            let timer = self.st.timers.remove(&(at, id)).expect("first key exists");
            self.st.timer_at.remove(&id);
            let ev = Event::new(at, EventKind::Timer(TimerEvent { timer }));
            self.st.move_to(at);
            self.process(&ev);
            self.run_internal();
        }
        self.st.move_to(ts);
        Ok(&self.st.out)
    }

    /// Runs every strategy's `on_stop` at `ts`; the engine accepts no more
    /// events. Pending timers and subscriptions are dropped: a later `start`
    /// begins a new session (live: a new process, holding no venue
    /// subscriptions) whose `on_start` schedules and subscribes afresh.
    pub fn stop(&mut self, ts: Timestamp) -> Result<&[Command], EngineError> {
        self.begin(ts)?;
        for i in 0..self.strategies.len() {
            self.call(i, |s, ctx| s.on_stop(ctx));
        }
        self.run_internal();
        self.st.timers.clear();
        self.st.timer_at.clear();
        self.st.subscribed.clear();
        for s in &mut self.st.subs {
            s.clear();
        }
        self.st.started = false;
        Ok(&self.st.out)
    }

    /// The operator's kill switch: refuse every new order and replace from
    /// now on, closes included. Cancels still go through.
    pub fn halt(&mut self, reason: impl Into<String>) {
        self.st.halt_as(HaltKind::Operator, reason.into());
    }

    /// An automatic halt (a loss limit, a dead feed, a reconcile mismatch,
    /// a stuck step): refuse every new order and replace from now on except
    /// closes that pass the reduce-only check, and their replaces. Cancels
    /// still go through. It never softens an operator halt.
    pub fn halt_automatic(&mut self, reason: impl Into<String>) {
        self.st.halt_as(HaltKind::Automatic, reason.into());
    }

    /// Why trading is halted, if it is.
    pub fn halted(&self) -> Option<&str> {
        self.st.halted.as_ref().map(|(_, r)| r.as_str())
    }

    /// The risk limits in force (config changes included).
    pub fn risk(&self) -> &RiskLimits {
        &self.st.risk
    }

    /// Which kind of halt is on, if any.
    pub fn halt_kind(&self) -> Option<HaltKind> {
        self.st.halted.as_ref().map(|(k, _)| *k)
    }

    pub fn now(&self) -> Timestamp {
        self.st.now
    }

    /// Symbols a `Subscribe` command has been emitted for this session. A
    /// driver resuming in a new process re-subscribes these at its venue.
    pub fn subscribed(&self) -> impl Iterator<Item = SymbolId> + '_ {
        self.st.subscribed.iter().copied()
    }

    /// When the earliest pending timer is due, for drivers merging timers
    /// into their event heap.
    pub fn next_timer_at(&self) -> Option<Timestamp> {
        self.st.timers.first_key_value().map(|(&(at, _), _)| at)
    }

    /// One strategy's own ledger (from zero cash): see `Book::strategy_ledgers`.
    pub fn strategy_ledger(&self, id: StrategyId) -> Option<&Ledger> {
        self.st.book.strategy_ledgers.get(id.0 as usize)
    }

    /// Symbols where strategies hold opposite positions: (symbol, long, short).
    pub fn conflicts(&self) -> Vec<(SymbolId, Vec<StrategyId>, Vec<StrategyId>)> {
        let syms: BTreeSet<SymbolId> = self
            .st
            .book
            .strategy_ledgers
            .iter()
            .flat_map(|l| l.positions().map(|(s, _)| s))
            .collect();
        syms.into_iter()
            .filter_map(|s| {
                let (l, sh) = self.st.sides(s);
                (!l.is_empty() && !sh.is_empty()).then_some((s, l, sh))
            })
            .collect()
    }

    pub fn ledger(&self) -> &Ledger {
        &self.st.book.ledger
    }

    pub fn order(&self, cid: ClientOrderId) -> Option<&Order> {
        self.st.book.orders.get(&cid)
    }

    /// Every order the engine still holds, oldest first: every open one,
    /// and the closed ones not yet forgotten
    /// ([`EngineConfig::forget_closed_after`]).
    pub fn orders(&self) -> impl Iterator<Item = &Order> {
        self.st.book.orders.values()
    }

    pub fn instruments(&self) -> &Instruments {
        &self.st.book.instruments
    }

    pub fn market(&self) -> &MarketCache {
        &self.st.book.cache
    }

    pub fn stats(&self) -> Stats {
        self.st.stats
    }

    pub fn strategy_name(&self, id: StrategyId) -> Option<&str> {
        self.strategies.get(id.0 as usize).map(|s| s.name())
    }

    // ── internals ───────────────────────────────────────────────────────────

    /// Checks that the engine runs and `ts` is not in the past, and clears
    /// the output buffer.
    fn prepare(&mut self, ts: Timestamp) -> Result<(), EngineError> {
        if !self.st.started {
            return Err(EngineError::NotStarted);
        }
        if ts < self.st.now {
            return Err(EngineError::TimeWentBackwards {
                now: self.st.now,
                got: ts,
            });
        }
        self.st.out.clear();
        self.st.stats.steps += 1;
        Ok(())
    }

    /// [`Engine::prepare`], then moves engine time to `ts`.
    fn begin(&mut self, ts: Timestamp) -> Result<(), EngineError> {
        self.prepare(ts)?;
        self.st.move_to(ts);
        Ok(())
    }

    fn process(&mut self, ev: &Event) {
        match &ev.kind {
            EventKind::Quote(q) => {
                self.st.book.cache.on_quote(*q, ev.ts);
                self.deliver_to_subscribers(q.sym, ev);
            }
            EventKind::Trade(t) => {
                self.st.book.cache.on_trade(*t, ev.ts);
                self.deliver_to_subscribers(t.sym, ev);
            }
            EventKind::Bar(b) => {
                self.st.book.cache.on_bar(ev.ts, *b);
                self.deliver_to_subscribers(b.sym, ev);
            }
            EventKind::Order(oe) => {
                if let Some(owner) = self.st.on_order(ev.ts, oe) {
                    self.deliver(owner.0 as usize, ev);
                }
            }
            EventKind::Timer(te) => self.deliver(te.timer.strategy.0 as usize, ev),
            EventKind::Data(de) => match self.st.requests.remove(&de.req) {
                Some(owner) => {
                    // Quotes in a reply, a chain's for the contracts that
                    // are registered, are market data: cache them, so marks
                    // and the risk gate see what the strategy sees, as of
                    // when the venue took them (never later than now).
                    let at = |ts: Option<Timestamp>| ts.map_or(ev.ts, |t| t.min(ev.ts));
                    let cache = &mut self.st.book.cache;
                    match &*de.payload {
                        DataPayload::Quotes(qs) => {
                            for q in qs {
                                cache.on_quote(q.quote, at(q.ts));
                            }
                        }
                        DataPayload::OptionChain(cs) => {
                            for c in cs {
                                if let Some(sym) = self.st.book.instruments.lookup(&c.id) {
                                    let q = stratwright_core::Quote {
                                        sym,
                                        bid: c.bid,
                                        ask: c.ask,
                                        bid_size: c.bid_size,
                                        ask_size: c.ask_size,
                                    };
                                    cache.on_quote(q, at(c.ts));
                                }
                            }
                        }
                        _ => {}
                    }
                    if let DataPayload::Account(a) = &*de.payload {
                        let mut v = VenuePositions::default();
                        for p in &a.positions {
                            *v.reported.entry(p.id.clone()).or_default() += p.qty.0;
                        }
                        self.st.book.venue_positions = Some(v);
                    }
                    self.deliver(owner.0 as usize, ev)
                }
                None => self.st.stats.unknown_data_replies += 1,
            },
            EventKind::Session(_) => {
                for i in 0..self.strategies.len() {
                    self.deliver(i, ev);
                }
            }
            EventKind::Corporate(ca) => self.deliver_to_subscribers(ca.sym(), ev),
            EventKind::Account(ae) => {
                if let Some((level, why)) = self.st.skip_expiry(ae) {
                    self.st.stats.ignored_expiries += 1;
                    self.st.log(None, level, why);
                    return;
                }
                if let Err(e) = self.st.book.ledger.apply_account(ae) {
                    self.st.halt(e.to_string());
                }
                self.st.attribute(ae);
                for i in 0..self.strategies.len() {
                    self.deliver(i, ev);
                }
            }
            EventKind::Config(c) => match c.target {
                Some(id) if (id.0 as usize) < self.strategies.len() => {
                    self.deliver(id.0 as usize, ev);
                }
                Some(id) => self.st.log(
                    None,
                    LogLevel::Warn,
                    format!("config change for unknown strategy {id}"),
                ),
                None => self.st.set_limits(c),
            },
            EventKind::Custom(ce) => {
                for i in 0..self.strategies.len() {
                    if i != ce.from.0 as usize {
                        self.deliver(i, ev);
                    }
                }
            }
        }
    }

    fn deliver_to_subscribers(&mut self, sym: SymbolId, ev: &Event) {
        for i in 0..self.strategies.len() {
            if self.st.subs[i].contains(&sym) {
                self.deliver(i, ev);
            }
        }
    }

    fn deliver(&mut self, i: usize, ev: &Event) {
        self.call(i, |s, ctx| s.on_event(ev, ctx));
    }

    /// Runs one strategy callback with a fresh `Ctx`, then applies the
    /// actions it queued.
    fn call(&mut self, i: usize, f: impl FnOnce(&mut dyn Strategy, &mut Ctx<'_>)) {
        let Self { strategies, st } = self;
        let Some(s) = strategies.get_mut(i) else {
            return;
        };
        let me = StrategyId(i as u16);
        st.stats.deliveries += 1;
        let mut ctx = Ctx {
            now: st.now,
            me,
            book: &st.book,
            ids: &mut st.ids,
            actions: &mut st.actions,
        };
        f(s.as_mut(), &mut ctx);
        st.apply_actions(me);
        st.ids.pending.clear();
    }

    /// Drains events the step generated itself (risk rejections, bus
    /// messages), FIFO, at the current time.
    fn run_internal(&mut self) {
        let mut n = 0usize;
        while let Some(ev) = self.st.internal.pop_front() {
            n += 1;
            if n > self.st.max_internal {
                self.st.internal.clear();
                self.st.halt(format!(
                    "more than {} internal events in one step: feedback loop?",
                    self.st.max_internal
                ));
                break;
            }
            self.process(&ev);
        }
    }
}

impl State {
    fn log(&mut self, strategy: Option<StrategyId>, level: LogLevel, msg: String) {
        self.out.push(Command::Log {
            strategy,
            level,
            msg,
        });
    }

    /// Why an option expiry must not be applied, if it must not: its venue
    /// id was applied already, or the contract's closing fill does not
    /// match the position held (nothing held, the wrong side, or more than
    /// held): a foreign position on a shared account.
    fn skip_expiry(&mut self, ae: &stratwright_core::AccountEvent) -> Option<(LogLevel, String)> {
        let stratwright_core::AccountEvent::OptionExpiry {
            option,
            fills,
            venue_ref,
            ..
        } = ae
        else {
            return None;
        };
        if let Some(r) = venue_ref
            && self.applied_expiries.contains(r)
        {
            return Some((LogLevel::Info, format!("option expiry {r} already applied")));
        }
        let held = self.book.ledger.qty(*option).0;
        let closes = fills
            .iter()
            .find(|f| f.sym == *option)
            .is_none_or(|f| match f.side {
                Side::Buy => held < Decimal::ZERO && f.qty.0 <= -held,
                Side::Sell => held > Decimal::ZERO && f.qty.0 <= held,
            });
        if !closes {
            return Some((
                LogLevel::Warn,
                format!(
                    "option expiry for symbol {} ignored: it does not close the {held} held",
                    option.0
                ),
            ));
        }
        if let Some(r) = venue_ref {
            self.applied_expiries.insert(r.clone());
        }
        None
    }

    /// The engine's own halts (a broken invariant, a runaway): automatic,
    /// so closes the venue's view supports still go out.
    fn halt(&mut self, reason: String) {
        self.halt_as(HaltKind::Automatic, reason);
    }

    /// Sets a halt; an operator halt replaces an automatic one, never the
    /// reverse.
    fn halt_as(&mut self, kind: HaltKind, reason: String) {
        let stronger = match &self.halted {
            None => true,
            Some((had, _)) => kind > *had,
        };
        if stronger {
            let what = match kind {
                HaltKind::Automatic => "trading halted",
                HaltKind::Operator => "trading halted by the operator",
            };
            self.log(None, LogLevel::Error, format!("{what}: {reason}"));
            self.halted = Some((kind, reason));
        }
    }

    fn risk_input(&self, me: StrategyId, replacing: Option<ClientOrderId>) -> RiskInput<'_> {
        RiskInput {
            limits: &self.risk,
            caps: &self.caps,
            halted: self.halted.as_ref().map(|(k, r)| (*k, r.as_str())),
            instruments: &self.book.instruments,
            ledger: &self.book.ledger,
            book: &self.book,
            cache: &self.book.cache,
            now: self.now,
            strategy: me,
            replacing,
        }
    }

    /// Feeds a rejection back to the strategy within this step.
    /// Moves engine time to `ts`, forgetting the closed orders that have
    /// aged out by then.
    fn move_to(&mut self, ts: Timestamp) {
        self.now = ts;
        if let Some(after) = self.forget_closed_after {
            self.stats.forgotten_orders += self.book.forget_closed(ts, after) as u64;
        }
    }

    fn reject(&mut self, cid: ClientOrderId, reason: RejectReason) {
        let update = OrderUpdate::Rejected(reason);
        self.internal.push_back(Event::new(
            self.now,
            EventKind::Order(OrderEvent { cid, update }),
        ));
    }

    fn apply_actions(&mut self, me: StrategyId) {
        let mut actions = std::mem::take(&mut self.actions);
        for a in actions.drain(..) {
            match a {
                Action::Submit { cid, intent } => {
                    let verdict = risk::check(&self.risk_input(me, None), &intent);
                    self.book
                        .insert(Order::new(cid, me, self.account, intent, self.now));
                    match verdict {
                        Ok(()) => self.out.push(Command::Submit {
                            strategy: me,
                            cid,
                            intent,
                        }),
                        Err(r) => {
                            self.stats.risk_rejects += 1;
                            self.reject(cid, RejectReason::Risk(r.to_string()));
                        }
                    }
                }
                Action::SubmitCombo { cids, combo } => self.submit_combo(me, cids, combo),
                Action::Register { sym, instrument } => {
                    let got = self.book.instruments.intern(instrument.clone());
                    debug_assert_eq!(got, sym, "Ctx::register predicted the id");
                    self.out.push(Command::Register { sym, instrument });
                }
                Action::Cancel { cid } => match self.book.orders.get_mut(&cid) {
                    Some(o) if o.strategy == me => match o.request_cancel(self.now) {
                        Ok(()) => self.out.push(Command::Cancel { strategy: me, cid }),
                        Err(e) => self.log(Some(me), LogLevel::Warn, format!("cancel {cid}: {e}")),
                    },
                    _ => self.log(
                        Some(me),
                        LogLevel::Warn,
                        format!("cancel {cid}: no such order of this strategy"),
                    ),
                },
                Action::Replace {
                    cid,
                    new_cid,
                    qty,
                    kind,
                } => self.replace(me, cid, new_cid, qty, kind),
                Action::Schedule { id, at, tag } => {
                    let at = at.max(self.now);
                    self.timers.insert(
                        (at, id),
                        Timer {
                            id,
                            strategy: me,
                            tag,
                        },
                    );
                    self.timer_at.insert(id, at);
                }
                Action::CancelTimer { id } => {
                    if let Some(&at) = self.timer_at.get(&id)
                        && self.timers.get(&(at, id)).is_some_and(|t| t.strategy == me)
                    {
                        self.timers.remove(&(at, id));
                        self.timer_at.remove(&id);
                    }
                }
                Action::Subscribe { sym } => {
                    if self.book.instruments.get(sym).is_none() {
                        self.log(
                            Some(me),
                            LogLevel::Warn,
                            format!("subscribe: unknown symbol {sym}"),
                        );
                    } else {
                        self.subs[me.0 as usize].insert(sym);
                        if self.subscribed.insert(sym) {
                            self.out.push(Command::Subscribe { sym });
                        }
                    }
                }
                Action::Request { req, request } => {
                    self.requests.insert(req, me);
                    self.out.push(Command::Request {
                        strategy: me,
                        req,
                        request,
                    });
                }
                Action::Publish { topic, payload } => {
                    let ev = EventKind::Custom(CustomEvent {
                        from: me,
                        topic,
                        payload,
                    });
                    self.internal.push_back(Event::new(self.now, ev));
                }
                Action::Log { level, msg } => self.log(Some(me), level, msg),
                Action::Decision(decision) => self.out.push(Command::Decision {
                    strategy: me,
                    decision,
                }),
            }
        }
        self.actions = actions;
    }

    /// Risk-checks every leg; all go to the venue as one combo, or all are
    /// rejected.
    fn submit_combo(&mut self, me: StrategyId, cids: Vec<ClientOrderId>, combo: ComboIntent) {
        let legs: Vec<(ClientOrderId, OrderIntent)> = cids
            .iter()
            .zip(&combo.legs)
            .map(|(&cid, l)| {
                (
                    cid,
                    OrderIntent {
                        sym: l.sym,
                        side: l.side,
                        qty: Qty(combo.qty.0 * Decimal::from(l.ratio)),
                        kind: OrderKind::Market,
                        tif: combo.tif,
                        extended_hours: false,
                        position_intent: l.position_intent,
                    },
                )
            })
            .collect();
        let mut verdict = if legs.len() < 2 || legs.len() != combo.legs.len() {
            Err(format!(
                "a combo needs at least 2 legs, got {}",
                combo.legs.len()
            ))
        } else if combo.qty.0 <= Decimal::ZERO || combo.legs.iter().any(|l| l.ratio == 0) {
            Err("combo quantity and leg ratios must be positive".to_owned())
        } else {
            Ok(())
        };
        for (_, intent) in &legs {
            if verdict.is_ok() {
                verdict =
                    risk::check(&self.risk_input(me, None), intent).map_err(|r| r.to_string());
            }
        }
        let first = cids[0];
        for (cid, intent) in &legs {
            let mut o = Order::new(*cid, me, self.account, *intent, self.now);
            o.combo = Some(first);
            self.book.insert(o);
        }
        match verdict {
            Ok(()) => self.out.push(Command::SubmitCombo {
                strategy: me,
                combo: first,
                legs,
                units: combo.qty,
                net_limit: combo.net_limit,
                tif: combo.tif,
            }),
            Err(r) => {
                self.stats.risk_rejects += 1;
                for (cid, _) in legs {
                    self.reject(cid, RejectReason::Risk(format!("combo: {r}")));
                }
            }
        }
    }

    fn replace(
        &mut self,
        me: StrategyId,
        cid: ClientOrderId,
        new_cid: ClientOrderId,
        qty: Qty,
        kind: OrderKind,
    ) {
        let Some(old) = self.book.orders.get(&cid).filter(|o| o.strategy == me) else {
            self.log(
                Some(me),
                LogLevel::Warn,
                format!("replace {cid}: no such order of this strategy"),
            );
            return;
        };
        let intent = OrderIntent {
            qty,
            kind,
            ..old.intent
        };
        let replaceable = matches!(
            old.status(),
            OrderStatus::Accepted | OrderStatus::PartiallyFilled
        );
        let old_status = old.status();
        let mut new = Order::new(new_cid, me, self.account, intent, self.now);
        new.replaces = Some(cid);

        let verdict = if !self.caps.replace_supported {
            Err(RejectReason::Unsupported(
                "venue does not support replace".into(),
            ))
        } else if !replaceable {
            Err(RejectReason::Other(format!(
                "cannot replace an order that is {old_status:?}"
            )))
        } else {
            risk::check(&self.risk_input(me, Some(cid)), &intent)
                .map_err(|r| RejectReason::Risk(r.to_string()))
        };
        self.book.insert(new);
        match verdict {
            Ok(()) => {
                let old = self.book.orders.get_mut(&cid).expect("checked above");
                old.request_replace(self.now)
                    .expect("replaceable checked above");
                self.out.push(Command::Replace {
                    strategy: me,
                    cid,
                    new_cid,
                    qty,
                    kind,
                });
            }
            Err(reason) => {
                if matches!(reason, RejectReason::Risk(_)) {
                    self.stats.risk_rejects += 1;
                }
                self.reject(new_cid, reason);
            }
        }
    }

    /// Applies a venue report. Returns the owner to deliver it to, or `None`
    /// when there is nothing new to tell.
    fn on_order(&mut self, ts: Timestamp, oe: &OrderEvent) -> Option<StrategyId> {
        let Some(order) = self.book.orders.get_mut(&oe.cid) else {
            self.stats.unknown_order_events += 1;
            self.log(
                None,
                LogLevel::Warn,
                format!("order event for unknown id {}", oe.cid),
            );
            return None;
        };
        let owner = order.strategy;
        let (sym, side, qty) = (order.intent.sym, order.intent.side, order.intent.qty);
        let outcome = order.apply(&oe.update, ts);
        self.book.refile(oe.cid);
        match outcome {
            UpdateOutcome::Applied { from, to, fill } => {
                if let Some(d) = fill {
                    self.book_fill(owner, sym, side, d);
                }
                // A replacement can no longer happen: tell its owner.
                let refused = matches!(oe.update, OrderUpdate::ReplaceRejected);
                let raced = from == OrderStatus::PendingReplace
                    && to.is_terminal()
                    && to != OrderStatus::Replaced;
                if refused || raced {
                    self.reject_replacement(oe.cid);
                }
                Some(owner)
            }
            UpdateOutcome::LateFill(d) => {
                self.book_fill(owner, sym, side, d);
                self.stats.late_fills += 1;
                self.log(
                    Some(owner),
                    LogLevel::Warn,
                    format!("late fill on {} after a terminal status", oe.cid),
                );
                Some(owner)
            }
            UpdateOutcome::Duplicate => {
                self.stats.duplicate_order_updates += 1;
                None
            }
            UpdateOutcome::Invalid(why) => {
                self.stats.invalid_order_updates += 1;
                self.log(
                    Some(owner),
                    LogLevel::Error,
                    format!("order {}: {why}: {:?}", oe.cid, oe.update),
                );
                if let OrderUpdate::Fill { cum_qty, .. } = oe.update
                    && cum_qty > qty
                {
                    self.halt(format!(
                        "venue reported {cum_qty} filled on order {} of {qty}",
                        oe.cid
                    ));
                }
                None
            }
        }
    }

    fn book_fill(&mut self, owner: StrategyId, sym: SymbolId, side: Side, d: FillDelta) {
        let Some(inst) = self.book.instruments.get(sym) else {
            self.halt(format!("fill on unregistered symbol {sym}"));
            return;
        };
        let multiplier = inst.multiplier;
        if let Some(v) = &mut self.book.venue_positions {
            *v.fills_since.entry(inst.id.clone()).or_default() += side.sign() * d.qty.0;
        }
        let fill = Fill {
            sym,
            side,
            qty: d.qty,
            value: d.value,
            fee: d.fee,
            multiplier,
        };
        if let Err(e) = self.book.ledger.apply(&fill) {
            self.halt(e.to_string());
        }
        if let Some(l) = self.book.strategy_ledgers.get_mut(owner.0 as usize) {
            let _ = l.apply(&fill);
        }
        self.check_conflict(sym);
    }

    /// Applies an engine-level config change to the risk limits: all of it
    /// or, if any line is bad, none of it. Keys are the `RiskLimits` field
    /// names; `none` lifts a limit.
    fn set_limits(&mut self, c: &stratwright_core::ConfigChange) {
        match crate::risk::RiskLimits::with_changes(&self.risk, c) {
            Ok(l) => {
                self.log(None, LogLevel::Info, format!("risk limits changed: {l:?}"));
                self.risk = l;
            }
            Err(e) => self.log(
                None,
                LogLevel::Warn,
                format!("config change refused, limits unchanged: {e}"),
            ),
        }
    }

    /// Strategies long and short `sym`, by their own ledgers.
    fn sides(&self, sym: SymbolId) -> (Vec<StrategyId>, Vec<StrategyId>) {
        let (mut long, mut short) = (Vec::new(), Vec::new());
        for (i, l) in self.book.strategy_ledgers.iter().enumerate() {
            let q = l.qty(sym).0;
            let id = StrategyId(i as u16);
            if q > Decimal::ZERO {
                long.push(id);
            } else if q < Decimal::ZERO {
                short.push(id);
            }
        }
        (long, short)
    }

    /// Warns once when strategies come to hold opposite positions in `sym`:
    /// they are paying to cancel each other out.
    fn check_conflict(&mut self, sym: SymbolId) {
        let (long, short) = self.sides(sym);
        if long.is_empty() || short.is_empty() {
            self.book.conflicted.remove(&sym);
            return;
        }
        if self.book.conflicted.insert(sym) {
            self.stats.conflicts += 1;
            let name = self
                .book
                .instruments
                .get(sym)
                .map_or_else(|| sym.to_string(), |i| i.id.to_string());
            self.log(
                None,
                LogLevel::Warn,
                format!("conflict: strategies {long:?} long and {short:?} short {name}"),
            );
        }
    }

    /// Books an account event's share on each strategy's ledger, the last
    /// holder taking the rounding so shares sum exactly:
    /// - a split: every strategy;
    /// - a dividend: by signed position (shorts pay), unless holders net out;
    /// - an asset fee or option expiry: holders on the net side, by size.
    ///   Holders on the other side (a conflict) keep their position;
    /// - interest and other cash: unattributed.
    fn attribute(&mut self, ae: &stratwright_core::AccountEvent) {
        use stratwright_core::{AccountEvent as A, CashReason};
        // Holders of `sym` and their signed quantities.
        let held = |b: &Book, sym: SymbolId| -> Vec<(usize, Decimal)> {
            b.strategy_ledgers
                .iter()
                .enumerate()
                .map(|(i, l)| (i, l.qty(sym).0))
                .filter(|(_, q)| !q.is_zero())
                .collect()
        };
        // Weights summing to the net position, for events sized by it (a
        // dividend: a short pays its share). Empty when the holders net out.
        let signed = |b: &Book, sym: SymbolId| {
            let h = held(b, sym);
            let net: Decimal = h.iter().map(|(_, q)| *q).sum();
            if net.is_zero() { Vec::new() } else { h }
        };
        // Holders on the net position's side only, by size (an expiry closes
        // the net; an asset fee is kept from what buys delivered).
        let same_side = |b: &Book, sym: SymbolId| -> Vec<(usize, Decimal)> {
            let h = held(b, sym);
            let net: Decimal = h.iter().map(|(_, q)| *q).sum();
            h.into_iter()
                .filter(|(_, q)| q.is_sign_positive() == net.is_sign_positive() && !net.is_zero())
                .map(|(i, q)| (i, q.abs()))
                .collect()
        };
        let per: Vec<(usize, A)> = match ae {
            A::Split { .. } => (0..self.book.strategy_ledgers.len())
                .map(|i| (i, ae.clone()))
                .collect(),
            A::AssetFee { sym, qty } => {
                let w = same_side(&self.book, *sym);
                split(qty.0, &w)
                    .map(|(i, q)| {
                        (
                            i,
                            A::AssetFee {
                                sym: *sym,
                                qty: Qty(q),
                            },
                        )
                    })
                    .collect()
            }
            A::Cash {
                amount,
                reason: reason @ CashReason::Dividend(sym),
            } => {
                let w = signed(&self.book, *sym);
                split(amount.0, &w)
                    .map(|(i, a)| {
                        (
                            i,
                            A::Cash {
                                amount: Money(a),
                                reason: *reason,
                            },
                        )
                    })
                    .collect()
            }
            A::Cash { .. } => Vec::new(),
            A::OptionExpiry {
                option,
                kind,
                fills,
                venue_ref,
            } => {
                let w = same_side(&self.book, *option);
                let mut out: Vec<(usize, A)> = w
                    .iter()
                    .map(|&(i, _)| {
                        (
                            i,
                            A::OptionExpiry {
                                option: *option,
                                kind: *kind,
                                fills: Vec::new(),
                                venue_ref: venue_ref.clone(),
                            },
                        )
                    })
                    .collect();
                for f in fills {
                    let q: Vec<Decimal> = split(f.qty.0, &w).map(|(_, x)| x).collect();
                    let v: Vec<Decimal> = split(f.value, &w).map(|(_, x)| x).collect();
                    let fee: Vec<Decimal> = split(f.fee.0, &w).map(|(_, x)| x).collect();
                    for (k, (_, e)) in out.iter_mut().enumerate() {
                        if let A::OptionExpiry { fills, .. } = e {
                            fills.push(Fill {
                                qty: Qty(q[k]),
                                value: v[k],
                                fee: Money(fee[k]),
                                ..*f
                            });
                        }
                    }
                }
                out
            }
        };
        let mut touched = BTreeSet::new();
        for (i, e) in per {
            if let Some(l) = self.book.strategy_ledgers.get_mut(i) {
                let _ = l.apply_account(&e);
            }
            match &e {
                A::OptionExpiry { fills, .. } => touched.extend(fills.iter().map(|f| f.sym)),
                A::AssetFee { sym, .. } | A::Split { sym, .. } => {
                    touched.insert(*sym);
                }
                A::Cash { .. } => {}
            }
        }
        for sym in touched {
            self.check_conflict(sym);
        }
    }

    fn reject_replacement(&mut self, old: ClientOrderId) {
        let pending = self
            .book
            .open_orders()
            .find(|o| o.replaces == Some(old) && o.status() == OrderStatus::PendingNew)
            .map(|o| o.cid);
        if let Some(new_cid) = pending {
            self.reject(
                new_cid,
                RejectReason::Other(format!("replace of {old} did not happen")),
            );
        }
    }
}

/// `total` shared by `weights` (index, weight > 0): each gets
/// `total × w / Σw`, the last the remainder, so the shares sum to `total`.
fn split(
    total: Decimal,
    weights: &[(usize, Decimal)],
) -> impl Iterator<Item = (usize, Decimal)> + '_ {
    let sum: Decimal = weights.iter().map(|(_, w)| *w).sum();
    let mut given = Decimal::ZERO;
    let n = weights.len();
    weights.iter().enumerate().map(move |(k, &(i, w))| {
        let share = if k + 1 == n {
            total - given
        } else {
            total * w / sum
        };
        given += share;
        (i, share)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Journals name orders by these ids, and a restart regenerates them
    /// from the seed and the stream position, so a dependency upgrade must
    /// not change the stream. The expected id was drawn with rand_chacha
    /// 0.9 (and checked equal on 0.10 over 1000 draws of several seeds).
    #[test]
    fn the_id_stream_is_pinned() {
        let mut ids = IdGen {
            seed: 7,
            rng: ChaCha8Rng::seed_from_u64(7),
            next_timer: 0,
            next_req: 0,
            pending: Vec::new(),
        };
        let first = ids.cid();
        assert_eq!(first.to_string(), "28655334-23d7-43bb-ab01-59d32e9b293a");
        assert_eq!(ids.rng.get_word_pos(), 4);

        // A snapshot restores the stream by seed and word position.
        let mut again = ChaCha8Rng::seed_from_u64(7);
        again.set_word_pos(0);
        ids.rng = again;
        assert_eq!(ids.cid(), first);
    }
}
