//! The live runtime against a scripted venue, on tokio's paused clock: a
//! recorded session replays to identical commands, and the failure paths
//! (rejects, 429s, timeouts, lost responses, crashes, the kill switch, the
//! daily loss limit, reconciliation) end with the engine knowing the truth.

use std::{
    collections::{BTreeMap, VecDeque},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    ClientOrderId, Command, DataPayload, DataRequest, Event, EventKind, Instrument, InstrumentId,
    Instruments, Money, OrderEvent, OrderIntent, OrderKind, OrderStatus, OrderUpdate, Price, Qty,
    Quote, RejectReason, SessionEvent, SessionPhase, Side, SymbolId, TimeInForce, Timestamp,
    VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_live::{
    Clock, Control, DryRun, LiveConfig, OrderState, SimVenue, Snapshot, Venue, VenueError,
    VenueOrder, channels, journal, render_cid, run,
};

const SPY: SymbolId = SymbolId(0);
const SEED: u64 = 7;

/// Buys `qty` SPY at market every second, up to `max` orders. Its count is
/// its state, saved only when `saves`.
struct Pinger {
    sent: usize,
    max: usize,
    qty: Decimal,
    saves: bool,
    /// Asked to save this many more times, it declines (busy).
    declines: std::sync::atomic::AtomicU32,
}

impl Strategy for Pinger {
    fn name(&self) -> &str {
        "pinger"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        ctx.schedule(ctx.now().saturating_add(Duration::from_secs(1)), 0);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        if let EventKind::Timer(_) = ev.kind {
            if self.sent < self.max {
                self.sent += 1;
                ctx.submit(OrderIntent {
                    sym: SPY,
                    side: Side::Buy,
                    qty: Qty(self.qty),
                    kind: OrderKind::Market,
                    tif: TimeInForce::Day,
                    extended_hours: false,
                    position_intent: None,
                });
                ctx.request(DataRequest::Quotes { syms: vec![SPY] });
            }
            ctx.schedule(ctx.now().saturating_add(Duration::from_secs(1)), 0);
        }
    }
    fn save(&self) -> Option<String> {
        use std::sync::atomic::Ordering::Relaxed;
        // Only the engine task calls it: no race between the two.
        let n = self.declines.load(Relaxed);
        if n > 0 {
            self.declines.store(n - 1, Relaxed);
            return None;
        }
        self.saves.then(|| self.sent.to_string())
    }
    fn load(&mut self, state: &str) {
        self.sent = state.parse().unwrap();
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mode {
    Ok,
    Reject,
    RateLimit,
    /// Never answers.
    Hang,
    /// Takes the order, but the response is lost (and so are its stream
    /// reports): only a resync finds out.
    Lost,
}

#[derive(Debug, Default)]
struct Book {
    /// What the venue knows, as Alpaca's adapter does: the instruments it
    /// was built with, then each `Register`.
    instruments: Instruments,
    /// Orders refused for an instrument it does not know.
    unknown: usize,
    /// Registers refused: its numbering and the engine's diverged.
    diverged: usize,
    /// What it answers an `Account` request with, and how often it was
    /// asked.
    account: Option<stratwright_core::AccountSnapshot>,
    account_asks: usize,
    /// It never answers an `Account` request.
    account_hangs: bool,
    /// How long it takes to answer each kind of data request (by
    /// [`stratwright_live::DataTimeouts::of`]'s name); else at once.
    answer_after: BTreeMap<&'static str, Duration>,
    /// Times it was asked to look for account activity.
    activity_polls: usize,
    script: VecDeque<Mode>,
    /// cid → (qty, filled)
    orders: BTreeMap<ClientOrderId, (Decimal, bool)>,
    submits: usize,
    subscribes: usize,
    position: Decimal,
    foreign: Decimal,
}

struct MockVenue {
    reports: tokio::sync::mpsc::UnboundedSender<EventKind>,
    px: f64,
    book: Mutex<Book>,
}

impl MockVenue {
    fn fill_updates(&self, qty: Decimal) -> Vec<OrderUpdate> {
        vec![
            OrderUpdate::Accepted,
            OrderUpdate::Fill {
                cum_qty: Qty(qty),
                avg_px: Price::from_f64(self.px).unwrap(),
                cum_fee: Money::ZERO,
            },
        ]
    }
}

impl Venue for MockVenue {
    fn poll_activity(&self) {
        self.book.lock().unwrap().activity_polls += 1;
    }

    async fn execute(&self, cmd: &Command) -> Result<(), VenueError> {
        if let Command::Subscribe { .. } = cmd {
            self.book.lock().unwrap().subscribes += 1;
        }
        if let Command::Register { sym, instrument } = cmd {
            let mut b = self.book.lock().unwrap();
            if b.instruments.intern(instrument.clone()) != *sym {
                b.diverged += 1;
                return Err(VenueError::Rejected(RejectReason::Other(
                    "instrument ids diverged".into(),
                )));
            }
        }
        let Command::Submit { cid, intent, .. } = cmd else {
            return Ok(());
        };
        if self
            .book
            .lock()
            .unwrap()
            .instruments
            .get(intent.sym)
            .is_none()
        {
            self.book.lock().unwrap().unknown += 1;
            return Err(VenueError::Rejected(RejectReason::Other(
                "unknown instrument".into(),
            )));
        }
        let mode = {
            let mut b = self.book.lock().unwrap();
            b.submits += 1;
            b.script.pop_front().unwrap_or(Mode::Ok)
        };
        match mode {
            Mode::Ok | Mode::Lost => {
                {
                    let mut b = self.book.lock().unwrap();
                    b.orders.insert(*cid, (intent.qty.0, true));
                    b.position += intent.qty.0;
                }
                if mode == Mode::Lost {
                    return Err(VenueError::Transient("connection reset".into()));
                }
                for u in self.fill_updates(intent.qty.0) {
                    let _ = self.reports.send(EventKind::Order(OrderEvent {
                        cid: *cid,
                        update: u,
                    }));
                }
                Ok(())
            }
            Mode::Reject => Err(VenueError::Rejected(RejectReason::InsufficientBuyingPower)),
            Mode::RateLimit => Err(VenueError::RateLimited),
            Mode::Hang => {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                Ok(())
            }
        }
    }

    async fn answer(&self, req: &DataRequest) -> DataPayload {
        if matches!(req, DataRequest::Account) && self.book.lock().unwrap().account_hangs {
            std::future::pending::<()>().await;
        }
        let (_, kind) = stratwright_live::DataTimeouts::all(Duration::ZERO).of(req);
        let after = self.book.lock().unwrap().answer_after.get(kind).copied();
        if let Some(after) = after {
            tokio::time::sleep(after).await;
        }
        match req {
            DataRequest::Quotes { syms } => DataPayload::Quotes(
                syms.iter()
                    .map(|s| {
                        let q = Quote {
                            sym: *s,
                            bid: self.px - 0.01,
                            ask: self.px + 0.01,
                            bid_size: 1.0,
                            ask_size: 1.0,
                        };
                        stratwright_core::QuoteAt::new(q, None)
                    })
                    .collect(),
            ),
            DataRequest::Bars { .. } => DataPayload::Error("no bars".into()),
            DataRequest::Account => {
                let mut b = self.book.lock().unwrap();
                b.account_asks += 1;
                b.account.clone().map_or_else(
                    || DataPayload::Error("not scripted".into()),
                    DataPayload::Account,
                )
            }
            DataRequest::OptionChain(_) => DataPayload::Error("not scripted".into()),
        }
    }

    async fn snapshot(&self) -> Result<Snapshot, VenueError> {
        let b = self.book.lock().unwrap();
        Ok(Snapshot {
            positions: vec![(InstrumentId::equity("SPY"), b.position + b.foreign)],
            open_orders: vec![VenueOrder {
                client_id: "other-bot-abc".into(),
                instrument: InstrumentId::equity("SPY"),
                filled: Decimal::ZERO,
            }],
            ..Snapshot::default()
        })
    }

    async fn order_state(&self, cid: ClientOrderId) -> Result<Option<OrderState>, VenueError> {
        let b = self.book.lock().unwrap();
        Ok(b.orders.get(&cid).map(|(q, _)| OrderState {
            updates: self.fill_updates(*q),
            open: false,
        }))
    }
}

fn engine(max: usize, qty: Decimal) -> Engine {
    pinger(max, qty, false)
}

/// [`engine`], its strategy saving its state: checkpoints are written.
fn saving(max: usize, qty: Decimal) -> Engine {
    pinger(max, qty, true)
}

/// [`saving`], declining the first `declines` times it is asked to save.
fn declining(max: usize, qty: Decimal, declines: u32) -> Engine {
    pinger_with(max, qty, true, declines)
}

fn pinger(max: usize, qty: Decimal, saves: bool) -> Engine {
    pinger_with(max, qty, saves, 0)
}

fn pinger_with(max: usize, qty: Decimal, saves: bool, declines: u32) -> Engine {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(10000)));
    cfg.seed = SEED;
    let mut e = Engine::new(cfg, inst);
    e.add_strategy(Box::new(Pinger {
        sent: 0,
        max,
        qty,
        saves,
        declines: declines.into(),
    }))
    .unwrap();
    e
}

fn t0() -> Timestamp {
    Timestamp::from_secs(1_780_000_000)
}

fn quote(px: f64) -> Quote {
    Quote {
        sym: SPY,
        bid: px - 0.01,
        ask: px + 0.01,
        bid_size: 1.0,
        ask_size: 1.0,
    }
}

struct Session {
    summary: stratwright_live::Summary,
    venue: Arc<MockVenue>,
}

/// Runs a session for `secs` of (paused) time with a quote every 250 ms.
async fn session(
    path: &Path,
    eng: Engine,
    script: Vec<Mode>,
    cfg: impl FnOnce(&mut LiveConfig),
    during: impl FnOnce(&stratwright_live::Handles),
    secs: u64,
) -> Session {
    session_with(path, eng, script, cfg, during, secs, u64::MAX).await
}

/// `session`, with the market feed going quiet after `quotes_for` seconds.
async fn session_with(
    path: &Path,
    eng: Engine,
    script: Vec<Mode>,
    cfg: impl FnOnce(&mut LiveConfig),
    during: impl FnOnce(&stratwright_live::Handles),
    secs: u64,
    quotes_for: u64,
) -> Session {
    let book = Book {
        script: script.into(),
        ..Book::default()
    };
    let (summary, venue) = run_session(path, eng, book, cfg, during, secs, quotes_for).await;
    Session {
        summary: summary.unwrap(),
        venue,
    }
}

/// [`session_with`], on a venue with `book`, and the run's result as it is.
async fn run_session(
    path: &Path,
    eng: Engine,
    mut book: Book,
    cfg: impl FnOnce(&mut LiveConfig),
    during: impl FnOnce(&stratwright_live::Handles),
    secs: u64,
    quotes_for: u64,
) -> (
    Result<stratwright_live::Summary, stratwright_live::LiveError>,
    Arc<MockVenue>,
) {
    let mut lc = LiveConfig::new(SEED, path.to_path_buf());
    lc.reconcile_every = None;
    cfg(&mut lc);
    let (h, inputs) = channels(&lc);
    // Built in this process, it knows what the engine was built with.
    book.instruments = eng.instruments().clone();
    let venue = Arc::new(MockVenue {
        reports: h.reports.clone(),
        px: 500.0,
        book: Mutex::new(book),
    });
    let clock = after_journal(path);
    let task = tokio::spawn(run(eng, venue.clone(), h.clone(), inputs, clock, lc));
    let feeder = feed(&h, quotes_for);
    during(&h);
    tokio::time::sleep(Duration::from_secs(secs)).await;
    feeder.abort();
    h.stop().await;
    (task.await.unwrap(), venue)
}

/// A clock starting a minute after the journal's last stamp (at [`t0`]
/// with none): real time moves on between sessions.
fn after_journal(path: &Path) -> Clock {
    let last = journal::read(path).ok().and_then(|r| {
        r.iter()
            .filter_map(|r| match r {
                journal::Record::Start { ts, .. }
                | journal::Record::In { ts, .. }
                | journal::Record::Stop { ts }
                | journal::Record::Checkpoint { ts, .. } => Some(*ts),
                journal::Record::Out { .. } | journal::Record::Link { .. } => None,
            })
            .max()
    });
    Clock::starting_at(last.map_or(t0(), |t| t.saturating_add(Duration::from_secs(60))))
}

/// A SPY quote every 250 ms, rising 5 cents each, for `quotes_for`
/// seconds.
fn feed(h: &stratwright_live::Handles, quotes_for: u64) -> tokio::task::JoinHandle<()> {
    let h = h.clone();
    tokio::spawn(async move {
        let mut px = 500.0;
        let quiet_at = tokio::time::Instant::now()
            .checked_add(Duration::from_secs(quotes_for))
            .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(86400 * 365));
        while tokio::time::Instant::now() < quiet_at {
            h.market.quote(quote(px));
            px += 0.05;
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
}

fn statuses(e: &Engine) -> Vec<OrderStatus> {
    e.orders().map(|o| o.status()).collect()
}

#[tokio::test(start_paused = true)]
async fn a_recorded_session_replays_to_identical_commands() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let s = session(&path, engine(5, dec!(1)), vec![], |_| {}, |_| {}, 10).await;
    assert_eq!(s.summary.halted, None);
    assert_eq!(
        statuses(&s.summary.final_engine),
        vec![OrderStatus::Filled; 5]
    );
    assert_eq!(s.summary.final_engine.ledger().qty(SPY), Qty(dec!(5)));
    assert!(s.summary.inputs > 40, "{}", s.summary.inputs);

    let records = journal::read(&path).unwrap();
    let mut fresh = engine(5, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &records).unwrap();
    assert_eq!(rep.first_mismatch, None);
    assert!(rep.stopped && rep.torn.is_empty());
    assert_eq!(rep.inputs, s.summary.inputs);
    assert_eq!(rep.commands, s.summary.commands);
    assert_eq!(fresh.ledger().qty(SPY), Qty(dec!(5)));
    assert_eq!(
        fresh.ledger().cash(),
        s.summary.final_engine.ledger().cash()
    );

    // A different strategy does not replay: the runtime refuses to resume.
    let mut other = engine(4, dec!(1));
    let rep = journal::replay(&mut other, SEED, &records).unwrap();
    assert!(rep.first_mismatch.is_some());

    // The journal records where it was written, and only replays there.
    let journal::Record::Start { target, .. } = &records[0] else {
        panic!("{:?}", records[0]);
    };
    assert_eq!(target.as_deref(), Some(journal::build_target().as_str()));
    let mut moved = records.clone();
    if let journal::Record::Start { target, .. } = &mut moved[0] {
        *target = Some("riscv64-plan9-none".into());
    }
    let e = journal::replay(&mut engine(5, dec!(1)), SEED, &moved).unwrap_err();
    assert!(
        e.to_string().contains("written on riscv64-plan9-none"),
        "{e}"
    );
}

#[tokio::test(start_paused = true)]
async fn rejects_429s_hangs_and_lost_responses_all_settle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let script = vec![
        Mode::Reject,
        Mode::RateLimit,
        Mode::RateLimit,
        Mode::Ok,
        Mode::Hang,
        Mode::Lost,
    ];
    let s = session(&path, engine(5, dec!(1)), script, |_| {}, |_| {}, 60).await;
    let e = &s.summary.final_engine;
    let st = statuses(e);
    // 1: refused by the venue. 2: two 429s, then through. 3: hung, timed
    // out, never booked: rejected after resync. 4: lost response,
    // found by resync. 5: plain.
    assert_eq!(
        st,
        vec![
            OrderStatus::Rejected,
            OrderStatus::Filled,
            OrderStatus::Rejected,
            OrderStatus::Filled,
            OrderStatus::Filled
        ]
    );
    assert_eq!(e.ledger().qty(SPY), Qty(dec!(3)));
    assert_eq!(s.venue.book.lock().unwrap().position, dec!(3));
    // Replays.
    let mut fresh = engine(5, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &journal::read(&path).unwrap()).unwrap();
    assert_eq!(rep.first_mismatch, None);
}

#[tokio::test(start_paused = true)]
async fn the_kill_switch_stops_new_orders_and_is_journaled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let s = session(
        &path,
        engine(10, dec!(1)),
        vec![],
        |_| {},
        |h| {
            let h = h.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(3500)).await;
                h.kill("operator");
            });
        },
        10,
    )
    .await;
    assert_eq!(s.summary.halted.as_deref(), Some("operator"));
    // Orders at 1, 2, 3 s went out; the rest were refused by the engine.
    assert_eq!(s.venue.book.lock().unwrap().submits, 3);
    let records = journal::read(&path).unwrap();
    assert!(records.iter().any(|r| matches!(r, journal::Record::In { input: journal::Input::Halt(w), .. } if w == "operator")));
    let mut fresh = engine(10, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &records).unwrap();
    assert_eq!(rep.first_mismatch, None);
    assert_eq!(fresh.halted(), Some("operator"));
}

/// Buys 10 shares at 500, then quotes a price falling by `step` every
/// half second, `quotes` times, from `start`, under a daily loss limit of
/// 30.
async fn falling(
    path: &std::path::Path,
    start: Timestamp,
    step: f64,
    quotes: usize,
) -> stratwright_live::Summary {
    let mut lc = LiveConfig::new(SEED, path.to_path_buf());
    lc.reconcile_every = None;
    lc.max_daily_loss = Some(Money(dec!(30)));
    let (h, inputs) = channels(&lc);
    let venue = Arc::new(MockVenue {
        reports: h.reports.clone(),
        px: 500.0,
        book: Mutex::new(Book {
            instruments: engine(1, dec!(1)).instruments().clone(),
            ..Book::default()
        }),
    });
    let task = tokio::spawn(run(
        engine(1, dec!(10)),
        venue.clone(),
        h.clone(),
        inputs,
        Clock::starting_at(start),
        lc,
    ));
    let mut px = 500.0;
    for _ in 0..quotes {
        h.market.quote(quote(px));
        px -= step;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    h.stop().await;
    task.await.unwrap().unwrap()
}

#[tokio::test(start_paused = true)]
async fn the_daily_loss_limit_halts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    // 10 shares falling 0.25 a half second: 5 of loss a second.
    let s = falling(&path, t0(), 0.25, 40).await;
    let why = s.halted.expect("halted");
    assert!(why.starts_with("daily loss"), "{why}");
    // At the first check past the limit, and not before. Checks come once
    // a second of stamp time, so the halt lands on a whole second: 35, not
    // the 32.5 a check on every quote would see.
    let loss: Decimal = why
        .strip_prefix("daily loss ")
        .and_then(|r| r.strip_suffix(" exceeds 30"))
        .unwrap_or_else(|| panic!("{why}"))
        .parse()
        .unwrap();
    assert_eq!(loss, dec!(35), "{why}");
    assert_eq!(
        s.final_engine.halt_kind(),
        Some(stratwright_engine::HaltKind::Automatic)
    );
    let records = journal::read(&path).unwrap();
    let halts: Vec<_> = records
        .iter()
        .filter_map(|r| match r {
            journal::Record::In {
                input: journal::Input::AutoHalt(w),
                ..
            } => Some(w),
            _ => None,
        })
        .collect();
    assert_eq!(halts, [&why], "halted once, and not checked again after");
}

/// The limit is per UTC day: the loss counts from the first check of each
/// day. About 20 lost before midnight and 20 after is no halt; the same 40
/// in one day is.
#[tokio::test(start_paused = true)]
async fn the_daily_loss_counts_from_each_days_first_check() {
    let dir = tempfile::tempdir().unwrap();
    let midnight = 86_400 * (t0().as_nanos() / 1_000_000_000 / 86_400 + 1);
    // 10 shares falling 0.2 a half second: 4 a second, for 10 s.
    let across = falling(
        &dir.path().join("a.jsonl"),
        Timestamp::from_secs(midnight - 5),
        0.2,
        20,
    )
    .await;
    assert_eq!(across.halted, None, "two days of about 20 each");
    assert_eq!(
        across.final_engine.ledger().positions().count(),
        1,
        "it bought"
    );
    let within = falling(
        &dir.path().join("b.jsonl"),
        Timestamp::from_secs(midnight + 60),
        0.2,
        20,
    )
    .await;
    assert!(within.halted.is_some_and(|w| w.starts_with("daily loss")));
}

#[tokio::test(start_paused = true)]
async fn a_crash_between_decision_and_journal_resumes_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    // Session 1: three fills, then "crash": cut the journal right after the
    // input that produced the fourth order, before its commands.
    let s = session(&path, engine(4, dec!(1)), vec![], |_| {}, |_| {}, 6).await;
    assert_eq!(statuses(&s.summary.final_engine).len(), 4);
    let records = journal::read(&path).unwrap();
    let last_submit = records
        .iter()
        .rposition(|r| matches!(r, journal::Record::Out { cmds } if journal::touches_orders(cmds)))
        .unwrap();
    let lines: Vec<String> = std::fs::read_to_string(&path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    // Keep through the input; tear the `Out` line in half.
    let mut cut = lines[..last_submit].join("\n");
    cut.push('\n');
    cut.push_str(&lines[last_submit][..20]);
    std::fs::write(&path, cut).unwrap();

    // Session 2 resumes: the torn order was never sent, so the venue has
    // never seen it, and resync rejects it. Strategy state continues.
    // Long enough for resync to give up on the never-sent order (~15 s).
    let s = session(&path, engine(4, dec!(1)), vec![], |_| {}, |_| {}, 20).await;
    assert!(s.summary.resumed);
    // A new process: it must subscribe again, though the replayed engine
    // emits nothing.
    assert_eq!(
        s.venue.book.lock().unwrap().subscribes,
        1,
        "no market data after a crash"
    );
    let e = &s.summary.final_engine;
    assert_eq!(
        statuses(e),
        vec![
            OrderStatus::Filled,
            OrderStatus::Filled,
            OrderStatus::Filled,
            OrderStatus::Rejected
        ]
    );
    // Session 2 sent nothing new: the strategy already used its 4 orders.
    assert_eq!(s.venue.book.lock().unwrap().submits, 0);
    // The torn tail's data request was asked again: every request has its
    // reply in the journal.
    let replies = journal::read(&path)
        .unwrap()
        .iter()
        .filter(|r| {
            matches!(
                r,
                journal::Record::In {
                    input: journal::Input::Data { .. },
                    ..
                }
            )
        })
        .count();
    assert_eq!(replies, 4);
    // The whole journal still replays.
    let mut fresh = engine(4, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &journal::read(&path).unwrap()).unwrap();
    assert_eq!(rep.first_mismatch, None);
}

#[tokio::test(start_paused = true)]
async fn reconciliation_ignores_foreign_state_and_halts_on_a_real_gap() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let mut lc = LiveConfig::new(SEED, path.clone());
    lc.reconcile_every = None;
    let (h, inputs) = channels(&lc);
    let venue = Arc::new(MockVenue {
        reports: h.reports.clone(),
        px: 500.0,
        book: Mutex::new(Book {
            instruments: engine(1, dec!(1)).instruments().clone(),
            foreign: dec!(100),
            ..Book::default()
        }),
    });
    let task = tokio::spawn(run(
        engine(2, dec!(1)),
        venue.clone(),
        h.clone(),
        inputs,
        Clock::starting_at(t0()),
        lc,
    ));
    h.market.quote(quote(500.0));
    tokio::time::sleep(Duration::from_secs(3)).await;
    // Ours 2 + foreign 100, and a foreign open order: all fine, twice.
    for _ in 0..2 {
        h.control(Control::Reconcile(venue.snapshot().await.unwrap()))
            .await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Now the account holds less than we think (someone sold ours).
    venue.book.lock().unwrap().foreign = dec!(-1);
    h.control(Control::Reconcile(venue.snapshot().await.unwrap()))
        .await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    h.control(Control::Reconcile(venue.snapshot().await.unwrap()))
        .await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    h.stop().await;
    let s = task.await.unwrap().unwrap();
    assert_eq!(s.reconcile.foreign_positions, 2);
    assert_eq!(s.reconcile.orphans, 0, "the other bot's order is not ours");
    let why = s.halted.expect("halted");
    assert!(why.contains("engine 2, venue 1"), "{why}");
    assert_eq!(
        s.final_engine.halt_kind(),
        Some(stratwright_engine::HaltKind::Automatic),
        "a reconcile mismatch halts automatically"
    );
}

/// An order that ends while the venue answers for the account is still
/// listed in that answer. It is no orphan: nothing is asked, so its history
/// is not reported a second time. Listed again at the next run, it is one:
/// the engine is told the venue holds it open, and logs the error.
#[tokio::test(start_paused = true)]
async fn an_order_that_ended_during_the_snapshot_is_not_an_orphan() {
    let dir = tempfile::tempdir().unwrap();
    let mut lc = LiveConfig::new(SEED, dir.path().join("j.jsonl"));
    lc.reconcile_every = None;
    let (h, inputs) = channels(&lc);
    let venue = Arc::new(MockVenue {
        reports: h.reports.clone(),
        px: 500.0,
        book: Mutex::new(Book {
            instruments: engine(1, dec!(1)).instruments().clone(),
            ..Book::default()
        }),
    });
    let task = tokio::spawn(run(
        engine(2, dec!(1)),
        venue.clone(),
        h.clone(),
        inputs,
        Clock::starting_at(t0()),
        lc,
    ));
    h.market.quote(quote(500.0));
    tokio::time::sleep(Duration::from_secs(3)).await;
    let cids: Vec<_> = venue.book.lock().unwrap().orders.keys().copied().collect();
    let [raced, orphan] = cids[..] else {
        panic!("{cids:?}")
    };
    // `raced` is listed once, `orphan` twice; both are filled by now.
    for listed in [&[raced, orphan][..], &[orphan], &[]] {
        let mut snap = venue.snapshot().await.unwrap();
        snap.open_orders.extend(listed.iter().map(|cid| VenueOrder {
            client_id: render_cid(*cid),
            instrument: InstrumentId::equity("SPY"),
            filled: Decimal::ZERO,
        }));
        h.control(Control::Reconcile(snap)).await;
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    h.stop().await;
    let s = task.await.unwrap().unwrap();
    assert_eq!(s.reconcile.orphans, 1);
    // The orphan's history again: `Accepted` is the error, the fill a
    // duplicate.
    assert_eq!(s.engine.invalid_order_updates, 1);
    assert_eq!(s.engine.duplicate_order_updates, 1);
    assert_eq!(statuses(&s.final_engine), vec![OrderStatus::Filled; 2]);
    assert_eq!(s.halted, None);
}

#[test]
fn client_ids_carry_the_prefix() {
    let cid = ClientOrderId::from_random_bits(42);
    let s = render_cid(cid);
    assert!(s.starts_with("sw-"));
    assert_eq!(stratwright_live::parse_cid(&s), Some(cid));
    assert_eq!(stratwright_live::parse_cid(&cid.to_string()), None);
    assert_eq!(stratwright_live::parse_cid("other-bot-abc"), None);
}

#[tokio::test(start_paused = true)]
async fn a_new_session_after_a_clean_stop_is_unhalted_with_one_timer_chain() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    // Session 1: two orders, then halted, then stopped with a timer pending.
    let s = session(
        &path,
        engine(100, dec!(1)),
        vec![],
        |_| {},
        |h| {
            let h = h.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(2500)).await;
                h.kill("operator");
            });
        },
        4,
    )
    .await;
    assert_eq!(s.summary.halted.as_deref(), Some("operator"));
    assert_eq!(s.venue.book.lock().unwrap().submits, 2);
    // Session 2 on the same journal: trading again, one order a second.
    let s = session(&path, engine(100, dec!(1)), vec![], |_| {}, |_| {}, 5).await;
    assert!(!s.summary.resumed);
    assert_eq!(s.summary.halted, None);
    // A new process holds no venue subscriptions: the new session asks again.
    assert_eq!(
        s.venue.book.lock().unwrap().subscribes,
        1,
        "no market data after a restart"
    );
    let n = s.venue.book.lock().unwrap().submits;
    assert!(
        (4..=5).contains(&n),
        "{n} orders in 5 s: the old session's timer survived"
    );
    let mut fresh = engine(100, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &journal::read(&path).unwrap()).unwrap();
    assert_eq!(rep.first_mismatch, None);
}

fn open_session(h: &stratwright_live::Handles) {
    h.market
        .event(EventKind::Session(SessionEvent::new(SessionPhase::Open)));
}

#[tokio::test(start_paused = true)]
async fn a_silent_feed_halts_while_data_is_expected() {
    let dir = tempfile::tempdir().unwrap();
    // Quotes for 3 s, then silence for 10 s, with the market open: halt.
    let s = session_with(
        &dir.path().join("a.jsonl"),
        engine(0, dec!(1)),
        vec![],
        |c| c.stale_after = Some(Duration::from_secs(5)),
        open_session,
        13,
        3,
    )
    .await;
    let why = s.summary.halted.expect("a silent feed must halt");
    assert!(why.contains("market data stale"), "{why}");
    assert_eq!(
        s.summary.final_engine.halt_kind(),
        Some(stratwright_engine::HaltKind::Automatic)
    );
    // The same silence with the market closed is expected: no halt.
    let s = session_with(
        &dir.path().join("b.jsonl"),
        engine(0, dec!(1)),
        vec![],
        |c| c.stale_after = Some(Duration::from_secs(5)),
        |_| {},
        13,
        3,
    )
    .await;
    assert_eq!(s.summary.halted, None);
    // And a live feed with the market open does not halt either.
    let s = session(
        &dir.path().join("c.jsonl"),
        engine(0, dec!(1)),
        vec![],
        |c| c.stale_after = Some(Duration::from_secs(5)),
        open_session,
        13,
    )
    .await;
    assert_eq!(s.summary.halted, None);
}

/// Trades and bars are data as much as quotes. A feed halts at the first
/// check after it has been silent longer than the limit, not when it has
/// been silent for exactly the limit. A limit is checked every tenth of it,
/// but at most every 5 s and at least every 100 ms: 550 ms every 100 ms.
#[tokio::test(start_paused = true)]
async fn a_feed_halts_at_the_first_check_past_its_limit_whatever_its_data() {
    let dir = tempfile::tempdir().unwrap();
    let trade = || {
        EventKind::Trade(stratwright_core::Trade {
            sym: SPY,
            price: 500.0,
            size: 1.0,
        })
    };
    let bar = || {
        EventKind::Bar(stratwright_core::Bar {
            sym: SPY,
            span_secs: 60,
            open: 500.0,
            high: 500.0,
            low: 500.0,
            close: 500.0,
            volume: 1.0,
        })
    };
    for (name, data) in [("trade", trade as fn() -> EventKind), ("bar", bar)] {
        let path = dir.path().join(format!("{name}.jsonl"));
        // The market opens at the start; one print at 250 ms, then
        // silence: exactly the limit at 800 ms, past it at 900 ms.
        let s = session_with(
            &path,
            engine(0, dec!(1)),
            vec![],
            |c| c.stale_after = Some(Duration::from_millis(550)),
            move |h| {
                open_session(h);
                let h = h.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    h.market.event(data());
                });
            },
            3,
            0,
        )
        .await;
        let records = journal::read(&path).unwrap();
        assert_eq!(
            s.summary.halted.as_deref(),
            Some("market data stale: SPY silent for 0s"),
            "{name}"
        );
        let start = records
            .iter()
            .find_map(|r| match r {
                journal::Record::Start { ts, .. } => Some(*ts),
                _ => None,
            })
            .unwrap();
        let halted: Vec<Timestamp> = records
            .iter()
            .filter_map(|r| match r {
                journal::Record::In {
                    ts,
                    input: journal::Input::AutoHalt(_),
                } => Some(*ts),
                _ => None,
            })
            .collect();
        let after: Vec<u128> = halted
            .iter()
            .map(|t| t.since(start).unwrap().as_millis())
            .collect();
        assert_eq!(after, [900], "{name}: at 900 ms, once");
    }
}

/// The kill flag alone (its message lost to a full control queue) halts
/// at the next turn of the loop, once, and over an automatic halt.
#[tokio::test(start_paused = true)]
async fn the_kill_flag_halts_even_when_its_message_is_lost() {
    let dir = tempfile::tempdir().unwrap();
    let flag_at = |auto: bool| {
        move |h: &stratwright_live::Handles| {
            let h = h.clone();
            tokio::spawn(async move {
                if auto {
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                    h.halt_automatic("test");
                    tokio::time::sleep(Duration::from_millis(2000)).await;
                } else {
                    tokio::time::sleep(Duration::from_millis(3500)).await;
                }
                h.kill_flag
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            });
        }
    };
    for auto in [false, true] {
        let path = dir.path().join(format!("{auto}.jsonl"));
        let s = session(
            &path,
            engine(10, dec!(1)),
            vec![],
            |_| {},
            flag_at(auto),
            10,
        )
        .await;
        assert_eq!(s.summary.halted.as_deref(), Some("kill switch"), "{auto}");
        assert_eq!(
            s.summary.final_engine.halt_kind(),
            Some(stratwright_engine::HaltKind::Operator)
        );
        let halts = journal::read(&path)
            .unwrap()
            .into_iter()
            .filter(|r| {
                matches!(
                    r,
                    journal::Record::In {
                        input: journal::Input::Halt(_),
                        ..
                    }
                )
            })
            .count();
        assert_eq!(halts, 1, "{auto}");
        let submits = s.venue.book.lock().unwrap().submits;
        assert_eq!(submits, if auto { 1 } else { 3 }, "{auto}");
    }
}

/// A journal with no whole record, only a torn line, starts as a new one:
/// the torn bytes are cut, so the journal reads back whole.
#[tokio::test(start_paused = true)]
async fn a_journal_of_only_a_torn_line_is_cut_before_the_first_start() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    std::fs::write(&path, "{\"Start\":{\"ts\":").unwrap();
    let s = session(&path, engine(2, dec!(1)), vec![], |_| {}, |_| {}, 3).await;
    assert!(!s.summary.resumed);
    let records = journal::read(&path).unwrap();
    assert!(matches!(records[0], journal::Record::Start { .. }));
    assert!(matches!(records.last(), Some(journal::Record::Stop { .. })));
}

/// A resumed session remembers, from its journal, whether the market was
/// open: a feed silent from the resume then halts only if it was.
#[tokio::test(start_paused = true)]
async fn a_resumed_session_knows_whether_the_market_was_open() {
    let dir = tempfile::tempdir().unwrap();
    let stale = |c: &mut LiveConfig| c.stale_after = Some(Duration::from_secs(5));
    fn open_then_close(h: &stratwright_live::Handles) {
        open_session(h);
        h.market
            .event(EventKind::Session(SessionEvent::new(SessionPhase::Close)));
    }
    let resumed_after = |name: &str, during: fn(&stratwright_live::Handles)| {
        let path = dir.path().join(name);
        async move {
            // Quotes throughout, so nothing halts before the crash.
            session_with(&path, engine(0, dec!(1)), vec![], |_| {}, during, 3, 3).await;
            crash_before_stop(&path);
            // No quotes at all after the resume, for 13 s.
            session_with(&path, engine(0, dec!(1)), vec![], stale, |_| {}, 13, 0).await
        }
    };
    let s = resumed_after("open.jsonl", open_session).await;
    assert!(s.summary.resumed);
    let why = s
        .summary
        .halted
        .expect("open when it crashed: data is expected");
    assert!(why.contains("market data stale"), "{why}");
    let s = resumed_after("closed.jsonl", open_then_close).await;
    assert!(s.summary.resumed);
    assert_eq!(s.summary.halted, None, "closed when it crashed");
}

/// Another bot's orders on the same account report here too. They are
/// counted and the first is logged; none is journaled, and our own orders'
/// reports are.
#[tokio::test(start_paused = true)]
async fn reports_on_another_bots_orders_are_counted_not_journaled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let theirs = [7001, 7002].map(stratwright_core::ClientOrderId::from_random_bits);
    let s = session(
        &path,
        engine(2, dec!(1)),
        vec![],
        |c| c.log = Some(note),
        |h| {
            for cid in theirs {
                for update in [OrderUpdate::Accepted, OrderUpdate::Canceled] {
                    let _ = h.reports.send(EventKind::Order(OrderEvent { cid, update }));
                }
            }
        },
        5,
    )
    .await;
    assert_eq!(s.summary.foreign_order_events, 4);
    assert_eq!(s.summary.engine.unknown_order_events, 0);
    let about = |cid| {
        let id = format!("{cid}");
        let notes = NOTES.lock().unwrap();
        notes
            .iter()
            .filter(|n| n.contains(&id))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        about(theirs[0]),
        [format!(
            "Warn ignoring a report on order {}, which this engine does not hold: another bot trades this account? Further ones are only counted",
            theirs[0]
        )]
    );
    assert!(about(theirs[1]).is_empty());

    let records = journal::read(&path).unwrap();
    let mut ours = 0;
    for r in &records {
        if let journal::Record::In {
            input: journal::Input::Order(o),
            ..
        } = r
        {
            assert!(!theirs.contains(&o.cid), "{o:?}");
            ours += 1;
        }
    }
    assert!(ours >= 2, "{ours}");
    assert_eq!(
        statuses(&s.summary.final_engine),
        vec![OrderStatus::Filled; 2]
    );
    let rep = journal::replay(&mut engine(2, dec!(1)), SEED, &records).unwrap();
    assert_eq!(rep.first_mismatch, None);
}

#[tokio::test(start_paused = true)]
async fn a_config_change_is_journaled_and_replays() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let s = session(
        &path,
        engine(3, dec!(1)),
        vec![],
        |_| {},
        |h| {
            let h = h.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1500)).await;
                let _ = h
                    .reports
                    .send(EventKind::Config(stratwright_core::ConfigChange {
                        target: None,
                        text: "max_open_orders_total=1".into(),
                    }));
            });
        },
        5,
    )
    .await;
    let records = journal::read(&path).unwrap();
    assert!(records.iter().any(|r| matches!(
        r,
        journal::Record::In { input: journal::Input::Config(c), .. } if c.text == "max_open_orders_total=1"
    )));
    assert!(s.summary.inputs > 0);
    let mut fresh = engine(3, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &records).unwrap();
    assert_eq!(rep.first_mismatch, None);
}

/// Opens one share a second for `opens` seconds, then closes one a second.
struct Flipper {
    n: usize,
    opens: usize,
}

impl Strategy for Flipper {
    fn name(&self) -> &str {
        "flipper"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        ctx.schedule(ctx.now().saturating_add(Duration::from_secs(1)), 0);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        if let EventKind::Timer(_) = ev.kind {
            self.n += 1;
            let intent = if self.n <= self.opens {
                stratwright_core::PositionIntent::BuyToOpen
            } else {
                stratwright_core::PositionIntent::SellToClose
            };
            ctx.submit(
                OrderIntent {
                    sym: SPY,
                    side: Side::Buy,
                    qty: Qty(dec!(1)),
                    kind: OrderKind::Market,
                    tif: TimeInForce::Day,
                    extended_hours: false,
                    position_intent: None,
                }
                .with_position_intent(intent),
            );
            ctx.schedule(ctx.now().saturating_add(Duration::from_secs(1)), 0);
        }
    }
}

fn flipper(opens: usize) -> Engine {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(10000)));
    cfg.seed = SEED;
    let mut e = Engine::new(cfg, inst);
    e.add_strategy(Box::new(Flipper { n: 0, opens })).unwrap();
    e
}

/// An automatic halt (here the watchdog's) stops new positions but lets
/// closes out, and replays as such; the operator's kill switch stops both.
#[tokio::test(start_paused = true)]
async fn automatic_halts_let_closes_out_and_the_kill_switch_does_not() {
    for operator in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.jsonl");
        // Opens at 1, 2, 3 s; halted at 2.5 s; closes from 4 s.
        let s = session(
            &path,
            flipper(3),
            vec![],
            |_| {},
            |h| {
                let h = h.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(2500)).await;
                    if operator {
                        h.kill("operator");
                    } else {
                        h.halt_automatic("watchdog: stuck");
                    }
                });
            },
            8,
        )
        .await;
        let e = &s.summary.final_engine;
        let records = journal::read(&path).unwrap();
        let mut fresh = flipper(3);
        let rep = journal::replay(&mut fresh, SEED, &records).unwrap();
        assert_eq!(rep.first_mismatch, None);
        assert_eq!(fresh.halt_kind(), e.halt_kind());
        if operator {
            // The opens at 1 and 2 s; nothing after.
            assert_eq!(s.venue.book.lock().unwrap().submits, 2);
            assert_eq!(e.halt_kind(), Some(stratwright_engine::HaltKind::Operator));
        } else {
            // The opens at 1 and 2 s and the closes of both at 4 and 5 s;
            // the open at 3 s and the closes after 5 s are refused.
            assert_eq!(s.venue.book.lock().unwrap().submits, 4);
            assert_eq!(e.ledger().qty(SPY), Qty::ZERO);
            assert_eq!(e.halt_kind(), Some(stratwright_engine::HaltKind::Automatic));
            assert!(records.iter().any(|r| matches!(r, journal::Record::In { input: journal::Input::AutoHalt(w), .. } if w.starts_with("watchdog"))));
        }
    }
}

/// A start that keeps the kill switch refuses a journal whose last session
/// ended under it, stopped cleanly or crashed, before it sends or
/// journals anything; an automatic halt it takes up, and a start that does
/// not keep it clears the kill switch, as ever.
#[tokio::test(start_paused = true)]
async fn a_start_that_keeps_the_kill_switch_refuses_a_journal_it_stopped() {
    let halted_at = |path: &Path, operator: bool| {
        let path = path.to_path_buf();
        async move {
            session(
                &path,
                engine(10, dec!(1)),
                vec![],
                |_| {},
                |h| {
                    let h = h.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(1500)).await;
                        if operator {
                            h.kill("operator");
                        } else {
                            h.halt_automatic("watchdog: stuck");
                        }
                    });
                },
                3,
            )
            .await
        }
    };
    let keep = |lc: &mut LiveConfig| lc.keep_kill_switch = true;
    for crash in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.jsonl");
        halted_at(&path, true).await;
        if crash {
            crash_before_stop(&path);
        }
        let before = std::fs::read(&path).unwrap();
        let (r, venue) = run_session(
            &path,
            engine(10, dec!(1)),
            Book::default(),
            keep,
            |_| {},
            3,
            u64::MAX,
        )
        .await;
        let e = r.unwrap_err();
        assert!(matches!(e, stratwright_live::LiveError::Refused(_)), "{e}");
        assert_eq!(
            e.to_string(),
            format!(
                "refusing: the kill switch was on when {} last ran (operator); only an attended start clears it",
                path.display()
            )
        );
        assert_eq!(std::fs::read(&path).unwrap(), before, "nothing journaled");
        let sent = {
            let b = venue.book.lock().unwrap();
            (b.submits, b.subscribes)
        };
        assert_eq!(sent, (0, 0), "nothing sent");
        // Without it, a clean stop's kill switch is cleared, and a crash's
        // resumed.
        let s = session(&path, engine(10, dec!(1)), vec![], |_| {}, |_| {}, 3).await;
        assert_eq!(s.summary.resumed, crash);
        assert_eq!(
            s.summary.final_engine.halt_kind(),
            crash.then_some(stratwright_engine::HaltKind::Operator)
        );
    }
    // An automatic halt: taken up after a crash, cleared after a clean stop.
    for crash in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.jsonl");
        halted_at(&path, false).await;
        if crash {
            crash_before_stop(&path);
        }
        let s = session(&path, engine(10, dec!(1)), vec![], keep, |_| {}, 3).await;
        assert_eq!(s.summary.resumed, crash);
        assert_eq!(
            s.summary.final_engine.halt_kind(),
            crash.then_some(stratwright_engine::HaltKind::Automatic),
            "crash {crash}"
        );
    }
}

fn checkpoint_at(records: &[journal::Record]) -> Vec<usize> {
    records
        .iter()
        .enumerate()
        .filter(|(_, r)| matches!(r, journal::Record::Checkpoint { .. }))
        .map(|(i, _)| i)
        .collect()
}

fn inputs_in(records: &[journal::Record]) -> u64 {
    records
        .iter()
        .filter(|r| matches!(r, journal::Record::In { .. }))
        .count() as u64
}

/// The runtime's own notes (strategy `None`), from the tests that ask.
/// After an upgrade the engine may word its log lines otherwise. The bot
/// resumes on its journal all the same, says so, and trades on; a journal
/// whose orders differ is still refused.
#[tokio::test(start_paused = true)]
async fn a_restart_takes_a_journal_whose_engine_logs_are_worded_otherwise() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let limits = |h: &stratwright_live::Handles| {
        let _ = h
            .reports
            .send(EventKind::Config(stratwright_core::ConfigChange {
                target: None,
                text: "max_open_orders_total=7".into(),
            }));
    };
    let first = session(&path, engine(99, dec!(1)), vec![], |_| {}, limits, 5).await;
    let bought = first.summary.final_engine.ledger().qty(SPY);
    let text = std::fs::read_to_string(&path).unwrap();
    let old = text.replace("band_max_age: Some(60s), ", "");
    assert_ne!(old, text);
    std::fs::write(&path, &old).unwrap();
    let at = journal::read(&path)
        .unwrap()
        .iter()
        .position(|r| {
            matches!(
                r,
                journal::Record::In {
                    input: journal::Input::Config(_),
                    ..
                }
            )
        })
        .unwrap();

    let log = |c: &mut LiveConfig| c.log = Some(note);
    let s = session(&path, engine(99, dec!(1)), vec![], log, |_| {}, 5).await;
    assert_eq!(s.summary.halted, None);
    assert!(bought > Qty(dec!(0)));
    assert!(
        s.summary.final_engine.ledger().qty(SPY) > bought,
        "trades on"
    );
    assert!(noted(&format!(
        "Info the engine's log lines are worded otherwise from journal record {at} on: another version wrote it"
    )));

    // Another quantity in the journal's orders is no matter of words.
    let other = old.replace(r#""qty":"1""#, r#""qty":"2""#);
    assert_ne!(other, old);
    std::fs::write(&path, &other).unwrap();
    let (r, _) = run_session(
        &path,
        engine(99, dec!(1)),
        Book::default(),
        |_| {},
        |_| {},
        1,
        1,
    )
    .await;
    let e = r.expect_err("refused").to_string();
    assert!(e.contains("start a new journal"), "{e}");
}

static NOTES: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn note(
    _: Timestamp,
    s: Option<stratwright_core::StrategyId>,
    l: stratwright_core::LogLevel,
    m: &str,
) {
    if s.is_none() {
        NOTES.lock().unwrap().push(format!("{l:?} {m}"));
    }
}

fn noted(what: &str) -> bool {
    NOTES.lock().unwrap().iter().any(|n| n == what)
}

/// Cuts the journal before its last `Stop`: the session never ended.
fn crash_before_stop(path: &Path) {
    let records = journal::read(path).unwrap();
    let stop = records
        .iter()
        .rposition(|r| matches!(r, journal::Record::Stop { .. }))
        .unwrap();
    let text = std::fs::read_to_string(path).unwrap();
    let mut kept = text.lines().take(stop).collect::<Vec<_>>().join("\n");
    kept.push('\n');
    std::fs::write(path, kept).unwrap();
}

#[tokio::test(start_paused = true)]
async fn checkpoints_are_journaled_on_schedule_and_at_a_clean_stop() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let every = Duration::from_secs(2);
    let s = session(
        &path,
        saving(100, dec!(1)),
        vec![],
        |c| c.checkpoint_every = Some(every),
        |_| {},
        9,
    )
    .await;
    let records = journal::read(&path).unwrap();
    let at = checkpoint_at(&records);
    assert_eq!(at.len() as u64, s.summary.checkpoints);
    assert!(
        (4..=6).contains(&at.len()),
        "{} checkpoints in 9 s",
        at.len()
    );
    assert_eq!(*at.last().unwrap(), records.len() - 1, "the last record");
    assert!(matches!(
        records[..records.len() - 1]
            .iter()
            .rev()
            .find(|r| !matches!(r, journal::Record::Out { .. })),
        Some(journal::Record::Stop { .. })
    ));
    let stamps: Vec<Timestamp> = at
        .iter()
        .map(|&i| match &records[i] {
            journal::Record::Checkpoint { ts, .. } => *ts,
            _ => unreachable!(),
        })
        .collect();
    for w in stamps[..stamps.len() - 1].windows(2) {
        assert!(w[1].since(w[0]).unwrap() >= every, "{w:?}");
    }

    let mut fresh = saving(100, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &records).unwrap();
    assert_eq!(rep.first_mismatch, None);
    assert_eq!(rep.checkpoints, at.len() as u64);
    assert_eq!(rep.checkpoint_mismatch, None, "each the replayed state");
    let end = fresh.snapshot();
    assert_eq!(end, s.summary.final_engine.snapshot());
    for &i in &at {
        let mut e = saving(100, dec!(1));
        let r = journal::replay_from(&mut e, SEED, &records, i).unwrap();
        assert_eq!(
            (r.first_mismatch, r.checkpoint_mismatch),
            (None, None),
            "from {i}"
        );
        assert_eq!(e.snapshot(), end, "from {i}");
    }
}

#[tokio::test(start_paused = true)]
async fn no_checkpoints_without_saved_state_or_when_turned_off() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.jsonl");
    let s = session(
        &a,
        engine(100, dec!(1)),
        vec![],
        |c| c.checkpoint_every = Some(Duration::from_secs(1)),
        |_| {},
        4,
    )
    .await;
    assert_eq!(s.summary.checkpoints, 0);
    assert!(checkpoint_at(&journal::read(&a).unwrap()).is_empty());
    let b = dir.path().join("b.jsonl");
    let s = session(
        &b,
        saving(100, dec!(1)),
        vec![],
        |c| c.checkpoint_every = None,
        |_| {},
        4,
    )
    .await;
    assert_eq!(s.summary.checkpoints, 0);
    assert!(checkpoint_at(&journal::read(&b).unwrap()).is_empty());
    // The default: every 15 minutes, so none in 4 s but the stop's.
    let c = dir.path().join("c.jsonl");
    let s = session(&c, saving(100, dec!(1)), vec![], |_| {}, |_| {}, 4).await;
    assert_eq!(s.summary.checkpoints, 1);
    assert_eq!(
        LiveConfig::new(SEED, c.clone()).checkpoint_every,
        Some(Duration::from_secs(900))
    );
}

#[tokio::test(start_paused = true)]
async fn a_restart_restores_the_latest_checkpoint_and_replays_only_what_follows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let every = |c: &mut LiveConfig| {
        c.checkpoint_every = Some(Duration::from_secs(2));
        c.log = Some(note);
    };
    session(&path, saving(100, dec!(1)), vec![], every, |_| {}, 7).await;
    crash_before_stop(&path);
    let kept = journal::read(&path).unwrap();
    let kept_text = std::fs::read_to_string(&path).unwrap();
    let last = *checkpoint_at(&kept).last().unwrap();
    let after = inputs_in(&kept[last..]);
    assert!(after > 0 && after < inputs_in(&kept), "{after}");
    let sent_before = kept
        .iter()
        .filter(|r| matches!(r, journal::Record::Out { cmds } if journal::touches_orders(cmds)))
        .count();

    let s = session(&path, saving(100, dec!(1)), vec![], every, |_| {}, 3).await;
    assert!(s.summary.resumed);
    assert_eq!(s.summary.restored_from, Some(last));
    assert_eq!(s.summary.replayed_inputs, after);
    assert_eq!(s.summary.checkpoint_skipped, None);
    assert!(noted(&format!(
        "Info restored the checkpoint at journal record {last}, then replayed {after} inputs"
    )));
    // The strategy carried on from its saved count, exactly as after a
    // replay of the whole journal (the same journal, its checkpoints
    // taken out).
    let e = &s.summary.final_engine;
    let sent = s.venue.book.lock().unwrap().submits;
    assert!(sent > 0);
    let filled = statuses(e)
        .iter()
        .filter(|s| **s == OrderStatus::Filled)
        .count();
    assert_eq!(filled, sent_before + sent);
    assert_eq!(e.ledger().qty(SPY), Qty(Decimal::from(filled)));
    let plain = dir.path().join("plain.jsonl");
    let text: Vec<String> = kept_text
        .lines()
        .filter(|l| !l.starts_with(r#"{"r":"checkpoint""#))
        .map(str::to_owned)
        .collect();
    std::fs::write(&plain, text.join("\n") + "\n").unwrap();
    let p = session(&plain, saving(100, dec!(1)), vec![], every, |_| {}, 3).await;
    assert!(p.summary.resumed);
    assert_eq!(p.summary.restored_from, None);
    assert_eq!(p.summary.replayed_inputs, inputs_in(&kept));
    assert_eq!(p.venue.book.lock().unwrap().submits, sent);
    assert_eq!(p.summary.final_engine.snapshot(), e.snapshot());
    // And the whole journal still replays, to the same state.
    let mut fresh = saving(100, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &journal::read(&path).unwrap()).unwrap();
    assert_eq!((rep.first_mismatch, rep.checkpoint_mismatch), (None, None));
    assert_eq!(fresh.snapshot(), e.snapshot());
}

#[tokio::test(start_paused = true)]
async fn a_restart_replays_the_whole_journal_when_the_latest_checkpoint_is_damaged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let every = |c: &mut LiveConfig| {
        c.checkpoint_every = Some(Duration::from_secs(2));
        c.log = Some(note);
    };
    session(&path, saving(100, dec!(1)), vec![], every, |_| {}, 7).await;
    crash_before_stop(&path);
    let kept = journal::read(&path).unwrap();
    let last = *checkpoint_at(&kept).last().unwrap();
    // Its hash damaged: it is no longer the hash of the state the
    // session had there.
    let text = std::fs::read_to_string(&path).unwrap();
    let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
    let at = lines[last].find(r#""hash":""#).unwrap() + 8;
    lines[last].replace_range(at..at + 64, &"0".repeat(64));
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();

    let s = session(&path, saving(100, dec!(1)), vec![], every, |_| {}, 3).await;
    assert!(s.summary.resumed);
    assert_eq!(s.summary.restored_from, None);
    let why = format!("record {last}: its state does not match its hash");
    assert_eq!(s.summary.checkpoint_skipped.as_deref(), Some(why.as_str()));
    assert_eq!(s.summary.replayed_inputs, inputs_in(&kept));
    assert!(noted(&format!(
        "Warn checkpoint at journal record {last} not used ({why}): replayed the whole journal"
    )));
    assert!(noted(&format!(
        "Warn checkpoint at journal record {last}: the replay does not rebuild the state it recorded"
    )));
    let mut fresh = saving(100, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &journal::read(&path).unwrap()).unwrap();
    assert_eq!(rep.first_mismatch, None);
    assert_eq!(rep.checkpoint_mismatch, Some(last));
    assert_eq!(fresh.snapshot(), s.summary.final_engine.snapshot());
}

#[tokio::test(start_paused = true)]
async fn a_declined_checkpoint_is_asked_for_again_at_the_next_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let every = Duration::from_secs(2);
    // Busy the first three times it is asked: inputs come every 250 ms,
    // so it saves well before the next window.
    let s = session(
        &path,
        declining(100, dec!(1), 3),
        vec![],
        |c| c.checkpoint_every = Some(every),
        |_| {},
        9,
    )
    .await;
    let records = journal::read(&path).unwrap();
    let journal::Record::Start { ts: start, .. } = records[0] else {
        panic!("{:?}", records[0]);
    };
    let first = records
        .iter()
        .find_map(|r| match r {
            journal::Record::Checkpoint { ts, .. } => Some(*ts),
            _ => None,
        })
        .unwrap();
    let after = first.since(start).unwrap();
    assert!(
        after >= every && after < every + Duration::from_secs(1),
        "first checkpoint {after:?} after the start"
    );
    assert!(s.summary.checkpoints >= 4, "{}", s.summary.checkpoints);
    let mut fresh = saving(100, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &records).unwrap();
    assert_eq!((rep.first_mismatch, rep.checkpoint_mismatch), (None, None));
}

/// Every second, registers a new option contract and buys one, up to `max`.
struct Contractor {
    bought: usize,
    max: usize,
}

impl Strategy for Contractor {
    fn name(&self) -> &str {
        "contractor"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        ctx.schedule(ctx.now().saturating_add(Duration::from_secs(1)), 0);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        if let EventKind::Timer(_) = ev.kind {
            if self.bought < self.max {
                self.bought += 1;
                let occ = format!("SPY270115P{:05}000", 400 + self.bought);
                let sym = ctx.register(Instrument::with_defaults(
                    InstrumentId::parse_occ(&occ).unwrap(),
                ));
                ctx.subscribe(sym);
                ctx.submit(OrderIntent {
                    sym,
                    side: Side::Buy,
                    qty: Qty(dec!(1)),
                    kind: OrderKind::Limit {
                        limit: Price(dec!(1)),
                    },
                    tif: TimeInForce::Day,
                    extended_hours: false,
                    position_intent: None,
                });
            }
            ctx.schedule(ctx.now().saturating_add(Duration::from_secs(1)), 0);
        }
    }
}

fn contractor(max: usize) -> Engine {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(1000000)));
    cfg.seed = SEED;
    let mut e = Engine::new(cfg, inst);
    e.add_strategy(Box::new(Contractor { bought: 0, max }))
        .unwrap();
    e
}

/// A venue built by a new process knows only the instruments the engine is
/// built with: the contracts earlier sessions registered are registered
/// with it again, in order, so orders on them go out and new ones number
/// alike, after a clean restart and after a crash.
#[tokio::test(start_paused = true)]
async fn a_restarted_venue_learns_the_instruments_earlier_sessions_registered() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let s = session(&path, contractor(100), vec![], |_| {}, |_| {}, 3).await;
    let first = s.venue.book.lock().unwrap().submits;
    assert!(first >= 2, "{first}");
    assert_eq!(s.venue.book.lock().unwrap().unknown, 0);

    for crash in [false, true] {
        let s = session(&path, contractor(100), vec![], |_| {}, |_| {}, 3).await;
        assert_eq!(s.summary.resumed, crash);
        let b = s.venue.book.lock().unwrap();
        assert_eq!((b.unknown, b.diverged), (0, 0), "crash {crash}");
        assert!(b.submits >= 2, "{} orders, crash {crash}", b.submits);
        // It knows every contract the engine does, under the same ids.
        let e = &s.summary.final_engine;
        assert_eq!(b.instruments.len(), e.instruments().len());
        for (sym, i) in e.instruments().iter() {
            assert_eq!(b.instruments.lookup(&i.id), Some(sym));
        }
        // After a crash the timer chain catches up on the minute between
        // sessions, more orders at once than the execution actor takes;
        // after a clean stop every order fills.
        if !crash {
            assert!(e.orders().all(|o| o.status() == OrderStatus::Filled));
        }
        drop(b);
        if !crash {
            crash_before_stop(&path);
        }
    }
}

const PUT: &str = "SPY270115P00500000";

/// Long shares and short puts on SPY, to the pinger.
fn adopt_rules(c: &mut LiveConfig) {
    let text = r#"
[[adopt]]
root = "SPY"
asset = "equity"
direction = "long"
strategy = "pinger"
[[adopt]]
root = "SPY"
asset = "option"
direction = "short"
right = "put"
strategy = "pinger"
"#;
    #[derive(serde::Deserialize)]
    struct Rules {
        adopt: Vec<stratwright_live::adopt::AdoptRule>,
    }
    c.adopt = toml::from_str::<Rules>(text).unwrap().adopt;
}

/// What another program left on the account: 10 shares and a short put.
fn held() -> stratwright_core::AccountSnapshot {
    let pos = |id: InstrumentId, qty: Decimal, avg: Decimal| stratwright_core::AccountPosition {
        id,
        sym: None,
        qty: Qty(qty),
        qty_available: None,
        avg_entry_price: Some(Price(avg)),
        current_price: None,
        market_value: None,
        unrealized_pl: None,
        unrealized_plpc: None,
    };
    stratwright_core::AccountSnapshot {
        as_of: None,
        cash: None,
        equity: None,
        last_equity: None,
        buying_power: None,
        options_buying_power: None,
        maintenance_margin: None,
        positions: vec![
            pos(InstrumentId::equity("SPY"), dec!(10), dec!(480)),
            pos(InstrumentId::parse_occ(PUT).unwrap(), dec!(-1), dec!(4.2)),
        ],
        orders: vec![],
        unmodelled: vec![],
    }
}

fn holding() -> Book {
    Book {
        account: Some(held()),
        ..Book::default()
    }
}

fn starts_adopting(path: &Path) -> Vec<usize> {
    journal::read(path)
        .unwrap()
        .iter()
        .filter_map(|r| match r {
            journal::Record::Start { adopted, .. } => Some(adopted.len()),
            _ => None,
        })
        .collect()
}

/// The pinger's book: SPY shares (adopted plus bought) and the put.
fn pinger_book(e: &Engine) -> (Qty, Qty) {
    let put = e
        .instruments()
        .lookup(&InstrumentId::parse_occ(PUT).unwrap())
        .unwrap();
    let mine = e.strategy_ledger(stratwright_core::StrategyId(0)).unwrap();
    assert_eq!(mine.qty(SPY), e.ledger().qty(SPY));
    assert_eq!(mine.qty(put), e.ledger().qty(put));
    (e.ledger().qty(SPY), e.ledger().qty(put))
}

/// A journal's first start adopts; no restart (clean, after a crash, from a
/// checkpoint) asks the venue again or books anything twice.
#[tokio::test(start_paused = true)]
async fn a_journals_first_start_adopts_once_and_no_restart_adopts_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let cfg = |c: &mut LiveConfig| {
        adopt_rules(c);
        c.checkpoint_every = Some(Duration::from_secs(2));
        c.log = Some(note);
    };
    let (s, venue) = run_session(
        &path,
        saving(3, dec!(1)),
        holding(),
        cfg,
        |_| {},
        6,
        u64::MAX,
    )
    .await;
    let s = s.unwrap();
    assert_eq!(s.adopted, 2);
    assert!(noted(
        "Info adopted 2 positions: SPY 10 to pinger, SPY270115P00500000 -1 to pinger"
    ));
    assert_eq!(venue.book.lock().unwrap().account_asks, 1);
    assert_eq!(starts_adopting(&path), vec![2]);
    let e = &s.final_engine;
    // Adopted at the start, then the pinger's three buys on top.
    assert_eq!(pinger_book(e), (Qty(dec!(13)), Qty(dec!(-1))));
    assert_eq!(e.ledger().cash(), Money(dec!(10000)) - Money(dec!(1500)));
    // The venue was told of the contract it had not known.
    let put = InstrumentId::parse_occ(PUT).unwrap();
    assert_eq!(
        venue.book.lock().unwrap().instruments.lookup(&put),
        e.instruments().lookup(&put)
    );

    // A clean restart.
    let (s, venue) = run_session(
        &path,
        saving(3, dec!(1)),
        holding(),
        cfg,
        |_| {},
        3,
        u64::MAX,
    )
    .await;
    let s = s.unwrap();
    assert!(!s.resumed);
    assert_eq!(s.adopted, 0);
    assert_eq!(
        venue.book.lock().unwrap().account_asks,
        0,
        "never asked again"
    );
    assert_eq!(pinger_book(&s.final_engine), (Qty(dec!(13)), Qty(dec!(-1))));
    // After a crash, restored from a checkpoint.
    crash_before_stop(&path);
    let (s, venue) = run_session(
        &path,
        saving(3, dec!(1)),
        holding(),
        cfg,
        |_| {},
        3,
        u64::MAX,
    )
    .await;
    let s = s.unwrap();
    assert!(s.resumed);
    assert!(s.restored_from.is_some());
    assert_eq!(s.adopted, 0);
    assert_eq!(venue.book.lock().unwrap().account_asks, 0);
    assert_eq!(pinger_book(&s.final_engine), (Qty(dec!(13)), Qty(dec!(-1))));
    // The resume continued the second session: no `Start` of its own.
    assert_eq!(starts_adopting(&path), vec![2, 0]);

    // And the whole journal replays with no venue to the same book.
    let mut fresh = saving(3, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &journal::read(&path).unwrap()).unwrap();
    assert_eq!((rep.first_mismatch, rep.checkpoint_mismatch), (None, None));
    assert_eq!(fresh.snapshot(), s.final_engine.snapshot());
}

/// A journal's first start gives strategies their seeded states before
/// they start, and journals them, so a replay or a resume starts from them
/// too. A seed the engine refuses stops the start before anything is
/// journaled or sent; a journal that began refuses any seed.
#[tokio::test(start_paused = true)]
async fn a_seeded_state_is_taken_at_the_first_start_and_replayed_after() {
    use stratwright_core::StrategyId;
    use stratwright_live::Seeded;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let seeds = |strategy, state: &str| {
        let s = vec![Seeded {
            strategy: StrategyId(strategy),
            state: state.into(),
        }];
        move |c: &mut LiveConfig| {
            c.seed_state = s;
            c.log = Some(note);
        }
    };
    let refused = |eng, cfg| {
        let path = path.clone();
        async move {
            let (s, venue) =
                run_session(&path, eng, Book::default(), cfg, |_| {}, 5, u64::MAX).await;
            assert_eq!(venue.book.lock().unwrap().submits, 0, "nothing sent");
            s.unwrap_err().to_string()
        }
    };
    assert_eq!(
        refused(saving(3, dec!(1)), seeds(1, "2")).await,
        "engine: seed state: there is no strategy 1"
    );
    assert_eq!(
        refused(engine(3, dec!(1)), seeds(0, "2")).await,
        "engine: seed state: strategy 0 (pinger) saves no state"
    );
    assert!(journal::read(&path).unwrap_or_default().is_empty());

    // 2 of its 3 orders counted already: one more goes out.
    let s = session(&path, saving(3, dec!(1)), vec![], seeds(0, "2"), |_| {}, 5).await;
    assert_eq!(s.venue.book.lock().unwrap().submits, 1);
    assert!(noted(
        "Info seeded the state of strategies 0 (pinger, 1 bytes)"
    ));
    let records = journal::read(&path).unwrap();
    let journal::Record::Start { seeded, .. } = &records[0] else {
        panic!("{:?}", records[0]);
    };
    assert_eq!(
        seeded,
        &[Seeded {
            strategy: StrategyId(0),
            state: "2".into()
        }]
    );
    let mut fresh = saving(3, dec!(1));
    let rep = journal::replay(&mut fresh, SEED, &records).unwrap();
    assert_eq!(rep.first_mismatch, None);
    assert_eq!(fresh.snapshot().strategies()[0].state.as_deref(), Some("3"));

    // Begun: refused, the journal as it was.
    let before = std::fs::read(&path).unwrap();
    assert_eq!(
        refused(saving(3, dec!(1)), seeds(0, "0")).await,
        format!(
            "engine: seed state: {} has begun: only a journal's first start takes a seeded state",
            path.display()
        )
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
    // A restart without it replays it: nothing more to send.
    let s = session(&path, saving(3, dec!(1)), vec![], |_| {}, |_| {}, 5).await;
    assert_eq!(s.venue.book.lock().unwrap().submits, 0);
    crash_before_stop(&path);
    let s = session(&path, saving(3, dec!(1)), vec![], |_| {}, |_| {}, 5).await;
    assert!(s.summary.resumed);
    assert_eq!(s.venue.book.lock().unwrap().submits, 0);
}

#[tokio::test(start_paused = true)]
async fn a_refused_adoption_writes_nothing_and_the_next_start_tries_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let mut book = holding();
    book.account
        .as_mut()
        .unwrap()
        .orders
        .push(stratwright_core::AccountOrder {
            venue_id: "v-1".into(),
            client_id: "old-1".into(),
            cid: None,
            id: InstrumentId::parse_occ(PUT).unwrap(),
            sym: None,
            side: Side::Buy,
            position_intent: None,
            qty: Some(Qty(dec!(1))),
            filled_qty: Qty::ZERO,
            limit_price: Some(Price(dec!(3))),
            status: stratwright_core::VenueOrderStatus::New,
        });
    let (s, venue) = run_session(
        &path,
        saving(3, dec!(1)),
        book,
        adopt_rules,
        |_| {},
        1,
        u64::MAX,
    )
    .await;
    let err = s.unwrap_err().to_string();
    assert_eq!(
        err,
        "adoption refused:\n  - open order v-1 (old-1): SPY270115P00500000 Buy 1, filled 0, limit 3; cancel it first"
    );
    assert_eq!(venue.book.lock().unwrap().submits, 0, "nothing traded");
    assert!(
        journal::read(&path).unwrap_or_default().is_empty(),
        "nothing journaled"
    );

    // No account to read refuses too.
    let (s, _) = run_session(
        &path,
        saving(3, dec!(1)),
        Book::default(),
        adopt_rules,
        |_| {},
        1,
        u64::MAX,
    )
    .await;
    assert_eq!(
        s.unwrap_err().to_string(),
        "adoption refused:\n  - the venue's account: not scripted"
    );
    // Nor does an account that never comes.
    let book = Book {
        account_hangs: true,
        ..holding()
    };
    let (s, _) = run_session(
        &path,
        saving(3, dec!(1)),
        book,
        adopt_rules,
        |_| {},
        1,
        u64::MAX,
    )
    .await;
    assert_eq!(
        s.unwrap_err().to_string(),
        "adoption refused:\n  - the venue's account: no reply in time"
    );
    // Once the old order is gone, the next start adopts.
    let (s, _) = run_session(
        &path,
        saving(3, dec!(1)),
        holding(),
        adopt_rules,
        |_| {},
        1,
        u64::MAX,
    )
    .await;
    assert_eq!(s.unwrap().adopted, 2);
    assert_eq!(starts_adopting(&path), vec![2]);
    // Without rules nothing is asked.
    let other = dir.path().join("k.jsonl");
    let (s, venue) = run_session(
        &other,
        saving(3, dec!(1)),
        holding(),
        |_| {},
        |_| {},
        1,
        u64::MAX,
    )
    .await;
    assert_eq!(s.unwrap().adopted, 0);
    assert_eq!(venue.book.lock().unwrap().account_asks, 0);
}

/// Replies journaled for request `req`.
fn replies_to(path: &Path, req: stratwright_core::RequestId) -> usize {
    journal::read(path)
        .unwrap()
        .iter()
        .filter(|r| {
            matches!(r, journal::Record::In { input: journal::Input::Data { req: q, .. }, .. } if *q == req)
        })
        .count()
}

/// Only the requests of a session that crashed are asked again: not those
/// of a session that stopped cleanly, nor of an earlier session.
#[tokio::test(start_paused = true)]
async fn only_a_crashed_sessions_unanswered_requests_are_asked_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    session(&path, engine(4, dec!(1)), vec![], |_| {}, |_| {}, 6).await;
    // Session 1's last reply never came, and then it stopped cleanly.
    let mut records = journal::read(&path).unwrap();
    let last = records
        .iter()
        .rposition(|r| {
            matches!(
                r,
                journal::Record::In {
                    input: journal::Input::Data { .. },
                    ..
                }
            )
        })
        .unwrap();
    let journal::Record::In {
        ts,
        input: journal::Input::Data { req, .. },
    } = records[last].clone()
    else {
        unreachable!()
    };
    records.truncate(last);
    let write = |path: &Path, records: &[journal::Record]| {
        let text: String = records
            .iter()
            .map(|r| serde_json::to_string(r).unwrap() + "\n")
            .collect();
        std::fs::write(path, text).unwrap();
    };
    // Had it crashed there, a resume would ask it again, once.
    let crashed = dir.path().join("crashed.jsonl");
    write(&crashed, &records);
    let s = session(&crashed, engine(4, dec!(1)), vec![], |_| {}, |_| {}, 3).await;
    assert!(s.summary.resumed);
    assert_eq!(replies_to(&crashed, req), 1, "a crashed session's request");
    records.push(journal::Record::Stop { ts });
    write(&path, &records);
    assert_eq!(replies_to(&path, req), 0);

    // A clean restart does not ask it again.
    let s = session(&path, engine(4, dec!(1)), vec![], |_| {}, |_| {}, 3).await;
    assert!(!s.summary.resumed);
    assert_eq!(replies_to(&path, req), 0, "after a clean stop");
    // Nor does resuming a later session that crashed.
    crash_before_stop(&path);
    let s = session(&path, engine(4, dec!(1)), vec![], |_| {}, |_| {}, 3).await;
    assert!(s.summary.resumed);
    assert_eq!(replies_to(&path, req), 0, "an earlier session's");
}

/// A dry run, built as the paper command builds one: orders fill in an
/// in-process venue (numbering instruments as `inst`, the engine's by
/// default, and starting with the budget), while `book`'s venue, the real
/// one, answers data requests and the account an adoption reads.
async fn run_dry(
    path: &Path,
    eng: Engine,
    book: Book,
    inst: Option<Instruments>,
    cfg: impl FnOnce(&mut LiveConfig),
    secs: u64,
) -> (
    Result<stratwright_live::Summary, stratwright_live::LiveError>,
    Arc<MockVenue>,
    Arc<DryRun<MockVenue>>,
) {
    run_dry_with(path, eng, book, inst, None, cfg, secs).await
}

/// [`run_dry`], the dry run adopting from `seed` if given.
async fn run_dry_with(
    path: &Path,
    eng: Engine,
    mut book: Book,
    inst: Option<Instruments>,
    seed: Option<stratwright_core::AccountSnapshot>,
    cfg: impl FnOnce(&mut LiveConfig),
    secs: u64,
) -> (
    Result<stratwright_live::Summary, stratwright_live::LiveError>,
    Arc<MockVenue>,
    Arc<DryRun<MockVenue>>,
) {
    let mut lc = LiveConfig::new(SEED, path.to_path_buf());
    lc.reconcile_every = None;
    cfg(&mut lc);
    let (h, inputs) = channels(&lc);
    book.instruments = eng.instruments().clone();
    // The real venue's order reports go nowhere: it never trades.
    let (nowhere, _keep) = tokio::sync::mpsc::unbounded_channel();
    let data = Arc::new(MockVenue {
        reports: nowhere,
        px: 500.0,
        book: Mutex::new(book),
    });
    let clock = after_journal(path);
    let sim = SimVenue::new(
        VenueCapabilities::permissive(),
        inst.unwrap_or_else(|| eng.instruments().clone()),
        h.reports.clone(),
        clock,
    )
    .with_cash(Money(dec!(10000)));
    let dry = DryRun::new(data.clone(), sim);
    let dry = Arc::new(match seed {
        Some(a) => dry.with_seed_account(a),
        None => dry,
    });
    // As the paper command does, but every second.
    let poller = dry.spawn_venue_quotes(Duration::from_secs(1));
    let task = tokio::spawn(run(eng, dry.clone(), h.clone(), inputs, clock, lc));
    let feeder = feed(&h, u64::MAX);
    tokio::time::sleep(Duration::from_secs(secs)).await;
    feeder.abort();
    poller.abort();
    h.stop().await;
    (task.await.unwrap(), data, dry)
}

/// The dry run's venue answers an account request with the engine's books:
/// its cash, and its two positions at their costs.
async fn same_books(e: &Engine, dry: &DryRun<MockVenue>) {
    let DataPayload::Account(a) = dry.answer(&DataRequest::Account).await else {
        panic!("no account");
    };
    assert_eq!(a.cash, Some(e.ledger().cash()));
    let venue: Vec<(InstrumentId, Qty, Option<Price>)> = a
        .positions
        .iter()
        .map(|p| (p.id.clone(), p.qty, p.avg_entry_price))
        .collect();
    let mut engine: Vec<(InstrumentId, Qty, Option<Price>)> = e
        .ledger()
        .positions()
        .filter(|(_, p)| !p.qty.is_zero())
        .map(|(sym, p)| {
            let id = e.instruments().get(sym).unwrap().id.clone();
            (id, p.qty, Some(p.avg_cost))
        })
        .collect();
    engine.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(venue, engine);
    assert_eq!(venue.len(), 2);
}

/// Reconciliation ran and found the dry run's venue holding what the
/// engine holds.
fn reconciled(s: &stratwright_live::Summary) {
    assert!(s.reconcile.runs > 0);
    assert_eq!(
        (s.reconcile.mismatches, s.reconcile.foreign_positions),
        (0, 0)
    );
    assert_eq!(s.halted, None);
}

/// A dry run adopts what the real account holds, reading only that there
/// and never trading; its own venue starts from the engine's books. Every
/// restart (clean, or resumed from a checkpoint) starts that venue again
/// from the replayed engine, so its account and reconciliation agree.
#[tokio::test(start_paused = true)]
async fn a_dry_run_adopts_the_real_account_into_its_own_venue_and_restarts_keep_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.dry.jsonl");
    let cfg = |c: &mut LiveConfig| {
        adopt_rules(c);
        c.checkpoint_every = Some(Duration::from_secs(2));
        c.reconcile_every = Some(Duration::from_secs(1));
    };
    let (s, data, dry) = run_dry(&path, saving(3, dec!(1)), holding(), None, cfg, 6).await;
    let s = s.unwrap();
    assert_eq!(s.adopted, 2);
    {
        let b = data.book.lock().unwrap();
        assert_eq!((b.account_asks, b.submits), (1, 0), "read once, never sent");
    }
    // Adopted, then the pinger's three buys, filled in-process.
    assert_eq!(pinger_book(&s.final_engine), (Qty(dec!(13)), Qty(dec!(-1))));
    assert!(s.final_engine.ledger().cash() < Money(dec!(10000) - dec!(1500)));
    same_books(&s.final_engine, &dry).await;
    reconciled(&s);
    // The adopted put, which nothing streams, is marked from the real
    // venue's quotes (its 499.99 / 500.01), polled for the dry run's venue.
    let DataPayload::Account(a) = dry.answer(&DataRequest::Account).await else {
        panic!("no account");
    };
    let put = InstrumentId::parse_occ(PUT).unwrap();
    let mark = a
        .positions
        .iter()
        .find(|p| p.id == put)
        .unwrap()
        .current_price;
    assert_eq!(mark, Some(Price(dec!(500))));
    assert!(dry.venue_quotes() >= 5, "{}", dry.venue_quotes());

    let (s, data, dry) = run_dry(&path, saving(3, dec!(1)), holding(), None, cfg, 3).await;
    let s = s.unwrap();
    assert!(!s.resumed);
    assert_eq!(s.adopted, 0);
    assert_eq!(
        data.book.lock().unwrap().account_asks,
        0,
        "never read again"
    );
    assert_eq!(pinger_book(&s.final_engine), (Qty(dec!(13)), Qty(dec!(-1))));
    same_books(&s.final_engine, &dry).await;
    reconciled(&s);

    crash_before_stop(&path);
    let (s, data, dry) = run_dry(&path, saving(3, dec!(1)), holding(), None, cfg, 3).await;
    let s = s.unwrap();
    assert!(s.resumed);
    assert!(s.restored_from.is_some());
    assert_eq!(data.book.lock().unwrap().account_asks, 0);
    same_books(&s.final_engine, &dry).await;
    reconciled(&s);
}

/// A venue that cannot take the engine's books (numbering instruments
/// otherwise) refuses the start: nothing is sent, and the journal is left
/// as it was, on a first start as on a restart.
#[tokio::test(start_paused = true)]
async fn a_venue_that_cannot_take_the_books_refuses_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.dry.jsonl");
    let other = || {
        let mut i = Instruments::new();
        i.intern(Instrument::with_defaults(InstrumentId::equity("QQQ")));
        i.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        i
    };
    let (s, data, _) = run_dry(
        &path,
        saving(3, dec!(1)),
        holding(),
        Some(other()),
        adopt_rules,
        1,
    )
    .await;
    assert_eq!(
        s.unwrap_err().to_string(),
        "the venue could not take the engine's books: SPY is 1 here, 0 in the engine"
    );
    assert_eq!(data.book.lock().unwrap().submits, 0);
    assert!(
        journal::read(&path).unwrap_or_default().is_empty(),
        "nothing journaled"
    );

    // A session, then a restart on such a venue.
    let (s, _, _) = run_dry(&path, saving(3, dec!(1)), holding(), None, |_| {}, 3).await;
    s.unwrap();
    let before = std::fs::read(&path).unwrap();
    let (s, data, _) = run_dry(
        &path,
        saving(3, dec!(1)),
        holding(),
        Some(other()),
        |_| {},
        1,
    )
    .await;
    assert_eq!(
        s.unwrap_err().to_string(),
        "the venue could not take the engine's books: SPY is 1 here, 0 in the engine"
    );
    assert_eq!(data.book.lock().unwrap().submits, 0);
    assert_eq!(
        std::fs::read(&path).unwrap(),
        before,
        "the journal as it was"
    );
}

/// The adopted put is not in the venue's snapshot (this one lists SPY
/// only), nor are the adopted shares (it counts only its own fills): as if
/// both had been assigned or expired overnight, before the activity was
/// reported. Within the grace window the session goes on, asking the venue
/// for its activity at each reconciliation; past it, it halts.
#[tokio::test(start_paused = true)]
async fn an_option_mismatch_is_graced_while_the_venue_is_asked_for_its_activity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let (s, venue) = run_session(
        &path,
        saving(3, dec!(1)),
        holding(),
        |c| {
            adopt_rules(c);
            c.reconcile_every = Some(Duration::from_secs(1));
        },
        |_| {},
        6,
        u64::MAX,
    )
    .await;
    let s = s.unwrap();
    assert_eq!(s.halted, None);
    assert_eq!(s.reconcile.mismatches, 0);
    assert!(s.reconcile.graced >= 8, "{:?}", s.reconcile);
    let polls = venue.book.lock().unwrap().activity_polls;
    assert!(polls >= 4, "{polls}");

    // Two seconds of grace: halted.
    let path = dir.path().join("k.jsonl");
    let (s, _) = run_session(
        &path,
        saving(3, dec!(1)),
        holding(),
        |c| {
            adopt_rules(c);
            c.reconcile_every = Some(Duration::from_secs(1));
            c.reconcile_grace = Duration::from_secs(2);
        },
        |_| {},
        6,
        u64::MAX,
    )
    .await;
    let why = s.unwrap().halted.expect("halted");
    assert!(why.starts_with("reconcile: SPY: engine 1"), "{why}");
    assert!(
        why.contains("SPY270115P00500000: engine -1, venue 0"),
        "{why}"
    );
}

/// Asks once for each kind of data, a second in: bars, quotes, a chain,
/// the account.
struct Asker;

impl Strategy for Asker {
    fn name(&self) -> &str {
        "asker"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.schedule(ctx.now().saturating_add(Duration::from_secs(1)), 0);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        if let EventKind::Timer(_) = ev.kind {
            let now = ctx.now();
            ctx.request(DataRequest::Bars {
                sym: SPY,
                timeframe_secs: 60,
                start: now.saturating_sub(Duration::from_secs(3600)),
                end: now,
                adjustment: None,
            });
            ctx.request(DataRequest::Quotes { syms: vec![SPY] });
            let day = "2026-06-19".parse().unwrap();
            ctx.request(DataRequest::OptionChain(stratwright_core::ChainRequest {
                underlying: "SPY".into(),
                expiry_from: day,
                expiry_to: day,
                right: None,
                strike_min: None,
                strike_max: None,
            }));
            ctx.request(DataRequest::Account);
        }
    }
}

/// Each kind of data request waits as long as its own limit says: an
/// answer just inside it arrives, one just past it is a timeout that names
/// the kind and the limit, and the late answer is dropped.
#[tokio::test(start_paused = true)]
async fn each_kind_of_data_request_waits_as_long_as_its_own_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(10000)));
    cfg.seed = SEED;
    let mut eng = Engine::new(cfg, inst);
    eng.add_strategy(Box::new(Asker)).unwrap();
    let secs = Duration::from_secs;
    let book = Book {
        answer_after: BTreeMap::from([
            ("bars", secs(6)),
            ("quotes", secs(9)),
            ("option chain", secs(59)),
            ("account", secs(21)),
        ]),
        ..Book::default()
    };
    let (s, _) = run_session(
        &path,
        eng,
        book,
        |lc| {
            lc.data_timeouts = stratwright_live::DataTimeouts {
                bars: secs(5),
                quotes: secs(10),
                option_chain: secs(60),
                account: secs(20),
            };
        },
        |_| {},
        120,
        u64::MAX,
    )
    .await;
    s.unwrap();
    let replies: Vec<(u64, DataPayload)> = journal::read(&path)
        .unwrap()
        .into_iter()
        .filter_map(|r| match r {
            journal::Record::In {
                input: journal::Input::Data { req, payload },
                ..
            } => Some((req.0, payload)),
            _ => None,
        })
        .collect();
    let error = |e: &str| DataPayload::Error(e.into());
    let quoted = |p: &DataPayload| matches!(p, DataPayload::Quotes(q) if q.len() == 1);
    // In the order they came: requests 1 to 4 were bars, quotes, chain,
    // account.
    assert_eq!(replies.len(), 4, "{replies:?}");
    assert_eq!(replies[0], (1, error("bars request timed out after 5s")));
    assert!(replies[1].0 == 2 && quoted(&replies[1].1), "{replies:?}");
    assert_eq!(
        replies[2],
        (4, error("account request timed out after 20s"))
    );
    assert_eq!(replies[3], (3, error("not scripted")));
}

#[test]
fn data_timeouts_default_to_15_seconds_and_a_minute_for_a_chain() {
    let d = stratwright_live::DataTimeouts::default();
    let s = Duration::from_secs;
    assert_eq!(
        d,
        stratwright_live::DataTimeouts {
            bars: s(15),
            quotes: s(15),
            option_chain: s(60),
            account: s(15),
        }
    );
    assert_eq!(LiveConfig::new(1, "j".into()).data_timeouts, d);
    assert_eq!(
        stratwright_live::DataTimeouts::all(s(3)),
        stratwright_live::DataTimeouts {
            bars: s(3),
            quotes: s(3),
            option_chain: s(3),
            account: s(3),
        }
    );
}

/// The account read that adopts at a journal's first start waits as long
/// as the account's own limit: an answer at 20 s adopts under a 30 s limit
/// and is refused under the default 15 s.
#[tokio::test(start_paused = true)]
async fn adoption_waits_as_long_as_the_account_limit() {
    let dir = tempfile::tempdir().unwrap();
    let slow = || Book {
        answer_after: BTreeMap::from([("account", Duration::from_secs(20))]),
        ..holding()
    };
    let path = dir.path().join("j.jsonl");
    let (s, _) = run_session(
        &path,
        saving(3, dec!(1)),
        slow(),
        adopt_rules,
        |_| {},
        1,
        u64::MAX,
    )
    .await;
    assert_eq!(
        s.unwrap_err().to_string(),
        "adoption refused:\n  - the venue's account: no reply in time"
    );
    let (s, _) = run_session(
        &path,
        saving(3, dec!(1)),
        slow(),
        |lc| {
            adopt_rules(lc);
            lc.data_timeouts.account = Duration::from_secs(30);
        },
        |_| {},
        1,
        u64::MAX,
    )
    .await;
    assert_eq!(s.unwrap().adopted, 2);
}

/// The first `Start` of the journal at `path`: its adoptions and cash.
fn first_start(path: &Path) -> (usize, Option<Money>) {
    match journal::read(path).unwrap().first() {
        Some(journal::Record::Start { adopted, cash, .. }) => (adopted.len(), *cash),
        r => panic!("{r:?}"),
    }
}

/// A dry run seeded from a recorded account adopts from it, never reading
/// the real one, takes its cash in place of the configured cash, and
/// journals both in its first `Start`: a replay, a restart or a crash
/// needs the file no more.
#[tokio::test(start_paused = true)]
async fn a_dry_run_seeded_from_a_recorded_account_starts_from_its_book_and_cash() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.dry.jsonl");
    let recorded = stratwright_core::AccountSnapshot {
        cash: Some(Money(dec!(25000))),
        ..held()
    };
    let cfg = |c: &mut LiveConfig| {
        adopt_rules(c);
        c.adopt_cash = true;
        c.checkpoint_every = Some(Duration::from_secs(2));
        c.reconcile_every = Some(Duration::from_secs(1));
        c.log = Some(note);
    };
    // The real account holds nothing.
    let (s, data, dry) = run_dry_with(
        &path,
        saving(3, dec!(1)),
        Book::default(),
        None,
        Some(recorded.clone()),
        cfg,
        6,
    )
    .await;
    let s = s.unwrap();
    assert_eq!(s.adopted, 2);
    assert_eq!(data.book.lock().unwrap().account_asks, 0, "never read");
    assert_eq!(first_start(&path), (2, Some(Money(dec!(25000)))));
    assert!(noted(
        "Info cash 25000 from the account adopted from, not the configured 10000"
    ));
    assert_eq!(pinger_book(&s.final_engine), (Qty(dec!(13)), Qty(dec!(-1))));
    // The recorded cash less three buys of a share near 500.
    let cash = s.final_engine.ledger().cash().0;
    assert!(cash > dec!(23400) && cash < dec!(23600), "{cash}");
    assert_eq!(s.final_engine.ledger().initial_cash(), Money(dec!(25000)));
    same_books(&s.final_engine, &dry).await;
    reconciled(&s);

    // A replay, with no venue and no file: the same books.
    let mut e = saving(3, dec!(1));
    let rep = journal::replay(&mut e, SEED, &journal::read(&path).unwrap()).unwrap();
    assert_eq!(rep.first_mismatch, None);
    assert_eq!(e.ledger(), s.final_engine.ledger());

    // A restart reads no account, the seed included: what the journal
    // began with stands.
    let other = stratwright_core::AccountSnapshot {
        cash: Some(Money(dec!(1))),
        ..held()
    };
    let (s2, data, dry) = run_dry_with(
        &path,
        saving(3, dec!(1)),
        Book::default(),
        None,
        Some(other),
        cfg,
        3,
    )
    .await;
    let s2 = s2.unwrap();
    assert_eq!(s2.adopted, 0);
    assert_eq!(data.book.lock().unwrap().account_asks, 0);
    assert_eq!(s2.final_engine.ledger(), s.final_engine.ledger());
    same_books(&s2.final_engine, &dry).await;

    // Told to take its cash, an account that reports none refuses the
    // start, writing nothing.
    let bare = dir.path().join("k.dry.jsonl");
    let (s, _, _) = run_dry_with(
        &bare,
        saving(3, dec!(1)),
        Book::default(),
        None,
        Some(held()),
        cfg,
        1,
    )
    .await;
    assert_eq!(
        s.unwrap_err().to_string(),
        "adoption refused:\n  - the venue's account: no cash to take"
    );
    assert!(journal::read(&bare).unwrap_or_default().is_empty());

    // No rules: its cash alone.
    let cash_only = dir.path().join("c.dry.jsonl");
    let (s, data, dry) = run_dry_with(
        &cash_only,
        saving(3, dec!(1)),
        Book::default(),
        None,
        Some(recorded.clone()),
        |c: &mut LiveConfig| c.adopt_cash = true,
        3,
    )
    .await;
    let s = s.unwrap();
    assert_eq!(
        (s.adopted, first_start(&cash_only)),
        (0, (0, Some(Money(dec!(25000)))))
    );
    assert_eq!(data.book.lock().unwrap().account_asks, 0);
    assert_eq!(s.final_engine.ledger().initial_cash(), Money(dec!(25000)));
    let DataPayload::Account(a) = dry.answer(&DataRequest::Account).await else {
        panic!("no account");
    };
    assert_eq!(a.cash, Some(s.final_engine.ledger().cash()));

    // Not told to: the seed's positions, the configured cash.
    let plain = dir.path().join("m.dry.jsonl");
    let (s, _, dry) = run_dry_with(
        &plain,
        saving(3, dec!(1)),
        Book::default(),
        None,
        Some(recorded),
        |c: &mut LiveConfig| adopt_rules(c),
        3,
    )
    .await;
    let s = s.unwrap();
    assert_eq!(first_start(&plain), (2, None));
    assert_eq!(s.final_engine.ledger().initial_cash(), Money(dec!(10000)));
    same_books(&s.final_engine, &dry).await;
}
