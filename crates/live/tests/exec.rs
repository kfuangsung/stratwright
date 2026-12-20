//! The execution actor against a scripted venue, on tokio's paused clock:
//! the rate it keeps, how it retries a 429, what it reports for each kind of
//! refusal, the kill switch, the timeout each kind of call gets, and what a
//! resync learns and reports after an unknown outcome.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::Duration,
};

use rust_decimal_macros::dec;
use stratwright_core::{
    ClientOrderId, Command, DataPayload, DataRequest, EventKind, Instrument, InstrumentId,
    OrderEvent, OrderIntent, OrderKind, OrderUpdate, Qty, RejectReason, Side, StrategyId, SymbolId,
    TimeInForce,
};
use stratwright_live::{
    OrderState, Snapshot, Venue, VenueError,
    exec::{self, ExecConfig, ExecMsg, ExecStats, Pending},
};
use tokio::{
    sync::mpsc,
    time::{Instant, sleep},
};

/// What the venue does with one `execute` call.
#[derive(Debug, Clone)]
enum Then {
    Ok,
    Err(VenueError),
    /// Answers after a while.
    After(Duration, Box<Then>),
    /// Never answers.
    Hang,
}

/// What `order_state` answers, in turn, for one order.
type Answers = VecDeque<Result<Option<OrderState>, VenueError>>;

/// Plays `execute` calls from a script (then `Ok`), and `order_state`
/// calls from a script per order (then "never seen"), recording when each
/// call came, in milliseconds from the start.
struct Mock {
    t0: Instant,
    execute: Mutex<VecDeque<Then>>,
    states: Mutex<BTreeMap<ClientOrderId, Answers>>,
    calls: Mutex<Vec<(u64, &'static str)>>,
    state_calls: Mutex<Vec<(u64, ClientOrderId)>>,
}

impl Mock {
    fn new(script: Vec<Then>) -> Self {
        Self {
            t0: Instant::now(),
            execute: Mutex::new(script.into()),
            states: Mutex::default(),
            calls: Mutex::default(),
            state_calls: Mutex::default(),
        }
    }

    fn states(
        self,
        cid: ClientOrderId,
        answers: Vec<Result<Option<OrderState>, VenueError>>,
    ) -> Self {
        self.states.lock().unwrap().insert(cid, answers.into());
        self
    }

    fn ms(&self) -> u64 {
        u64::try_from(self.t0.elapsed().as_millis()).unwrap()
    }

    fn calls(&self) -> Vec<(u64, &'static str)> {
        self.calls.lock().unwrap().clone()
    }

    fn state_calls(&self, cid: ClientOrderId) -> Vec<u64> {
        let calls = self.state_calls.lock().unwrap();
        calls
            .iter()
            .filter(|(_, c)| *c == cid)
            .map(|(t, _)| *t)
            .collect()
    }
}

fn kind(cmd: &Command) -> &'static str {
    match cmd {
        Command::Submit { .. } => "submit",
        Command::SubmitCombo { .. } => "combo",
        Command::Cancel { .. } => "cancel",
        Command::Replace { .. } => "replace",
        Command::Register { .. } => "register",
        Command::Subscribe { .. } => "subscribe",
        _ => "other",
    }
}

impl Venue for Mock {
    async fn execute(&self, cmd: &Command) -> Result<(), VenueError> {
        self.calls.lock().unwrap().push((self.ms(), kind(cmd)));
        let mut then = self.execute.lock().unwrap().pop_front().unwrap_or(Then::Ok);
        loop {
            match then {
                Then::Ok => return Ok(()),
                Then::Err(e) => return Err(e),
                Then::Hang => std::future::pending::<()>().await,
                Then::After(d, next) => {
                    sleep(d).await;
                    then = *next;
                }
            }
        }
    }

    async fn answer(&self, _req: &DataRequest) -> DataPayload {
        unreachable!("the execution actor asks for no data")
    }

    async fn snapshot(&self) -> Result<Snapshot, VenueError> {
        Ok(Snapshot::default())
    }

    async fn order_state(&self, cid: ClientOrderId) -> Result<Option<OrderState>, VenueError> {
        self.state_calls.lock().unwrap().push((self.ms(), cid));
        let mut states = self.states.lock().unwrap();
        states
            .get_mut(&cid)
            .and_then(VecDeque::pop_front)
            .unwrap_or(Ok(None))
    }
}

/// A running actor.
struct Exec {
    tx: mpsc::UnboundedSender<ExecMsg>,
    reports: mpsc::UnboundedReceiver<EventKind>,
    kill: Arc<AtomicBool>,
    stats: Arc<ExecStats>,
    venue: Arc<Mock>,
}

impl Exec {
    fn start(venue: Mock, cfg: ExecConfig) -> Self {
        let venue = Arc::new(venue);
        let (tx, rx) = mpsc::unbounded_channel();
        let (rtx, reports) = mpsc::unbounded_channel();
        let kill = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(ExecStats::default());
        tokio::spawn(exec::run(
            venue.clone(),
            cfg,
            rx,
            rtx,
            kill.clone(),
            stats.clone(),
        ));
        Self {
            tx,
            reports,
            kill,
            stats,
            venue,
        }
    }

    fn send(&self, cmd: Command) {
        self.tx.send(ExecMsg::Cmd(cmd)).unwrap();
    }

    /// Lets `ms` of (paused) time pass, then the reports so far.
    async fn after(&mut self, ms: u64) -> Vec<(ClientOrderId, OrderUpdate)> {
        sleep(Duration::from_millis(ms)).await;
        let mut out = vec![];
        while let Ok(ev) = self.reports.try_recv() {
            let EventKind::Order(OrderEvent { cid, update }) = ev else {
                panic!("not an order report: {ev:?}");
            };
            out.push((cid, update));
        }
        out
    }
}

fn cfg() -> ExecConfig {
    ExecConfig {
        per_minute: 60_000,
        burst: 1_000,
        submit_timeout: Duration::from_secs(10),
        cancel_timeout: Duration::from_secs(1),
        max_retries: 2,
        backoff: Duration::from_millis(100),
    }
}

fn cid(n: u128) -> ClientOrderId {
    ClientOrderId::from_random_bits(n)
}

const S: StrategyId = StrategyId(0);

fn intent() -> OrderIntent {
    OrderIntent {
        sym: SymbolId(0),
        side: Side::Buy,
        qty: Qty(dec!(1)),
        kind: OrderKind::Market,
        tif: TimeInForce::Day,
        extended_hours: false,
        position_intent: None,
    }
}

fn submit(n: u128) -> Command {
    Command::Submit {
        strategy: S,
        cid: cid(n),
        intent: intent(),
    }
}

fn cancel(n: u128) -> Command {
    Command::Cancel {
        strategy: S,
        cid: cid(n),
    }
}

fn replace(n: u128, new: u128) -> Command {
    Command::Replace {
        strategy: S,
        cid: cid(n),
        new_cid: cid(new),
        qty: Qty(dec!(2)),
        kind: OrderKind::Market,
    }
}

fn combo(legs: &[u128]) -> Command {
    Command::SubmitCombo {
        strategy: S,
        combo: cid(legs[0]),
        legs: legs.iter().map(|n| (cid(*n), intent())).collect(),
        units: Qty(dec!(1)),
        net_limit: None,
        tif: TimeInForce::Day,
    }
}

fn working(updates: Vec<OrderUpdate>, open: bool) -> Result<Option<OrderState>, VenueError> {
    Ok(Some(OrderState { updates, open }))
}

fn never_reached() -> OrderUpdate {
    OrderUpdate::Rejected(RejectReason::Other("never reached the venue".into()))
}

/// The burst goes at once, then one call per 1/rate; a call after a pause
/// waits only for what is missing of its token.
#[tokio::test(start_paused = true)]
async fn calls_keep_to_the_rate_after_the_burst() {
    let mut x = Exec::start(
        Mock::new(vec![]),
        ExecConfig {
            per_minute: 120,
            burst: 2,
            ..cfg()
        },
    );
    for n in 1..=5 {
        x.send(submit(n));
    }
    assert_eq!(x.after(1_750).await, vec![]);
    let at: Vec<u64> = x.venue.calls().iter().map(|c| c.0).collect();
    assert_eq!(at, [0, 0, 500, 1_000, 1_500]);
    // 250 ms after the last call, half a token has come back: the next
    // waits the other 250 ms.
    x.send(submit(6));
    x.after(1_000).await;
    assert_eq!(x.venue.calls().last().unwrap().0, 2_000);
    assert_eq!(x.stats.calls.load(Relaxed), 6);
}

/// A 429 is retried after 100, then 200 ms; past the retries the order is
/// refused as rate limited.
#[tokio::test(start_paused = true)]
async fn a_rate_limited_call_is_retried_with_backoff_then_refused() {
    let limited = || Then::Err(VenueError::RateLimited);
    let mut x = Exec::start(
        Mock::new(vec![
            limited(),
            limited(),
            Then::Ok,
            limited(),
            limited(),
            limited(),
        ]),
        cfg(),
    );
    x.send(submit(1));
    assert_eq!(x.after(1_000).await, vec![], "the third try took it");
    assert_eq!(
        x.venue.calls(),
        [(0, "submit"), (100, "submit"), (300, "submit")]
    );
    assert_eq!(x.stats.rate_limited.load(Relaxed), 2);

    x.send(submit(2));
    let reports = x.after(1_000).await;
    assert_eq!(
        reports,
        [(cid(2), OrderUpdate::Rejected(RejectReason::RateLimited))]
    );
    let at: Vec<u64> = x.venue.calls()[3..].iter().map(|c| c.0).collect();
    assert_eq!(at, [1_000, 1_100, 1_300], "two retries, no more");
    assert_eq!(x.stats.rate_limited.load(Relaxed), 5);
    assert_eq!(x.stats.calls.load(Relaxed), 6);
}

/// A refusal comes back as the report the engine waits for: every leg of a
/// combo, and `CancelRejected` / `ReplaceRejected` for the old order.
#[tokio::test(start_paused = true)]
async fn each_kind_of_refusal_is_reported_as_the_engine_expects() {
    let no = || Then::Err(VenueError::Rejected(RejectReason::MarketClosed));
    let mut x = Exec::start(Mock::new(vec![no(), no(), no(), no()]), cfg());
    x.send(submit(1));
    x.send(combo(&[2, 3]));
    x.send(cancel(4));
    x.send(replace(5, 6));
    let closed = OrderUpdate::Rejected(RejectReason::MarketClosed);
    assert_eq!(
        x.after(100).await,
        [
            (cid(1), closed.clone()),
            (cid(2), closed.clone()),
            (cid(3), closed),
            (cid(4), OrderUpdate::CancelRejected),
            (cid(5), OrderUpdate::ReplaceRejected),
        ]
    );
    assert_eq!(x.stats.rejected.load(Relaxed), 4);
    assert_eq!(x.stats.unknown_outcome.load(Relaxed), 0);
}

/// With the kill switch on, nothing new reaches the venue; a cancel still
/// does.
#[tokio::test(start_paused = true)]
async fn the_kill_switch_refuses_new_orders_but_not_cancels() {
    let mut x = Exec::start(Mock::new(vec![]), cfg());
    x.kill.store(true, Relaxed);
    x.send(submit(1));
    x.send(combo(&[2, 3]));
    x.send(replace(4, 5));
    x.send(cancel(6));
    let killed = OrderUpdate::Rejected(RejectReason::Risk("kill switch".into()));
    assert_eq!(
        x.after(100).await,
        [
            (cid(1), killed.clone()),
            (cid(2), killed.clone()),
            (cid(3), killed),
            (cid(4), OrderUpdate::ReplaceRejected),
        ]
    );
    assert_eq!(x.venue.calls(), [(0, "cancel")]);
    assert_eq!(x.stats.refused_killed.load(Relaxed), 3);
}

/// Registrations and subscriptions take no token and no timeout; a failed
/// one is counted, not reported.
#[tokio::test(start_paused = true)]
async fn registrations_take_no_token() {
    let mut x = Exec::start(
        Mock::new(vec![
            Then::Err(VenueError::Transient("down".into())),
            Then::Ok,
        ]),
        ExecConfig {
            per_minute: 60,
            burst: 1,
            ..cfg()
        },
    );
    x.send(Command::Register {
        sym: SymbolId(0),
        instrument: Instrument::with_defaults(InstrumentId::equity("SPY")),
    });
    x.send(Command::Subscribe { sym: SymbolId(0) });
    x.send(submit(1));
    assert_eq!(x.after(100).await, vec![]);
    assert_eq!(
        x.venue.calls(),
        [(0, "register"), (0, "subscribe"), (0, "submit")]
    );
    assert_eq!(x.stats.subscribe_failures.load(Relaxed), 1);
    assert_eq!(x.stats.calls.load(Relaxed), 1);
}

/// A cancel gets the cancel timeout (1 s here), a submit the submit timeout
/// (10 s): a 2 s answer is in time for one and not the other. A cancel
/// whose outcome is unknown is asked about once: an order the venue never
/// saw needs no report.
#[tokio::test(start_paused = true)]
async fn each_kind_of_call_has_its_own_timeout() {
    let slow = || Then::After(Duration::from_secs(2), Box::new(Then::Ok));
    let mut x = Exec::start(Mock::new(vec![slow(), slow()]), cfg());
    x.send(submit(1));
    x.send(cancel(2));
    assert_eq!(x.after(10_000).await, vec![]);
    assert_eq!(x.venue.calls(), [(0, "submit"), (2_000, "cancel")]);
    assert_eq!(x.stats.unknown_outcome.load(Relaxed), 1, "the cancel only");
    assert_eq!(x.venue.state_calls(cid(2)), [3_100]);
    assert_eq!(x.venue.state_calls(cid(1)), Vec::<u64>::new());
}

/// A submit that timed out is asked about after 100, 200, 400 ms of
/// backoff: "never seen" is final only after every try.
#[tokio::test(start_paused = true)]
async fn a_submit_never_seen_after_every_try_is_refused() {
    let mut x = Exec::start(Mock::new(vec![Then::Hang]), cfg());
    x.send(submit(1));
    assert_eq!(x.after(20_000).await, [(cid(1), never_reached())]);
    assert_eq!(x.venue.state_calls(cid(1)), [10_100, 10_300, 10_700]);
    assert_eq!(x.stats.unknown_outcome.load(Relaxed), 1);
    assert_eq!(x.stats.unresolved.load(Relaxed), 0);
}

/// A submit that lands late is found on a later try, and what the venue
/// says of it is reported.
#[tokio::test(start_paused = true)]
async fn a_submit_that_landed_late_is_reported_as_it_stands() {
    let filled = OrderUpdate::Accepted;
    let mut x = Exec::start(
        Mock::new(vec![Then::Err(VenueError::Transient("502".into()))])
            .states(cid(1), vec![Ok(None), working(vec![filled.clone()], true)]),
        cfg(),
    );
    x.send(submit(1));
    assert_eq!(x.after(5_000).await, [(cid(1), filled)]);
    assert_eq!(
        x.venue.state_calls(cid(1)),
        [100, 300],
        "found on the second try"
    );
}

/// No answer at all from `order_state`: unresolved, reported to no one (the
/// reconciler is the last line).
#[tokio::test(start_paused = true)]
async fn an_order_whose_state_cannot_be_learned_is_unresolved() {
    let down = || Err(VenueError::Transient("down".into()));
    let mut x = Exec::start(
        Mock::new(vec![Then::Err(VenueError::Timeout)])
            .states(cid(1), vec![down(), down(), down()]),
        cfg(),
    );
    x.send(submit(1));
    assert_eq!(x.after(5_000).await, vec![]);
    assert_eq!(x.venue.state_calls(cid(1)).len(), 3);
    assert_eq!(x.stats.unresolved.load(Relaxed), 1);
}

/// Every leg of a combo whose outcome is unknown is resynced.
#[tokio::test(start_paused = true)]
async fn a_combo_with_an_unknown_outcome_resyncs_every_leg() {
    let mut x = Exec::start(
        Mock::new(vec![Then::Err(VenueError::Timeout)])
            .states(cid(2), vec![working(vec![OrderUpdate::Accepted], true)]),
        cfg(),
    );
    x.send(combo(&[1, 2]));
    let mut reports = x.after(5_000).await;
    reports.sort_by_key(|r| r.0);
    let mut want = vec![(cid(1), never_reached()), (cid(2), OrderUpdate::Accepted)];
    want.sort_by_key(|r| r.0);
    assert_eq!(reports, want);
}

/// A cancel with an unknown outcome: if the order still works, the cancel
/// failed; if it has stopped, what the venue says of it is all.
#[tokio::test(start_paused = true)]
async fn a_cancel_with_an_unknown_outcome_fails_only_if_the_order_still_works() {
    let mut x = Exec::start(
        Mock::new(vec![
            Then::Err(VenueError::Timeout),
            Then::Err(VenueError::Timeout),
        ])
        .states(cid(1), vec![working(vec![OrderUpdate::Accepted], true)])
        .states(cid(2), vec![working(vec![OrderUpdate::Canceled], false)]),
        cfg(),
    );
    x.send(cancel(1));
    x.send(cancel(2));
    let reports = x.after(5_000).await;
    assert_eq!(
        reports,
        [
            (cid(1), OrderUpdate::Accepted),
            (cid(1), OrderUpdate::CancelRejected),
            (cid(2), OrderUpdate::Canceled),
        ]
    );
}

/// A replace with an unknown outcome: the old order still working means
/// the replace failed, unless the new one exists too (the venue is
/// mid-replace). The new id is resynced as a submit.
#[tokio::test(start_paused = true)]
async fn a_replace_with_an_unknown_outcome_fails_only_if_the_new_order_never_appeared() {
    let accepted = || working(vec![OrderUpdate::Accepted], true);
    // The old order works and the new one never appeared: failed, and the
    // new id was never seen.
    let mut x = Exec::start(
        Mock::new(vec![Then::Err(VenueError::Timeout)]).states(cid(1), vec![accepted()]),
        cfg(),
    );
    x.send(replace(1, 2));
    assert_eq!(
        x.after(10_000).await,
        [
            (cid(1), OrderUpdate::Accepted),
            (cid(1), OrderUpdate::ReplaceRejected),
            (cid(2), never_reached()),
        ]
    );
    // Mid-replace: both work. Nothing failed.
    let mut x = Exec::start(
        Mock::new(vec![Then::Err(VenueError::Timeout)])
            .states(cid(1), vec![accepted()])
            .states(cid(2), vec![accepted(), accepted()]),
        cfg(),
    );
    x.send(replace(1, 2));
    assert_eq!(
        x.after(10_000).await,
        [
            (cid(1), OrderUpdate::Accepted),
            (cid(2), OrderUpdate::Accepted)
        ]
    );
    // The old order has stopped: whatever happened, it is not working, so
    // there is nothing to refuse.
    let mut x = Exec::start(
        Mock::new(vec![Then::Err(VenueError::Timeout)])
            .states(cid(1), vec![working(vec![OrderUpdate::Canceled], false)]),
        cfg(),
    );
    x.send(replace(1, 2));
    assert_eq!(
        x.after(10_000).await,
        [(cid(1), OrderUpdate::Canceled), (cid(2), never_reached())]
    );
}

/// A resync asked for directly (after a restart) reports what is there,
/// with no order call.
#[tokio::test(start_paused = true)]
async fn a_resync_asked_for_reports_the_order_as_it_stands() {
    let mut x = Exec::start(
        Mock::new(vec![]).states(cid(1), vec![working(vec![OrderUpdate::Accepted], true)]),
        cfg(),
    );
    x.tx.send(ExecMsg::Resync(cid(1), Pending::New)).unwrap();
    assert_eq!(x.after(1_000).await, [(cid(1), OrderUpdate::Accepted)]);
    assert_eq!(x.venue.calls(), vec![]);
    assert_eq!(x.stats.calls.load(Relaxed), 0);
}
