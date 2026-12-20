//! The conformance kit every venue must pass: SimBroker (through
//! [`SimVenue`]) here, the Alpaca adapter against a mock Alpaca in
//! `stratwright-alpaca`'s tests.
//!
//! A venue under test comes with a [`Harness`] that can move its market
//! and break its connection. [`run_all`] runs every scenario:
//!
//! | scenario | checks |
//! |---|---|
//! | [`submit_ack_fill`] | a market order is acknowledged and filled at the touch |
//! | [`partial_fill_then_cancel`] | cumulative partial fills; cancel; state after |
//! | [`replace_with_fresh_id`] | the old id reports `Replaced`, the new one works |
//! | [`reject`] | an off-tick price is refused, by the call or a report |
//! | [`duplicate_id`] | a reused client id is refused as a duplicate |
//! | [`reconnect_with_replay`] | a fill missed while disconnected arrives after |
//! | [`crash_recovery`] | a fresh adapter finds and cancels an order by its id |

use std::{future::Future, sync::Arc, time::Duration};

use rust_decimal::Decimal;
use stratwright_core::{
    ClientOrderId, Command, EventKind, Instrument, InstrumentId, Instruments, OrderIntent,
    OrderKind, OrderUpdate, Price, Qty, Quote, RejectReason, Side, StrategyId, SymbolId,
    TimeInForce, VenueCapabilities,
};
pub use stratwright_live::SimVenue;
use stratwright_live::{Clock, OrderState, Venue, VenueError};
use tokio::{sync::mpsc, time::timeout};

/// The one instrument every scenario trades.
pub const SPY: SymbolId = SymbolId(0);

pub fn instruments() -> Instruments {
    let mut i = Instruments::new();
    i.intern(Instrument {
        tick: Price(Decimal::new(1, 2)),
        ..Instrument::with_defaults(InstrumentId::equity("SPY"))
    });
    i
}

/// A venue under test, and the levers the kit pulls.
pub trait Harness: Send {
    type V: Venue;
    /// The time in force the scenarios' orders carry: DAY suits an equity
    /// venue; a crypto-only venue may have none.
    const TIF: TimeInForce = TimeInForce::Day;
    fn venue(&self) -> Arc<Self::V>;
    fn reports(&mut self) -> &mut mpsc::UnboundedReceiver<EventKind>;
    /// SPY's quote. Resting orders may fill against it, up to `size`.
    fn quote(&mut self, bid: f64, ask: f64, size: f64) -> impl Future<Output = ()> + Send;
    /// Severs the report stream: reports meanwhile are lost.
    fn disconnect(&mut self) -> impl Future<Output = ()> + Send;
    /// Restores it; the adapter must recover what it missed.
    fn reconnect(&mut self) -> impl Future<Output = ()> + Send;
    /// Replaces the adapter with a fresh one over the same account, as
    /// after a crash.
    fn restart(&mut self) -> impl Future<Output = ()> + Send;
}

static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// A fresh, unique client id.
pub fn cid() -> ClientOrderId {
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    ClientOrderId::from_random_bits(u128::from(n) << 64 | 0x5157)
}

fn dec(x: &str) -> Decimal {
    x.parse().expect("decimal literal")
}

pub fn limit(side: Side, qty: &str, px: &str) -> OrderIntent {
    OrderIntent {
        sym: SPY,
        side,
        qty: Qty(dec(qty)),
        kind: OrderKind::Limit {
            limit: Price(dec(px)),
        },
        tif: TimeInForce::Day,
        extended_hours: false,
        position_intent: None,
    }
}

pub fn market(side: Side, qty: &str) -> OrderIntent {
    OrderIntent {
        kind: OrderKind::Market,
        ..limit(side, qty, "1")
    }
}

fn submit(cid: ClientOrderId, intent: OrderIntent) -> Command {
    Command::Submit {
        strategy: StrategyId(0),
        cid,
        intent,
    }
}

fn submit_on<H: Harness>(cid: ClientOrderId, intent: OrderIntent) -> Command {
    submit(
        cid,
        OrderIntent {
            tif: H::TIF,
            ..intent
        },
    )
}

/// Reports for `cid` until `done` holds for everything seen so far.
pub async fn wait_for<H: Harness>(
    h: &mut H,
    cid: ClientOrderId,
    done: impl Fn(&[OrderUpdate]) -> bool,
) -> Result<Vec<OrderUpdate>, String> {
    let mut seen = vec![];
    let r = timeout(Duration::from_secs(20), async {
        while let Some(k) = h.reports().recv().await {
            if let EventKind::Order(o) = k
                && o.cid == cid
            {
                seen.push(o.update);
                if done(&seen) {
                    return true;
                }
            }
        }
        false
    })
    .await;
    match r {
        Ok(true) => Ok(seen),
        _ => Err(format!("{cid}: gave up waiting; saw {seen:?}")),
    }
}

fn has_fill(u: &[OrderUpdate], qty: &str) -> bool {
    u.iter()
        .any(|u| matches!(u, OrderUpdate::Fill { cum_qty, .. } if cum_qty.0 == dec(qty)))
}

fn exec_ok(r: Result<(), VenueError>, what: &str) -> Result<(), String> {
    r.map_err(|e| format!("{what}: {e}"))
}

pub async fn submit_ack_fill<H: Harness>(h: &mut H) -> Result<(), String> {
    h.quote(499.99, 500.01, 100.0).await;
    let c = cid();
    exec_ok(
        h.venue()
            .execute(&submit_on::<H>(c, market(Side::Buy, "1")))
            .await,
        "submit",
    )?;
    let u = wait_for(h, c, |u| has_fill(u, "1")).await?;
    if u.first() != Some(&OrderUpdate::Accepted) {
        return Err(format!("expected Accepted first, got {u:?}"));
    }
    match u.last() {
        Some(OrderUpdate::Fill { avg_px, .. }) if avg_px.0 == dec("500.01") => Ok(()),
        other => Err(format!("expected a fill at the ask 500.01, got {other:?}")),
    }
}

pub async fn partial_fill_then_cancel<H: Harness>(h: &mut H) -> Result<(), String> {
    h.quote(498.0, 500.0, 100.0).await;
    let c = cid();
    exec_ok(
        h.venue()
            .execute(&submit_on::<H>(c, limit(Side::Buy, "10", "499")))
            .await,
        "submit",
    )?;
    wait_for(h, c, |u| u.contains(&OrderUpdate::Accepted)).await?;
    h.quote(498.9, 499.0, 4.0).await;
    wait_for(h, c, |u| has_fill(u, "4")).await?;
    let cancel = Command::Cancel {
        strategy: StrategyId(0),
        cid: c,
    };
    exec_ok(h.venue().execute(&cancel).await, "cancel")?;
    wait_for(h, c, |u| u.contains(&OrderUpdate::Canceled)).await?;
    let s = h.venue().order_state(c).await.map_err(|e| e.to_string())?;
    match s {
        Some(OrderState {
            open: false,
            updates,
        }) if has_fill(&updates, "4") && updates.contains(&OrderUpdate::Canceled) => Ok(()),
        other => Err(format!("state after cancel: {other:?}")),
    }
}

pub async fn replace_with_fresh_id<H: Harness>(h: &mut H) -> Result<(), String> {
    h.quote(498.0, 500.0, 100.0).await;
    let (a, b) = (cid(), cid());
    exec_ok(
        h.venue()
            .execute(&submit_on::<H>(a, limit(Side::Buy, "5", "490")))
            .await,
        "submit",
    )?;
    wait_for(h, a, |u| u.contains(&OrderUpdate::Accepted)).await?;
    let rep = Command::Replace {
        strategy: StrategyId(0),
        cid: a,
        new_cid: b,
        qty: Qty(dec("5")),
        kind: OrderKind::Limit {
            limit: Price(dec("491")),
        },
    };
    exec_ok(h.venue().execute(&rep).await, "replace")?;
    wait_for(h, a, |u| u.contains(&OrderUpdate::Replaced { new_cid: b })).await?;
    let s = h.venue().order_state(b).await.map_err(|e| e.to_string())?;
    match s {
        Some(OrderState { open: true, .. }) => {}
        other => return Err(format!("replacement state: {other:?}")),
    }
    // Leave nothing working.
    let cancel = Command::Cancel {
        strategy: StrategyId(0),
        cid: b,
    };
    exec_ok(h.venue().execute(&cancel).await, "cancel")?;
    wait_for(h, b, |u| u.contains(&OrderUpdate::Canceled)).await?;
    Ok(())
}

pub async fn reject<H: Harness>(h: &mut H) -> Result<(), String> {
    let c = cid();
    match h
        .venue()
        .execute(&submit_on::<H>(c, limit(Side::Buy, "1", "450.001")))
        .await
    {
        Err(VenueError::Rejected(_)) => Ok(()),
        Ok(()) => wait_for(h, c, |u| {
            u.iter().any(|u| matches!(u, OrderUpdate::Rejected(_)))
        })
        .await
        .map(|_| ()),
        Err(e) => Err(format!("expected a rejection, got {e}")),
    }
}

pub async fn duplicate_id<H: Harness>(h: &mut H) -> Result<(), String> {
    h.quote(498.0, 500.0, 100.0).await;
    let c = cid();
    exec_ok(
        h.venue()
            .execute(&submit_on::<H>(c, limit(Side::Buy, "1", "480")))
            .await,
        "submit",
    )?;
    wait_for(h, c, |u| u.contains(&OrderUpdate::Accepted)).await?;
    let dup = h
        .venue()
        .execute(&submit_on::<H>(c, limit(Side::Buy, "1", "481")))
        .await;
    let r = match dup {
        Err(VenueError::Rejected(RejectReason::DuplicateClientId)) => Ok(()),
        Ok(()) => wait_for(h, c, |u| {
            u.contains(&OrderUpdate::Rejected(RejectReason::DuplicateClientId))
        })
        .await
        .map(|_| ()),
        Err(e) => Err(format!("expected a duplicate-id rejection, got {e}")),
    };
    let cancel = Command::Cancel {
        strategy: StrategyId(0),
        cid: c,
    };
    let _ = h.venue().execute(&cancel).await;
    r
}

pub async fn reconnect_with_replay<H: Harness>(h: &mut H) -> Result<(), String> {
    h.quote(498.0, 500.0, 100.0).await;
    let c = cid();
    exec_ok(
        h.venue()
            .execute(&submit_on::<H>(c, limit(Side::Buy, "2", "499")))
            .await,
        "submit",
    )?;
    wait_for(h, c, |u| u.contains(&OrderUpdate::Accepted)).await?;
    h.disconnect().await;
    h.quote(498.9, 499.0, 10.0).await;
    h.reconnect().await;
    wait_for(h, c, |u| has_fill(u, "2")).await.map(|_| ())
}

pub async fn crash_recovery<H: Harness>(h: &mut H) -> Result<(), String> {
    h.quote(498.0, 500.0, 100.0).await;
    let c = cid();
    exec_ok(
        h.venue()
            .execute(&submit_on::<H>(c, limit(Side::Buy, "3", "495")))
            .await,
        "submit",
    )?;
    wait_for(h, c, |u| u.contains(&OrderUpdate::Accepted)).await?;
    h.restart().await;
    match h.venue().order_state(c).await {
        Ok(Some(OrderState { open: true, .. })) => {}
        other => return Err(format!("after restart: {other:?}")),
    }
    let cancel = Command::Cancel {
        strategy: StrategyId(0),
        cid: c,
    };
    exec_ok(h.venue().execute(&cancel).await, "cancel after restart")?;
    wait_for(h, c, |u| u.contains(&OrderUpdate::Canceled))
        .await
        .map(|_| ())
}

/// Runs every scenario; returns the failures by name.
pub async fn run_all<H: Harness>(h: &mut H) -> Vec<(&'static str, String)> {
    let mut failed = vec![];
    macro_rules! go {
        ($($f:ident),*) => {$(
            if let Err(e) = $f(h).await {
                failed.push((stringify!($f), e));
            }
        )*};
    }
    go!(
        submit_ack_fill,
        partial_fill_then_cancel,
        replace_with_fresh_id,
        reject,
        duplicate_id,
        reconnect_with_replay,
        crash_recovery
    );
    failed
}

/// The harness for [`SimVenue`].
#[derive(Debug)]
pub struct SimHarness {
    pub venue: Arc<SimVenue>,
    pub rx: mpsc::UnboundedReceiver<EventKind>,
}

impl SimHarness {
    pub fn new() -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let clock = Clock::starting_at(stratwright_core::Timestamp::from_secs(1_780_000_000));
        let venue = Arc::new(SimVenue::new(
            VenueCapabilities::permissive(),
            instruments(),
            tx,
            clock,
        ));
        Self { venue, rx }
    }
}

impl Default for SimHarness {
    fn default() -> Self {
        Self::new()
    }
}

impl Harness for SimHarness {
    type V = SimVenue;
    fn venue(&self) -> Arc<SimVenue> {
        self.venue.clone()
    }
    fn reports(&mut self) -> &mut mpsc::UnboundedReceiver<EventKind> {
        &mut self.rx
    }
    async fn quote(&mut self, bid: f64, ask: f64, size: f64) {
        self.venue.market(EventKind::Quote(Quote {
            sym: SPY,
            bid,
            ask,
            bid_size: size,
            ask_size: size,
        }));
    }
    async fn disconnect(&mut self) {
        self.venue.set_connected(false);
    }
    async fn reconnect(&mut self) {
        self.venue.set_connected(true);
    }
    /// The simulated venue is the account: a restart keeps it.
    async fn restart(&mut self) {}
}
