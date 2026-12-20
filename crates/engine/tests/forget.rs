//! Closed orders are forgotten once their last update is
//! `EngineConfig::forget_closed_after` old: on engine time, so a live run,
//! its replay and a restore forget alike.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use rust_decimal_macros::dec;
use stratwright_core::{
    ClientOrderId, Event, EventKind, Instrument, InstrumentId, Instruments, Money, OrderEvent,
    OrderIntent, OrderKind, OrderStatus, OrderUpdate, Price, Qty, Quote, Side, SymbolId,
    TimeInForce, Timestamp, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};

const SPY: SymbolId = SymbolId(0);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// What the strategy saw of an order: when, and its status then.
type Seen = Arc<Mutex<Vec<(Timestamp, Option<OrderStatus>)>>>;

/// Buys on each of the first `orders` quotes; on every order event and
/// timer, records what `ctx.order` says of the first order. A timer tagged
/// 1 replaces the first order.
struct Buyer {
    orders: usize,
    placed: Vec<ClientOrderId>,
    seen: Seen,
    timers_at: Vec<(Timestamp, u64)>,
}

impl Buyer {
    fn look(&self, ctx: &Ctx<'_>) {
        if let Some(&cid) = self.placed.first() {
            self.seen
                .lock()
                .unwrap()
                .push((ctx.now(), ctx.order(cid).map(|o| o.status())));
        }
    }
}

impl Strategy for Buyer {
    fn name(&self) -> &str {
        "buyer"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        for &(at, tag) in &self.timers_at {
            ctx.schedule(at, tag);
        }
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Quote(_) if self.placed.len() < self.orders => {
                let cid = ctx.submit(OrderIntent {
                    sym: SPY,
                    side: Side::Buy,
                    qty: Qty(dec!(2)),
                    kind: OrderKind::Limit {
                        limit: Price(dec!(100)),
                    },
                    tif: TimeInForce::Gtc,
                    extended_hours: false,
                    position_intent: None,
                });
                self.placed.push(cid);
            }
            EventKind::Timer(te) if te.timer.tag == 1 => {
                let new = ctx.replace(
                    self.placed[0],
                    Qty(dec!(3)),
                    OrderKind::Limit {
                        limit: Price(dec!(101)),
                    },
                );
                self.placed.push(new);
            }
            EventKind::Order(_) | EventKind::Timer(_) => self.look(ctx),
            _ => {}
        }
    }
    fn save(&self) -> Option<String> {
        let ids: Vec<String> = self.placed.iter().map(ToString::to_string).collect();
        Some(ids.join(","))
    }
    fn load(&mut self, state: &str) {
        self.placed = state
            .split(',')
            .filter(|s| !s.is_empty())
            .map(|s| s.parse().unwrap())
            .collect();
    }
}

fn t(h: f64) -> Timestamp {
    Timestamp::from_nanos(1_790_000_000_000_000_000 + (h * 3600e9) as i64)
}

fn engine(
    forget: Option<Duration>,
    orders: usize,
    timers_at: Vec<(Timestamp, u64)>,
) -> (Engine, Seen) {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
    cfg.forget_closed_after = forget;
    cfg.seed = 3;
    let mut e = Engine::new(cfg, inst);
    let seen = Seen::default();
    e.add_strategy(Box::new(Buyer {
        orders,
        placed: vec![],
        seen: seen.clone(),
        timers_at,
    }))
    .unwrap();
    e.start(t(0.0)).unwrap();
    (e, seen)
}

fn quote(e: &mut Engine, at: Timestamp) {
    let q = Quote {
        sym: SPY,
        bid: 99.0,
        ask: 100.0,
        bid_size: 1.0,
        ask_size: 1.0,
    };
    e.advance_to(at).unwrap();
    e.step(&Event::new(at, EventKind::Quote(q))).unwrap();
}

fn report(e: &mut Engine, at: Timestamp, cid: ClientOrderId, update: OrderUpdate) {
    e.advance_to(at).unwrap();
    e.step(&Event::new(
        at,
        EventKind::Order(OrderEvent { cid, update }),
    ))
    .unwrap();
}

fn fill(qty: rust_decimal::Decimal) -> OrderUpdate {
    OrderUpdate::Fill {
        cum_qty: Qty(qty),
        avg_px: Price(dec!(100)),
        cum_fee: Money::ZERO,
    }
}

fn cids(e: &Engine) -> Vec<ClientOrderId> {
    e.orders().map(|o| o.cid).collect()
}

#[test]
fn a_closed_order_is_forgotten_once_its_last_update_is_the_window_old() {
    let (mut e, seen) = engine(Some(DAY), 2, vec![]);
    quote(&mut e, t(0.5));
    quote(&mut e, t(0.6));
    let (filled, open) = (cids(&e)[0], cids(&e)[1]);
    report(&mut e, t(1.0), filled, OrderUpdate::Accepted);
    report(&mut e, t(1.0), open, OrderUpdate::Accepted);
    report(&mut e, t(2.0), filled, fill(dec!(2)));
    // In its own callback the order that just closed is there.
    assert_eq!(
        seen.lock().unwrap().last(),
        Some(&(t(2.0), Some(OrderStatus::Filled)))
    );
    let spy = e.ledger().qty(SPY);
    assert_eq!(spy, Qty(dec!(2)));

    // A nanosecond short of a day after its fill: still there.
    let almost = t(26.0).saturating_sub(Duration::from_nanos(1));
    quote(&mut e, almost);
    assert_eq!(cids(&e), vec![filled, open]);
    assert_eq!(e.stats().forgotten_orders, 0);
    // A day after: forgotten. The open one, older, never is.
    quote(&mut e, t(26.0));
    assert_eq!(cids(&e), vec![open]);
    assert!(e.order(filled).is_none());
    assert_eq!(e.stats().forgotten_orders, 1);
    assert_eq!(e.ledger().qty(SPY), spy, "its fill stays booked");
    quote(&mut e, t(500.0));
    assert_eq!(cids(&e), vec![open]);
    assert_eq!(e.order(open).unwrap().status(), OrderStatus::Accepted);

    // A report for it now is one for an unknown order.
    report(&mut e, t(501.0), filled, fill(dec!(2)));
    assert_eq!(e.stats().unknown_order_events, 1);
    assert_eq!(e.ledger().qty(SPY), spy);
}

#[test]
fn a_late_fill_starts_the_window_again() {
    let (mut e, _) = engine(Some(DAY), 1, vec![]);
    quote(&mut e, t(0.5));
    let cid = cids(&e)[0];
    report(&mut e, t(1.0), cid, OrderUpdate::Accepted);
    report(&mut e, t(2.0), cid, OrderUpdate::Canceled);
    // The fill that raced the cancel arrives late, and is booked.
    report(&mut e, t(20.0), cid, fill(dec!(1)));
    assert_eq!(e.stats().late_fills, 1);
    assert_eq!(e.ledger().qty(SPY), Qty(dec!(1)));
    // A day after the cancel, but not after the late fill: kept.
    quote(&mut e, t(30.0));
    assert!(e.order(cid).is_some());
    quote(&mut e, t(44.0));
    assert!(e.order(cid).is_none());
    assert_eq!(e.stats().forgotten_orders, 1);
}

#[test]
fn every_kind_of_closed_order_is_forgotten_and_none_keeps_them_all() {
    let run = |forget: Option<Duration>| {
        let (mut e, _) = engine(forget, 4, vec![]);
        for k in 0..4 {
            quote(&mut e, t(0.1 * f64::from(k + 1)));
        }
        let c = cids(&e);
        // The last is rejected before it is ever accepted.
        for &cid in &c[..3] {
            report(&mut e, t(1.0), cid, OrderUpdate::Accepted);
        }
        report(&mut e, t(2.0), c[0], fill(dec!(2)));
        report(&mut e, t(2.0), c[1], OrderUpdate::Canceled);
        report(&mut e, t(2.0), c[2], OrderUpdate::Expired);
        report(
            &mut e,
            t(2.0),
            c[3],
            OrderUpdate::Rejected(stratwright_core::RejectReason::Other("venue".into())),
        );
        assert_eq!(e.stats().invalid_order_updates, 0);
        quote(&mut e, t(100.0));
        e
    };
    let e = run(Some(DAY));
    let left: Vec<_> = e.orders().map(|o| o.status()).collect();
    assert_eq!(left, vec![], "{:?}", e.stats());
    assert_eq!(e.stats().forgotten_orders, 4);
    let e = run(None);
    assert_eq!(e.orders().count(), 4);
    assert_eq!(e.stats().forgotten_orders, 0);
}

#[test]
fn a_replaced_order_and_its_replacement_are_forgotten_each_on_its_own_time() {
    let (mut e, _) = engine(Some(DAY), 1, vec![(t(1.5), 1)]);
    quote(&mut e, t(0.5));
    let old = cids(&e)[0];
    report(&mut e, t(1.0), old, OrderUpdate::Accepted);
    e.advance_to(t(1.6)).unwrap();
    let new = cids(&e)[1];
    assert_eq!(e.order(new).unwrap().replaces, Some(old));
    report(&mut e, t(2.0), old, OrderUpdate::Replaced { new_cid: new });
    report(&mut e, t(2.0), new, OrderUpdate::Accepted);
    report(&mut e, t(5.0), new, fill(dec!(3)));
    assert_eq!(e.order(old).unwrap().status(), OrderStatus::Replaced);
    quote(&mut e, t(26.0));
    assert_eq!(cids(&e), vec![new], "the replaced one first");
    quote(&mut e, t(29.0));
    assert_eq!(cids(&e), vec![]);
    assert_eq!(e.ledger().qty(SPY), Qty(dec!(3)));
}

#[test]
fn a_timer_sees_the_orders_as_of_its_own_instant() {
    // Timers just before and just after the fill's day is up.
    let before = t(26.0).saturating_sub(Duration::from_secs(1));
    let after = t(26.0).saturating_add(Duration::from_secs(1));
    let (mut e, seen) = engine(Some(DAY), 1, vec![(before, 0), (after, 0)]);
    quote(&mut e, t(0.5));
    let cid = cids(&e)[0];
    report(&mut e, t(1.0), cid, OrderUpdate::Accepted);
    report(&mut e, t(2.0), cid, fill(dec!(2)));
    // One jump far past both: each timer sees its own instant's books.
    e.advance_to(t(40.0)).unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        seen[seen.len() - 2..],
        [(before, Some(OrderStatus::Filled)), (after, None)]
    );
    assert!(e.order(cid).is_none());
}

#[test]
fn a_restored_engine_forgets_what_the_original_does_when_it_does() {
    let (mut live, _) = engine(Some(DAY), 3, vec![]);
    for k in 0..3 {
        quote(&mut live, t(0.1 * f64::from(k + 1)));
    }
    let c = cids(&live);
    for &cid in &c {
        report(&mut live, t(1.0), cid, OrderUpdate::Accepted);
    }
    for (k, &cid) in c.iter().enumerate() {
        report(&mut live, t(2.0 + k as f64), cid, fill(dec!(2)));
    }
    let snap = live.snapshot();
    let (mut restored, _) = {
        let mut inst = Instruments::new();
        inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
        cfg.seed = 3;
        let mut e = Engine::new(cfg, inst);
        let seen = Seen::default();
        e.add_strategy(Box::new(Buyer {
            orders: 3,
            placed: vec![],
            seen: seen.clone(),
            timers_at: vec![],
        }))
        .unwrap();
        (e, seen)
    };
    restored.restore(snap).unwrap();
    for h in [26.0, 26.5, 27.0, 28.0, 29.0] {
        quote(&mut live, t(h));
        quote(&mut restored, t(h));
        assert_eq!(cids(&restored), cids(&live), "at hour {h}");
        assert_eq!(restored.snapshot(), live.snapshot(), "at hour {h}");
    }
    assert_eq!(live.stats().forgotten_orders, 3);
}

#[cfg(feature = "serde")]
#[test]
fn the_count_is_left_out_of_a_snapshot_until_something_is_forgotten() {
    let (mut e, _) = engine(Some(DAY), 1, vec![]);
    quote(&mut e, t(0.5));
    let cid = cids(&e)[0];
    report(&mut e, t(1.0), cid, OrderUpdate::Accepted);
    report(&mut e, t(2.0), cid, fill(dec!(2)));
    let before = serde_json::to_string(&e.snapshot()).unwrap();
    assert!(!before.contains("forgotten_orders"), "unchanged text");
    let back: stratwright_engine::EngineSnapshot = serde_json::from_str(&before).unwrap();
    assert_eq!(back, e.snapshot());
    quote(&mut e, t(30.0));
    let after = serde_json::to_string(&e.snapshot()).unwrap();
    assert!(after.contains("\"forgotten_orders\":1"), "{after}");
    let back: stratwright_engine::EngineSnapshot = serde_json::from_str(&after).unwrap();
    assert_eq!(back, e.snapshot());
}

#[test]
fn closed_orders_are_kept_a_day_by_default() {
    let cfg = EngineConfig::new(VenueCapabilities::permissive(), Money::ZERO);
    assert_eq!(cfg.forget_closed_after, Some(DAY));
}
