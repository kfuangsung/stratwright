//! Engine behaviour through its public API: routing, the order lifecycle,
//! the risk gate, timers, the bus and determinism.

use std::sync::{Arc, Mutex};

use proptest::prelude::*;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    Bar, ClientOrderId, Command, DataEvent, DataPayload, DataRequest, Event, EventKind, Instrument,
    InstrumentId, Instruments, Money, OrderEvent, OrderIntent, OrderKind, OrderStatus, OrderType,
    OrderUpdate, Price, Qty, Quote, RejectReason, SessionEvent, SessionPhase, Side, SymbolId,
    TimeInForce, Timestamp, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, EngineError, RiskLimits, Strategy};

const SPY: SymbolId = SymbolId(0);
const QQQ: SymbolId = SymbolId(1);
const PUT: SymbolId = SymbolId(2);

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_700_000_000 + s)
}

type OnEvent = Box<dyn FnMut(&Event, &mut Ctx<'_>) + Send>;
type OnStart = Box<dyn FnMut(&mut Ctx<'_>) + Send>;

/// A strategy assembled from closures, recording every event it receives.
struct Script {
    name: &'static str,
    start: OnStart,
    event: OnEvent,
    seen: Arc<Mutex<Vec<Event>>>,
}

impl Strategy for Script {
    fn name(&self) -> &str {
        self.name
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        (self.start)(ctx);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        // Engine time is event time, in every callback (ADR-0004).
        assert_eq!(ctx.now(), ev.ts, "ctx.now() must equal the event's time");
        self.seen.lock().unwrap().push(ev.clone());
        (self.event)(ev, ctx);
    }
}

fn script(
    name: &'static str,
    start: impl FnMut(&mut Ctx<'_>) + Send + 'static,
    event: impl FnMut(&Event, &mut Ctx<'_>) + Send + 'static,
) -> (Box<Script>, Arc<Mutex<Vec<Event>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    (
        Box::new(Script {
            name,
            start: Box::new(start),
            event: Box::new(event),
            seen: seen.clone(),
        }),
        seen,
    )
}

fn instruments() -> Instruments {
    let mut r = Instruments::new();
    let mut tick = |id| {
        let mut i = Instrument::with_defaults(id);
        i.tick = Price(dec!(0.01));
        r.intern(i)
    };
    assert_eq!(tick(InstrumentId::equity("SPY")), SPY);
    assert_eq!(tick(InstrumentId::equity("QQQ")), QQQ);
    assert_eq!(
        tick(InstrumentId::parse_occ("SPY260116P00500000").unwrap()),
        PUT
    );
    r
}

fn config() -> EngineConfig {
    EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)))
}

fn engine_with(cfg: EngineConfig, strategies: Vec<Box<dyn Strategy>>) -> Engine {
    let mut e = Engine::new(cfg, instruments());
    for s in strategies {
        e.add_strategy(s).unwrap();
    }
    e.start(t(0)).unwrap();
    e
}

fn bar(sym: SymbolId, close: f64) -> EventKind {
    EventKind::Bar(Bar {
        sym,
        span_secs: 60,
        open: close,
        high: close,
        low: close,
        close,
        volume: 1000.0,
    })
}

fn quote(sym: SymbolId, bid: f64, ask: f64) -> EventKind {
    EventKind::Quote(Quote {
        sym,
        bid,
        ask,
        bid_size: 100.0,
        ask_size: 100.0,
    })
}

fn order_ev(cid: ClientOrderId, update: OrderUpdate) -> EventKind {
    EventKind::Order(OrderEvent { cid, update })
}

fn fill(cum: Decimal, avg: Decimal) -> OrderUpdate {
    OrderUpdate::Fill {
        cum_qty: Qty(cum),
        avg_px: Price(avg),
        cum_fee: Money::ZERO,
    }
}

fn limit_buy(sym: SymbolId, qty: Decimal, px: Decimal) -> OrderIntent {
    OrderIntent {
        sym,
        side: Side::Buy,
        qty: Qty(qty),
        kind: OrderKind::Limit { limit: Price(px) },
        tif: TimeInForce::Day,
        extended_hours: false,
        position_intent: None,
    }
}

fn submitted(cmds: &[Command]) -> Vec<ClientOrderId> {
    cmds.iter()
        .filter_map(|c| {
            if let Command::Submit { cid, .. } = c {
                Some(*cid)
            } else {
                None
            }
        })
        .collect()
}

/// A strategy that subscribes to SPY and submits `intent` on the first bar.
fn one_shot(intent: OrderIntent) -> (Box<Script>, Arc<Mutex<Vec<Event>>>) {
    let mut done = false;
    script(
        "oneshot",
        |ctx| ctx.subscribe(SPY),
        move |ev, ctx| {
            if matches!(ev.kind, EventKind::Bar(_)) && !done {
                done = true;
                ctx.submit(intent);
            }
        },
    )
}

#[test]
fn submit_ack_and_cumulative_fills_book_exactly_once() {
    let (s, seen) = one_shot(limit_buy(SPY, dec!(10), dec!(100)));
    let mut e = engine_with(config(), vec![s]);

    let cmds = e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap();
    let cid = submitted(cmds)[0];
    assert_eq!(e.order(cid).unwrap().status(), OrderStatus::PendingNew);

    e.step(&Event::new(t(2), order_ev(cid, OrderUpdate::Accepted)))
        .unwrap();
    e.step(&Event::new(t(3), order_ev(cid, fill(dec!(4), dec!(100)))))
        .unwrap();
    // The same report again, from the other source (WebSocket vs REST poll).
    e.step(&Event::new(t(3), order_ev(cid, fill(dec!(4), dec!(100)))))
        .unwrap();
    e.step(&Event::new(t(4), order_ev(cid, fill(dec!(10), dec!(101)))))
        .unwrap();

    let l = e.ledger();
    assert_eq!(l.qty(SPY), Qty(dec!(10)));
    assert_eq!(l.cash(), Money(dec!(100000) - dec!(1010)));
    assert_eq!(e.order(cid).unwrap().status(), OrderStatus::Filled);
    assert_eq!(e.stats().duplicate_order_updates, 1);
    // bar + accepted + two fills; the duplicate is swallowed.
    let order_events = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|ev| matches!(ev.kind, EventKind::Order(_)))
        .count();
    assert_eq!(order_events, 3);
}

/// Runs a one-shot strategy against `cfg` after `setup` events; returns the
/// risk rejection message, or `None` if the order went out.
fn gate(cfg: EngineConfig, intent: OrderIntent, setup: Vec<EventKind>) -> Option<String> {
    let (s, seen) = one_shot(intent);
    let mut e = engine_with(cfg, vec![s]);
    let mut now = 1;
    for k in setup {
        e.step(&Event::new(t(now), k)).unwrap();
        now += 1;
    }
    let cmds = e
        .step(&Event::new(t(now), bar(SPY, 100.0)))
        .unwrap()
        .to_vec();
    let rejected = seen.lock().unwrap().iter().find_map(|ev| match &ev.kind {
        EventKind::Order(OrderEvent {
            update: OrderUpdate::Rejected(RejectReason::Risk(m)),
            ..
        }) => Some(m.clone()),
        _ => None,
    });
    assert_eq!(
        rejected.is_some(),
        submitted(&cmds).is_empty(),
        "exactly one of: submitted, rejected"
    );
    rejected
}

#[test]
fn risk_gate_passes_a_plain_order() {
    assert_eq!(
        gate(config(), limit_buy(SPY, dec!(10), dec!(100)), vec![]),
        None
    );
}

#[test]
fn risk_gate_refuses_what_it_should() {
    let mut cfg = config();
    cfg.risk.max_order_notional = Some(Money(dec!(500)));
    assert!(
        gate(cfg, limit_buy(SPY, dec!(10), dec!(100)), vec![])
            .unwrap()
            .contains("order notional")
    );

    let mut cfg = config();
    cfg.risk.max_position_notional = Some(Money(dec!(500)));
    assert!(
        gate(cfg, limit_buy(SPY, dec!(10), dec!(100)), vec![])
            .unwrap()
            .contains("position notional")
    );

    // Market order, but the strategy fires on the bar that is its only data:
    // the bar *is* a reference, so use QQQ which has none.
    let mkt = OrderIntent {
        kind: OrderKind::Market,
        ..limit_buy(QQQ, dec!(1), dec!(1))
    };
    assert!(
        gate(config(), mkt, vec![])
            .unwrap()
            .contains("no reference price")
    );

    // 10% band around a 100.00 mark.
    assert!(
        gate(config(), limit_buy(SPY, dec!(1), dec!(111)), vec![])
            .unwrap()
            .contains("band")
    );
    assert_eq!(
        gate(config(), limit_buy(SPY, dec!(1), dec!(109)), vec![]),
        None
    );

    let rich = limit_buy(SPY, dec!(2000), dec!(100));
    assert!(gate(config(), rich, vec![]).unwrap().contains("cash"));

    let mut cfg = config();
    cfg.capabilities
        .assets
        .iter_mut()
        .for_each(|(_, a)| a.shorting = false);
    let short = OrderIntent {
        side: Side::Sell,
        ..limit_buy(SPY, dec!(1), dec!(100))
    };
    assert!(gate(cfg, short, vec![]).unwrap().contains("shorting"));

    let mut cfg = config();
    cfg.capabilities.assets.iter_mut().for_each(|(_, a)| {
        a.order_types.remove(&OrderType::Stop);
    });
    let stop = OrderIntent {
        kind: OrderKind::Stop {
            stop: Price(dec!(99)),
        },
        ..limit_buy(SPY, dec!(1), dec!(1))
    };
    assert!(gate(cfg, stop, vec![]).unwrap().contains("Stop"));

    let off_tick = limit_buy(SPY, dec!(1), dec!(100.005));
    assert!(gate(config(), off_tick, vec![]).unwrap().contains("tick"));
}

/// The band is measured from the far touch, one way: a limit may not reach
/// more than 10% through it, and one at or inside it is never refused.
#[test]
fn the_price_band_is_measured_from_the_far_touch() {
    let touch = || vec![quote(SPY, 99.0, 101.0)];
    let sell = |px: Decimal| OrderIntent {
        side: Side::Sell,
        ..limit_buy(SPY, dec!(1), px)
    };
    let band = |r: Option<String>| r.map(|m| (m.contains("band"), m));
    // Buys: up to the ask × 1.1.
    assert_eq!(
        gate(config(), limit_buy(SPY, dec!(1), dec!(111.1)), touch()),
        None
    );
    let (hit, m) = band(gate(
        config(),
        limit_buy(SPY, dec!(1), dec!(111.11)),
        touch(),
    ))
    .unwrap();
    assert!(hit && m.contains("111.11") && m.contains("from 101"), "{m}");
    // A bid far below the market reaches nothing.
    assert_eq!(
        gate(config(), limit_buy(SPY, dec!(1), dec!(50)), touch()),
        None
    );
    // Sells: down to the bid × 0.9.
    assert_eq!(gate(config(), sell(dec!(89.1)), touch()), None);
    let (hit, m) = band(gate(config(), sell(dec!(89.09)), touch())).unwrap();
    assert!(hit && m.contains("from 99"), "{m}");
    assert_eq!(gate(config(), sell(dec!(150)), touch()), None);
    // A wide market: the far touch is the reference, not the mid.
    let wide = || vec![quote(SPY, 80.0, 120.0)];
    assert_eq!(
        gate(config(), limit_buy(SPY, dec!(1), dec!(131)), wide()),
        None
    );
    assert_eq!(gate(config(), sell(dec!(73)), wide()), None);
    // No two-sided quote: the mark (here the 100.00 bar) stands in.
    let one_sided = || vec![quote(SPY, 0.0, 101.0)];
    assert_eq!(
        gate(config(), limit_buy(SPY, dec!(1), dec!(110)), one_sided()),
        None
    );
    assert!(
        band(gate(
            config(),
            limit_buy(SPY, dec!(1), dec!(110.01)),
            one_sided()
        ))
        .unwrap()
        .0
    );
    assert_eq!(
        gate(config(), limit_buy(SPY, dec!(1), dec!(50)), one_sided()),
        None
    );
    // No band: anything goes.
    let mut off = config();
    off.risk.price_band = None;
    assert_eq!(gate(off, limit_buy(SPY, dec!(1), dec!(500)), touch()), None);
}

/// Stop prices keep the two-way band around the mark.
#[test]
fn stop_prices_stay_within_the_band_around_the_mark() {
    let touch = || vec![quote(SPY, 99.0, 101.0)];
    let stop = |side: Side, stop: Decimal, limit: Option<Decimal>| OrderIntent {
        side,
        kind: match limit {
            None => OrderKind::Stop { stop: Price(stop) },
            Some(l) => OrderKind::StopLimit {
                stop: Price(stop),
                limit: Price(l),
            },
        },
        ..limit_buy(SPY, dec!(1), dec!(1))
    };
    // Mark: the 100.00 mid.
    assert_eq!(
        gate(config(), stop(Side::Buy, dec!(110), None), touch()),
        None
    );
    let m = gate(config(), stop(Side::Buy, dec!(110.01), None), touch()).unwrap();
    assert!(m.contains("band from 100"), "{m}");
    assert!(
        gate(config(), stop(Side::Sell, dec!(89.99), None), touch())
            .is_some_and(|m| m.contains("band"))
    );
    assert_eq!(
        gate(config(), stop(Side::Sell, dec!(90), None), touch()),
        None
    );
    // A stop-limit's limit too, either way.
    assert_eq!(
        gate(
            config(),
            stop(Side::Buy, dec!(105), Some(dec!(109))),
            touch()
        ),
        None
    );
    assert!(
        gate(
            config(),
            stop(Side::Buy, dec!(105), Some(dec!(111))),
            touch()
        )
        .is_some_and(|m| m.contains("band"))
    );
    assert!(
        gate(
            config(),
            stop(Side::Buy, dec!(105), Some(dec!(89))),
            touch()
        )
        .is_some_and(|m| m.contains("band"))
    );
}

#[test]
fn risk_gate_counts_open_orders_and_opposing_sides() {
    // A strategy that submits a buy then a sell on SPY on the first bar.
    let (s, seen) = script(
        "both",
        |ctx| ctx.subscribe(SPY),
        |ev, ctx| {
            if matches!(ev.kind, EventKind::Bar(_)) && ctx.open_orders().count() == 0 {
                ctx.submit(limit_buy(SPY, dec!(1), dec!(100)));
                ctx.submit(OrderIntent {
                    side: Side::Sell,
                    ..limit_buy(SPY, dec!(1), dec!(101))
                });
            }
        },
    );
    let mut e = engine_with(config(), vec![s]);
    let cmds = e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap();
    assert_eq!(submitted(cmds).len(), 1);
    let msg = seen.lock().unwrap().iter().find_map(|ev| match &ev.kind {
        EventKind::Order(OrderEvent {
            update: OrderUpdate::Rejected(r),
            ..
        }) => Some(r.to_string()),
        _ => None,
    });
    assert!(msg.unwrap().contains("opposing"));

    let mut cfg = config();
    cfg.risk.max_open_orders_per_strategy = Some(1);
    let (s, _) = script(
        "two",
        |ctx| ctx.subscribe(SPY),
        |ev, ctx| {
            if matches!(ev.kind, EventKind::Bar(_)) && ctx.open_orders().count() == 0 {
                ctx.submit(limit_buy(SPY, dec!(1), dec!(100)));
                ctx.submit(limit_buy(SPY, dec!(1), dec!(100)));
            }
        },
    );
    let mut e = engine_with(cfg, vec![s]);
    assert_eq!(
        submitted(e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap()).len(),
        1
    );
    assert_eq!(e.stats().risk_rejects, 1);
}

#[test]
fn options_are_valued_with_their_multiplier() {
    // One put at 6.00 is 600 of notional, not 6.
    let mut cfg = config();
    cfg.risk.max_order_notional = Some(Money(dec!(599)));
    let mut seen_q = false;
    let (s, seen) = script(
        "put",
        |ctx| ctx.subscribe(PUT),
        move |ev, ctx| {
            if matches!(ev.kind, EventKind::Quote(_)) && !seen_q {
                seen_q = true;
                ctx.submit(limit_buy(PUT, dec!(1), dec!(6)));
            }
        },
    );
    let mut e = engine_with(cfg, vec![s]);
    let cmds = e.step(&Event::new(t(1), quote(PUT, 5.9, 6.1))).unwrap();
    assert!(submitted(cmds).is_empty());
    assert!(seen.lock().unwrap().iter().any(|ev| matches!(
        &ev.kind,
        EventKind::Order(OrderEvent { update: OrderUpdate::Rejected(RejectReason::Risk(m)), .. }) if m.contains("600")
    )));
}

#[test]
fn halt_refuses_new_orders_and_overfill_halts() {
    let (s, _) = one_shot(limit_buy(SPY, dec!(10), dec!(100)));
    let mut e = engine_with(config(), vec![s]);
    let cid = submitted(e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap())[0];
    e.step(&Event::new(t(2), order_ev(cid, OrderUpdate::Accepted)))
        .unwrap();
    // A bad report of the whole quantity (no price) is refused, not an
    // overfill: no halt.
    e.step(&Event::new(t(3), order_ev(cid, fill(dec!(10), dec!(0)))))
        .unwrap();
    assert_eq!(e.stats().invalid_order_updates, 1);
    assert_eq!(e.halted(), None);
    let cmds = e
        .step(&Event::new(t(3), order_ev(cid, fill(dec!(11), dec!(100)))))
        .unwrap();
    assert!(
        cmds.iter()
            .any(|c| matches!(c, Command::Log { msg, .. } if msg.contains("halted")))
    );
    assert!(e.halted().is_some());
    assert_eq!(
        e.halt_kind(),
        Some(stratwright_engine::HaltKind::Automatic),
        "the engine's own halts are automatic"
    );
    assert_eq!(
        e.ledger().qty(SPY),
        Qty::ZERO,
        "the overfill was not booked"
    );

    let mut halted = config();
    halted.risk = RiskLimits::default();
    let (s, seen) = one_shot(limit_buy(SPY, dec!(1), dec!(100)));
    let mut e = engine_with(halted, vec![s]);
    e.halt("operator");
    e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap();
    assert!(seen.lock().unwrap().iter().any(|ev| matches!(
        &ev.kind,
        EventKind::Order(OrderEvent { update: OrderUpdate::Rejected(RejectReason::Risk(m)), .. }) if m.contains("halted")
    )));
}

#[test]
fn timers_fire_in_order_strictly_before_the_advance() {
    let (s, seen) = script(
        "timers",
        |ctx| {
            ctx.schedule(t(10), 10);
            ctx.schedule(t(5), 5);
            let gone = ctx.schedule(t(7), 7);
            ctx.cancel_timer(gone);
        },
        |ev, ctx| {
            // A timer scheduled in the past fires at the next advance.
            if let EventKind::Timer(te) = &ev.kind
                && te.timer.tag == 5
            {
                ctx.schedule(t(1), 1);
            }
        },
    );
    let mut e = engine_with(config(), vec![s]);
    assert_eq!(e.next_timer_at(), Some(t(5)));
    e.advance_to(t(5)).unwrap();
    assert!(
        seen.lock().unwrap().is_empty(),
        "a timer at exactly t fires after t's events"
    );
    e.advance_to(t(20)).unwrap();
    let fired: Vec<(Timestamp, u64)> = seen
        .lock()
        .unwrap()
        .iter()
        .filter_map(|ev| {
            if let EventKind::Timer(te) = &ev.kind {
                Some((ev.ts, te.timer.tag))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(fired, [(t(5), 5), (t(5), 1), (t(10), 10)]);
    assert_eq!(e.now(), t(20));
}

#[test]
fn market_data_reaches_subscribers_only_and_subscribe_is_emitted_once() {
    let (a, seen_a) = script("a", |ctx| ctx.subscribe(SPY), |_, _| {});
    let (b, seen_b) = script(
        "b",
        |ctx| {
            ctx.subscribe(SPY);
            ctx.subscribe(QQQ);
        },
        |_, _| {},
    );
    let mut e = Engine::new(config(), instruments());
    e.add_strategy(a).unwrap();
    e.add_strategy(b).unwrap();
    let cmds = e.start(t(0)).unwrap().to_vec();
    assert_eq!(
        cmds,
        [
            Command::Subscribe { sym: SPY },
            Command::Subscribe { sym: QQQ }
        ]
    );

    e.step(&Event::new(t(1), quote(QQQ, 1.0, 1.1))).unwrap();
    e.step(&Event::new(t(2), quote(SPY, 1.0, 1.1))).unwrap();
    e.step(&Event::new(
        t(3),
        EventKind::Session(SessionEvent::new(SessionPhase::Open)),
    ))
    .unwrap();
    assert_eq!(seen_a.lock().unwrap().len(), 2, "SPY quote + session");
    assert_eq!(seen_b.lock().unwrap().len(), 3);
}

#[test]
fn bus_messages_reach_everyone_but_the_sender() {
    let (a, seen_a) = script(
        "a",
        |ctx| ctx.subscribe(SPY),
        |ev, ctx| {
            if matches!(ev.kind, EventKind::Bar(_)) {
                ctx.publish(7, Arc::new("roll now"));
            }
        },
    );
    let (b, seen_b) = script("b", |_| {}, |_, _| {});
    let mut e = engine_with(config(), vec![a, b]);
    e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap();
    assert!(
        seen_a
            .lock()
            .unwrap()
            .iter()
            .all(|ev| !matches!(ev.kind, EventKind::Custom(_)))
    );
    let got = seen_b.lock().unwrap();
    let EventKind::Custom(c) = &got[0].kind else {
        panic!("expected custom, got {:?}", got[0])
    };
    assert_eq!(
        (c.topic, c.payload.downcast_ref::<&str>()),
        (7, Some(&"roll now"))
    );
    assert_eq!(got[0].ts, t(1), "delivered within the same step");
}

#[test]
fn data_replies_go_to_the_requester() {
    let (a, seen_a) = script(
        "a",
        |ctx| {
            ctx.request(DataRequest::Bars {
                sym: SPY,
                timeframe_secs: 60,
                start: t(-60),
                end: t(0),
                adjustment: None,
            });
        },
        |_, _| {},
    );
    let (b, seen_b) = script("b", |_| {}, |_, _| {});
    let mut e = Engine::new(config(), instruments());
    e.add_strategy(a).unwrap();
    e.add_strategy(b).unwrap();
    let req = match &e.start(t(0)).unwrap()[0] {
        Command::Request { req, .. } => *req,
        other => panic!("{other:?}"),
    };
    let reply = EventKind::Data(DataEvent {
        req,
        payload: Arc::new(DataPayload::Bars(vec![])),
    });
    e.step(&Event::new(t(1), reply.clone())).unwrap();
    e.step(&Event::new(t(2), reply)).unwrap(); // a second reply has no owner
    assert_eq!(seen_a.lock().unwrap().len(), 1);
    assert!(seen_b.lock().unwrap().is_empty());
    assert_eq!(e.stats().unknown_data_replies, 1);
}

#[test]
fn replace_takes_a_fresh_id_and_a_refusal_rejects_the_replacement() {
    let new_ids = Arc::new(Mutex::new(Vec::new()));
    let ids = new_ids.clone();
    let (s, seen) = script(
        "rep",
        |ctx| ctx.subscribe(SPY),
        move |ev, ctx| match &ev.kind {
            EventKind::Bar(_) if ctx.open_orders().count() == 0 => {
                ctx.submit(limit_buy(SPY, dec!(10), dec!(100)));
            }
            EventKind::Order(OrderEvent {
                cid,
                update: OrderUpdate::Accepted,
            }) if ctx.order(*cid).unwrap().replaces.is_none() => {
                let n = ctx.replace(
                    *cid,
                    Qty(dec!(10)),
                    OrderKind::Limit {
                        limit: Price(dec!(100.5)),
                    },
                );
                ids.lock().unwrap().push(n);
            }
            _ => {}
        },
    );
    let mut e = engine_with(config(), vec![s]);
    let old = submitted(e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap())[0];
    let cmds = e
        .step(&Event::new(t(2), order_ev(old, OrderUpdate::Accepted)))
        .unwrap()
        .to_vec();
    let new = new_ids.lock().unwrap()[0];
    assert_ne!(new, old);
    assert!(
        matches!(cmds[..], [Command::Replace { cid, new_cid, .. }] if cid == old && new_cid == new)
    );
    assert_eq!(e.order(old).unwrap().status(), OrderStatus::PendingReplace);

    e.step(&Event::new(
        t(3),
        order_ev(old, OrderUpdate::ReplaceRejected),
    ))
    .unwrap();
    assert_eq!(e.order(old).unwrap().status(), OrderStatus::Accepted);
    assert_eq!(e.order(new).unwrap().status(), OrderStatus::Rejected);
    assert!(seen.lock().unwrap().iter().any(|ev| matches!(
        &ev.kind, EventKind::Order(OrderEvent { cid, update: OrderUpdate::Rejected(_) }) if *cid == new
    )));
}

#[test]
fn replace_success_supersedes_the_old_order() {
    let (s, _) = script(
        "rep",
        |ctx| ctx.subscribe(SPY),
        |ev, ctx| match &ev.kind {
            EventKind::Bar(_) if ctx.open_orders().count() == 0 => {
                ctx.submit(limit_buy(SPY, dec!(10), dec!(100)));
            }
            EventKind::Order(OrderEvent {
                cid,
                update: OrderUpdate::Accepted,
            }) if ctx.order(*cid).unwrap().replaces.is_none() => {
                ctx.replace(
                    *cid,
                    Qty(dec!(5)),
                    OrderKind::Limit {
                        limit: Price(dec!(100.5)),
                    },
                );
            }
            _ => {}
        },
    );
    let mut e = engine_with(config(), vec![s]);
    let old = submitted(e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap())[0];
    let cmds = e
        .step(&Event::new(t(2), order_ev(old, OrderUpdate::Accepted)))
        .unwrap()
        .to_vec();
    let Command::Replace { new_cid, qty, .. } = cmds[0] else {
        panic!()
    };
    assert_eq!(qty, Qty(dec!(5)));
    e.step(&Event::new(
        t(3),
        order_ev(old, OrderUpdate::Replaced { new_cid }),
    ))
    .unwrap();
    e.step(&Event::new(t(3), order_ev(new_cid, OrderUpdate::Accepted)))
        .unwrap();
    assert_eq!(e.order(old).unwrap().status(), OrderStatus::Replaced);
    assert_eq!(e.order(old).unwrap().replaced_by(), Some(new_cid));
    assert_eq!(e.order(new_cid).unwrap().status(), OrderStatus::Accepted);
    // The replacement has the new terms and keeps the rest of the old.
    let (was, now) = (
        &e.order(old).unwrap().intent,
        &e.order(new_cid).unwrap().intent,
    );
    assert_eq!((was.qty, now.qty), (Qty(dec!(10)), Qty(dec!(5))));
    assert_eq!(
        now.kind,
        OrderKind::Limit {
            limit: Price(dec!(100.5))
        }
    );
    assert_eq!((now.sym, now.side, now.tif), (was.sym, was.side, was.tif));
}

#[test]
fn lifecycle_errors() {
    let mut e = Engine::new(config(), instruments());
    assert_eq!(
        e.step(&Event::new(t(1), bar(SPY, 1.0))).unwrap_err(),
        EngineError::NotStarted
    );
    e.start(t(5)).unwrap();
    let (s, _) = script("late", |_| {}, |_, _| {});
    assert_eq!(e.add_strategy(s).unwrap_err(), EngineError::AlreadyStarted);
    assert!(matches!(
        e.step(&Event::new(t(4), bar(SPY, 1.0))),
        Err(EngineError::TimeWentBackwards { .. })
    ));
    e.stop(t(6)).unwrap();
    assert_eq!(
        e.step(&Event::new(t(7), bar(SPY, 1.0))).unwrap_err(),
        EngineError::NotStarted
    );
}

#[test]
fn unknown_order_events_are_counted_not_delivered() {
    let (s, seen) = script("x", |_| {}, |_, _| {});
    let mut e = engine_with(config(), vec![s]);
    let stranger = ClientOrderId::from_random_bits(42);
    e.step(&Event::new(t(1), order_ev(stranger, OrderUpdate::Accepted)))
        .unwrap();
    assert_eq!(e.stats().unknown_order_events, 1);
    assert!(seen.lock().unwrap().is_empty());
}

// ── Determinism ─────────────────────────────────────────────────────────────

/// Buys one share at the bar close when flat and idle; a timer 30 s later
/// cancels whatever is still open.
struct Pinger;

impl Strategy for Pinger {
    fn name(&self) -> &str {
        "pinger"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Bar(b) if ctx.open_orders().count() == 0 => {
                let px = Decimal::try_from(b.close).unwrap().round_dp(2);
                ctx.submit(limit_buy(SPY, dec!(1), px));
                ctx.schedule(
                    ctx.now().saturating_add(std::time::Duration::from_secs(30)),
                    0,
                );
            }
            EventKind::Timer(_) => {
                let open: Vec<ClientOrderId> = ctx.open_orders().map(|o| o.cid).collect();
                for cid in open {
                    ctx.cancel(cid);
                }
            }
            _ => {}
        }
    }
}

/// A toy venue: acknowledges every submit next second and fills it the
/// second after if `fill` says so; acknowledges cancels. Returns every
/// command the engine produced, in order.
fn run(seed: u64, closes: &[(u32, bool)]) -> (Vec<Command>, Money) {
    let mut cfg = config();
    cfg.seed = seed;
    let mut e = engine_with(cfg, vec![Box::new(Pinger)]);
    let mut log = Vec::new();
    let mut pending: Vec<Event> = Vec::new();
    let mut now = 0i64;
    for (i, &(close_cents, fills)) in closes.iter().enumerate() {
        now += 20;
        let mut inputs = std::mem::take(&mut pending);
        inputs.push(Event::new(t(now), bar(SPY, f64::from(close_cents) / 100.0)));
        for ev in inputs {
            let ev = Event::new(ev.ts.max(e.now()), ev.kind);
            log.extend(e.advance_to(ev.ts).unwrap().iter().cloned());
            let cmds = e.step(&ev).unwrap().to_vec();
            for c in &cmds {
                match c {
                    Command::Submit { cid, intent, .. } => {
                        pending.push(Event::new(
                            t(now + 1),
                            order_ev(*cid, OrderUpdate::Accepted),
                        ));
                        if fills || i % 3 == 0 {
                            let px = intent.kind.limit().unwrap();
                            pending.push(Event::new(
                                t(now + 2),
                                order_ev(*cid, fill(intent.qty.0, px.0)),
                            ));
                        }
                    }
                    Command::Cancel { cid, .. } => pending.push(Event::new(
                        t(now + 3),
                        order_ev(*cid, OrderUpdate::Canceled),
                    )),
                    _ => {}
                }
            }
            log.extend(cmds);
        }
    }
    (log, e.ledger().cash())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Same seed and inputs, same commands — the property record → replay
    /// and backtest/live comparison rest on.
    #[test]
    fn same_inputs_same_commands(seed in any::<u64>(), closes in prop::collection::vec((9_000u32..11_000, any::<bool>()), 1..40)) {
        let a = run(seed, &closes);
        let b = run(seed, &closes);
        prop_assert_eq!(&a, &b);
        let submits = a.0.iter().filter(|c| matches!(c, Command::Submit { .. })).count();
        prop_assert!(submits > 0);
        // A different seed changes the ids and nothing else.
        let c = run(seed.wrapping_add(1), &closes);
        prop_assert_eq!(a.1, c.1);
        prop_assert_eq!(a.0.len(), c.0.len());
        prop_assert_ne!(&a.0, &c.0);
    }
}

#[test]
fn runtime_contracts_and_combos_go_out_together_and_are_rejected_together() {
    use stratwright_core::{ComboIntent, ComboLeg, Right};
    let opt = |k: i64| {
        Instrument::with_defaults(InstrumentId::EquityOption {
            underlying: "SPY".into(),
            expiry: jiff::civil::date(2027, 1, 15),
            right: Right::Call,
            strike: Price(Decimal::from(k)),
        })
    };
    let ids = Arc::new(Mutex::new(Vec::new()));
    let ids2 = ids.clone();
    let (s, _) = script(
        "combo",
        |ctx| ctx.subscribe(SPY),
        move |ev, ctx| {
            if !matches!(ev.kind, EventKind::Bar(_)) {
                return;
            }
            let fresh = ctx.instrument(SymbolId(3)).is_none();
            let a = ctx.register(opt(700));
            let b = ctx.register(opt(750));
            // Registering twice in one callback gives the same id.
            assert_eq!(ctx.register(opt(700)), a);
            assert_ne!(a, b);
            if fresh {
                return; // quotes for the new contracts arrive next
            }
            let legs = vec![
                ComboLeg {
                    sym: a,
                    side: Side::Buy,
                    ratio: 1,
                    position_intent: None,
                },
                ComboLeg {
                    sym: b,
                    side: Side::Sell,
                    ratio: 1,
                    position_intent: None,
                },
            ];
            let ok = ctx.submit_combo(ComboIntent {
                legs: legs.clone(),
                qty: Qty(dec!(2)),
                net_limit: Some(Price(dec!(16))),
                tif: TimeInForce::Day,
            });
            let bad = ctx.submit_combo(ComboIntent {
                legs: legs[..1].to_vec(),
                qty: Qty(dec!(2)),
                net_limit: None,
                tif: TimeInForce::Day,
            });
            ids2.lock().unwrap().push((ok, bad));
        },
    );
    let mut e = engine_with(config(), vec![s]);
    let first = e.step(&Event::new(t(1), bar(SPY, 700.0))).unwrap().to_vec();
    e.step(&Event::new(t(2), quote(SymbolId(3), 20.0, 21.0)))
        .unwrap();
    e.step(&Event::new(t(2), quote(SymbolId(4), 5.0, 5.5)))
        .unwrap();
    let cmds = e.step(&Event::new(t(3), bar(SPY, 700.0))).unwrap().to_vec();
    assert!(
        !cmds.iter().any(|c| matches!(c, Command::Register { .. })),
        "registered once"
    );
    let regs: Vec<SymbolId> = first
        .iter()
        .filter_map(|c| match c {
            Command::Register { sym, .. } => Some(*sym),
            _ => None,
        })
        .collect();
    assert_eq!(regs, [SymbolId(3), SymbolId(4)]);
    let combo = cmds.iter().find_map(|c| match c {
        Command::SubmitCombo {
            legs,
            units,
            net_limit,
            ..
        } => Some((legs.clone(), *units, *net_limit)),
        _ => None,
    });
    let (legs, units, limit) = combo.unwrap_or_else(|| panic!("combo not submitted: {cmds:#?}"));
    assert_eq!(
        (legs.len(), units, limit),
        (2, Qty(dec!(2)), Some(Price(dec!(16))))
    );
    assert_eq!(e.instruments().len(), 5);
    let (ok, bad) = ids.lock().unwrap()[0].clone();
    assert_eq!(e.order(ok[1]).unwrap().combo, Some(ok[0]));
    // A one-leg combo is refused by the engine and never reaches the venue.
    assert_eq!(e.order(bad[0]).unwrap().status(), OrderStatus::Rejected);
    assert_eq!(
        cmds.iter()
            .filter(|c| matches!(c, Command::SubmitCombo { .. }))
            .count(),
        1
    );
}

#[test]
fn account_events_change_the_ledger() {
    use stratwright_core::{AccountEvent, CashReason};
    let (s, seen) = script("acct", |_| {}, |_, _| {});
    let mut e = engine_with(config(), vec![s]);
    e.step(&Event::new(
        t(1),
        EventKind::Account(AccountEvent::Cash {
            amount: Money(dec!(12.5)),
            reason: CashReason::Interest,
        }),
    ))
    .unwrap();
    assert_eq!(e.ledger().cash(), Money(dec!(100012.5)));
    assert_eq!(seen.lock().unwrap().len(), 1, "every strategy hears of it");
}

#[test]
fn strategy_ledgers_attribute_fills_and_flag_opposite_positions() {
    use stratwright_core::{AccountEvent, CashReason, LogLevel, StrategyId};
    // A buys 10 SPY on the first bar; B sells 4 on the second (after A's
    // order is done: the gate refuses opposing open orders).
    let mk = |name: &'static str, k: usize, side: Side, qty: Decimal| {
        let mut n = 0u32;
        script(
            name,
            |ctx| ctx.subscribe(SPY),
            move |ev, ctx| {
                if matches!(ev.kind, EventKind::Bar(_)) {
                    n += 1;
                    if n == k as u32 + 1 {
                        ctx.submit(OrderIntent {
                            side,
                            ..limit_buy(SPY, qty, dec!(500))
                        });
                    }
                }
            },
        )
        .0
    };
    let a = mk("a", 0, Side::Buy, dec!(10));
    let b = mk("b", 1, Side::Sell, dec!(4));
    let mut e = engine_with(config(), vec![a, b]);
    let cid_a = submitted(e.step(&Event::new(t(1), bar(SPY, 500.0))).unwrap())[0];
    e.step(&Event::new(
        t(2),
        order_ev(cid_a, fill(dec!(10), dec!(500))),
    ))
    .unwrap();
    assert!(e.conflicts().is_empty());
    let cid_b = submitted(e.step(&Event::new(t(3), bar(SPY, 500.0))).unwrap())[0];
    let cmds = e
        .step(&Event::new(t(4), order_ev(cid_b, fill(dec!(4), dec!(501)))))
        .unwrap()
        .to_vec();
    let warned = cmds.iter().any(|c| {
        matches!(c, Command::Log { level: LogLevel::Warn, msg, .. } if msg.starts_with("conflict"))
    });
    assert!(warned, "{cmds:?}");
    assert_eq!(e.stats().conflicts, 1);
    assert_eq!(
        e.conflicts(),
        vec![(SPY, vec![StrategyId(0)], vec![StrategyId(1)])]
    );
    let (la, lb) = (
        e.strategy_ledger(StrategyId(0)).unwrap(),
        e.strategy_ledger(StrategyId(1)).unwrap(),
    );
    assert_eq!(la.qty(SPY), Qty(dec!(10)));
    assert_eq!(lb.qty(SPY), Qty(dec!(-4)));
    assert_eq!(la.qty(SPY).0 + lb.qty(SPY).0, e.ledger().qty(SPY).0);
    // Netted, the account sold 4 of its 10 at 501 and realized 4. Per
    // strategy nothing is closed yet: A holds 10, B is short 4. Realized
    // P&L differs between the views until the positions close; quantities
    // always agree.
    assert_eq!(e.ledger().realized(), Money(dec!(4)));
    assert_eq!(la.realized() + lb.realized(), Money::ZERO);

    // A dividend of 1/share on the net 6: A receives 10, B pays 4.
    e.step(&Event::new(
        t(5),
        EventKind::Account(AccountEvent::Cash {
            amount: Money(dec!(6)),
            reason: CashReason::Dividend(SPY),
        }),
    ))
    .unwrap();
    let (la, lb) = (
        e.strategy_ledger(StrategyId(0)).unwrap(),
        e.strategy_ledger(StrategyId(1)).unwrap(),
    );
    assert_eq!(la.cash(), Money(dec!(-5000) + dec!(10)));
    assert_eq!(lb.cash(), Money(dec!(2004) - dec!(4)));
    // Only one warning while the conflict lasts.
    e.step(&Event::new(t(6), bar(SPY, 500.0))).unwrap();
    assert_eq!(e.stats().conflicts, 1);
}

#[test]
fn config_changes_reach_their_target_and_set_limits_all_or_nothing() {
    use stratwright_core::{ConfigChange, LogLevel, StrategyId};
    let (a, seen_a) = script("a", |ctx| ctx.subscribe(SPY), |_, _| {});
    let (b, seen_b) = script("b", |ctx| ctx.subscribe(SPY), |_, _| {});
    let mut e = engine_with(config(), vec![a, b]);
    let cfg = |target, text: &str| {
        EventKind::Config(ConfigChange {
            target,
            text: text.into(),
        })
    };
    // A strategy's change reaches that strategy only.
    e.step(&Event::new(t(1), cfg(Some(StrategyId(1)), "x=1")))
        .unwrap();
    let is_cfg = |v: &Arc<Mutex<Vec<Event>>>| {
        v.lock()
            .unwrap()
            .iter()
            .filter(|ev| matches!(ev.kind, EventKind::Config(_)))
            .count()
    };
    assert_eq!((is_cfg(&seen_a), is_cfg(&seen_b)), (0, 1));
    // A bad line refuses the whole engine change; a good one applies.
    let cmds = e
        .step(&Event::new(
            t(2),
            cfg(None, "max_order_notional=10\nnonsense=3"),
        ))
        .unwrap()
        .to_vec();
    assert!(cmds.iter().any(
        |c| matches!(c, Command::Log { level: LogLevel::Warn, msg, .. } if msg.contains("unknown risk limit nonsense"))
    ));
    let order = limit_buy(SPY, dec!(1), dec!(100));
    assert_eq!(
        gate(
            config(),
            order,
            vec![cfg(None, "max_order_notional=10\nnonsense=3")]
        ),
        None
    );
    let why = gate(config(), order, vec![cfg(None, "max_order_notional=10")]).expect("refused");
    assert!(why.contains("notional"), "{why}");
}

#[test]
fn decisions_are_commands_with_finite_numbers() {
    let (a, _) = script(
        "a",
        |ctx| {
            ctx.decide(
                "entry/SPY",
                "blocked:vol",
                [("iv", 0.31), ("rv", f64::NAN), ("cap", f64::INFINITY)],
            );
            ctx.decide("entry/SPY", "taken", [("why", "ok")]);
        },
        |_, _| {},
    );
    let mut e = Engine::new(config(), instruments());
    e.add_strategy(a).unwrap();
    let cmds = e.start(t(0)).unwrap().to_vec();
    let decisions: Vec<&stratwright_core::Decision> = cmds
        .iter()
        .filter_map(|c| match c {
            Command::Decision { decision, .. } => Some(decision),
            _ => None,
        })
        .collect();
    assert_eq!(decisions.len(), 2);
    let d = decisions[0];
    assert_eq!(
        (d.key.as_str(), d.outcome.as_str()),
        ("entry/SPY", "blocked:vol")
    );
    use stratwright_core::Field;
    assert_eq!(
        d.fields,
        vec![
            ("iv".to_string(), Field::Num(0.31)),
            ("rv".to_string(), Field::Text("NaN".into())),
            ("cap".to_string(), Field::Text("inf".into())),
        ]
    );
    assert_eq!(
        decisions[1].fields,
        vec![("why".to_string(), Field::Text("ok".into()))]
    );
}

#[test]
fn venue_expiries_apply_once_and_only_to_positions_held() {
    use stratwright_core::{AccountEvent, ExpiryKind, Fill};
    // Sell one put to open, then the venue reports the assignment: the put
    // bought back at zero and 100 SPY delivered at the 450 strike.
    let mut sold = false;
    let (s, _) = script(
        "short",
        |ctx| ctx.subscribe(PUT),
        move |ev, ctx| {
            if matches!(ev.kind, EventKind::Quote(_)) && !sold {
                sold = true;
                ctx.submit(OrderIntent {
                    side: Side::Sell,
                    ..limit_buy(PUT, dec!(1), dec!(6))
                });
            }
        },
    );
    let mut e = engine_with(config(), vec![s]);
    let cid = submitted(e.step(&Event::new(t(1), quote(PUT, 5.9, 6.1))).unwrap())[0];
    e.step(&Event::new(t(2), order_ev(cid, fill(dec!(1), dec!(6)))))
        .unwrap();
    assert_eq!(e.ledger().qty(PUT), Qty(dec!(-1)));
    let assignment = |r: &str, qty| {
        EventKind::Account(AccountEvent::OptionExpiry {
            option: PUT,
            kind: ExpiryKind::Assigned,
            fills: vec![
                Fill::at_price(PUT, Side::Buy, Qty(qty), Price::ZERO, Money::ZERO, 100),
                Fill::at_price(
                    SPY,
                    Side::Buy,
                    Qty(dec!(100)),
                    Price(dec!(450)),
                    Money::ZERO,
                    1,
                ),
            ],
            venue_ref: Some(r.into()),
        })
    };
    // More than held: foreign, ignored.
    e.step(&Event::new(t(3), assignment("x", dec!(2)))).unwrap();
    assert_eq!(e.ledger().qty(PUT), Qty(dec!(-1)));
    e.step(&Event::new(t(4), assignment("a1", dec!(1))))
        .unwrap();
    assert_eq!(e.ledger().qty(PUT), Qty::ZERO);
    assert_eq!(e.ledger().qty(SPY), Qty(dec!(100)));
    // The same activity again (a restart re-polls): ignored.
    e.step(&Event::new(t(5), assignment("a1", dec!(1))))
        .unwrap();
    assert_eq!(e.ledger().qty(SPY), Qty(dec!(100)));
    assert_eq!(e.stats().ignored_expiries, 2);
    assert_eq!(
        e.ledger().cash(),
        Money(dec!(100000) + dec!(600) - dec!(45000))
    );
}

type Act = Box<dyn FnOnce(&mut Ctx<'_>) -> ClientOrderId + Send>;

/// A strategy that runs whatever the test queues for it on the next bar.
struct Driver {
    q: Arc<Mutex<Vec<Act>>>,
    cids: Arc<Mutex<Vec<ClientOrderId>>>,
    seen: Arc<Mutex<Vec<Event>>>,
}

fn driver(name: &'static str) -> (Box<Script>, Driver) {
    let q: Arc<Mutex<Vec<Act>>> = Arc::default();
    let cids: Arc<Mutex<Vec<ClientOrderId>>> = Arc::default();
    let (q2, cids2) = (q.clone(), cids.clone());
    let (s, seen) = script(
        name,
        |ctx| ctx.subscribe(SPY),
        move |ev, ctx| {
            if matches!(ev.kind, EventKind::Bar(_)) {
                for a in q2.lock().unwrap().drain(..) {
                    cids2.lock().unwrap().push(a(ctx));
                }
            }
        },
    );
    (s, Driver { q, cids, seen })
}

/// Runs `f` for `d` on the next bar: the id it returns if that order went
/// out, else the rejection.
fn act(e: &mut Engine, now: &mut i64, d: &Driver, f: Act) -> Result<ClientOrderId, String> {
    d.q.lock().unwrap().push(f);
    *now += 1;
    let cmds = e
        .step(&Event::new(t(*now), bar(SPY, 100.0)))
        .unwrap()
        .to_vec();
    let cid = d.cids.lock().unwrap().pop().expect("the act ran");
    let out = cmds.iter().any(|c| match c {
        Command::Submit { cid: c, .. } | Command::Replace { new_cid: c, .. } => *c == cid,
        Command::SubmitCombo { legs, .. } => legs.iter().any(|(c, _)| *c == cid),
        _ => false,
    });
    if out {
        return Ok(cid);
    }
    let seen = d.seen.lock().unwrap();
    Err(seen
        .iter()
        .rev()
        .find_map(|ev| match &ev.kind {
            EventKind::Order(OrderEvent {
                cid: c,
                update: OrderUpdate::Rejected(r),
            }) if *c == cid => Some(r.to_string()),
            _ => None,
        })
        .expect("neither sent nor rejected"))
}

fn step(e: &mut Engine, now: &mut i64, k: EventKind) {
    *now += 1;
    e.step(&Event::new(t(*now), k)).unwrap();
}

fn order(intent: OrderIntent) -> Act {
    Box::new(move |ctx| ctx.submit(intent))
}

fn intent(qty: Decimal, pi: stratwright_core::PositionIntent) -> OrderIntent {
    limit_buy(SPY, qty, dec!(100)).with_position_intent(pi)
}

/// A close must name its own side and may only reduce the position,
/// counting the other open closes as filled, replaces included.
#[test]
fn closes_may_only_reduce_the_position() {
    use stratwright_core::PositionIntent::*;
    let (s, a) = driver("a");
    let mut e = engine_with(config(), vec![s]);
    let now = &mut 0;
    let open = act(&mut e, now, &a, order(intent(dec!(10), BuyToOpen))).unwrap();
    step(&mut e, now, order_ev(open, fill(dec!(10), dec!(100))));

    let wrong_side = OrderIntent {
        position_intent: Some(SellToClose),
        ..limit_buy(SPY, dec!(1), dec!(100))
    };
    let err = act(&mut e, now, &a, order(wrong_side)).unwrap_err();
    assert!(err.contains("disagrees with side Buy"), "{err}");
    let err = act(&mut e, now, &a, order(intent(dec!(1), BuyToClose))).unwrap_err();
    assert!(err.contains("exceeds the account's position of 0"), "{err}");
    let err = act(&mut e, now, &a, order(intent(dec!(11), SellToClose))).unwrap_err();
    assert!(
        err.contains("close of 11 exceeds the account's position of 10"),
        "{err}"
    );

    let six = act(&mut e, now, &a, order(intent(dec!(6), SellToClose))).unwrap();
    step(&mut e, now, order_ev(six, OrderUpdate::Accepted));
    let err = act(&mut e, now, &a, order(intent(dec!(5), SellToClose))).unwrap_err();
    assert!(err.contains("close of 11"), "6 open + 5: {err}");
    act(&mut e, now, &a, order(intent(dec!(4), SellToClose))).unwrap();

    // Replacing the 6: it no longer counts, its replacement does.
    let px = |p: Decimal| OrderKind::Limit { limit: Price(p) };
    let err = act(
        &mut e,
        now,
        &a,
        Box::new(move |ctx| ctx.replace(six, Qty(dec!(7)), px(dec!(100)))),
    )
    .unwrap_err();
    assert!(err.contains("close of 11"), "4 open + 7: {err}");
    act(
        &mut e,
        now,
        &a,
        Box::new(move |ctx| ctx.replace(six, Qty(dec!(6)), px(dec!(100.5)))),
    )
    .unwrap();

    // Orders without an intent are not held to it.
    let plain = OrderIntent {
        side: Side::Sell,
        ..limit_buy(SPY, dec!(20), dec!(100))
    };
    act(&mut e, now, &a, order(plain)).unwrap();
}

/// What counts is the account's position, not the strategy's: another
/// strategy's opposite position nets against this one's, and a strategy may
/// close what another opened.
#[test]
fn closes_are_held_to_the_accounts_position_and_combo_legs_too() {
    use stratwright_core::{ComboIntent, ComboLeg, PositionIntent::*};
    let (sa, a) = driver("a");
    let (sb, b) = driver("b");
    let mut e = engine_with(config(), vec![sa, sb]);
    let now = &mut 0;
    step(&mut e, now, quote(QQQ, 99.0, 101.0));
    let long = act(&mut e, now, &a, order(intent(dec!(10), BuyToOpen))).unwrap();
    step(&mut e, now, order_ev(long, fill(dec!(10), dec!(100))));
    let short = act(&mut e, now, &b, order(intent(dec!(8), SellToOpen))).unwrap();
    step(&mut e, now, order_ev(short, fill(dec!(8), dec!(100))));
    assert_eq!(e.ledger().qty(SPY), Qty(dec!(2)));

    let err = act(&mut e, now, &a, order(intent(dec!(3), SellToClose))).unwrap_err();
    assert!(
        err.contains("close of 3 exceeds the account's position of 2"),
        "{err}"
    );
    let err = act(&mut e, now, &b, order(intent(dec!(8), BuyToClose))).unwrap_err();
    assert!(err.contains("exceeds the account's position of 0"), "{err}");
    // B holds no long of its own, but the account does.
    act(&mut e, now, &b, order(intent(dec!(1), SellToClose))).unwrap();

    // A combo leg's intent is checked like an order's: all legs refused.
    let combo = ComboIntent {
        legs: vec![
            ComboLeg {
                sym: SPY,
                side: Side::Sell,
                ratio: 1,
                position_intent: Some(SellToClose),
            },
            ComboLeg {
                sym: QQQ,
                side: Side::Buy,
                ratio: 1,
                position_intent: Some(BuyToOpen),
            },
        ],
        qty: Qty(dec!(3)),
        net_limit: None,
        tif: TimeInForce::Day,
    };
    let c3 = combo.clone();
    let err = act(
        &mut e,
        now,
        &a,
        Box::new(move |ctx| ctx.submit_combo(c3)[0]),
    )
    .unwrap_err();
    assert!(
        err.contains("combo: ") && err.contains("close of 4 exceeds the account's position of 2"),
        "{err}"
    );
    let c1 = ComboIntent {
        qty: Qty(dec!(1)),
        ..combo
    };
    act(
        &mut e,
        now,
        &a,
        Box::new(move |ctx| ctx.submit_combo(c1)[0]),
    )
    .unwrap();
    act(&mut e, now, &a, order(intent(dec!(1), SellToClose))).unwrap_err();
}

/// An exit stepped by replaces: every step of a 1-lot close passes, and
/// while a replace is unconfirmed the order and its replacement count once.
#[test]
fn a_close_stepped_by_replaces_counts_once() {
    use stratwright_core::PositionIntent::*;
    let (s, a) = driver("a");
    let mut e = engine_with(config(), vec![s]);
    let now = &mut 0;
    let short = act(&mut e, now, &a, order(intent(dec!(1), SellToOpen))).unwrap();
    step(&mut e, now, order_ev(short, fill(dec!(1), dec!(100))));
    let mut close = act(&mut e, now, &a, order(intent(dec!(1), BuyToClose))).unwrap();
    step(&mut e, now, order_ev(close, OrderUpdate::Accepted));
    for i in 1..=5 {
        let px = OrderKind::Limit {
            limit: Price(dec!(100) + Decimal::from(i) / dec!(10)),
        };
        let next = act(
            &mut e,
            now,
            &a,
            Box::new(move |ctx| ctx.replace(close, Qty(dec!(1)), px)),
        )
        .unwrap_or_else(|r| panic!("step {i}: {r}"));
        // Unconfirmed: the pair counts as 1, so one more is 2, not 3.
        let err = act(&mut e, now, &a, order(intent(dec!(1), BuyToClose))).unwrap_err();
        assert!(err.contains("close of 2 exceeds"), "step {i}: {err}");
        step(
            &mut e,
            now,
            order_ev(close, OrderUpdate::Replaced { new_cid: next }),
        );
        step(&mut e, now, order_ev(next, OrderUpdate::Accepted));
        close = next;
    }
}

/// A position the engine never traded (an earlier program's, say) can be
/// closed once an `Account` reply shows it, and only as far as it goes.
#[test]
fn a_position_only_the_venue_reports_can_be_closed() {
    use stratwright_core::{AccountPosition, AccountSnapshot, DataEvent, PositionIntent::*};
    let (s, a) = driver("a");
    let mut e = engine_with(config(), vec![s]);
    let now = &mut 0;
    step(&mut e, now, quote(PUT, 0.40, 0.45));
    let close = |q| limit_buy(PUT, q, dec!(0.45)).with_position_intent(BuyToClose);
    let err = act(&mut e, now, &a, order(close(dec!(1)))).unwrap_err();
    assert!(err.contains("account's position of 0"), "{err}");

    // The strategy asks for the account; the venue holds 2 short puts.
    a.q.lock().unwrap().push(Box::new(|ctx| {
        ctx.request(DataRequest::Account);
        ClientOrderId::from_random_bits(0)
    }));
    *now += 1;
    let cmds = e
        .step(&Event::new(t(*now), bar(SPY, 100.0)))
        .unwrap()
        .to_vec();
    a.cids.lock().unwrap().clear();
    let req = cmds
        .iter()
        .find_map(|c| match c {
            Command::Request { req, .. } => Some(*req),
            _ => None,
        })
        .unwrap();
    let snap = AccountSnapshot {
        as_of: Some(t(*now)),
        cash: Some(Money(dec!(100000))),
        equity: None,
        last_equity: None,
        buying_power: None,
        options_buying_power: None,
        maintenance_margin: None,
        positions: vec![AccountPosition {
            id: InstrumentId::parse_occ("SPY260116P00500000").unwrap(),
            sym: Some(PUT),
            qty: Qty(dec!(-2)),
            qty_available: Some(Qty(dec!(-2))),
            avg_entry_price: Some(Price(dec!(1.10))),
            current_price: None,
            market_value: None,
            unrealized_pl: None,
            unrealized_plpc: None,
        }],
        orders: vec![],
        unmodelled: vec![],
    };
    step(
        &mut e,
        now,
        EventKind::Data(DataEvent {
            req,
            payload: Arc::new(DataPayload::Account(snap.clone())),
        }),
    );
    let err = act(&mut e, now, &a, order(close(dec!(3)))).unwrap_err();
    assert!(
        err.contains("close of 3 exceeds the account's position of 2"),
        "{err}"
    );
    let snap2 = snap;
    let two = act(&mut e, now, &a, order(close(dec!(2)))).unwrap();
    let err = act(&mut e, now, &a, order(close(dec!(1)))).unwrap_err();
    assert!(err.contains("close of 3"), "2 already closing: {err}");

    // Bought back: the reply is stale and still shows 2, so the engine
    // lets a close through (the venue would refuse it) ...
    step(&mut e, now, order_ev(two, fill(dec!(2), dec!(0.45))));
    let extra = act(&mut e, now, &a, order(close(dec!(1)))).unwrap();
    step(&mut e, now, order_ev(extra, OrderUpdate::Canceled));
    // ... until a fresh reply shows the account flat.
    a.q.lock().unwrap().push(Box::new(|ctx| {
        ctx.request(DataRequest::Account);
        ClientOrderId::from_random_bits(0)
    }));
    *now += 1;
    let cmds = e
        .step(&Event::new(t(*now), bar(SPY, 100.0)))
        .unwrap()
        .to_vec();
    a.cids.lock().unwrap().clear();
    let req = cmds
        .iter()
        .find_map(|c| match c {
            Command::Request { req, .. } => Some(*req),
            _ => None,
        })
        .unwrap();
    step(
        &mut e,
        now,
        EventKind::Data(DataEvent {
            req,
            payload: Arc::new(DataPayload::Account(AccountSnapshot {
                positions: vec![],
                ..snap2
            })),
        }),
    );
    let err = act(&mut e, now, &a, order(close(dec!(1)))).unwrap_err();
    assert!(
        err.contains("close of 1 exceeds the account's position of 0"),
        "{err}"
    );
}

/// Has `d` ask for the account, and answers with `positions`.
fn reply_account(
    e: &mut Engine,
    now: &mut i64,
    d: &Driver,
    positions: Vec<stratwright_core::AccountPosition>,
) {
    use stratwright_core::{AccountSnapshot, DataEvent};
    d.q.lock().unwrap().push(Box::new(|ctx| {
        ctx.request(DataRequest::Account);
        ClientOrderId::from_random_bits(0)
    }));
    *now += 1;
    let cmds = e
        .step(&Event::new(t(*now), bar(SPY, 100.0)))
        .unwrap()
        .to_vec();
    d.cids.lock().unwrap().clear();
    let req = cmds
        .iter()
        .find_map(|c| match c {
            Command::Request { req, .. } => Some(*req),
            _ => None,
        })
        .unwrap();
    let snap = AccountSnapshot {
        as_of: Some(t(*now)),
        cash: None,
        equity: None,
        last_equity: None,
        buying_power: None,
        options_buying_power: None,
        maintenance_margin: None,
        positions,
        orders: vec![],
        unmodelled: vec![],
    };
    step(
        e,
        now,
        EventKind::Data(DataEvent {
            req,
            payload: Arc::new(DataPayload::Account(snap)),
        }),
    );
}

/// What this engine opens after a reply adds to what the reply showed.
#[test]
fn fills_after_an_account_reply_add_to_it() {
    use stratwright_core::{AccountPosition, PositionIntent::*};
    let (s, a) = driver("a");
    let mut e = engine_with(config(), vec![s]);
    let now = &mut 0;
    step(&mut e, now, quote(PUT, 0.40, 0.45));
    let short_put = |q: Decimal| AccountPosition {
        id: InstrumentId::parse_occ("SPY260116P00500000").unwrap(),
        sym: Some(PUT),
        qty: Qty(q),
        qty_available: None,
        avg_entry_price: None,
        current_price: None,
        market_value: None,
        unrealized_pl: None,
        unrealized_plpc: None,
    };
    reply_account(&mut e, now, &a, vec![short_put(dec!(-2))]);
    let sell = limit_buy(PUT, dec!(1), dec!(0.40)).with_position_intent(SellToOpen);
    let one = act(&mut e, now, &a, order(sell)).unwrap();
    step(&mut e, now, order_ev(one, fill(dec!(1), dec!(0.40))));
    let close = |q| limit_buy(PUT, q, dec!(0.45)).with_position_intent(BuyToClose);
    act(&mut e, now, &a, order(close(dec!(3)))).unwrap();
    let err = act(&mut e, now, &a, order(close(dec!(1)))).unwrap_err();
    assert!(
        err.contains("close of 4 exceeds the account's position of 3"),
        "{err}"
    );
}

/// A close that only reduces goes out through an automatic halt and past
/// the caps, band, counts and cash check, and so do its replaces; nothing
/// else does. The operator's kill switch stops closes too, and an automatic
/// halt never softens it.
#[test]
fn automatic_halts_let_reducing_closes_through_and_the_kill_switch_does_not() {
    use stratwright_core::{ConfigChange, PositionIntent::*};
    use stratwright_engine::HaltKind;
    let (s, a) = driver("a");
    let mut e = engine_with(config(), vec![s]);
    let now = &mut 0;
    let long = act(&mut e, now, &a, order(intent(dec!(10), BuyToOpen))).unwrap();
    step(&mut e, now, order_ev(long, fill(dec!(10), dec!(100))));
    // Caps no order of this size passes; a 1 % band; one open order.
    step(
        &mut e,
        now,
        EventKind::Config(ConfigChange {
            target: None,
            text: "max_order_notional=50\nmax_position_notional=50\nmax_open_orders_per_strategy=1\nmax_open_orders_total=1\nprice_band=0.01\nmin_cash_buffer=1000000".into(),
        }),
    );
    let at = |q: Decimal, px: Decimal, pi| {
        OrderIntent {
            kind: OrderKind::Limit { limit: Price(px) },
            ..limit_buy(SPY, q, px)
        }
        .with_position_intent(pi)
    };
    let err = act(&mut e, now, &a, order(at(dec!(1), dec!(100), BuyToOpen))).unwrap_err();
    assert!(err.contains("order notional"), "{err}");
    // Not halted: a close passes the caps and the band.
    let c1 = act(&mut e, now, &a, order(at(dec!(4), dec!(90), SellToClose))).unwrap();
    step(&mut e, now, order_ev(c1, OrderUpdate::Accepted));

    e.halt_automatic("daily loss");
    assert_eq!(e.halt_kind(), Some(HaltKind::Automatic));
    let err = act(&mut e, now, &a, order(at(dec!(1), dec!(100), BuyToOpen))).unwrap_err();
    assert!(err.contains("trading halted: daily loss"), "{err}");
    let plain = OrderIntent {
        side: Side::Sell,
        ..limit_buy(SPY, dec!(1), dec!(100))
    };
    let err = act(&mut e, now, &a, order(plain)).unwrap_err();
    assert!(
        err.contains("trading halted"),
        "no intent, no bypass: {err}"
    );
    // A second close passes the one-open-order count; a replace passes too.
    act(&mut e, now, &a, order(at(dec!(5), dec!(91), SellToClose))).unwrap();
    let px = OrderKind::Limit {
        limit: Price(dec!(89)),
    };
    act(
        &mut e,
        now,
        &a,
        Box::new(move |ctx| ctx.replace(c1, Qty(dec!(5)), px)),
    )
    .unwrap();
    // Still only reducing: 5 + 5 open, a third would cross zero.
    let err = act(&mut e, now, &a, order(at(dec!(1), dec!(90), SellToClose))).unwrap_err();
    assert!(err.contains("close of 11 exceeds"), "{err}");

    e.halt("operator");
    assert_eq!(e.halt_kind(), Some(HaltKind::Operator));
    e.halt_automatic("stale feed");
    assert_eq!(e.halted(), Some("operator"), "never softened");
    let err = act(&mut e, now, &a, order(at(dec!(1), dec!(90), SellToClose))).unwrap_err();
    assert!(err.contains("trading halted: operator"), "{err}");
}

#[test]
fn timers_and_requests_at_the_same_moment_each_keep_their_own_id() {
    // Two timers due together both fire; two requests in flight each reach
    // their own requester.
    let reqs = Arc::new(Mutex::new(Vec::new()));
    let (r1, r2) = (reqs.clone(), reqs.clone());
    let ask = |sym| DataRequest::Bars {
        sym,
        timeframe_secs: 60,
        start: t(-60),
        end: t(0),
        adjustment: None,
    };
    let (a, seen_a) = script(
        "a",
        move |ctx| {
            ctx.schedule(t(5), 1);
            ctx.schedule(t(5), 2);
            r1.lock().unwrap().push(ctx.request(ask(SPY)));
        },
        |_, _| {},
    );
    let (b, seen_b) = script(
        "b",
        move |ctx| r2.lock().unwrap().push(ctx.request(ask(QQQ))),
        |_, _| {},
    );
    let mut e = engine_with(config(), vec![a, b]);
    let reqs = reqs.lock().unwrap().clone();
    assert_eq!(reqs.len(), 2);
    assert_ne!(reqs[0], reqs[1], "a request id is never reused");
    let reply = |req| {
        EventKind::Data(DataEvent {
            req,
            payload: Arc::new(DataPayload::Bars(vec![])),
        })
    };
    e.step(&Event::new(t(1), reply(reqs[1]))).unwrap();
    e.step(&Event::new(t(2), reply(reqs[0]))).unwrap();
    let data = |seen: &Arc<Mutex<Vec<Event>>>| -> Vec<_> {
        seen.lock()
            .unwrap()
            .iter()
            .filter_map(|ev| match &ev.kind {
                EventKind::Data(d) => Some(d.req),
                _ => None,
            })
            .collect()
    };
    assert_eq!(
        (data(&seen_a), data(&seen_b)),
        (vec![reqs[0]], vec![reqs[1]])
    );
    assert_eq!(e.stats().unknown_data_replies, 0);

    e.advance_to(t(6)).unwrap();
    let tags: Vec<u64> = seen_a
        .lock()
        .unwrap()
        .iter()
        .filter_map(|ev| match &ev.kind {
            EventKind::Timer(te) => Some(te.timer.tag),
            _ => None,
        })
        .collect();
    assert_eq!(tags, [1, 2], "both, in the order set");
}

#[test]
fn a_halt_is_replaced_only_by_a_stronger_one() {
    use stratwright_engine::HaltKind;
    let mut e = engine_with(config(), vec![]);
    e.halt_automatic("feed dead");
    e.halt_automatic("loss limit");
    assert_eq!(
        e.halted(),
        Some("feed dead"),
        "the first automatic halt stays"
    );
    e.halt("operator");
    assert_eq!(
        (e.halted(), e.halt_kind()),
        (Some("operator"), Some(HaltKind::Operator))
    );
    e.halt("operator again");
    e.halt_automatic("stuck step");
    assert_eq!(e.halted(), Some("operator"), "neither replaces it");
}

#[test]
fn a_strategy_cannot_cancel_another_strategys_order() {
    let theirs = Arc::new(Mutex::new(None));
    let (put, get) = (theirs.clone(), theirs.clone());
    let mut first = true;
    let (a, _) = script(
        "a",
        |ctx| ctx.subscribe(SPY),
        move |ev, ctx| {
            if matches!(ev.kind, EventKind::Bar(_)) && first {
                first = false;
                *put.lock().unwrap() = Some(ctx.submit(limit_buy(SPY, dec!(1), dec!(100))));
            }
        },
    );
    let (b, _) = script(
        "b",
        |ctx| ctx.subscribe(QQQ),
        move |ev, ctx| {
            if matches!(ev.kind, EventKind::Bar(_)) {
                ctx.cancel(get.lock().unwrap().expect("a's order"));
            }
        },
    );
    let mut e = engine_with(config(), vec![a, b]);
    let cid = submitted(e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap())[0];
    e.step(&Event::new(t(2), order_ev(cid, OrderUpdate::Accepted)))
        .unwrap();
    let cmds = e.step(&Event::new(t(3), bar(QQQ, 100.0))).unwrap().to_vec();
    assert!(
        !cmds.iter().any(|c| matches!(c, Command::Cancel { .. })),
        "{cmds:?}"
    );
    assert!(
        cmds.iter().any(|c| matches!(
            c,
            Command::Log { level: stratwright_core::LogLevel::Warn, msg, .. } if msg.starts_with(&format!("cancel {cid}"))
        )),
        "{cmds:?}"
    );
    assert_eq!(e.order(cid).unwrap().status(), OrderStatus::Accepted);
}

#[test]
fn a_replace_the_risk_gate_refuses_is_counted_and_rejected() {
    let mut cfg = config();
    cfg.risk.max_order_notional = Some(Money(dec!(500)));
    let (s, _) = script(
        "rep",
        |ctx| ctx.subscribe(SPY),
        |ev, ctx| match &ev.kind {
            EventKind::Bar(_) if ctx.open_orders().count() == 0 => {
                ctx.submit(limit_buy(SPY, dec!(1), dec!(100)));
            }
            EventKind::Order(OrderEvent {
                cid,
                update: OrderUpdate::Accepted,
            }) if ctx.order(*cid).unwrap().replaces.is_none() => {
                ctx.replace(
                    *cid,
                    Qty(dec!(10)),
                    OrderKind::Limit {
                        limit: Price(dec!(100)),
                    },
                );
            }
            _ => {}
        },
    );
    let mut e = engine_with(cfg, vec![s]);
    let old = submitted(e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap())[0];
    let cmds = e
        .step(&Event::new(t(2), order_ev(old, OrderUpdate::Accepted)))
        .unwrap()
        .to_vec();
    assert!(
        !cmds.iter().any(|c| matches!(c, Command::Replace { .. })),
        "{cmds:?}"
    );
    assert_eq!(e.stats().risk_rejects, 1);
    assert_eq!(e.order(old).unwrap().status(), OrderStatus::Accepted);
}

#[test]
fn an_expiry_is_shared_by_size_among_the_holders_on_the_net_side() {
    use stratwright_core::{AccountEvent, ExpiryKind, Fill, StrategyId};
    let seller = |name: &'static str, qty: Decimal| {
        let mut sold = false;
        script(
            name,
            |ctx| ctx.subscribe(PUT),
            move |ev, ctx| {
                if matches!(ev.kind, EventKind::Quote(_)) && !sold {
                    sold = true;
                    ctx.submit(OrderIntent {
                        side: Side::Sell,
                        ..limit_buy(PUT, qty, dec!(6))
                    });
                }
            },
        )
        .0
    };
    let mut e = engine_with(config(), vec![seller("a", dec!(2)), seller("b", dec!(1))]);
    let cids = submitted(e.step(&Event::new(t(1), quote(PUT, 5.9, 6.1))).unwrap());
    assert_eq!(cids.len(), 2);
    e.step(&Event::new(t(2), order_ev(cids[0], fill(dec!(2), dec!(6)))))
        .unwrap();
    e.step(&Event::new(t(3), order_ev(cids[1], fill(dec!(1), dec!(6)))))
        .unwrap();
    assert_eq!(e.ledger().qty(PUT), Qty(dec!(-3)));
    // Both assigned: the puts bought back at zero, 300 SPY at 450.
    e.step(&Event::new(
        t(4),
        EventKind::Account(AccountEvent::OptionExpiry {
            option: PUT,
            kind: ExpiryKind::Assigned,
            fills: vec![
                Fill::at_price(PUT, Side::Buy, Qty(dec!(3)), Price::ZERO, Money::ZERO, 100),
                Fill::at_price(
                    SPY,
                    Side::Buy,
                    Qty(dec!(300)),
                    Price(dec!(450)),
                    Money(dec!(3)),
                    1,
                ),
            ],
            venue_ref: Some("x1".into()),
        }),
    ))
    .unwrap();
    let l = |i| e.strategy_ledger(StrategyId(i)).unwrap();
    assert_eq!((l(0).qty(PUT), l(1).qty(PUT)), (Qty::ZERO, Qty::ZERO));
    assert_eq!(
        (l(0).qty(SPY), l(1).qty(SPY)),
        (Qty(dec!(200)), Qty(dec!(100)))
    );
    // Premium in, shares paid for and the fee, each by its share.
    assert_eq!(l(0).cash(), Money(dec!(1200) - dec!(90000) - dec!(2)));
    assert_eq!(l(1).cash(), Money(dec!(600) - dec!(45000) - dec!(1)));
    assert_eq!(e.ledger().qty(SPY), Qty(dec!(300)));
    assert!(e.conflicts().is_empty());
}

#[test]
fn a_long_option_expiring_closes_only_what_is_held() {
    use stratwright_core::{AccountEvent, ExpiryKind, Fill};
    let mut bought = false;
    let (s, _) = script(
        "long",
        |ctx| ctx.subscribe(PUT),
        move |ev, ctx| {
            if matches!(ev.kind, EventKind::Quote(_)) && !bought {
                bought = true;
                ctx.submit(limit_buy(PUT, dec!(2), dec!(6)));
            }
        },
    );
    let mut e = engine_with(config(), vec![s]);
    let cid = submitted(e.step(&Event::new(t(1), quote(PUT, 5.9, 6.1))).unwrap())[0];
    e.step(&Event::new(t(2), order_ev(cid, fill(dec!(2), dec!(6)))))
        .unwrap();
    let expired = |r: &str, qty| {
        EventKind::Account(AccountEvent::OptionExpiry {
            option: PUT,
            kind: ExpiryKind::Expired,
            fills: vec![Fill::at_price(
                PUT,
                Side::Sell,
                Qty(qty),
                Price::ZERO,
                Money::ZERO,
                100,
            )],
            venue_ref: Some(r.into()),
        })
    };
    // More than held: someone else's.
    e.step(&Event::new(t(3), expired("x", dec!(3)))).unwrap();
    assert_eq!(e.ledger().qty(PUT), Qty(dec!(2)));
    assert_eq!(e.stats().ignored_expiries, 1);
    // Exactly what is held: closed.
    e.step(&Event::new(t(4), expired("e1", dec!(2)))).unwrap();
    assert_eq!(e.ledger().qty(PUT), Qty::ZERO);
    assert_eq!(e.stats().ignored_expiries, 1);
}

#[test]
fn the_internal_event_limit_allows_exactly_its_number() {
    // `a` publishes three bus messages: three internal events.
    let run = |limit: usize| {
        let (a, _) = script(
            "a",
            |ctx| ctx.subscribe(SPY),
            |ev, ctx| {
                if matches!(ev.kind, EventKind::Bar(_)) {
                    for k in 0..3 {
                        ctx.publish(k, Arc::new(()));
                    }
                }
            },
        );
        let (b, seen_b) = script("b", |_| {}, |_, _| {});
        let mut cfg = config();
        cfg.max_internal_events = limit;
        let mut e = engine_with(cfg, vec![a, b]);
        e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap();
        let got = seen_b.lock().unwrap().len();
        (e.halted().is_some(), got)
    };
    assert_eq!(run(3), (false, 3));
    assert_eq!(run(2), (true, 2), "the third is one too many");
}

#[test]
fn the_engine_names_its_strategies_subscriptions_and_registrations() {
    let (a, _) = script(
        "first",
        |ctx| {
            ctx.subscribe(QQQ);
            ctx.subscribe(SPY);
        },
        |_, _| {},
    );
    let (b, _) = script("second", |_| {}, |_, _| {});
    let mut e = engine_with(config(), vec![a, b]);
    use stratwright_core::StrategyId;
    assert_eq!(e.strategy_name(StrategyId(0)), Some("first"));
    assert_eq!(e.strategy_name(StrategyId(1)), Some("second"));
    assert_eq!(e.strategy_name(StrategyId(2)), None);
    let mut subs: Vec<SymbolId> = e.subscribed().collect();
    subs.sort_unstable();
    assert_eq!(subs, [SPY, QQQ]);
    let call = InstrumentId::parse_occ("SPY260116C00500000").unwrap();
    let sym = e.register_instrument(Instrument::with_defaults(call.clone()));
    assert_eq!(sym, SymbolId(3), "the next id");
    assert_eq!(e.instruments().lookup(&call), Some(sym), "interned");
    assert_eq!(
        e.register_instrument(Instrument::with_defaults(call)),
        sym,
        "the same one again"
    );
    let dbg = format!("{e:?}");
    assert!(
        dbg.starts_with("Engine") && dbg.contains("\"first\"") && dbg.contains("\"second\""),
        "{dbg}"
    );
}

#[test]
fn order_ids_are_128_random_bits_fixed_by_the_seed() {
    // A journal replayed by a later build must draw the same ids.
    let ids = |seed: u64| {
        let mut cfg = config();
        cfg.seed = seed;
        let (s, _) = script(
            "ids",
            |ctx| ctx.subscribe(SPY),
            |ev, ctx| {
                if matches!(ev.kind, EventKind::Bar(_)) {
                    for _ in 0..4 {
                        ctx.submit(limit_buy(SPY, dec!(1), dec!(100)));
                    }
                }
            },
        );
        let mut e = engine_with(cfg, vec![s]);
        submitted(e.step(&Event::new(t(1), bar(SPY, 100.0))).unwrap())
    };
    let a = ids(7);
    assert_eq!(a[0].to_string(), "28655334-23d7-43bb-ab01-59d32e9b293a");
    assert_eq!(a, ids(7));
    assert_ne!(a, ids(8));
    assert!(
        a.iter().all(|c| c.as_u128() >> 80 != 0),
        "high bits drawn too"
    );
}
