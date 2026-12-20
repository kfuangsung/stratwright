use std::time::Duration;

use rust_decimal_macros::dec;
use stratwright_core::{
    ClientOrderId, Command, Instrument, InstrumentId, Instruments, Money, OrderEvent, OrderIntent,
    OrderKind, OrderUpdate, Price, Qty, Quote, Side, StrategyId, SymbolId, TimeInForce, Timestamp,
    VenueCapabilities,
};
use stratwright_live::{Input, Record};
use stratwright_parity::shadow;
use stratwright_sim::models::{FixedLatency, QuoteTouch};

const SPY: SymbolId = SymbolId(0);

fn t(s: u64) -> Timestamp {
    Timestamp::from_nanos(1_800_000_000_000_000_000).saturating_add(Duration::from_secs(s))
}

fn cid(n: u8) -> ClientOrderId {
    format!("00000000-0000-4000-8000-0000000000{n:02x}")
        .parse()
        .unwrap()
}

fn buy(c: u8, limit: rust_decimal::Decimal) -> Record {
    Record::Out {
        cmds: vec![Command::Submit {
            strategy: StrategyId(0),
            cid: cid(c),
            intent: OrderIntent {
                sym: SPY,
                side: Side::Buy,
                qty: Qty(dec!(1)),
                kind: OrderKind::Limit {
                    limit: Price(limit),
                },
                tif: TimeInForce::Day,
                extended_hours: false,
                position_intent: None,
            },
        }],
    }
}

fn upd(s: u64, c: u8, update: OrderUpdate) -> Record {
    Record::In {
        ts: t(s),
        input: Input::Order(OrderEvent {
            cid: cid(c),
            update,
        }),
    }
}

fn quote(s: u64, bid: f64, ask: f64) -> Record {
    Record::In {
        ts: t(s),
        input: Input::Quote(Quote {
            sym: SPY,
            bid,
            ask,
            bid_size: 100.0,
            ask_size: 100.0,
        }),
    }
}

fn fill(px: rust_decimal::Decimal) -> OrderUpdate {
    OrderUpdate::Fill {
        cum_qty: Qty(dec!(1)),
        avg_px: Price(px),
        cum_fee: Money::ZERO,
    }
}

#[test]
fn live_orders_get_simulated_twins_and_the_gap_is_measured() {
    let records = vec![
        Record::Start {
            ts: t(0),
            seed: 1,
            target: None,
            adopted: vec![],
            cash: None,
            seeded: vec![],
        },
        quote(1, 99.99, 100.01),
        // A: marketable; the venue filled it two cents worse than the ask.
        buy(1, dec!(100.05)),
        upd(2, 1, OrderUpdate::Accepted),
        upd(2, 1, fill(dec!(100.03))),
        quote(3, 99.99, 100.01),
        // B: rests far below; the venue filled it anyway (the sim cannot).
        buy(2, dec!(99.00)),
        upd(4, 2, OrderUpdate::Accepted),
        upd(4, 2, fill(dec!(99.00))),
        quote(5, 99.99, 100.01),
        // C: rests, then both cancel it.
        buy(3, dec!(98.00)),
        upd(6, 3, OrderUpdate::Accepted),
        Record::Out {
            cmds: vec![Command::Cancel {
                strategy: StrategyId(0),
                cid: cid(3),
            }],
        },
        upd(7, 3, OrderUpdate::Canceled),
        quote(8, 99.99, 100.01),
        Record::Stop { ts: t(9) },
    ];
    let mut inst = Instruments::new();
    inst.intern(Instrument {
        tick: Price(dec!(0.01)),
        ..Instrument::with_defaults(InstrumentId::equity("SPY"))
    });
    let sh = shadow(
        &records,
        inst,
        VenueCapabilities::permissive(),
        Box::new(QuoteTouch),
        Box::new(FixedLatency(Duration::from_millis(100))),
    );
    assert_eq!(sh.pairs.len(), 3);
    let [a, b, c] = [&sh.pairs[0], &sh.pairs[1], &sh.pairs[2]];

    assert!(a.marketable);
    assert_eq!(a.live.end, Some("Filled"));
    assert_eq!(a.sim.end, Some("Filled"));
    assert_eq!(a.sim.avg_px, Some(dec!(100.01)), "the sim fills at the ask");
    let gap = a.gap_bps().unwrap();
    assert!(
        (gap - 2.0).abs() < 0.01,
        "2 cents on 100.01 is ~2 bps, got {gap}"
    );
    assert!((a.live_slippage_bps().unwrap() - 3.0).abs() < 0.01);

    assert!(!b.marketable);
    assert_eq!(b.live.end, Some("Filled"));
    assert_eq!(b.sim.end, None, "still resting in the sim");

    assert_eq!(c.live.end, Some("Canceled"));
    assert_eq!(c.sim.end, Some("Canceled"));

    let s = sh.summary();
    assert_eq!(
        (s.orders, s.live_filled, s.sim_filled, s.both_filled),
        (3, 2, 1, 1)
    );
    assert_eq!((s.live_only, s.sim_only, s.stale), (1, 0, 0));
    let md = sh.markdown("test", |_| "SPY".into());
    assert!(md.contains("| live only (model too strict) | 1 |"), "{md}");
}

#[test]
fn orders_sent_on_a_stale_quote_are_left_out_of_the_statistics() {
    let records = vec![
        Record::Start {
            ts: t(0),
            seed: 1,
            target: None,
            adopted: vec![],
            cash: None,
            seeded: vec![],
        },
        quote(1, 99.99, 100.01),
        // Two minutes without a quote, then a marketable buy.
        Record::In {
            ts: t(121),
            input: Input::Advance,
        },
        buy(1, dec!(100.05)),
        upd(121, 1, OrderUpdate::Accepted),
        upd(121, 1, fill(dec!(103))),
        Record::Stop { ts: t(122) },
    ];
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let sh = shadow(
        &records,
        inst,
        VenueCapabilities::permissive(),
        Box::new(QuoteTouch),
        Box::new(FixedLatency(Duration::ZERO)),
    );
    assert_eq!(sh.pairs[0].quote_age, Some(Duration::from_secs(120)));
    let s = sh.summary();
    assert_eq!((s.both_filled, s.stale), (1, 1));
    assert_eq!(
        s.gap_bps_median, None,
        "a stale pair says nothing about the model"
    );
    assert!(sh.markdown("t", |_| "SPY".into()).contains("(stale 120s)"));
}
