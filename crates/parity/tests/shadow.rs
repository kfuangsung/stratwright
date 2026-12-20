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

fn order(c: u8, sym: SymbolId, side: Side, qty: u32, kind: OrderKind, tif: TimeInForce) -> Record {
    Record::Out {
        cmds: vec![Command::Submit {
            strategy: StrategyId(0),
            cid: cid(c),
            intent: OrderIntent {
                sym,
                side,
                qty: Qty(rust_decimal::Decimal::from(qty)),
                kind,
                tif,
                extended_hours: false,
                position_intent: None,
            },
        }],
    }
}

fn filled(qty: u32, px: rust_decimal::Decimal) -> OrderUpdate {
    OrderUpdate::Fill {
        cum_qty: Qty(rust_decimal::Decimal::from(qty)),
        avg_px: Price(px),
        cum_fee: Money::ZERO,
    }
}

fn close(s: u64) -> Record {
    Record::In {
        ts: t(s),
        input: Input::Session(stratwright_core::SessionEvent::new(
            stratwright_core::SessionPhase::Close,
        )),
    }
}

fn limit(px: rust_decimal::Decimal) -> OrderKind {
    OrderKind::Limit { limit: Price(px) }
}

/// A session with every kind of ending, both sides, a replace, a partial
/// fill and one-sided quotes, and its report worked by hand. The quote is
/// 99.99 / 100.01 throughout (mid 100), 100 shown each side; the simulator
/// fills at the touch, up to what is shown, 100 ms after sending.
#[test]
fn a_session_with_every_ending_and_its_summary_by_hand() {
    use OrderKind::Market;
    use Side::{Buy, Sell};
    use TimeInForce::{Day, Gtc};
    use stratwright_core::RejectReason;
    use stratwright_sim::models::Participation;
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
        // 1: a market buy; live pays 100.03.
        order(1, SPY, Buy, 1, Market, Day),
        upd(2, 1, OrderUpdate::Accepted),
        upd(2, 1, filled(1, dec!(100.03))),
        // 2: a sell of 2 limited at the bid, so marketable; live fills
        // 1 at 99.98, then the rest for an average of 99.97.
        quote(3, 99.99, 100.01),
        order(2, SPY, Sell, 2, limit(dec!(99.99)), Day),
        upd(4, 2, OrderUpdate::Accepted),
        upd(4, 2, filled(1, dec!(99.98))),
        upd(5, 2, filled(2, dec!(99.97))),
        // 3: a symbol the simulator does not know; both reject it.
        order(3, SymbolId(5), Buy, 1, limit(dec!(99)), Day),
        upd(
            6,
            3,
            OrderUpdate::Rejected(RejectReason::Other("no".into())),
        ),
        // 4: a day order resting into the close; both expire it.
        order(4, SPY, Buy, 1, limit(dec!(98)), Day),
        upd(7, 4, OrderUpdate::Accepted),
        close(8),
        upd(8, 4, OrderUpdate::Expired),
        // 5: rests after one-sided quotes, which leave its mid and age to
        // the quote at 3 s; replaced by 6, which crosses and fills.
        quote(9, 0.0, 100.01),
        quote(9, 99.99, 0.0),
        order(5, SPY, Buy, 1, limit(dec!(97)), Gtc),
        upd(10, 5, OrderUpdate::Accepted),
        quote(10, 99.99, 100.01),
        Record::Out {
            cmds: vec![Command::Replace {
                strategy: StrategyId(0),
                cid: cid(5),
                new_cid: cid(6),
                qty: Qty(dec!(1)),
                kind: limit(dec!(100.05)),
            }],
        },
        upd(11, 5, OrderUpdate::Replaced { new_cid: cid(6) }),
        upd(11, 6, OrderUpdate::Accepted),
        upd(11, 6, filled(1, dec!(100.02))),
        // 7: a market sell; live gets 99.98.
        order(7, SPY, Sell, 1, Market, Day),
        upd(12, 7, OrderUpdate::Accepted),
        upd(12, 7, filled(1, dec!(99.98))),
        // 8: a market buy of 150 against 100 shown: the simulator fills
        // 100 and nothing more comes; live fills it all at 100.04.
        order(8, SPY, Buy, 150, Market, Day),
        upd(13, 8, OrderUpdate::Accepted),
        upd(13, 8, filled(150, dec!(100.04))),
        Record::Stop { ts: t(14) },
    ];
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let sh = shadow(
        &records,
        inst,
        VenueCapabilities::permissive(),
        Box::new(Participation {
            inner: QuoteTouch,
            max_frac: 1.0,
        }),
        Box::new(FixedLatency(Duration::from_millis(100))),
    );
    assert_eq!(
        sh.model,
        "Participation { inner: QuoteTouch, max_frac: 1.0 }, latency FixedLatency(100ms)"
    );
    assert_eq!((sh.from, sh.to), (Some(t(0)), Some(t(14))));
    let cids: Vec<ClientOrderId> = sh.pairs.iter().map(|p| p.cid).collect();
    assert_eq!(cids, (1..=8).map(cid).collect::<Vec<_>>());
    let p = |c: u8| &sh.pairs[usize::from(c) - 1];
    let ends = |c: u8| (p(c).live.end, p(c).sim.end);
    assert_eq!(ends(1), (Some("Filled"), Some("Filled")));
    assert_eq!(ends(2), (Some("Filled"), Some("Filled")));
    assert_eq!(ends(3), (Some("Rejected"), Some("Rejected")));
    assert_eq!(ends(4), (Some("Expired"), Some("Expired")));
    assert_eq!(ends(5), (Some("Replaced"), Some("Replaced")));
    assert_eq!(ends(6), (Some("Filled"), Some("Filled")));
    assert_eq!(ends(7), (Some("Filled"), Some("Filled")));
    assert_eq!(ends(8), (Some("Filled"), None));
    let marketable: Vec<bool> = sh.pairs.iter().map(|p| p.marketable).collect();
    assert_eq!(
        marketable,
        [true, true, false, false, false, true, true, true]
    );
    // The replacement takes its side and symbol from the order it replaces.
    assert_eq!(
        (p(6).side, p(6).sym, p(6).limit, p(6).sent),
        (Buy, SPY, Some(dec!(100.05)), t(10))
    );
    assert_eq!(
        (p(5).mid_at_send, p(5).quote_age),
        (Some(100.0), Some(Duration::from_secs(6)))
    );
    assert_eq!((p(3).mid_at_send, p(3).quote_age), (None, None));
    // Fills: the partial sell averages its two prices; the simulator's
    // capped buy shows what it did fill.
    assert_eq!(
        (p(2).live.filled, p(2).live.avg_px, p(2).live.first_fill),
        (dec!(2), Some(dec!(99.97)), Some(t(4)))
    );
    assert_eq!(
        (p(2).sim.filled, p(2).sim.avg_px),
        (dec!(2), Some(dec!(99.99)))
    );
    assert_eq!(
        (p(8).sim.filled, p(8).sim.avg_px),
        (dec!(100), Some(dec!(100.01)))
    );
    // Per pair, in bps: sells count a lower price as worse.
    let close_to = |x: Option<f64>, want: f64| (x.unwrap() - want).abs() < 1e-9;
    for (c, gap, live, sim) in [
        (1, 0.02 / 100.01, 3.0, 1.0),
        (2, 0.02 / 99.99, 3.0, 1.0),
        (6, 0.01 / 100.01, 2.0, 1.0),
        (7, 0.01 / 99.99, 2.0, 1.0),
    ] {
        assert!(
            close_to(p(c).gap_bps(), gap * 1e4),
            "{c}: {:?}",
            p(c).gap_bps()
        );
        assert!(close_to(p(c).live_slippage_bps(), live), "{c}");
        assert!(close_to(p(c).sim_slippage_bps(), sim), "{c}");
    }
    assert_eq!((p(4).gap_bps(), p(4).sim_slippage_bps()), (None, None));

    let s = sh.summary();
    assert_eq!(
        (s.orders, s.live_filled, s.sim_filled, s.both_filled),
        (8, 5, 4, 4)
    );
    assert_eq!((s.live_only, s.sim_only, s.stale), (1, 0, 1));
    // Gaps 1.9998, 2.0002, 0.9999 and 1.0001 bps (pairs 1, 2, 6, 7).
    let gaps = [0.02 / 100.01, 0.02 / 99.99, 0.01 / 100.01, 0.01 / 99.99].map(|g| g * 1e4);
    let near = |x: Option<f64>, want: f64| (x.unwrap() - want).abs() < 1e-9;
    assert!(near(s.gap_bps_median, (gaps[3] + gaps[0]) / 2.0), "{s:?}");
    assert!(
        near(s.gap_bps_mean, gaps.iter().sum::<f64>() / 4.0),
        "{s:?}"
    );
    assert!(near(s.gap_bps_worst, gaps[1]), "{s:?}");
    assert!(near(s.live_slippage_bps_median, 2.5), "{s:?}");
    assert!(near(s.sim_slippage_bps_median, 1.0), "{s:?}");
    assert!(near(s.live_delay_s_median, 1.0), "{s:?}");
    assert!(near(s.sim_delay_s_median, 0.1), "{s:?}");
}
