//! The built-in strategies' decisions, step by step, worked out by hand:
//! the exerciser's cycle, its prices on the tick, its session window and
//! its reload bounds; the moving-average cross's entries, exits and sizes.

use std::time::Duration;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    Bar, ClientOrderId, Command, ConfigChange, Event, EventKind, Instrument, InstrumentId,
    Instruments, LogLevel, Money, OrderEvent, OrderUpdate, Price, Qty, Quote, RejectReason,
    SessionEvent, SessionPhase, Side, StrategyId, SymbolId, TimeInForce, Timer, TimerEvent,
    TimerId, Timestamp, VenueCapabilities,
};
use stratwright_engine::{Engine, EngineConfig, Strategy};
use stratwright_strategies::{Exerciser, ExerciserConfig, SmaCross};

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_767_000_000 + s)
}

/// An engine with BTC/USD (symbol 0) and SPY (symbol 1), and `s`.
fn engine(cash: Decimal, s: Box<dyn Strategy>) -> Engine {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::crypto(
        "BTC", "USD",
    )));
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(cash));
    cfg.seed = 3;
    let mut e = Engine::new(cfg, inst);
    e.add_strategy(s).unwrap();
    e
}

const BTC: SymbolId = SymbolId(0);
const SPY: SymbolId = SymbolId(1);

/// What a batch of commands asks of the venue and says, in short.
#[derive(Debug, Clone, PartialEq)]
enum Did {
    Buy(Decimal, Option<Decimal>, TimeInForce),
    Sell(Decimal, Option<Decimal>, TimeInForce),
    Replace(Decimal, Decimal),
    Cancel,
    Log(LogLevel, String),
    Decide(String, String),
}

fn did(cmds: &[Command]) -> Vec<Did> {
    cmds.iter()
        .filter_map(|c| match c {
            Command::Submit { intent, .. } => {
                let px = intent.kind.limit().map(|p| p.0);
                Some(match intent.side {
                    Side::Buy => Did::Buy(intent.qty.0, px, intent.tif),
                    Side::Sell => Did::Sell(intent.qty.0, px, intent.tif),
                })
            }
            Command::Replace { qty, kind, .. } => {
                Some(Did::Replace(qty.0, kind.limit().expect("a limit").0))
            }
            Command::Cancel { .. } => Some(Did::Cancel),
            Command::Log { level, msg, .. } => Some(Did::Log(*level, msg.clone())),
            Command::Decision { decision, .. } => {
                Some(Did::Decide(decision.key.clone(), decision.outcome.clone()))
            }
            _ => None,
        })
        .collect()
}

/// The new id of the one replace in `cmds`.
fn replaced(cmds: &[Command]) -> ClientOrderId {
    match cmds
        .iter()
        .filter_map(|c| match c {
            Command::Replace { new_cid, .. } => Some(*new_cid),
            _ => None,
        })
        .collect::<Vec<_>>()[..]
    {
        [n] => n,
        ref other => panic!("{other:?}"),
    }
}

fn submits(cmds: &[Command]) -> Vec<ClientOrderId> {
    cmds.iter()
        .filter_map(|c| match c {
            Command::Submit { cid, .. } => Some(*cid),
            _ => None,
        })
        .collect()
}

fn step(e: &mut Engine, ts: Timestamp, kind: EventKind) -> Vec<Command> {
    e.step(&Event::new(ts, kind)).unwrap().to_vec()
}

/// The timers due up to and including `ts`.
fn at(e: &mut Engine, ts: Timestamp) -> Vec<Command> {
    e.advance_to(ts.saturating_add(Duration::from_nanos(1)))
        .unwrap()
        .to_vec()
}

fn quote(sym: SymbolId, bid: f64, ask: f64) -> EventKind {
    EventKind::Quote(Quote {
        sym,
        bid,
        ask,
        bid_size: 1.0,
        ask_size: 1.0,
    })
}

fn order(cid: ClientOrderId, update: OrderUpdate) -> EventKind {
    EventKind::Order(OrderEvent { cid, update })
}

fn fill(cid: ClientOrderId, qty: Decimal, px: Decimal) -> EventKind {
    order(
        cid,
        OrderUpdate::Fill {
            cum_qty: Qty(qty),
            avg_px: Price(px),
            cum_fee: Money::ZERO,
        },
    )
}

fn exerciser(instrument: InstrumentId, tick: Decimal) -> Box<Exerciser> {
    Box::new(Exerciser::new(ExerciserConfig {
        instrument,
        qty: dec!(0.001),
        every: Duration::from_secs(60),
        step: Duration::from_secs(5),
        away: dec!(0.02),
        tick,
    }))
}

fn info(s: &str) -> Did {
    Did::Log(LogLevel::Info, s.into())
}

/// A crypto cycle, every price by hand: rest 2% under the bid, replace 1%
/// under, cancel, buy 0.3% over the ask, sell what it holds 0.3% under the
/// bid; GTC throughout, no session needed. The next cycle waits for its
/// orders to close.
#[test]
fn the_exerciser_walks_a_crypto_cycle() {
    let mut e = engine(
        dec!(100000),
        exerciser(InstrumentId::crypto("BTC", "USD"), dec!(0.01)),
    );
    e.start(t(0)).unwrap();
    step(&mut e, t(1), quote(BTC, 60_000.0, 60_001.0));
    let gtc = TimeInForce::Gtc;
    let q = dec!(0.001);
    // A timer it did not set (another tag) is not its cycle.
    let other = Timer {
        id: TimerId(77),
        strategy: StrategyId(0),
        tag: 99,
    };
    assert_eq!(
        did(&step(
            &mut e,
            t(2),
            EventKind::Timer(TimerEvent { timer: other })
        )),
        []
    );
    assert_eq!(did(&at(&mut e, t(29))), [], "the first cycle at 30 s");
    let c = at(&mut e, t(30));
    assert_eq!(
        did(&c),
        [
            info("cycle 1: rest at 58800"),
            Did::Buy(q, Some(dec!(58800)), gtc)
        ]
    );
    let rest = submits(&c)[0];
    step(&mut e, t(31), order(rest, OrderUpdate::Accepted));
    let c = at(&mut e, t(35));
    assert_eq!(did(&c), [Did::Replace(q, dec!(59400))]);
    let new = replaced(&c);
    step(
        &mut e,
        t(36),
        order(rest, OrderUpdate::Replaced { new_cid: new }),
    );
    assert_eq!(did(&at(&mut e, t(40))), [Did::Cancel]);
    step(&mut e, t(41), order(new, OrderUpdate::Canceled));
    let c = at(&mut e, t(45));
    assert_eq!(did(&c), [Did::Buy(q, Some(dec!(60181.01)), gtc)]);
    let buy = submits(&c)[0];
    step(&mut e, t(46), order(buy, OrderUpdate::Accepted));
    step(&mut e, t(47), fill(buy, q, dec!(60181.01)));
    let c = at(&mut e, t(50));
    assert_eq!(did(&c), [Did::Sell(q, Some(dec!(59820)), gtc)]);
    let sell = submits(&c)[0];
    // A minute on, the sell is still open: no new cycle until it closes.
    assert_eq!(did(&at(&mut e, t(110))), []);
    step(&mut e, t(111), order(sell, OrderUpdate::Accepted));
    step(&mut e, t(112), fill(sell, q, dec!(59820)));
    let c = at(&mut e, t(170));
    assert_eq!(
        did(&c),
        [
            info("cycle 2: rest at 58800"),
            Did::Buy(q, Some(dec!(58800)), gtc)
        ]
    );
}

/// A buy that did not fill leaves nothing to sell: the last step cancels
/// it and sells nothing.
#[test]
fn the_exerciser_sells_only_what_it_holds() {
    let mut e = engine(
        dec!(100000),
        exerciser(InstrumentId::crypto("BTC", "USD"), dec!(0.01)),
    );
    e.start(t(0)).unwrap();
    step(&mut e, t(1), quote(BTC, 60_000.0, 60_001.0));
    let rest = submits(&at(&mut e, t(30)))[0];
    step(&mut e, t(31), order(rest, OrderUpdate::Accepted));
    let new = replaced(&at(&mut e, t(35)));
    step(
        &mut e,
        t(36),
        order(rest, OrderUpdate::Replaced { new_cid: new }),
    );
    at(&mut e, t(40));
    step(&mut e, t(41), order(new, OrderUpdate::Canceled));
    let buy = submits(&at(&mut e, t(45)))[0];
    step(&mut e, t(46), order(buy, OrderUpdate::Accepted));
    assert_eq!(did(&at(&mut e, t(50))), [Did::Cancel]);
    no_sells(&e);
}

/// Not even an order the engine refused (one of nothing is refused
/// before it is sent).
fn no_sells(e: &Engine) {
    let sells: Vec<_> = e
        .orders()
        .filter(|o| o.intent.side == Side::Sell)
        .map(|o| (o.intent.qty, o.status()))
        .collect();
    assert_eq!(sells, [], "no sell order");
}

/// Prices round onto the tick away from the touch; with no tick, onto
/// cents; a price that rounds to nothing is no order.
#[test]
fn the_exerciser_prices_on_its_tick() {
    let first = |tick: Decimal, bid: f64| {
        let mut e = engine(
            dec!(100000),
            exerciser(InstrumentId::crypto("BTC", "USD"), tick),
        );
        e.start(t(0)).unwrap();
        step(&mut e, t(1), quote(BTC, bid, bid + 1.0));
        did(&at(&mut e, t(30)))
    };
    let buy = |px| Did::Buy(dec!(0.001), Some(px), TimeInForce::Gtc);
    // 60000.3 × 0.98 = 58800.294.
    assert_eq!(first(dec!(0.5), 60_000.3)[1], buy(dec!(58800)));
    assert_eq!(first(dec!(0.01), 60_000.3)[1], buy(dec!(58800.29)));
    assert_eq!(first(Decimal::ZERO, 60_000.3)[1], buy(dec!(58800.29)));
    // 0.01 × 0.98 rounds down to 0: nothing, and no cycle counted.
    assert_eq!(first(dec!(0.01), 0.01), []);
    let mut e = engine(
        dec!(100000),
        exerciser(InstrumentId::crypto("BTC", "USD"), dec!(0.01)),
    );
    e.start(t(0)).unwrap();
    step(&mut e, t(1), quote(BTC, 0.01, 0.02));
    at(&mut e, t(30));
    step(&mut e, t(31), quote(BTC, 60_000.0, 60_001.0));
    assert_eq!(did(&at(&mut e, t(90)))[0], info("cycle 1: rest at 58800"));
}

/// An equity cycles only while its session is open, and not in its last
/// ten minutes; its orders are DAY.
#[test]
fn the_exerciser_trades_an_equity_only_inside_its_session() {
    let run = |session: Option<Option<i64>>| {
        let mut e = engine(
            dec!(100000),
            exerciser(InstrumentId::equity("SPY"), dec!(0.01)),
        );
        e.start(t(0)).unwrap();
        step(&mut e, t(1), quote(SPY, 500.0, 500.02));
        if let Some(closes) = session {
            step(
                &mut e,
                t(2),
                EventKind::Session(SessionEvent {
                    phase: SessionPhase::Open,
                    closes_at: closes.map(t),
                    opens_at: Some(t(2)),
                }),
            );
        }
        did(&at(&mut e, t(30)))
    };
    let rested = [
        info("cycle 1: rest at 490"),
        Did::Buy(dec!(0.001), Some(dec!(490)), TimeInForce::Day),
    ];
    assert_eq!(run(None), [], "closed");
    assert_eq!(run(Some(None)), rested, "open, no close known");
    assert_eq!(run(Some(Some(30 + 601))), rested);
    assert_eq!(run(Some(Some(30 + 600))), [], "ten minutes to the close");
    // Closed again: no cycle.
    let mut e = engine(
        dec!(100000),
        exerciser(InstrumentId::equity("SPY"), dec!(0.01)),
    );
    e.start(t(0)).unwrap();
    step(&mut e, t(1), quote(SPY, 500.0, 500.02));
    for phase in [SessionPhase::Open, SessionPhase::Close] {
        step(
            &mut e,
            t(2),
            EventKind::Session(SessionEvent {
                phase,
                closes_at: None,
                opens_at: None,
            }),
        );
    }
    assert_eq!(did(&at(&mut e, t(30))), []);
}

/// A reload takes all its settings or none, within their bounds.
#[test]
fn the_exerciser_reloads_within_bounds() {
    let mut e = engine(
        dec!(100000),
        exerciser(InstrumentId::crypto("BTC", "USD"), dec!(0.01)),
    );
    e.start(t(0)).unwrap();
    let mut reload = |text: &str| {
        let c = step(
            &mut e,
            t(1),
            EventKind::Config(ConfigChange {
                target: Some(StrategyId(0)),
                text: text.into(),
            }),
        );
        match &did(&c)[..] {
            [Did::Log(LogLevel::Info, m)] => Ok(m.clone()),
            [Did::Log(LogLevel::Warn, m)] => Err(m.clone()),
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(
        reload("qty=0.002\nevery_minutes=1\nstep_seconds=5\naway=0.49"),
        Ok("reconfigured: qty 0.002 every 60s step 5s away 0.49".into())
    );
    for (text, why) in [
        (
            "every_minutes=0",
            "every_minutes must be ≥ 1 and step_seconds ≥ 5",
        ),
        (
            "step_seconds=4",
            "every_minutes must be ≥ 1 and step_seconds ≥ 5",
        ),
        ("away=0.5", "away must be between 0 and 0.5"),
        ("away=0", "away must be between 0 and 0.5"),
        ("qty=0", "qty must be positive"),
        ("qty=x", "qty: not a number: x"),
        ("every_minutes=1.5", "every_minutes: not whole minutes: 1.5"),
        ("step_seconds=-1", "step_seconds: not whole seconds: -1"),
        ("tick=0.1", "tick cannot change while running"),
    ] {
        assert_eq!(
            reload(text),
            Err(format!("config change refused: {why}")),
            "{text}"
        );
    }
    // The refused ones changed nothing.
    assert_eq!(
        reload("away=0.03"),
        Ok("reconfigured: qty 0.002 every 60s step 5s away 0.03".into())
    );
}

fn bar(sym: SymbolId, close: f64) -> EventKind {
    EventKind::Bar(Bar {
        sym,
        span_secs: 60,
        open: close,
        high: close,
        low: close,
        close,
        volume: 1.0,
    })
}

fn sma(instrument: InstrumentId, cash: Decimal) -> Engine {
    engine(cash, Box::new(SmaCross::new(instrument, 2, 3, dec!(0.5))))
}

/// Closes in, one bar a second from `from`: what each did, and the ids
/// of the orders submitted.
fn closes(
    e: &mut Engine,
    sym: SymbolId,
    from: i64,
    px: &[f64],
) -> (Vec<Vec<Did>>, Vec<ClientOrderId>) {
    let (mut out, mut ids) = (vec![], vec![]);
    for (i, p) in px.iter().enumerate() {
        let c = step(e, t(from + i as i64), bar(sym, *p));
        ids.extend(submits(&c));
        out.push(did(&c));
    }
    (out, ids)
}

fn filled(e: &mut Engine, ts: i64, cid: ClientOrderId, qty: Decimal, px: Decimal) {
    step(e, t(ts), order(cid, OrderUpdate::Accepted));
    step(e, t(ts), fill(cid, qty, px));
}

/// Long when the fast average (2 bars) crosses above the slow (3), flat
/// when it crosses below; equal averages, or the same side again, do
/// nothing. An equity buys whole shares with half the equity, DAY, and
/// each turn is a decision recorded.
#[test]
fn the_cross_goes_long_above_and_flat_below() {
    let mut e = sma(InstrumentId::equity("SPY"), dec!(10000));
    e.start(t(0)).unwrap();
    let long = || Did::Decide("cross/SPY".into(), "long".into());
    let flat = || Did::Decide("cross/SPY".into(), "flat".into());
    let day = TimeInForce::Day;
    // 10: fast 10 = slow 10. 12: fast 11 > slow 10.67: 5000 / 12 = 416.67.
    let (out, ids) = closes(&mut e, SPY, 1, &[10.0, 10.0, 10.0, 12.0]);
    assert_eq!(out[..3], [vec![], vec![], vec![]]);
    assert_eq!(out[3], [Did::Buy(dec!(416), None, day), long()]);
    filled(&mut e, 5, ids[0], dec!(416), dec!(12));
    // 13: fast 12.5 > slow 11.67, long already. 11: fast 12 = slow 12.
    // 9: fast 10 < slow 11: sell the 416 held.
    let (out, ids) = closes(&mut e, SPY, 6, &[13.0, 11.0, 9.0]);
    assert_eq!(out[0], [], "long already");
    assert_eq!(out[1], [], "equal averages");
    assert_eq!(out[2], [Did::Sell(dec!(416), None, day), flat()]);
    filled(&mut e, 9, ids[0], dec!(416), dec!(9));
    // 8: fast 8.5 < slow 9.33, flat already. 8.5: fast 8.25 < slow 8.5.
    // 8.5: fast 8.5 > slow 8.33: long again, on 5008 + 416 × 9 = 8752:
    // 4376 / 8.5 = 514.8.
    let (out, _) = closes(&mut e, SPY, 10, &[8.0, 8.5, 8.5]);
    assert_eq!(out[..2], [vec![], vec![]], "flat already, then below");
    assert_eq!(out[2], [Did::Buy(dec!(514), None, day), long()]);
}

/// While its order is open it decides nothing, even across.
#[test]
fn the_cross_waits_for_its_open_order() {
    let mut e = sma(InstrumentId::equity("SPY"), dec!(10000));
    e.start(t(0)).unwrap();
    let (out, ids) = closes(&mut e, SPY, 1, &[10.0, 10.0, 10.0, 12.0]);
    assert_eq!(out[3][0], Did::Buy(dec!(416), None, TimeInForce::Day));
    step(&mut e, t(5), order(ids[0], OrderUpdate::Accepted));
    // 6: fast 9 < slow 9.33, but the buy is open.
    let (out, _) = closes(&mut e, SPY, 6, &[6.0]);
    assert_eq!(out[0], []);
    // Filled: 5: fast 5.5 < slow 7.67, flat now.
    filled(&mut e, 7, ids[0], dec!(416), dec!(12));
    let (out, _) = closes(&mut e, SPY, 8, &[5.0]);
    assert_eq!(
        out[0],
        [
            Did::Sell(dec!(416), None, TimeInForce::Day),
            Did::Decide("cross/SPY".into(), "flat".into())
        ]
    );
}

/// Crypto buys in millionths, GTC.
#[test]
fn the_cross_sizes_crypto_in_millionths() {
    let mut e = sma(InstrumentId::crypto("BTC", "USD"), dec!(10000));
    e.start(t(0)).unwrap();
    // 7000: fast 6500 > slow 6333.33; 5000 / 7000 = 0.714285714…
    let (out, _) = closes(&mut e, BTC, 1, &[6000.0, 6000.0, 7000.0]);
    assert_eq!(
        out[2],
        [
            Did::Buy(dec!(0.714285), None, TimeInForce::Gtc),
            Did::Decide("cross/BTC/USD".into(), "long".into())
        ]
    );
}

/// Bars of another symbol are not its own: they neither count nor trade.
#[test]
fn the_cross_reads_only_its_own_symbol() {
    let mut e = sma(InstrumentId::equity("SPY"), dec!(10000));
    e.start(t(0)).unwrap();
    let (out, _) = closes(&mut e, BTC, 1, &[10.0, 10.0, 10.0, 12.0]);
    assert!(out.iter().all(Vec::is_empty), "{out:?}");
    // Had they counted, 10 would cross (fast 11 > slow 10.67).
    let (out, _) = closes(&mut e, SPY, 5, &[10.0, 12.0]);
    assert_eq!(
        out,
        [vec![], vec![]],
        "two of its own bars: no slow average yet"
    );
}

/// A long too small for one share is no order and not long; a long whose
/// buy was refused holds nothing, and goes flat without an order.
#[test]
fn the_cross_neither_buys_nor_sells_nothing() {
    let mut e = sma(InstrumentId::equity("SPY"), dec!(10));
    e.start(t(0)).unwrap();
    // 5 / 12 = 0.41: no share. 9: fast 10.5 > slow 10.33, 5 / 9: none.
    // 8: fast 8.5 < slow 9.67, but not long: nothing to decide.
    let (out, _) = closes(&mut e, SPY, 1, &[10.0, 10.0, 10.0, 12.0, 9.0, 8.0]);
    assert!(out.iter().all(Vec::is_empty), "{out:?}");

    let mut e = sma(InstrumentId::equity("SPY"), dec!(10000));
    e.start(t(0)).unwrap();
    let (_, ids) = closes(&mut e, SPY, 1, &[10.0, 10.0, 10.0, 12.0]);
    step(
        &mut e,
        t(5),
        order(
            ids[0],
            OrderUpdate::Rejected(RejectReason::Other("no".into())),
        ),
    );
    // 9: fast 10.5 > slow 10.33, long already. 8: fast 8.5 < slow 9.67.
    let (out, _) = closes(&mut e, SPY, 6, &[9.0, 8.0]);
    assert_eq!(out[0], []);
    assert_eq!(
        out[1],
        [Did::Decide("cross/SPY".into(), "flat".into())],
        "flat, with nothing to sell"
    );
    no_sells(&e);
}
