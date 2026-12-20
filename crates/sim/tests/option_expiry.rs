//! End to end: a strategy buys a call and sells a put, holds both to
//! expiry, and the engine's ledger books the venue's exercise and
//! assignment (OCC auto-exercise at $0.01 in the money).

use std::time::Duration;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    AccountEvent, Event, EventKind, ExpiryKind, Instrument, InstrumentId, Instruments, Money,
    OrderIntent, OrderKind, Price, Qty, Quote, Right, SessionEvent, SessionPhase, Side, SymbolId,
    TimeInForce, Timestamp, VecFeed, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_sim::{Backtest, Merge, SimBroker, models::QuoteTouch};

const SPY: SymbolId = SymbolId(0);

struct HoldToExpiry {
    done: bool,
    expiries: Vec<ExpiryKind>,
}

fn contract(right: Right, strike: i64) -> Instrument {
    Instrument::with_defaults(InstrumentId::EquityOption {
        underlying: "SPY".into(),
        expiry: jiff::civil::date(2026, 12, 18),
        right,
        strike: Price(Decimal::from(strike)),
    })
}

impl Strategy for HoldToExpiry {
    fn name(&self) -> &str {
        "hold"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        let c = ctx.register(contract(Right::Call, 700));
        let p = ctx.register(contract(Right::Put, 690));
        ctx.subscribe(c);
        ctx.subscribe(p);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Quote(q) if q.sym == SymbolId(2) && !self.done => {
                self.done = true;
                for (sym, side, qty) in [(SymbolId(1), Side::Buy, 2), (SymbolId(2), Side::Sell, 1)]
                {
                    ctx.submit(OrderIntent {
                        sym,
                        side,
                        qty: Qty(Decimal::from(qty)),
                        kind: OrderKind::Market,
                        tif: TimeInForce::Day,
                        extended_hours: false,
                        position_intent: None,
                    });
                }
            }
            EventKind::Account(AccountEvent::OptionExpiry { kind, .. }) => {
                self.expiries.push(*kind)
            }
            _ => {}
        }
    }
}

fn at(day: i8, h: i8, m: i8) -> Timestamp {
    let d = jiff::civil::date(2026, 12, day).at(h, m, 0, 0);
    Timestamp::from_jiff(jiff::tz::Offset::UTC.to_timestamp(d).unwrap()).unwrap()
}

fn quote(ts: Timestamp, sym: SymbolId, bid: f64, ask: f64) -> Event {
    Event::new(
        ts,
        EventKind::Quote(Quote {
            sym,
            bid,
            ask,
            bid_size: 10.0,
            ask_size: 10.0,
        }),
    )
}

#[test]
fn exercise_and_assignment_reach_the_ledger() {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let session = |ts, phase| Event::new(ts, EventKind::Session(SessionEvent::new(phase)));
    let events = vec![
        session(at(17, 14, 30), SessionPhase::Open),
        quote(at(17, 15, 0), SPY, 695.0, 695.1),
        quote(at(17, 15, 0), SymbolId(1), 4.0, 4.2),
        quote(at(17, 15, 0), SymbolId(2), 3.0, 3.2),
        session(at(17, 21, 0), SessionPhase::Close),
        session(at(18, 14, 30), SessionPhase::Open),
        // Expiry day: SPY closes at 700.02 (mid): the 700 call is 2 cents in
        // the money; the 690 put is out of the money.
        quote(at(18, 20, 59), SPY, 700.0, 700.04),
        session(at(18, 21, 0), SessionPhase::Close),
    ];
    let caps = VenueCapabilities::permissive();
    let mut ec = EngineConfig::new(caps.clone(), Money(dec!(100000)));
    ec.risk.require_cash_for_buys = false;
    let mut engine = Engine::new(ec, inst.clone());
    engine
        .add_strategy(Box::new(HoldToExpiry {
            done: false,
            expiries: vec![],
        }))
        .unwrap();
    let broker = SimBroker::new(caps, inst, Box::new(QuoteTouch)).with_latency(Box::new(
        stratwright_sim::models::FixedLatency(Duration::from_millis(1)),
    ));
    let mut m = Merge::new();
    m.add(Box::new(VecFeed::new(events)));
    let done = Backtest::new(engine, broker, m).run().unwrap();
    let e = done.bt.engine();
    let l = e.ledger();
    assert_eq!(done.bt.broker().stats().option_expiries, 2);
    // Fills at 17 Dec: 2 calls at 4.20 (ask), 1 put sold at 3.00 (bid).
    // Expiry: calls closed at zero, 200 SPY bought at 700; put expires.
    assert_eq!(l.qty(SymbolId(1)), Qty::ZERO);
    assert_eq!(l.qty(SymbolId(2)), Qty::ZERO);
    assert_eq!(l.qty(SPY), Qty(dec!(200)));
    assert_eq!(l.position(SPY).unwrap().avg_cost, Price(dec!(700)));
    assert_eq!(
        l.cash(),
        Money(dec!(100000) - dec!(840) + dec!(300) - dec!(140000))
    );
    // Premium paid on the calls is realized at expiry; the put's is kept.
    assert_eq!(l.realized(), Money(dec!(-840) + dec!(300)));

    // The venue booked the same fills and settlements: its books, which
    // answer account requests, agree with the engine's ledger.
    let book = done.bt.broker().book();
    assert_eq!(book.cash(), l.cash());
    assert_eq!(book.realized(), l.realized());
    for sym in [SymbolId(1), SymbolId(2), SPY] {
        assert_eq!(book.qty(sym), l.qty(sym), "{sym}");
    }
    assert_eq!(book.position(SPY).unwrap().avg_cost, Price(dec!(700)));
    let a = done.bt.broker().account_snapshot(Timestamp::from_secs(0));
    assert_eq!(a.cash, Some(l.cash()));
    assert_eq!(a.positions.len(), 1, "only the delivered shares");
    assert_eq!(a.positions[0].qty, Qty(dec!(200)));
}
