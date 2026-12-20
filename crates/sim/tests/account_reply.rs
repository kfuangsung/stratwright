//! An account request in a backtest is answered from the venue's books,
//! which start with the engine's cash.

use std::sync::{Arc, Mutex};

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    AccountSnapshot, DataPayload, DataRequest, Event, EventKind, Instrument, InstrumentId,
    Instruments, Money, OrderIntent, OrderKind, Qty, Quote, Side, SymbolId, TimeInForce, Timestamp,
    VecFeed, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_sim::{Backtest, Merge, SimBroker, models::QuoteTouch};

const SPY: SymbolId = SymbolId(0);

#[derive(Debug, Default)]
struct BuyThenAsk {
    quotes: usize,
    got: Arc<Mutex<Vec<AccountSnapshot>>>,
}

impl Strategy for BuyThenAsk {
    fn name(&self) -> &str {
        "buy-then-ask"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        ctx.request(DataRequest::Account);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Quote(_) => {
                self.quotes += 1;
                if self.quotes == 1 {
                    ctx.submit(OrderIntent {
                        sym: SPY,
                        side: Side::Buy,
                        qty: Qty(dec!(5)),
                        kind: OrderKind::Market,
                        tif: TimeInForce::Day,
                        extended_hours: false,
                        position_intent: None,
                    });
                }
                if self.quotes == 3 {
                    ctx.request(DataRequest::Account);
                }
            }
            EventKind::Data(d) => match d.payload.as_ref() {
                DataPayload::Account(a) => self.got.lock().unwrap().push(a.clone()),
                p => panic!("{p:?}"),
            },
            _ => {}
        }
    }
}

#[test]
fn account_requests_answer_from_the_venue_books() {
    let t = |s: i64| Timestamp::from_secs(1_767_000_000 + s);
    let q = |s, bid: f64| {
        Event::new(
            t(s),
            EventKind::Quote(Quote {
                sym: SPY,
                bid,
                ask: bid + 0.1,
                bid_size: 100.0,
                ask_size: 100.0,
            }),
        )
    };
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(Decimal::from(25_000))),
        inst.clone(),
    );
    let got = Arc::new(Mutex::new(vec![]));
    engine
        .add_strategy(Box::new(BuyThenAsk {
            got: got.clone(),
            ..Default::default()
        }))
        .unwrap();
    let broker = SimBroker::new(caps, inst, Box::new(QuoteTouch));
    let mut feeds = Merge::new();
    feeds.add(Box::new(VecFeed::new(vec![
        q(0, 600.0),
        q(10, 601.0),
        q(20, 602.0),
    ])));
    let done = Backtest::new(engine, broker, feeds).run().unwrap();

    let got = got.lock().unwrap().clone();
    assert_eq!(got.len(), 2);
    assert_eq!(
        got[0].cash,
        Some(Money(dec!(25000))),
        "the engine's starting cash"
    );
    assert_eq!(got[0].equity, got[0].cash);
    assert!(got[0].positions.is_empty() && got[0].orders.is_empty());
    assert_eq!(got[0].as_of, Some(t(0)), "stamped at the time of asking");

    let a = &got[1];
    assert_eq!(a.positions.len(), 1);
    assert_eq!(
        (a.positions[0].sym, a.positions[0].qty),
        (Some(SPY), Qty(dec!(5)))
    );
    // Bought 5 at the 600.10 ask; marked at the 602.05 mid.
    let cash = Money(dec!(25000) - dec!(3000.5));
    assert_eq!(a.cash, Some(cash));
    assert_eq!(a.equity, Some(Money(cash.0 + dec!(3010.25))));
    assert_eq!(
        a.cash,
        Some(done.bt.engine().ledger().cash()),
        "agrees with the engine"
    );
    assert_eq!(a.as_of, Some(t(20)));
}
