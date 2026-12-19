//! A `Quotes` request in a backtest is answered like a venue would: the
//! latest two-sided quote per symbol, with the time it arrived.

use std::sync::{Arc, Mutex};

use rust_decimal::Decimal;
use stratwright_core::{
    DataPayload, DataRequest, Event, EventKind, Instrument, InstrumentId, Instruments, Money,
    Quote, QuoteAt, SymbolId, Timestamp, VecFeed, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_sim::{Backtest, Merge, SimBroker, models::QuoteTouch};

const SPY: SymbolId = SymbolId(0);
const QQQ: SymbolId = SymbolId(1);

/// Each reply: when it arrived and what it said.
type Replies = Arc<Mutex<Vec<(Timestamp, Vec<QuoteAt>)>>>;

#[derive(Debug, Default)]
struct AskTwice {
    seen: usize,
    asked_at: Option<Timestamp>,
    got: Replies,
}

impl Strategy for AskTwice {
    fn name(&self) -> &str {
        "ask"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        ctx.subscribe(QQQ);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Quote(_) => {
                self.seen += 1;
                if self.seen == 3 || self.seen == 6 {
                    self.asked_at = Some(ctx.now());
                    ctx.request(DataRequest::Quotes {
                        syms: vec![QQQ, SPY],
                    });
                }
            }
            EventKind::Data(d) => {
                let DataPayload::Quotes(qs) = d.payload.as_ref() else {
                    panic!("{:?}", d.payload);
                };
                self.got.lock().unwrap().push((ctx.now(), qs.clone()));
            }
            _ => {}
        }
    }
}

fn quote(sym: SymbolId, bid: f64) -> Quote {
    Quote {
        sym,
        bid,
        ask: bid + 0.02,
        bid_size: 5.0,
        ask_size: 6.0,
    }
}

#[test]
fn quote_replies_carry_the_time_each_quote_arrived() {
    let t = |s: i64| Timestamp::from_secs(1_767_000_000 + s);
    let events = vec![
        Event::new(t(0), EventKind::Quote(quote(QQQ, 500.0))),
        Event::new(t(10), EventKind::Quote(quote(SPY, 600.0))),
        Event::new(t(15), EventKind::Quote(quote(SPY, 601.0))),
        Event::new(t(20), EventKind::Quote(quote(QQQ, 501.0))),
        // The latest SPY quote has no bid: SPY is left out of a later reply
        // rather than answered with an older two-sided quote.
        Event::new(
            t(25),
            EventKind::Quote(Quote {
                bid: 0.0,
                ..quote(SPY, 602.0)
            }),
        ),
        Event::new(t(30), EventKind::Quote(quote(QQQ, 502.0))),
        Event::new(t(40), EventKind::Quote(quote(QQQ, 503.0))),
    ];
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    inst.intern(Instrument::with_defaults(InstrumentId::equity("QQQ")));
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(Decimal::from(100_000))),
        inst.clone(),
    );
    let got = Arc::new(Mutex::new(vec![]));
    engine
        .add_strategy(Box::new(AskTwice {
            got: got.clone(),
            ..Default::default()
        }))
        .unwrap();
    let broker = SimBroker::new(caps, inst, Box::new(QuoteTouch));
    let mut feeds = Merge::new();
    feeds.add(Box::new(VecFeed::new(events)));
    Backtest::new(engine, broker, feeds).run().unwrap();

    let got = got.lock().unwrap().clone();
    assert_eq!(got.len(), 2, "two replies");
    let (at, qs) = got[0].clone();
    assert!(
        at >= t(15) && at < t(20),
        "asked on the third quote: {at:?}"
    );
    let by: Vec<(SymbolId, f64, Option<Timestamp>)> = qs
        .iter()
        .map(|q| (q.quote.sym, q.quote.bid, q.ts))
        .collect();
    assert_eq!(
        by,
        [(QQQ, 500.0, Some(t(0))), (SPY, 601.0, Some(t(15)))],
        "request order; each quote stamped when it arrived"
    );
    assert_eq!(
        qs[0].age_secs(at),
        Some((at.as_nanos() - t(0).as_nanos()) as f64 / 1e9)
    );

    let (at, qs) = got[1].clone();
    assert!(at >= t(30), "{at:?}");
    let by: Vec<(SymbolId, f64, Option<Timestamp>)> = qs
        .iter()
        .map(|q| (q.quote.sym, q.quote.bid, q.ts))
        .collect();
    assert_eq!(
        by,
        [(QQQ, 502.0, Some(t(30)))],
        "SPY has no two-sided quote"
    );
}
