//! `DataProvider::venue_quotes`: quotes for what the venue holds or works
//! that no strategy subscribes to reach the venue (fills, marks) and never
//! the strategies, as live.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

use rust_decimal_macros::dec;
use stratwright_core::{
    DataPayload, DataRequest, Event, EventKind, Instrument, InstrumentId, Instruments, Money,
    OrderIntent, OrderKind, Price, Qty, Quote, Side, SymbolId, TimeInForce, Timestamp, VecFeed,
    VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_sim::{Backtest, DataProvider, Merge, SimBroker, models::QuoteTouch};

const SPY: SymbolId = SymbolId(0);
const PUT: SymbolId = SymbolId(1);
const CALL: SymbolId = SymbolId(2);
const PUT2: SymbolId = SymbolId(3);

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_790_000_000 + s)
}

/// What the strategy saw: quotes delivered to it, its view of the put's
/// quote at each timer, and the put's mark in each account reply.
#[derive(Debug, Default)]
struct Seen {
    quotes: Vec<SymbolId>,
    own_quote: Vec<Option<f64>>,
    marks: Vec<(Timestamp, Option<f64>, rust_decimal::Decimal)>,
}

/// Subscribes to SPY only and buys one share on its first quote. Trades
/// the put from timers, never subscribing to it: sells one at 2.00 at
/// 30 s, buys it back at 3.00 at 330 s (unless it `holds`); asks for the
/// account at 150, 270 and 450 s. Holding, it also asks for the put's
/// quote at 20 s, so the engine has an (old) mark for it.
struct Seller {
    seen: Arc<Mutex<Seen>>,
    bought: bool,
    holds: bool,
}

impl Strategy for Seller {
    fn name(&self) -> &str {
        "seller"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        for (at, tag) in [(30, 1), (150, 0), (270, 0), (450, 0)] {
            ctx.schedule(t(at), tag);
        }
        ctx.schedule(t(if self.holds { 20 } else { 330 }), 2);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        let mut seen = self.seen.lock().unwrap();
        let put = |side, limit| OrderIntent {
            sym: PUT,
            side,
            qty: Qty(dec!(1)),
            kind: OrderKind::Limit {
                limit: Price(limit),
            },
            tif: TimeInForce::Gtc,
            extended_hours: false,
            position_intent: None,
        };
        match &ev.kind {
            EventKind::Quote(q) => {
                seen.quotes.push(q.sym);
                if !self.bought {
                    self.bought = true;
                    ctx.submit(OrderIntent {
                        sym: SPY,
                        kind: OrderKind::Limit {
                            limit: Price(dec!(500.1)),
                        },
                        side: Side::Buy,
                        ..put(Side::Buy, dec!(0))
                    });
                }
            }
            EventKind::Timer(te) => {
                seen.own_quote.push(ctx.quote(PUT).map(|q| q.bid));
                match te.timer.tag {
                    1 => {
                        ctx.submit(put(Side::Sell, dec!(2.00)));
                    }
                    2 if self.holds => {
                        ctx.request(DataRequest::Quotes { syms: vec![PUT] });
                    }
                    2 => {
                        ctx.submit(put(Side::Buy, dec!(3.00)));
                    }
                    _ => {
                        ctx.request(DataRequest::Account);
                    }
                }
            }
            EventKind::Data(d) => {
                if let DataPayload::Quotes(_) = d.payload.as_ref() {
                    return;
                }
                let DataPayload::Account(a) = d.payload.as_ref() else {
                    panic!("{:?}", d.payload);
                };
                let p = a.positions.iter().find(|p| p.sym == Some(PUT));
                seen.marks.push((
                    ctx.now(),
                    p.and_then(|p| p.current_price).map(|px| px.to_f64()),
                    p.map_or(dec!(0), |p| p.qty.0),
                ));
            }
            _ => {}
        }
    }
}

/// Each `venue_quotes` call: when, and the interest it was given.
type Calls = Vec<(Timestamp, BTreeSet<SymbolId>)>;

/// Every call, and the quotes it gives: the put's by the minute, and
/// always one for a call nobody holds, which must be ignored.
#[derive(Debug, Default)]
struct Store {
    calls: Arc<Mutex<Calls>>,
}

impl DataProvider for Store {
    /// Quotes requests, from the store: the put at 1.90, the call at 1.
    fn answer(
        &mut self,
        now: Timestamp,
        req: &DataRequest,
        _: &Instruments,
    ) -> Option<DataPayload> {
        let DataRequest::Quotes { syms } = req else {
            return None;
        };
        let q = |sym, bid: f64| Quote {
            sym,
            bid,
            ask: bid + 0.20,
            bid_size: 10.0,
            ask_size: 10.0,
        };
        Some(DataPayload::Quotes(
            syms.iter()
                .map(|&s| {
                    let quote = q(s, if s == PUT { 1.90 } else { 1.0 });
                    stratwright_core::QuoteAt::new(quote, Some(now))
                })
                .collect(),
        ))
    }
    fn venue_quotes(
        &mut self,
        ev: &Event,
        interest: &BTreeSet<SymbolId>,
        _: &Instruments,
    ) -> Vec<Quote> {
        self.calls.lock().unwrap().push((ev.ts, interest.clone()));
        let s = ev.ts.as_nanos() / 1_000_000_000 - 1_790_000_000;
        let bid = match s {
            ..=60 => 1.90,
            61..=120 => 2.05,
            _ => 2.50,
        };
        let q = |sym, bid: f64| Quote {
            sym,
            bid,
            ask: bid + 0.20,
            bid_size: 10.0,
            ask_size: 10.0,
        };
        vec![q(PUT, bid), q(CALL, 1.0)]
    }
}

fn run() -> (stratwright_sim::Finished, Arc<Mutex<Seen>>, Calls) {
    run_with(false)
}

fn run_with(holds: bool) -> (stratwright_sim::Finished, Arc<Mutex<Seen>>, Calls) {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    inst.intern(Instrument::with_defaults(
        InstrumentId::parse_occ("SPY270115P00500000").unwrap(),
    ));
    inst.intern(Instrument::with_defaults(
        InstrumentId::parse_occ("SPY270115C00600000").unwrap(),
    ));
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(dec!(100000))),
        inst.clone(),
    );
    let seen = Arc::new(Mutex::new(Seen::default()));
    engine
        .add_strategy(Box::new(Seller {
            seen: seen.clone(),
            bought: false,
            holds,
        }))
        .unwrap();
    // The underlying by the minute: the only feed.
    let events = (0..=10)
        .map(|m| {
            Event::new(
                t(60 * m),
                EventKind::Quote(Quote {
                    sym: SPY,
                    bid: 500.0,
                    ask: 500.1,
                    bid_size: 10.0,
                    ask_size: 10.0,
                }),
            )
        })
        .collect();
    let mut feeds = Merge::new();
    feeds.add(Box::new(VecFeed::new(events)));
    let store = Store::default();
    let calls = store.calls.clone();
    let done = Backtest::new(
        engine,
        SimBroker::new(caps, inst, Box::new(QuoteTouch)),
        feeds,
    )
    .with_data(Box::new(store))
    .run()
    .unwrap();
    let calls = calls.lock().unwrap().clone();
    (done, seen, calls)
}

#[test]
fn the_venue_gets_quotes_for_what_it_works_or_holds_and_strategies_never_see_them() {
    let (done, seen, calls) = run();
    let at: Vec<i64> = calls
        .iter()
        .map(|(ts, _)| ts.as_nanos() / 1_000_000_000 - 1_790_000_000)
        .collect();
    // Not before the sell: nothing to quote. From the next feed event on,
    // while it works and while the position is held. The buy-back at
    // 330 s fills on arrival against the venue's latest quote (300 s):
    // flat, and nothing to quote from 360 s on.
    assert_eq!(at, vec![60, 120, 180, 240, 300]);
    assert!(
        calls.iter().all(|(_, i)| *i == BTreeSet::from([PUT])),
        "only the put: SPY is subscribed, held or not; {calls:?}"
    );

    let b = done.bt.broker();
    // It did not fill at 1.90, filled at 2.05, and was bought back.
    let fills: Vec<(SymbolId, Side, f64)> = b
        .fills()
        .iter()
        .map(|f| (f.sym, f.side, f.px.to_f64()))
        .collect();
    assert_eq!(fills.len(), 3, "{fills:?}");
    assert_eq!(fills[0].0, SPY, "the subscribed share");
    // At its limit, once a bid reached it: 2.05 at 120 s, not 1.90 at 60.
    assert_eq!(fills[1], (PUT, Side::Sell, 2.0));
    assert_eq!((fills[2].0, fills[2].1), (PUT, Side::Buy));
    assert_eq!(b.position(PUT), dec!(0));
    assert_eq!(done.bt.engine().ledger().qty(PUT), Qty(dec!(0)));
    assert!(
        b.latest_quote(CALL).is_none(),
        "outside the interest: ignored"
    );
    assert_eq!(done.bt.venue_quotes(), 5);

    let seen = seen.lock().unwrap();
    assert!(
        seen.quotes.iter().all(|s| *s == SPY),
        "never the put's quotes"
    );
    assert!(
        seen.own_quote.iter().all(Option::is_none),
        "nor in its cache"
    );
    // The account marks the short put with the venue's quotes; flat, it is
    // gone.
    let marks: Vec<(Option<f64>, rust_decimal::Decimal)> =
        seen.marks.iter().map(|(_, m, q)| (*m, *q)).collect();
    assert_eq!(marks.len(), 3);
    assert_eq!(marks[0].1, dec!(-1));
    assert_eq!(marks[1].1, dec!(-1));
    let (m0, m1) = (marks[0].0.unwrap(), marks[1].0.unwrap());
    // The mid of the latest quote: 2.05/2.25 at 150 s, 2.50/2.70 at 270 s.
    assert!((m0 - 2.15).abs() < 1e-9, "{m0}");
    assert!((m1 - 2.60).abs() < 1e-9, "{m1}");
    assert_eq!(marks[2], (None, dec!(0)));
}

#[test]
fn without_venue_quotes_an_unsubscribed_contract_never_fills() {
    #[derive(Debug)]
    struct Nothing;
    impl DataProvider for Nothing {
        fn answer(
            &mut self,
            _: Timestamp,
            _: &DataRequest,
            _: &Instruments,
        ) -> Option<DataPayload> {
            None
        }
    }
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    inst.intern(Instrument::with_defaults(
        InstrumentId::parse_occ("SPY270115P00500000").unwrap(),
    ));
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(dec!(100000))),
        inst.clone(),
    );
    let seen = Arc::new(Mutex::new(Seen::default()));
    engine
        .add_strategy(Box::new(Seller {
            seen,
            bought: false,
            holds: false,
        }))
        .unwrap();
    let events = (0..=10)
        .map(|m| {
            Event::new(
                t(60 * m),
                EventKind::Quote(Quote {
                    sym: SPY,
                    bid: 500.0,
                    ask: 500.1,
                    bid_size: 10.0,
                    ask_size: 10.0,
                }),
            )
        })
        .collect();
    let mut feeds = Merge::new();
    feeds.add(Box::new(VecFeed::new(events)));
    let done = Backtest::new(
        engine,
        SimBroker::new(caps, inst, Box::new(QuoteTouch)),
        feeds,
    )
    .with_data(Box::new(Nothing))
    .run()
    .unwrap();
    assert_eq!(done.bt.broker().position(PUT), dec!(0));
    assert_eq!(done.bt.venue_quotes(), 0);
    assert!(done.bt.broker().fills().iter().all(|f| f.sym == SPY));
}

/// Asks for quotes at 20 s (the risk gate prices a combo's legs from
/// them), then places, at 30 s, a sell of the put and a combo selling a
/// lower put and buying the call that no one fills (a net credit of 50 a
/// unit).
struct Spreader;

impl Strategy for Spreader {
    fn name(&self) -> &str {
        "spreader"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.schedule(t(20), 1);
        ctx.schedule(t(30), 0);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        if let EventKind::Timer(te) = &ev.kind
            && te.timer.tag == 1
        {
            ctx.request(DataRequest::Quotes {
                syms: vec![PUT, CALL, PUT2],
            });
        } else if let EventKind::Timer(_) = ev.kind {
            ctx.submit(OrderIntent {
                sym: PUT,
                side: Side::Sell,
                qty: Qty(dec!(1)),
                kind: OrderKind::Limit {
                    limit: Price(dec!(9)),
                },
                tif: TimeInForce::Gtc,
                extended_hours: false,
                position_intent: None,
            });
            let leg = |sym, side| stratwright_core::ComboLeg {
                sym,
                side,
                ratio: 1,
                position_intent: None,
            };
            ctx.submit_combo(stratwright_core::ComboIntent {
                legs: vec![leg(PUT2, Side::Sell), leg(CALL, Side::Buy)],
                qty: Qty(dec!(1)),
                net_limit: Some(Price(dec!(-50))),
                tif: TimeInForce::Gtc,
            });
        }
    }
}

/// An order on its way counts as soon as it leaves; a working combo's
/// legs count, each of them.
#[test]
fn orders_on_their_way_and_combo_legs_are_of_interest() {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    inst.intern(Instrument::with_defaults(
        InstrumentId::parse_occ("SPY270115P00500000").unwrap(),
    ));
    inst.intern(Instrument::with_defaults(
        InstrumentId::parse_occ("SPY270115C00600000").unwrap(),
    ));
    inst.intern(Instrument::with_defaults(
        InstrumentId::parse_occ("SPY270115P00450000").unwrap(),
    ));
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(dec!(100000))),
        inst.clone(),
    );
    engine.add_strategy(Box::new(Spreader)).unwrap();
    assert_eq!(
        engine
            .instruments()
            .lookup(&InstrumentId::parse_occ("SPY270115P00450000").unwrap()),
        Some(PUT2)
    );
    let events = (0..=3)
        .map(|m| {
            Event::new(
                t(60 * m),
                EventKind::Quote(Quote {
                    sym: SPY,
                    bid: 500.0,
                    ask: 500.1,
                    bid_size: 10.0,
                    ask_size: 10.0,
                }),
            )
        })
        .collect();
    let mut feeds = Merge::new();
    feeds.add(Box::new(VecFeed::new(events)));
    let store = Store::default();
    let calls = store.calls.clone();
    // Commands take 90 s to reach the venue: still on their way at 60 s.
    let broker = SimBroker::new(caps, inst, Box::new(QuoteTouch)).with_latency(Box::new(
        stratwright_sim::models::FixedLatency(std::time::Duration::from_secs(90)),
    ));
    let done = Backtest::new(engine, broker, feeds)
        .with_data(Box::new(store))
        .run()
        .unwrap();
    let calls = calls.lock().unwrap().clone();
    let at: Vec<(i64, Vec<SymbolId>)> = calls
        .iter()
        .map(|(ts, i)| {
            (
                ts.as_nanos() / 1_000_000_000 - 1_790_000_000,
                i.iter().copied().collect(),
            )
        })
        .collect();
    assert_eq!(
        at,
        vec![
            (60, vec![PUT, CALL, PUT2]),
            (120, vec![PUT, CALL, PUT2]),
            (180, vec![PUT, CALL, PUT2])
        ],
        "on their way at 60 s, working from 120 s"
    );
    assert_eq!(done.bt.broker().open_orders(), 1, "the single order works");
    assert!(done.bt.broker().fills().is_empty());
}

/// A position only the venue can mark (its quotes come from the provider,
/// never a stream) values the report at the venue's mark, as a live
/// account would, ahead of the engine's old one from a data reply. A
/// streamed position is valued as the strategies see it.
#[test]
fn the_report_values_what_nothing_streams_at_the_venues_mark() {
    let (done, seen, _) = run_with(true);
    let e = done.bt.engine();
    assert_eq!(e.ledger().qty(PUT), Qty(dec!(-1)), "held to the end");
    // The engine's mark is the reply's at 20 s, its 1.90 / 2.10.
    assert_eq!(e.market().mark(PUT), Some(2.0));
    assert_eq!(done.bt.broker().mark(PUT), Some(Price(dec!(2.6))));
    // Cash: 100,000, less the share at 500.10, plus the put at 2.00 × 100.
    // The share at its 500.05 mid; the put at the venue's 2.60 mid.
    let want = 100_000.0 - 500.1 + 200.0 + 500.05 - 260.0;
    let r = &done.report;
    assert!(!r.curve.is_empty());
    assert!(r.curve.iter().all(|(_, e)| e.is_finite()), "{:?}", r.curve);
    assert!((r.final_equity - want).abs() < 1e-9, "{}", r.final_equity);
    assert!(r.total_return.is_finite() && r.max_drawdown.is_finite());
    // The strategy never saw a venue quote.
    assert!(seen.lock().unwrap().quotes.iter().all(|s| *s == SPY));
}

/// Answers quotes requests as the store does; has no venue quotes.
#[derive(Debug)]
struct RepliesOnly;

impl DataProvider for RepliesOnly {
    fn answer(
        &mut self,
        now: Timestamp,
        req: &DataRequest,
        inst: &Instruments,
    ) -> Option<DataPayload> {
        Store::default().answer(now, req, inst)
    }
}

/// Streams SPY; at 20 s asks for the put's quote, if it `asks`.
struct Asker {
    asks: bool,
}

impl Strategy for Asker {
    fn name(&self) -> &str {
        "asker"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        if self.asks {
            ctx.schedule(t(20), 0);
        }
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        if let EventKind::Timer(_) = ev.kind {
            ctx.request(DataRequest::Quotes { syms: vec![PUT] });
        }
    }
}

/// A position the venue cannot mark (it has had no quote for it, none
/// streamed and none from the provider: here, one adopted) is valued at
/// the engine's mark from a data reply, as before. With neither, the
/// samples are missing, and the drawdown says so rather than reading 0.
#[test]
fn what_the_venue_cannot_mark_is_valued_at_the_engines_mark_or_not_at_all() {
    for asks in [true, false] {
        let mut inst = Instruments::new();
        inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        let put = Instrument::with_defaults(InstrumentId::parse_occ("SPY270115P00500000").unwrap());
        inst.intern(put.clone());
        let caps = VenueCapabilities::permissive();
        let mut engine = Engine::new(
            EngineConfig::new(caps.clone(), Money(dec!(100000))),
            inst.clone(),
        );
        engine.add_strategy(Box::new(Asker { asks })).unwrap();
        engine
            .adopt(&stratwright_core::Adoption {
                strategy: "asker".into(),
                instrument: put,
                qty: Qty(dec!(-1)),
                avg_cost: Price(dec!(4.2)),
            })
            .unwrap();
        let events = (0..=10)
            .map(|m| {
                Event::new(
                    t(60 * m),
                    EventKind::Quote(Quote {
                        sym: SPY,
                        bid: 500.0,
                        ask: 500.1,
                        bid_size: 10.0,
                        ask_size: 10.0,
                    }),
                )
            })
            .collect();
        let mut feeds = Merge::new();
        feeds.add(Box::new(VecFeed::new(events)));
        let done = Backtest::new(
            engine,
            SimBroker::new(caps, inst, Box::new(QuoteTouch)),
            feeds,
        )
        .with_data(Box::new(RepliesOnly))
        .run()
        .unwrap();
        assert_eq!(done.bt.broker().mark(PUT), None, "the venue never saw it");
        let r = &done.report;
        assert!(!r.curve.is_empty());
        if asks {
            // The reply's 1.90 / 2.10: 2.00 × 100 owed.
            assert!(
                (r.final_equity - 99_800.0).abs() < 1e-9,
                "{}",
                r.final_equity
            );
            assert!(r.max_drawdown.is_finite());
        } else {
            assert!(r.final_equity.is_nan());
            assert!(r.max_drawdown.is_nan(), "{}", r.max_drawdown);
        }
    }
}

/// Answers a Quotes request with `put` (bid, ask) for the put.
#[derive(Debug)]
struct PutAt(f64, f64);

impl DataProvider for PutAt {
    fn answer(
        &mut self,
        now: Timestamp,
        req: &DataRequest,
        _: &Instruments,
    ) -> Option<DataPayload> {
        let DataRequest::Quotes { syms } = req else {
            return None;
        };
        Some(DataPayload::Quotes(
            syms.iter()
                .filter(|s| **s == PUT)
                .map(|&sym| {
                    let q = Quote {
                        sym,
                        bid: self.0,
                        ask: self.1,
                        bid_size: 10.0,
                        ask_size: 10.0,
                    };
                    stratwright_core::QuoteAt::new(q, Some(now))
                })
                .collect(),
        ))
    }
}

/// A short put (2, adopted at 0.30) and a long call (1, at 0.10), their
/// books as `streamed` (sym, bid, ask) at 10 s, and the put's quote from a
/// data reply at 20 s when `reply`: the report's final equity and drawdown.
fn one_sided(streamed: &[(SymbolId, f64, f64)], reply: Option<(f64, f64)>) -> (f64, f64) {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    for occ in ["SPY270115P00500000", "SPY270115C00600000"] {
        inst.intern(Instrument::with_defaults(
            InstrumentId::parse_occ(occ).unwrap(),
        ));
    }
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(dec!(100000))),
        inst.clone(),
    );
    engine
        .add_strategy(Box::new(Asker {
            asks: reply.is_some(),
        }))
        .unwrap();
    for (sym, qty, cost) in [(PUT, dec!(-2), dec!(0.30)), (CALL, dec!(1), dec!(0.10))] {
        engine
            .adopt(&stratwright_core::Adoption {
                strategy: "asker".into(),
                instrument: inst.get(sym).unwrap().clone(),
                qty: Qty(qty),
                avg_cost: Price(cost),
            })
            .unwrap();
    }
    let q = |sym, bid, ask| Quote {
        sym,
        bid,
        ask,
        bid_size: 10.0,
        ask_size: 10.0,
    };
    let mut events: Vec<Event> = (0..=10)
        .map(|m| Event::new(t(60 * m), EventKind::Quote(q(SPY, 500.0, 500.1))))
        .collect();
    for &(sym, bid, ask) in streamed {
        events.push(Event::new(t(10), EventKind::Quote(q(sym, bid, ask))));
    }
    events.sort_by_key(|e| e.ts);
    let mut feeds = Merge::new();
    feeds.add(Box::new(VecFeed::new(events)));
    let (bid, ask) = reply.unwrap_or((0.0, 0.0));
    let done = Backtest::new(
        engine,
        SimBroker::new(caps, inst, Box::new(QuoteTouch)),
        feeds,
    )
    .with_data(Box::new(PutAt(bid, ask)))
    .run()
    .unwrap();
    (done.report.final_equity, done.report.max_drawdown)
}

fn near(got: f64, want: f64) {
    assert!((got - want).abs() < 1e-9, "{got}, not {want}");
}

/// A book with no bid (or no ask) has no mark. A position in one is valued
/// at what it could be closed at, rather than leaving the sample (and so
/// the drawdown) unknown: a long at the bid, or nothing with no bid; a
/// short at the ask. A mark, where there is one, still comes first.
#[test]
fn a_one_sided_book_values_a_position_at_what_closing_it_would_take() {
    // The put: 2 × 0.05 × 100 to buy back. The call: no bid, worth nothing.
    let (eq, dd) = one_sided(&[(PUT, 0.0, 0.05), (CALL, 0.0, 0.03)], None);
    near(eq, 100_000.0 - 10.0);
    assert!(dd.is_finite(), "{dd}");
    // The call with a bid but no ask sells at its bid.
    let (eq, _) = one_sided(&[(PUT, 0.0, 0.05), (CALL, 0.02, 0.0)], None);
    near(eq, 100_000.0 - 10.0 + 2.0);
    // A short with no ask cannot be closed: unknown, as before.
    let (eq, dd) = one_sided(&[(PUT, 0.02, 0.0), (CALL, 0.0, 0.03)], None);
    assert!(eq.is_nan() && dd.is_nan(), "{eq} {dd}");
    // Two-sided books: their mids, as before (2 × 0.06 × 100 owed, 0.05
    // × 100 held).
    let (eq, _) = one_sided(&[(PUT, 0.05, 0.07), (CALL, 0.04, 0.06)], None);
    near(eq, 100_000.0 - 12.0 + 5.0);
    // The engine's mark from a later two-sided reply beats the venue's
    // one-sided book, which saw no reply: 2 × 2.00 × 100.
    let (eq, _) = one_sided(&[(PUT, 0.0, 0.05), (CALL, 0.0, 0.03)], Some((1.90, 2.10)));
    near(eq, 100_000.0 - 400.0);
    // Both one-sided: the venue's quote first (0.05, not the reply's 0.08).
    let (eq, _) = one_sided(&[(PUT, 0.0, 0.05), (CALL, 0.0, 0.03)], Some((0.0, 0.08)));
    near(eq, 100_000.0 - 10.0);
    // Only a one-sided reply, which the venue never saw: the engine's
    // quote bounds it.
    let (eq, _) = one_sided(&[(CALL, 0.0, 0.03)], Some((0.0, 0.08)));
    near(eq, 100_000.0 - 16.0);
}
