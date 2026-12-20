//! End to end with a modelled chain: a strategy asks for the option chain,
//! annotates it (IV and Greeks from the mid), picks the put nearest 0.30
//! delta about two weeks out, registers and buys it, and holds it to
//! expiry, where the venue settles it.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use rust_decimal::Decimal;
use stratwright_core::{
    AccountEvent, ChainRequest, DataPayload, DataRequest, Event, EventKind, Instrument,
    InstrumentId, Instruments, Money, OrderIntent, OrderKind, Qty, Quote, Right, SessionEvent,
    SessionPhase, Side, SymbolId, TimeInForce, Timestamp, VecFeed, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_options::chain::{self, Inputs, Row};
use stratwright_sim::{
    Backtest, ChainModel, Merge, ModelChain, SimBroker,
    models::{FixedLatency, QuoteTouch},
};

const SPY: SymbolId = SymbolId(0);

#[derive(Debug, Default)]
struct Outcome {
    picked: Option<(SymbolId, Row)>,
    bought: bool,
    settled: bool,
}

#[derive(Debug, Default)]
struct PickByDelta {
    asked: bool,
    picked: Option<SymbolId>,
    out: Arc<Mutex<Outcome>>,
}

impl Strategy for PickByDelta {
    fn name(&self) -> &str {
        "pick"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Quote(q) if q.sym == SPY && !self.asked => {
                self.asked = true;
                let today = jiff::civil::date(2026, 1, 5);
                ctx.request(DataRequest::OptionChain(ChainRequest {
                    underlying: "SPY".into(),
                    expiry_from: today,
                    expiry_to: today.checked_add(jiff::Span::new().days(30)).unwrap(),
                    right: Some(Right::Put),
                    strike_min: None,
                    strike_max: None,
                }));
            }
            EventKind::Data(d) => {
                let DataPayload::OptionChain(c) = d.payload.as_ref() else {
                    panic!("unexpected payload {:?}", d.payload);
                };
                let spot = ctx.quote(SPY).unwrap().mid();
                let rows = chain::annotate(
                    c,
                    Inputs {
                        spot,
                        now: ctx.now(),
                        rate: 0.04,
                        div: 0.0,
                    },
                );
                let expiry = chain::nearest_expiry(&rows, 14).unwrap();
                let same: Vec<Row> = rows.into_iter().filter(|r| r.expiry == expiry).collect();
                let row = chain::nearest_delta(&same, Right::Put, 0.30)
                    .unwrap()
                    .clone();
                let sym = ctx.register(Instrument::with_defaults(row.quote.id.clone()));
                ctx.subscribe(sym);
                self.picked = Some(sym);
                self.out.lock().unwrap().picked = Some((sym, row));
            }
            EventKind::Quote(q) if Some(q.sym) == self.picked => {
                let mut out = self.out.lock().unwrap();
                if !out.bought {
                    out.bought = true;
                    ctx.submit(OrderIntent {
                        sym: q.sym,
                        side: Side::Buy,
                        qty: Qty(Decimal::ONE),
                        kind: OrderKind::Market,
                        tif: TimeInForce::Day,
                        extended_hours: false,
                        position_intent: None,
                    });
                }
            }
            EventKind::Account(AccountEvent::OptionExpiry { .. }) => {
                self.out.lock().unwrap().settled = true
            }
            _ => {}
        }
    }
}

fn ts(day: i8, h: i8) -> Timestamp {
    let d = jiff::civil::date(2026, 1, day).at(h, 0, 0, 0);
    Timestamp::from_jiff(jiff::tz::Offset::UTC.to_timestamp(d).unwrap()).unwrap()
}

#[test]
fn chain_request_pick_by_delta_buy_and_settle() {
    let mut events = vec![];
    let mut px = 600.0;
    for day in 5..=16i8 {
        let wd = jiff::civil::date(2026, 1, day)
            .weekday()
            .to_monday_zero_offset();
        if wd >= 5 {
            continue;
        }
        events.push(Event::new(
            ts(day, 14).saturating_add(Duration::from_secs(1800)),
            EventKind::Session(SessionEvent::new(SessionPhase::Open)),
        ));
        for h in 15..=20 {
            px *= 1.0 + 0.003 * ((day as f64 * 7.0 + h as f64).sin());
            events.push(Event::new(
                ts(day, h),
                EventKind::Quote(Quote {
                    sym: SPY,
                    bid: px - 0.01,
                    ask: px + 0.01,
                    bid_size: 100.0,
                    ask_size: 100.0,
                }),
            ));
        }
        events.push(Event::new(
            ts(day, 21),
            EventKind::Session(SessionEvent::new(SessionPhase::Close)),
        ));
    }
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(Decimal::from(100_000))),
        inst.clone(),
    );
    let out = Arc::new(Mutex::new(Outcome::default()));
    engine
        .add_strategy(Box::new(PickByDelta {
            out: out.clone(),
            ..Default::default()
        }))
        .unwrap();
    let broker = SimBroker::new(caps, inst, Box::new(QuoteTouch))
        .with_latency(Box::new(FixedLatency(Duration::from_millis(1))));
    let mut feeds = Merge::new();
    feeds.add(Box::new(VecFeed::new(events)));
    let model = ChainModel::default();
    let done = Backtest::new(engine, broker, feeds)
        .with_data(Box::new(ModelChain::new("SPY", model)))
        .run()
        .unwrap();

    let s = out.lock().unwrap();
    let (sym, row) = s.picked.clone().expect("a contract was picked");
    assert_eq!(
        row.expiry,
        jiff::civil::date(2026, 1, 16),
        "the Friday nearest 14 days"
    );
    let delta = row.greeks.unwrap().delta;
    assert!((delta + 0.30).abs() < 0.06, "delta {delta}");
    // The mid is the model price, so the implied vol is the model's.
    let want = model.vol(600.0, row.strike);
    assert!(
        (row.iv.unwrap() - want).abs() < 1e-3,
        "{} vs {want}",
        row.iv.unwrap()
    );
    // The chain itself carries the model's volatility (at the spot of the
    // moment, near 600) and Greeks, which agree with what annotate
    // recovers from the mid.
    let src = &row.quote;
    assert!((src.iv.unwrap() - want).abs() < 1e-3);
    assert!((src.iv.unwrap() - row.iv.unwrap()).abs() < 1e-3);
    let g = src.greeks.unwrap();
    assert!((g.delta - delta).abs() < 1e-3, "{} vs {delta}", g.delta);
    assert!((g.vega - row.greeks.unwrap().vega).abs() < 1e-2);
    assert!(src.ts.is_some() && src.open_interest.is_none());
    assert!(s.bought && s.settled);
    let l = done.bt.engine().ledger();
    assert_eq!(l.qty(sym), Qty::ZERO, "settled at expiry");
    assert_eq!(done.bt.broker().stats().option_expiries, 1);
    assert_eq!(done.bt.broker().fills().len(), 1);
}
