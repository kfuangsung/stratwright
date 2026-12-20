//! `Backtest::until` ends a run that a repeating timer would keep going
//! forever, and still stops the strategies.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    Event, EventKind, Instrument, InstrumentId, Instruments, Money, OrderIntent, OrderKind, Price,
    Qty, Quote, Side, SymbolId, TimeInForce, Timestamp, VecFeed, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_sim::{Backtest, Finished, Merge, SimBroker, models::QuoteTouch};

const SPY: SymbolId = SymbolId(0);

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_767_000_000 + s)
}

#[derive(Debug, Default)]
struct Seen {
    timers: Vec<Timestamp>,
    quotes: Vec<Timestamp>,
    stopped: Option<Timestamp>,
}

/// A timer every minute, forever (if `.1`); a resting limit buy on every
/// quote.
#[derive(Debug)]
struct EveryMinute(Arc<Mutex<Seen>>, bool);

impl Strategy for EveryMinute {
    fn name(&self) -> &str {
        "every-minute"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        if self.1 {
            let at = ctx.now().saturating_add(Duration::from_secs(60));
            ctx.schedule(at, 0);
        }
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Timer(_) => {
                self.0.lock().unwrap().timers.push(ev.ts);
                ctx.schedule(ev.ts.saturating_add(Duration::from_secs(60)), 0);
            }
            EventKind::Quote(_) => {
                self.0.lock().unwrap().quotes.push(ev.ts);
                ctx.submit(OrderIntent {
                    sym: SPY,
                    side: Side::Buy,
                    qty: Qty(dec!(1)),
                    kind: OrderKind::Limit {
                        limit: Price(dec!(599)),
                    },
                    tif: TimeInForce::Gtc,
                    extended_hours: false,
                    position_intent: None,
                });
            }
            _ => {}
        }
    }
    fn on_stop(&mut self, ctx: &mut Ctx<'_>) {
        self.0.lock().unwrap().stopped = Some(ctx.now());
    }
}

/// Quotes at 0, 90, 200 and 235 s (and 400 s, after the end), orders taking
/// 10 s to reach the venue.
fn run(until: Timestamp) -> (Finished, Seen) {
    run_with(until, true, &[0, 90, 200, 235, 400])
}

fn run_with(until: Timestamp, timers: bool, quotes: &[i64]) -> (Finished, Seen) {
    let q = |s: i64| {
        Event::new(
            t(s),
            EventKind::Quote(Quote {
                sym: SPY,
                bid: 600.0,
                ask: 600.1,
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
    let seen = Arc::new(Mutex::new(Seen::default()));
    engine
        .add_strategy(Box::new(EveryMinute(seen.clone(), timers)))
        .unwrap();
    let broker = SimBroker::new(caps, inst, Box::new(QuoteTouch)).with_latency(Box::new(
        stratwright_sim::models::FixedLatency(Duration::from_secs(10)),
    ));
    let mut feeds = Merge::new();
    feeds.add(Box::new(VecFeed::new(
        quotes.iter().map(|s| q(*s)).collect(),
    )));
    let done = Backtest::new(engine, broker, feeds)
        .until(until)
        .run()
        .unwrap();
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    (done, seen)
}

#[test]
fn a_repeating_timer_ends_at_until_and_the_strategies_still_stop() {
    let (done, seen) = run(t(240));
    // The timer at exactly `until` fires; the next does not.
    assert_eq!(seen.timers, vec![t(60), t(120), t(180), t(240)]);
    assert_eq!(seen.quotes, vec![t(0), t(90), t(200), t(235)]);
    // Stopped at the last instant processed: the 240 s timer, whose
    // commands leave 1 ns after it.
    let stopped = seen.stopped.expect("on_stop ran");
    assert!(
        stopped >= t(240) && stopped <= t(240).saturating_add(Duration::from_nanos(1)),
        "{stopped}"
    );
    let last = done.bt.journal().iter().map(|(ts, _)| *ts).max().unwrap();
    assert!(last <= stopped, "{last}");
    // The order sent at 235 s would reach the venue at 245 s: it never
    // does. The three before it do.
    assert_eq!(done.bt.broker().stats().accepted, 3);
    assert_eq!(done.report.fills, 0);
}

#[test]
fn until_past_the_data_runs_the_timers_on_to_it() {
    let (done, seen) = run(t(1000));
    let want: Vec<_> = (1..=16).map(|m| t(60 * m)).collect();
    assert_eq!(seen.timers, want, "every minute to 960 s");
    assert_eq!(seen.quotes.len(), 5);
    assert_eq!(done.bt.broker().stats().accepted, 5);
    assert!(seen.stopped.is_some());
}

#[test]
fn until_before_the_first_item_still_starts_and_stops() {
    let (done, seen) = run(t(-1));
    assert!(seen.timers.is_empty() && seen.quotes.is_empty());
    assert!(seen.stopped.is_some(), "on_stop ran");
    assert_eq!(done.bt.events(), 0);
}

/// With nothing else left, an order that would reach the venue after
/// `until` still does not.
#[test]
fn an_order_arriving_after_until_never_arrives_even_with_nothing_else_left() {
    let (done, seen) = run_with(t(240), false, &[0, 90, 200, 235]);
    assert_eq!(seen.quotes.len(), 4);
    assert_eq!(done.bt.broker().stats().accepted, 3);
    // Without `until`, it arrives.
    let (done, _) = run_with(t(1_000_000), false, &[0, 90, 200, 235]);
    assert_eq!(done.bt.broker().stats().accepted, 4);
}
