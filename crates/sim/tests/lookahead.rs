//! The no-lookahead check on two small strategies: one that trades on the
//! bars it has seen passes; one that reads the next bar's close fails, and
//! the leak names the first command that changed.

use rust_decimal::Decimal;
use stratwright_core::{
    Bar, Command, Event, EventKind, Feed, Instrument, InstrumentId, Instruments, Money,
    OrderIntent, OrderKind, Qty, Side, SymbolId, TimeInForce, Timestamp, VecFeed,
    VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_sim::{Backtest, Merge, SimBroker, lookahead, models::NextBarOpen};

const SPY: SymbolId = SymbolId(0);

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_767_000_000 + s)
}

/// Minute bars whose closes wander up and down.
fn bars(n: i64) -> Vec<Event> {
    (1..=n)
        .map(|i| {
            // Steps of +0.75 and −1.5: well within the 5% the check moves
            // later prices by.
            let close = 100.0 + ((i * 3) % 7) as f64 * 0.25;
            Event::new(
                t(60 * i),
                EventKind::Bar(Bar {
                    sym: SPY,
                    span_secs: 60,
                    open: close,
                    high: close + 1.0,
                    low: close - 1.0,
                    close,
                    volume: 1000.0,
                }),
            )
        })
        .collect()
}

fn buy() -> OrderIntent {
    OrderIntent {
        sym: SPY,
        side: Side::Buy,
        qty: Qty(Decimal::ONE),
        kind: OrderKind::Market,
        tif: TimeInForce::Gtc,
        extended_hours: false,
        position_intent: None,
    }
}

/// Buys after a bar that closed above the one before it.
#[derive(Debug, Default)]
struct Momentum(Option<f64>);

impl Strategy for Momentum {
    fn name(&self) -> &str {
        "momentum"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        let EventKind::Bar(b) = ev.kind else { return };
        if self.0.is_some_and(|p| b.close > p) {
            ctx.submit(buy());
        }
        self.0 = Some(b.close);
    }
}

/// Buys when the next close (read ahead from the feed) is higher.
#[derive(Debug)]
struct Peek {
    future: Vec<f64>,
    seen: usize,
}

impl Strategy for Peek {
    fn name(&self) -> &str {
        "peek"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        let EventKind::Bar(b) = ev.kind else { return };
        if self.future.get(self.seen + 1).is_some_and(|n| *n > b.close) {
            ctx.submit(buy());
        }
        self.seen += 1;
    }
}

fn feed(events: &[Event], p: Option<(Timestamp, u64)>) -> Box<dyn Feed> {
    let f = VecFeed::new(events.to_vec());
    match p {
        None => Box::new(f),
        Some((cut, seed)) => Box::new(lookahead::Perturb::new(f, cut, seed, 0.05)),
    }
}

fn backtest(s: Box<dyn Strategy>, events: &[Event], p: Option<(Timestamp, u64)>) -> Backtest {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(Decimal::from(1_000_000))),
        inst.clone(),
    );
    engine.add_strategy(s).unwrap();
    let mut feeds = Merge::new();
    feeds.add(feed(events, p));
    Backtest::new(
        engine,
        SimBroker::new(caps, inst, Box::new(NextBarOpen)),
        feeds,
    )
}

#[test]
fn a_strategy_of_the_past_passes_at_every_cut() {
    let events = bars(120);
    let cuts = lookahead::check(|p| backtest(Box::<Momentum>::default(), &events, p), 6, 7)
        .unwrap_or_else(|leak| panic!("{leak}"));
    assert_eq!(cuts, 6, "six distinct cut times");
}

#[test]
fn a_strategy_that_reads_ahead_is_caught_at_its_first_changed_command() {
    let events = bars(120);
    let build = |p: Option<(Timestamp, u64)>| {
        let mut probe = feed(&events, p);
        let future = std::iter::from_fn(|| probe.next())
            .filter_map(|e| match e.kind {
                EventKind::Bar(b) => Some(b.close),
                _ => None,
            })
            .collect();
        backtest(Box::new(Peek { future, seen: 0 }), &events, p)
    };
    let leak = lookahead::check(build, 6, 7).expect_err("the peek must be caught");
    // The commands before the leak agreed; at it, one run sent something
    // the other did not, or something else.
    assert_ne!(leak.clean, leak.perturbed, "{leak}");
    assert!(
        [&leak.clean, &leak.perturbed]
            .iter()
            .any(|c| matches!(c, Some((_, Command::Submit { .. })))),
        "{leak}"
    );
    assert!(
        [&leak.clean, &leak.perturbed]
            .iter()
            .all(|c| c.as_ref().is_none_or(|(ts, _)| *ts <= leak.cut)),
        "{leak}"
    );
    let clean = build(None).run().unwrap().bt;
    let before: Vec<&(Timestamp, Command)> = clean
        .journal()
        .iter()
        .filter(|(ts, c)| *ts <= leak.cut && !matches!(c, Command::Log { .. }))
        .collect();
    assert!(leak.index <= before.len());
    assert!(leak.index > 0, "the subscribe at the start agrees: {leak}");
}
