//! What a backtest keeps of its run (logs, decisions, the events stepped,
//! session samples), and the order modelled quotes arrive in.

use std::sync::{Arc, Mutex};

use rust_decimal::Decimal;
use stratwright_core::{
    Bar, Event, EventKind, Instrument, InstrumentId, Instruments, LogLevel, Money, Price, Right,
    SessionEvent, SessionPhase, StrategyId, SymbolId, Timestamp, VecFeed, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_sim::{
    Backtest, ChainModel, Finished, Merge, ModelChain, SimBroker, models::QuoteTouch,
};

const SPY: SymbolId = SymbolId(0);
const PUT: SymbolId = SymbolId(1);

/// Monday 2026-01-05 15:00 UTC, plus `s` seconds.
fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_767_625_200 + s)
}

fn bar(s: i64, close: f64) -> Event {
    Event::new(
        t(s),
        EventKind::Bar(Bar {
            sym: SPY,
            span_secs: 60,
            open: close,
            high: close,
            low: close,
            close,
            volume: 10.0,
        }),
    )
}

fn session(s: i64, phase: SessionPhase) -> Event {
    Event::new(t(s), EventKind::Session(SessionEvent::new(phase)))
}

/// Logs every event it sees, decides on every bar, and keeps what it saw.
#[derive(Debug)]
struct Diary(Arc<Mutex<Vec<(Timestamp, String)>>>);

impl Strategy for Diary {
    fn name(&self) -> &str {
        "diary"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
        ctx.subscribe(PUT);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        let what = match &ev.kind {
            EventKind::Bar(b) => format!("bar {}", b.sym.0),
            EventKind::Quote(q) => format!("quote {}", q.sym.0),
            EventKind::Session(s) => format!("session {:?}", s.phase),
            other => format!("{other:?}"),
        };
        ctx.log(LogLevel::Info, what.clone());
        if matches!(ev.kind, EventKind::Bar(_)) {
            ctx.decide("bar", "seen", [("n", 1.0)]);
        }
        self.0.lock().unwrap().push((ev.ts, what));
    }
}

fn run(events: Vec<Event>, chain: bool) -> (Finished, Vec<(Timestamp, String)>) {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    inst.intern(Instrument::with_defaults(InstrumentId::EquityOption {
        underlying: "SPY".into(),
        expiry: jiff::civil::date(2026, 1, 16),
        right: Right::Put,
        strike: Price(Decimal::from(600)),
    }));
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(Decimal::from(10_000))),
        inst.clone(),
    );
    let seen = Arc::new(Mutex::new(vec![]));
    engine.add_strategy(Box::new(Diary(seen.clone()))).unwrap();
    let mut feeds = Merge::new();
    feeds.add(Box::new(VecFeed::new(events)));
    let mut bt = Backtest::new(
        engine,
        SimBroker::new(caps, inst, Box::new(QuoteTouch)),
        feeds,
    );
    if chain {
        bt = bt.with_data(Box::new(ModelChain::new("SPY", ChainModel::default())));
    }
    let done = bt.run().unwrap();
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    (done, seen)
}

#[test]
fn a_run_keeps_its_logs_decisions_and_events_and_samples_at_each_close() {
    let (done, seen) = run(
        vec![
            session(0, SessionPhase::Open),
            bar(60, 600.0),
            bar(120, 601.0),
            session(130, SessionPhase::Close),
        ],
        false,
    );
    assert_eq!(seen.len(), 4);
    assert_eq!(done.bt.events(), 4, "four market events stepped");
    let logs: Vec<(Timestamp, &str)> = done
        .bt
        .logs()
        .iter()
        .filter(|l| l.strategy == Some(StrategyId(0)))
        .map(|l| (l.ts, l.msg.as_str()))
        .collect();
    assert_eq!(
        logs,
        [
            (t(0), "session Open"),
            (t(60), "bar 0"),
            (t(120), "bar 0"),
            (t(130), "session Close")
        ]
    );
    let decisions: Vec<(Timestamp, StrategyId, &str)> = done
        .bt
        .decisions()
        .map(|(ts, s, d)| (ts, s, d.key.as_str()))
        .collect();
    assert_eq!(
        decisions,
        [
            (t(60), StrategyId(0), "bar"),
            (t(120), StrategyId(0), "bar")
        ]
    );
    // The close gave one session sample: sessions, not UTC days.
    assert_eq!(done.report.period, "session");
    assert_eq!(done.report.curve, [(t(130), 10_000.0)]);

    // Without a close: UTC days.
    let (done, _) = run(vec![bar(60, 600.0)], false);
    assert_eq!(done.report.period, "utc-day");
    assert_eq!(done.bt.events(), 1);
}

#[test]
fn modelled_quotes_arrive_before_the_feed_event_they_are_priced_at() {
    let (done, seen) = run(vec![bar(60, 600.0), bar(120, 590.0)], true);
    let order: Vec<(Timestamp, &str)> = seen.iter().map(|(ts, w)| (*ts, w.as_str())).collect();
    // The contract is quoted at the spot of the bar it comes with, so the
    // quote precedes the bar at that instant.
    assert_eq!(
        order,
        [
            (t(60), "quote 1"),
            (t(60), "bar 0"),
            (t(120), "quote 1"),
            (t(120), "bar 0")
        ]
    );
    assert_eq!(done.bt.events(), 4);
}
