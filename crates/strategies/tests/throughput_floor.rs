//! The phase 2 performance floor as a test: a backtest over 1M minute bars
//! must run at ≥1M events per second. Release builds only (CI runs it with
//! `--release`); criterion (`benches/throughput.rs`) gives the real number.

use rust_decimal::Decimal;
use stratwright_core::{
    Bar, Event, EventKind, Instrument, InstrumentId, Instruments, Money, Timestamp, VecFeed,
    VenueCapabilities,
};
use stratwright_engine::{Engine, EngineConfig};
use stratwright_sim::{Backtest, Merge, SimBroker, models::NextBarOpen};
use stratwright_strategies::SmaCross;

const SYMS: usize = 4;
const BARS: usize = 250_000;
const FLOOR_EVENTS_PER_SEC: f64 = 1_000_000.0;

#[test]
#[cfg_attr(debug_assertions, ignore = "timing is meaningless in debug builds")]
// The one wall-clock read in the crate: it measures the run, it does not
// feed it.
#[allow(clippy::disallowed_methods)]
fn a_million_minute_bars_run_at_a_million_events_per_second() {
    let mut instruments = Instruments::default();
    let mut m = Merge::new();
    for k in 0..SYMS {
        let sym = instruments.intern(Instrument::with_defaults(InstrumentId::equity(format!(
            "S{k}"
        ))));
        let mut px = 100.0f64;
        let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ k as u64;
        let events = (0..BARS)
            .map(|i| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let open = px;
                px *= 1.0 + 0.001 * ((x % 2001) as f64 / 1000.0 - 1.0);
                Event::new(
                    Timestamp::from_secs(1_700_000_000 + 60 * i as i64),
                    EventKind::Bar(Bar {
                        sym,
                        span_secs: 60,
                        open,
                        high: open.max(px),
                        low: open.min(px),
                        close: px,
                        volume: 1_000.0,
                    }),
                )
            })
            .collect();
        m.add(Box::new(VecFeed::new(events)));
    }
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(Decimal::from(1_000_000))),
        instruments.clone(),
    );
    for k in 0..SYMS {
        engine
            .add_strategy(Box::new(SmaCross::new(
                InstrumentId::equity(format!("S{k}")),
                20,
                50,
                Decimal::new(2, 1),
            )))
            .unwrap();
    }
    let bt = Backtest::new(
        engine,
        SimBroker::new(caps, instruments, Box::new(NextBarOpen)),
        m,
    );
    let t0 = std::time::Instant::now();
    let done = bt.run().unwrap();
    let secs = t0.elapsed().as_secs_f64();
    let rate = done.bt.events() as f64 / secs;
    eprintln!(
        "{} events in {secs:.3}s: {:.2}M events/s",
        done.bt.events(),
        rate / 1e6
    );
    assert!(done.report.fills > 1000, "the strategy must actually trade");
    assert!(
        rate >= FLOOR_EVENTS_PER_SEC,
        "{:.2}M events/s is under the 1M floor",
        rate / 1e6
    );
}
