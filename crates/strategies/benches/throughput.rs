//! Backtest throughput on minute bars: the design's target is at least
//! 1M events per second per core. Run: `cargo bench -p stratwright-strategies`.

use std::{hint::black_box, time::Duration};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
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

fn feeds(instruments: &mut Instruments) -> Vec<VecFeed> {
    (0..SYMS)
        .map(|k| {
            let sym = instruments.intern(Instrument::with_defaults(InstrumentId::Equity {
                ticker: format!("S{k}"),
            }));
            let mut px = 100.0f64;
            let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ k as u64;
            VecFeed::new(
                (0..BARS)
                    .map(|i| {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        let r = (x % 2001) as f64 / 1000.0 - 1.0;
                        let open = px;
                        px *= 1.0 + 0.001 * r;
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
                    .collect(),
            )
        })
        .collect()
}

fn bench(c: &mut Criterion) {
    let mut instruments = Instruments::default();
    let data = feeds(&mut instruments);
    let mut g = c.benchmark_group("backtest");
    g.throughput(Throughput::Elements((SYMS * BARS) as u64));
    g.sample_size(10).measurement_time(Duration::from_secs(20));
    g.bench_function("sma_cross_4x250k_minute_bars", |b| {
        b.iter(|| {
            let caps = VenueCapabilities::permissive();
            let mut engine = Engine::new(
                EngineConfig::new(caps.clone(), Money(Decimal::from(1_000_000))),
                instruments.clone(),
            );
            for k in 0..SYMS {
                engine
                    .add_strategy(Box::new(SmaCross::new(
                        InstrumentId::Equity {
                            ticker: format!("S{k}"),
                        },
                        20,
                        50,
                        Decimal::new(2, 1),
                    )))
                    .unwrap();
            }
            let mut m = Merge::new();
            for f in &data {
                m.add(Box::new(f.clone()));
            }
            let broker = SimBroker::new(caps, instruments.clone(), Box::new(NextBarOpen));
            black_box(Backtest::new(engine, broker, m).run().unwrap().report.fills)
        })
    });
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
