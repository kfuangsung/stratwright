//! The no-lookahead harness (`stratwright_sim::lookahead`) on a reference
//! strategy, and an A/B check that it catches a strategy that peeks.
//! Perturbing prices after a cut must not change any command at or before
//! it.

use rand_chacha::ChaCha8Rng;
use rand_core::{RngCore, SeedableRng};
use rust_decimal::Decimal;
use stratwright_core::{
    Bar, Event, EventKind, Instrument, InstrumentId, Instruments, Money, OrderIntent, OrderKind,
    Qty, Side, SymbolId, TimeInForce, Timestamp, VecFeed, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_sim::{Backtest, Merge, SimBroker, lookahead, models::NextBarOpen};
use stratwright_strategies::SmaCross;

const HOUR: i64 = 3600;
const T0: i64 = 1_704_067_200; // 2024-01-01T00:00Z

fn btc() -> InstrumentId {
    InstrumentId::crypto("BTC", "USD")
}

/// Hourly bars: a seeded random walk with a slow wave, so crosses happen.
fn bars(n: usize, seed: u64) -> Vec<Event> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut px = 100.0f64;
    (1..=n as i64)
        .map(|h| {
            let u = rng.next_u64() as f64 / u64::MAX as f64 - 0.5;
            let open = px;
            px *= 1.0 + 0.01 * u + 0.003 * (h as f64 / 30.0).sin();
            Event::new(
                Timestamp::from_secs(T0 + h * HOUR),
                EventKind::Bar(Bar {
                    sym: SymbolId(0),
                    span_secs: 3600,
                    open,
                    high: open.max(px) * 1.001,
                    low: open.min(px) * 0.999,
                    close: px,
                    volume: 1.0,
                }),
            )
        })
        .collect()
}

fn backtest(
    strategy: Box<dyn Strategy>,
    events: &[Event],
    p: Option<(Timestamp, u64)>,
) -> Backtest {
    let mut instruments = Instruments::default();
    instruments.intern(Instrument::with_defaults(btc()));
    let caps = VenueCapabilities::permissive();
    let mut engine = Engine::new(
        EngineConfig::new(caps.clone(), Money(Decimal::from(100_000))),
        instruments.clone(),
    );
    engine.add_strategy(strategy).unwrap();
    let feed = VecFeed::new(events.to_vec());
    let mut feeds = Merge::new();
    match p {
        None => feeds.add(Box::new(feed)),
        Some((cut, seed)) => feeds.add(Box::new(lookahead::Perturb::new(feed, cut, seed, 0.05))),
    }
    Backtest::new(
        engine,
        SimBroker::new(caps, instruments, Box::new(NextBarOpen)),
        feeds,
    )
}

#[test]
fn an_honest_strategy_passes_the_harness() {
    let events = bars(600, 11);
    let cuts = lookahead::check(
        |p| {
            let s = SmaCross::new(btc(), 5, 20, Decimal::new(5, 1));
            backtest(Box::new(s), &events, p)
        },
        6,
        42,
    )
    .unwrap_or_else(|leak| panic!("{leak}"));
    assert!(cuts > 0, "no cut points: nothing was checked");
}

/// Buys whenever the next bar's close (smuggled in from the feed) is
/// higher than this one's.
#[derive(Debug)]
struct Peek {
    future: Vec<f64>,
    seen: usize,
    sym: Option<SymbolId>,
}

impl Strategy for Peek {
    fn name(&self) -> &str {
        "peek"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        self.sym = ctx.lookup(&btc());
        ctx.subscribe(self.sym.unwrap());
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        let EventKind::Bar(b) = ev.kind else { return };
        if self.future.get(self.seen + 1).is_some_and(|n| *n > b.close) {
            ctx.submit(OrderIntent {
                sym: self.sym.unwrap(),
                side: Side::Buy,
                qty: Qty(Decimal::ONE),
                kind: OrderKind::Market,
                tif: TimeInForce::Gtc,
                extended_hours: false,
                position_intent: None,
            });
        }
        self.seen += 1;
    }
}

#[test]
fn the_harness_catches_a_peek() {
    let events = bars(200, 3);
    let build = |p: Option<(Timestamp, u64)>| {
        // The cheat reads closes from the same (possibly perturbed) feed.
        let mut probe: Box<dyn stratwright_core::Feed> = match p {
            None => Box::new(VecFeed::new(events.clone())),
            Some((cut, seed)) => Box::new(lookahead::Perturb::new(
                VecFeed::new(events.clone()),
                cut,
                seed,
                0.05,
            )),
        };
        let mut future = vec![];
        while let Some(e) = probe.next() {
            if let EventKind::Bar(b) = e.kind {
                future.push(b.close);
            }
        }
        let peek = Peek {
            future,
            seen: 0,
            sym: None,
        };
        backtest(Box::new(peek), &events, p)
    };
    assert!(
        lookahead::check(build, 6, 42).is_err(),
        "a strategy that reads the next close must fail the harness"
    );
}
