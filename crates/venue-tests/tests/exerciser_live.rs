//! The paper exerciser through the live runtime against SimVenue, on
//! tokio's paused clock: every order path in one cycle, flat afterwards,
//! and the journal replays.

use std::{sync::Arc, time::Duration};

use rust_decimal::Decimal;
use stratwright_core::{
    EventKind, Instrument, InstrumentId, Instruments, Money, OrderStatus, Price, Qty, Quote,
    SymbolId, Timestamp, VenueCapabilities,
};
use stratwright_engine::{Engine, EngineConfig};
use stratwright_live::{Clock, LiveConfig, channels, journal, run};
use stratwright_strategies::{Exerciser, ExerciserConfig};
use stratwright_venue_tests::SimVenue;

fn engine() -> Engine {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::crypto(
        "BTC", "USD",
    )));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(Decimal::from(1000)));
    cfg.seed = 3;
    cfg.risk.max_order_notional = Some(Money(Decimal::from(50)));
    let mut e = Engine::new(cfg, inst);
    e.add_strategy(Box::new(Exerciser::new(ExerciserConfig {
        instrument: InstrumentId::crypto("BTC", "USD"),
        qty: Decimal::new(4, 4),
        every: Duration::from_secs(1800),
        step: Duration::from_secs(20),
        away: Decimal::new(2, 2),
        tick: Decimal::new(1, 2),
    })))
    .unwrap();
    e
}

#[tokio::test(start_paused = true)]
async fn one_cycle_walks_every_order_path_and_ends_flat() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let mut lc = LiveConfig::new(3, path.clone());
    lc.reconcile_every = None;
    let (h, inputs) = channels(&lc);
    let clock = Clock::starting_at(Timestamp::from_secs(1_780_000_000));
    let mut caps = VenueCapabilities::permissive();
    caps.name = "sim".into();
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::crypto(
        "BTC", "USD",
    )));
    let venue = Arc::new(SimVenue::new(caps, inst, h.reports.clone(), clock));
    let task = tokio::spawn(run(engine(), venue.clone(), h.clone(), inputs, clock, lc));
    // A quote every second; the market feeds both the engine and the venue.
    for i in 0..400 {
        let mid = 100_000.0 + f64::from(i % 7);
        let q = Quote {
            sym: SymbolId(0),
            bid: mid - 5.0,
            ask: mid + 5.0,
            bid_size: 1.0,
            ask_size: 1.0,
        };
        venue.market(EventKind::Quote(q));
        h.market.quote(q);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    h.stop().await;
    let s = task.await.unwrap().unwrap();
    assert_eq!(s.halted, None);
    let e = &s.final_engine;
    let st: Vec<OrderStatus> = e.orders().map(|o| o.status()).collect();
    assert_eq!(
        st,
        vec![
            OrderStatus::Replaced,
            OrderStatus::Canceled,
            OrderStatus::Filled,
            OrderStatus::Filled,
        ],
        "{:#?}",
        e.orders().collect::<Vec<_>>()
    );
    assert_eq!(e.ledger().qty(SymbolId(0)), Qty::ZERO);
    let o = e.orders().nth(2).unwrap();
    assert!(
        matches!(o.intent.kind, stratwright_core::OrderKind::Limit { limit } if limit > Price(Decimal::from(100_000)))
    );
    let mut fresh = engine();
    let rep = journal::replay(&mut fresh, 3, &journal::read(&path).unwrap()).unwrap();
    assert_eq!(rep.first_mismatch, None);
}
