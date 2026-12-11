//! The same strategy, unchanged, backtested against each venue's profile:
//! the signals and fills agree, and only what the venue decides differs
//! (its fees, the asset classes it trades).

use jiff::civil::Date;
use stratwright_core::{Bar, Event, EventKind, SymbolId, Timestamp};
use stratwright_research::{Config, Data, simulate, sweep::midnight};

fn config(venue: &str, symbol: &str) -> Config {
    Config::parse(&format!(
        r#"
venue = "{venue}"
start = "2025-01-01"
end = "2025-03-01"
initial_cash = 100000
[bars]
adjustment = "raw"
[[strategy]]
kind = "sma_cross"
symbol = "{symbol}"
fast = 5
slow = 20
weight = 0.5
"#
    ))
    .unwrap()
}

/// Hourly bars on a seeded wave with noise, for two months.
fn data(symbol: &str) -> Data {
    let mut x: u64 = 7;
    let mut px = 100.0f64;
    let t0 = midnight(Date::constant(2025, 1, 1)).as_nanos() / 1_000_000_000;
    let events = (1..=24 * 59)
        .map(|h: i64| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let noise = ((x >> 33) as f64 / (1u64 << 31) as f64) - 0.5;
            px *= 1.0 + ((h as f64) / 40.0).sin() * 0.004 + noise * 0.01;
            Event::new(
                Timestamp::from_secs(t0 + h * 3600),
                EventKind::Bar(Bar {
                    sym: SymbolId(0),
                    span_secs: 3600,
                    open: px,
                    high: px * 1.002,
                    low: px * 0.998,
                    close: px,
                    volume: 10.0,
                }),
            )
        })
        .collect();
    Data::from_events(vec![symbol.into()], events)
}

#[test]
fn one_strategy_two_venues() {
    let btc = data("BTC/USD");
    let a = simulate(&config("alpaca", "BTC/USD"), &btc, None)
        .unwrap()
        .report;
    let k = simulate(&config("kraken", "BTC/USD"), &btc, None)
        .unwrap()
        .report;
    assert!(a.fills > 10, "{}", a.fills);
    assert_eq!(a.fills, k.fills, "same signals, same orders, same fills");
    assert!((a.traded_notional - k.traded_notional).abs() / a.traded_notional < 0.05);
    // Taker fees: Kraken 0.40 %, Alpaca crypto 0.25 %.
    let ratio = k.fees / a.fees;
    assert!((1.5..1.7).contains(&ratio), "fee ratio {ratio}");

    // Kraken is crypto only: the same strategy on a stock never trades.
    let spy = data("SPY");
    let done = simulate(&config("kraken", "SPY"), &spy, None).unwrap();
    assert_eq!(done.report.fills, 0);
    assert!(done.bt.engine().stats().risk_rejects > 0);
    assert!(
        simulate(&config("alpaca", "SPY"), &spy, None)
            .unwrap()
            .report
            .fills
            > 0
    );

    let e = simulate(&config("nope", "BTC/USD"), &btc, None)
        .err()
        .unwrap();
    assert!(e.contains("known: alpaca, kraken"), "{e}");
}
