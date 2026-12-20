//! `backtest` end to end from a store: what it writes and says. And the
//! settings it checks, and the latency it applies.

use jiff::civil::Date;
use stratwright_core::{Bar, Event, EventKind, SymbolId, Timestamp};
use stratwright_data::{Adjustment, BarRow, Store, utc_date};
use stratwright_research::{Config, Data, backtest, load, simulate, sweep::midnight};

const T0: i64 = 1_735_689_600; // 2025-01-01T00:00Z

/// Hourly closes up for a day, down for a day, up for a day.
fn px(h: i64) -> f64 {
    let d = h % 48;
    100.0 + if d < 24 { d as f64 } else { (48 - d) as f64 }
}

fn store(dir: &std::path::Path) -> Store {
    let store = Store::new(dir);
    let mut by_day: std::collections::BTreeMap<Date, Vec<BarRow>> = Default::default();
    for h in 1..=72i64 {
        let ts = Timestamp::from_secs(T0 + h * 3600);
        by_day.entry(utc_date(ts)).or_default().push(BarRow {
            ts,
            span_secs: 3600,
            open: px(h),
            high: px(h),
            low: px(h),
            close: px(h),
            volume: 1.0,
        });
    }
    for (d, rows) in by_day {
        store
            .write_bars("alpaca", "BTC/USD", 3600, Adjustment::Raw, d, &rows)
            .unwrap();
    }
    store
}

fn config(extra: &str, fast: usize, slow: usize) -> Config {
    Config::parse(&format!(
        r#"
title = "Trial"
start = "2025-01-01"
end = "2025-01-04"
initial_cash = 10000
{extra}
[bars]
span_secs = 3600
adjustment = "raw"
[[strategy]]
kind = "sma_cross"
symbol = "BTC/USD"
fast = {fast}
slow = {slow}
weight = 0.5
"#
    ))
    .unwrap()
}

#[test]
fn a_backtest_writes_its_report_files_and_says_what_happened() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let out = dir.path().join("out");
    let summary = backtest(&config("", 2, 3), &store, &out).unwrap();
    // The end date is exclusive: the bar at its midnight is not loaded.
    assert!(
        summary.starts_with("Trial\nBTC/USD: 71 bars\nevents 77\n"),
        "{summary}"
    );
    assert!(
        summary.contains("\norders accepted 3  rejected by risk 0  by venue 0  expired 0\n"),
        "{summary}"
    );
    // The crosses up and down were decided and logged.
    let decisions = std::fs::read_to_string(out.join("decisions.jsonl")).unwrap();
    let n = decisions.lines().count();
    assert!(n >= 2, "{decisions}");
    assert!(
        summary.contains(&format!("decisions {n} (decisions.jsonl)")),
        "{summary}"
    );
    // Nothing below a warning is quoted.
    assert!(
        !summary.contains("Info ") && !summary.contains("Debug "),
        "{summary}"
    );
    assert_eq!(
        std::fs::read_to_string(out.join("summary.txt")).unwrap(),
        summary
    );
    for f in ["report.html", "curve.parquet", "fills.parquet"] {
        assert!(std::fs::metadata(out.join(f)).unwrap().len() > 0, "{f}");
    }
}

#[test]
fn sma_cross_needs_zero_below_fast_below_slow() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    for (fast, slow) in [(3, 3), (0, 3), (4, 3)] {
        let cfg = config("", fast, slow);
        let data = load(&cfg, &store).unwrap();
        let e = simulate(&cfg, &data, None).err().unwrap();
        assert!(e.contains("need 0 < fast < slow"), "{fast} {slow}: {e}");
    }
}

#[test]
fn latency_delays_every_fill() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let first_fill = |extra: &str| {
        let cfg = config(extra, 2, 3);
        let data = load(&cfg, &store).unwrap();
        let done = simulate(&cfg, &data, None).unwrap();
        done.bt.broker().fills()[0].ts
    };
    let (now, late) = (first_fill(""), first_fill("latency_ms = 7200000"));
    assert!(
        late.as_nanos() - now.as_nanos() >= 2 * 3_600_000_000_000,
        "{now} {late}"
    );
}

#[test]
fn data_spans_its_first_to_last_event() {
    let bar = |h: i64| {
        Event::new(
            Timestamp::from_secs(T0 + h * 3600),
            EventKind::Bar(Bar {
                sym: SymbolId(0),
                span_secs: 3600,
                open: 1.0,
                high: 1.0,
                low: 1.0,
                close: 1.0,
                volume: 1.0,
            }),
        )
    };
    let data = Data::from_events(vec!["BTC/USD".into()], vec![bar(2), bar(5), bar(9)]);
    assert_eq!(
        data.span(),
        Some((
            Timestamp::from_secs(T0 + 2 * 3600),
            Timestamp::from_secs(T0 + 9 * 3600)
        ))
    );
    assert_eq!(
        Data::from_events(vec!["BTC/USD".into()], vec![]).span(),
        None
    );
    assert_eq!(
        midnight(Date::constant(2025, 1, 1)),
        Timestamp::from_secs(T0)
    );
}
