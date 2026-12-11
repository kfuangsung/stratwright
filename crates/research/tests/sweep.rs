//! Sweeps and walk-forward over synthetic bars: parallel results equal
//! sequential ones, grids expand as written, folds tile the range.

use jiff::civil::Date;
use stratwright_core::{Bar, Event, EventKind, SymbolId, Timestamp};
use stratwright_research::{
    Config, Data, Metric, WalkForward,
    sweep::{self, best, expand, folds, midnight, run_grid},
};

const BASE: &str = r#"
start = "2025-01-01"
end = "2025-03-01"
initial_cash = 100000
[bars]
adjustment = "raw"
[[strategy]]
kind = "sma_cross"
symbol = "BTC/USD"
fast = 5
slow = 20
weight = 0.5
"#;

/// Hourly bars on a seeded wave with noise, for two months.
fn data() -> Data {
    let mut x: u64 = 7;
    let mut px = 100.0f64;
    let t0 = midnight(Date::constant(2025, 1, 1)).as_nanos() / 1_000_000_000;
    let events = (1..=24 * 59)
        .map(|h: i64| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let noise = ((x >> 33) as f64 / (1u64 << 31) as f64) - 0.5;
            let wave = ((h as f64) / 40.0).sin() * 0.004;
            px *= 1.0 + wave + noise * 0.01;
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
    Data::from_events(vec!["BTC/USD".into()], events)
}

fn table(text: &str) -> toml::Table {
    toml::from_str(text).unwrap()
}

#[test]
fn a_grid_expands_row_major_and_rejects_data_keys_and_typos() {
    let base = table(BASE);
    let pts = expand(
        &base,
        &table("\"strategy.0.fast\" = [3, 5]\n\"strategy.0.slow\" = [10, 20, 30]"),
    )
    .unwrap();
    assert_eq!(pts.len(), 6);
    assert_eq!(
        pts[1].0,
        vec![
            ("strategy.0.fast".to_owned(), "3".to_owned()),
            ("strategy.0.slow".to_owned(), "20".to_owned())
        ]
    );
    assert!(
        expand(&base, &table("\"strategy.0.symbol\" = [\"SPY\"]"))
            .unwrap_err()
            .contains("data")
    );
    assert!(
        expand(&base, &table("end = [\"2025-02-01\"]"))
            .unwrap_err()
            .contains("data")
    );
    assert!(
        expand(&base, &table("\"strategy.0.fsat\" = [1]"))
            .unwrap_err()
            .contains("fsat")
    );
    assert!(expand(&base, &table("\"strategy.3.fast\" = [1]")).is_err());
    assert!(expand(&base, &table("\"strategy.0.fast\" = []")).is_err());
}

#[test]
fn parallel_runs_equal_sequential_ones_in_grid_order() {
    let pts = expand(
        &table(BASE),
        &table(
            "\"strategy.0.fast\" = [3, 5, 8, 30]\n\"strategy.0.slow\" = [20, 40]\n\"strategy.0.weight\" = [0.3, 0.9]",
        ),
    )
    .unwrap();
    let data = data();
    let par = run_grid(&pts, &data, None);
    let one = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build()
        .unwrap();
    let seq = one.install(|| run_grid(&pts, &data, None));
    assert_eq!(par, seq);
    // fast=30 with slow=20 cannot run; it is reported, not fatal.
    assert_eq!(par.iter().filter(|p| p.result.is_err()).count(), 2);
    assert!(
        par.iter()
            .filter_map(|p| p.result.as_ref().ok())
            .any(|o| o.fills > 0)
    );
    // The same point run alone gives the same numbers.
    let alone = stratwright_research::simulate(&pts[0].1, &data, None)
        .unwrap()
        .report;
    assert_eq!(
        par[0].result.as_ref().unwrap().final_equity,
        alone.final_equity
    );
    let b = best(&par, Metric::Sharpe).unwrap();
    assert!(par[b].result.is_ok());
    assert!(sweep::grid_markdown("t", &par, Metric::Sharpe).contains(&par[b].label()));
}

#[test]
fn folds_tile_the_range_and_windows_cut_the_data() {
    let wf = WalkForward {
        train_days: 20,
        test_days: 10,
    };
    let (start, end) = (Date::constant(2025, 1, 1), Date::constant(2025, 3, 1));
    let f = folds(start, end, wf).unwrap();
    assert_eq!(f.len(), 3);
    assert_eq!(
        f[0],
        (
            (start, Date::constant(2025, 1, 21)),
            (Date::constant(2025, 1, 21), Date::constant(2025, 1, 31))
        )
    );
    for w in f.windows(2) {
        assert_eq!(w[1].1.0, w[0].1.1, "test windows are contiguous");
    }
    assert!(folds(start, Date::constant(2025, 1, 10), wf).is_err());

    let cfg = Config::parse(BASE).unwrap();
    let data = data();
    let pts = expand(&table(BASE), &table("\"strategy.0.fast\" = [3, 5]")).unwrap();
    let res =
        sweep::walk_forward(&pts, &data, cfg.start, cfg.end, wf, Metric::TotalReturn).unwrap();
    assert_eq!(res.len(), 3);
    for fold in &res {
        assert!(fold.chosen.is_some());
        assert!(matches!(fold.test_result, Some(Ok(_))));
    }
    // A window run sees only its own bars: its curve lies inside it.
    let (from, to) = (midnight(f[1].1.0), midnight(f[1].1.1));
    let r = stratwright_research::simulate(&cfg, &data, Some((from, to)))
        .unwrap()
        .report;
    assert!(!r.curve.is_empty());
    assert!(
        r.curve.iter().all(|(t, _)| *t >= from && *t < to),
        "{:?}",
        r.curve.first()
    );
    assert!(sweep::folds_markdown("t", &res, Metric::TotalReturn).contains("compounded"));
}
