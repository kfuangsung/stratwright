//! Golden parity for Python strategies: the Python SMA cross
//! (`python/stratwright/strategies/sma_cross.py`), run inside the engine,
//! must produce exactly the Rust `SmaCross`'s fills, equity curve and
//! recorded decisions. Runs on seeded synthetic bars, crypto (fractional
//! sizing, GTC) and equity (whole shares, DAY), so it needs no cached data.

use std::ffi::CString;

use pyo3::prelude::*;
use stratwright_core::{Bar, Event, EventKind, SymbolId, Timestamp};
use stratwright_py::PyStrategy;
use stratwright_research::{Config, Data, simulate, simulate_with};

const PORT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/python/stratwright/strategies/sma_cross.py"
);

fn config(symbol: &str, fast: usize, slow: usize, weight: &str) -> Config {
    Config::parse(&format!(
        "start = \"2024-01-01\"\nend = \"2024-03-01\"\ninitial_cash = 100000\n\
         [bars]\nadjustment = \"raw\"\n[fill]\nmodel = \"next_bar_open\"\n\
         [[strategy]]\nkind = \"sma_cross\"\nsymbol = \"{symbol}\"\nfast = {fast}\nslow = {slow}\nweight = {weight}\n"
    ))
    .unwrap()
}

/// Hourly bars: a deterministic noisy wave.
fn data(symbol: &str, n: i64, seed: u64) -> Data {
    let mut x = seed;
    let mut px = 100.0f64;
    let events = (1..=n)
        .map(|h| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let u = (x >> 11) as f64 / (1u64 << 53) as f64 - 0.5;
            let open = px;
            px *= 1.0 + 0.008 * u + 0.002 * (h as f64 / 25.0).sin();
            Event::new(
                Timestamp::from_secs(1_704_067_200 + h * 3600),
                EventKind::Bar(Bar {
                    sym: SymbolId(0),
                    span_secs: 3600,
                    open,
                    high: open.max(px),
                    low: open.min(px),
                    close: px,
                    volume: 1.0,
                }),
            )
        })
        .collect();
    Data::from_events(vec![symbol.into()], events)
}

fn compare(symbol: &str, fast: usize, slow: usize, weight: &str) {
    let cfg = config(symbol, fast, slow, weight);
    let data = data(symbol, 1400, fast as u64 * 31 + slow as u64);
    let rust = simulate(&cfg, &data, None).unwrap();
    let py = Python::attach(|py| {
        let code = std::fs::read_to_string(PORT).unwrap();
        let m = PyModule::from_code(
            py,
            &CString::new(code).unwrap(),
            &CString::new(PORT).unwrap(),
            c"sma_cross_port",
        )
        .unwrap();
        let obj = m
            .getattr("SmaCross")
            .unwrap()
            .call1((symbol, fast, slow, weight.parse::<f64>().unwrap()))
            .unwrap();
        let s = PyStrategy::new(py, obj.unbind()).unwrap();
        let err = s.error_handle();
        let done = simulate_with(&cfg, &data, None, Some(vec![Box::new(s)])).unwrap();
        assert_eq!(*err.lock().unwrap(), None);
        done
    });
    let fills = |d: &stratwright_sim::Finished| {
        d.bt.broker()
            .fills()
            .iter()
            .map(|f| (f.ts, f.side, f.qty, f.px, f.fee))
            .collect::<Vec<_>>()
    };
    let (rf, pf) = (fills(&rust), fills(&py));
    assert!(
        rf.len() >= 4,
        "{symbol} {fast}/{slow}: too few fills to mean anything"
    );
    assert_eq!(rf, pf, "{symbol} {fast}/{slow}: fills differ");
    assert_eq!(rust.report.curve, py.report.curve, "equity curves differ");
    let decisions = |d: &stratwright_sim::Finished| {
        d.bt.decisions()
            .map(|(t, _, x)| (t, x.clone()))
            .collect::<Vec<_>>()
    };
    let (rd, pd) = (decisions(&rust), decisions(&py));
    assert!(!rd.is_empty(), "the Rust strategy records its crosses");
    assert_eq!(rd, pd, "{symbol} {fast}/{slow}: decisions differ");
}

#[test]
fn the_python_sma_cross_equals_the_rust_one() {
    compare("BTC/USD", 5, 20, "0.5");
    compare("BTC/USD", 12, 48, "0.9");
    compare("SPY", 8, 30, "0.75");
}
