//! The research and data commands, by the real binary, offline: what they
//! refuse before touching a network, and what they write and print.

use std::{path::Path, process::Command};

use jiff::civil::Date;
use stratwright_core::Timestamp;
use stratwright_data::{Adjustment, BarRow, Store, utc_date};

struct Out {
    ok: bool,
    stdout: String,
    stderr: String,
}

fn sw(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Out {
    let mut c = Command::new(env!("CARGO_BIN_EXE_stratwright"));
    c.current_dir(dir).args(args);
    for k in [
        "APCA_API_KEY_ID",
        "APCA_API_SECRET_KEY",
        "STRATWRIGHT_DATA",
        "STRATWRIGHT_MODE",
    ] {
        c.env_remove(k);
    }
    for (k, v) in env {
        c.env(k, v);
    }
    let o = c.output().unwrap();
    Out {
        ok: o.status.success(),
        stdout: String::from_utf8_lossy(&o.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&o.stderr).into_owned(),
    }
}

#[test]
fn downloads_refuse_what_cannot_be_had_before_asking() {
    let dir = tempfile::tempdir().unwrap();
    let range = [
        "--symbols",
        "BTC/USD",
        "--start",
        "2025-01-01",
        "--end",
        "2025-01-02",
    ];
    for extra in ["--quotes", "--calendar"] {
        let args: Vec<&str> = ["download", "--venue", "kraken"]
            .into_iter()
            .chain(range)
            .chain([extra])
            .collect();
        let o = sw(dir.path(), &args, &[]);
        assert!(!o.ok, "{extra}");
        assert!(
            o.stderr.contains("Kraken: crypto has no session calendar"),
            "{extra}: {}",
            o.stderr
        );
    }
    // Alpaca downloads only with a paper key.
    let args: Vec<&str> = ["download", "--venue", "alpaca"]
        .into_iter()
        .chain(range)
        .collect();
    let o = sw(
        dir.path(),
        &args,
        &[
            ("APCA_API_KEY_ID", "not-a-paper-key"),
            ("APCA_API_SECRET_KEY", "x"),
        ],
    );
    assert!(!o.ok);
    assert!(
        o.stderr.contains("refusing: not a paper key"),
        "{}",
        o.stderr
    );
    // Nothing was written.
    assert!(!dir.path().join("data").exists());
}

fn row(t: &str, outcome: &str) -> String {
    format!("{{\"ts\":\"{t}\",\"strategy\":\"s\",\"key\":\"k\",\"outcome\":\"{outcome}\"}}\n")
}

#[test]
fn a_decisions_diff_cuts_days_where_asked_and_names_its_two_logs() {
    let dir = tempfile::tempdir().unwrap();
    for d in ["here", "there"] {
        std::fs::create_dir(dir.path().join(d)).unwrap();
    }
    // 14:00Z and 04:00Z the next day: two UTC days, one New York day.
    let log = row("2026-01-05T14:00:00Z", "x") + &row("2026-01-06T04:00:00Z", "x");
    std::fs::write(dir.path().join("here/log.jsonl"), &log).unwrap();
    std::fs::write(dir.path().join("there/log.jsonl"), &log).unwrap();
    let diff = |a: &str, b: &str, extra: &[&str]| {
        let args: Vec<&str> = ["decisions", "diff", a, b]
            .iter()
            .chain(extra)
            .copied()
            .collect();
        let o = sw(dir.path(), &args, &[]);
        assert!(o.ok, "{}", o.stderr);
        o.stdout
    };
    let md = diff("here/log.jsonl", "there/log.jsonl", &[]);
    assert!(
        md.starts_with("# Decision diff: here/log vs there/log\n"),
        "{md}"
    );
    assert!(md.contains("\n2 days."), "{md}");
    let md = diff(
        "here/log.jsonl",
        "there/log.jsonl",
        &["--day-offset-hours", "-5"],
    );
    assert!(md.contains("\n1 days."), "{md}");
    let md = diff("here/log.jsonl", "here/log.jsonl", &[]);
    assert!(md.starts_with("# Decision diff: log vs log (2)\n"), "{md}");
    // Different names stand as they are.
    std::fs::write(dir.path().join("here/other.jsonl"), &log).unwrap();
    let md = diff("here/log.jsonl", "here/other.jsonl", &[]);
    assert!(md.starts_with("# Decision diff: log vs other\n"), "{md}");
}

const T0: i64 = 1_735_689_600; // 2025-01-01T00:00Z

/// Hourly bars for three days, up a day, down a day, up a day.
fn store(dir: &Path) {
    let store = Store::new(dir);
    let mut by_day: std::collections::BTreeMap<Date, Vec<BarRow>> = Default::default();
    for h in 1..=72i64 {
        let d = h % 48;
        let px = 100.0 + if d < 24 { d as f64 } else { (48 - d) as f64 };
        let ts = Timestamp::from_secs(T0 + h * 3600);
        by_day.entry(utc_date(ts)).or_default().push(BarRow {
            ts,
            span_secs: 3600,
            open: px,
            high: px,
            low: px,
            close: px,
            volume: 1.0,
        });
    }
    for (d, rows) in by_day {
        store
            .write_bars("alpaca", "BTC/USD", 3600, Adjustment::Raw, d, &rows)
            .unwrap();
    }
}

const BASE: &str = r#"title = "Trial"
start = "2025-01-01"
end = "2025-01-04"
initial_cash = 10000
[bars]
span_secs = 3600
adjustment = "raw"
[[strategy]]
kind = "sma_cross"
symbol = "BTC/USD"
fast = 2
slow = 3
weight = 0.5
"#;

#[test]
fn a_backtest_and_a_sweep_run_from_the_store_given() {
    let dir = tempfile::tempdir().unwrap();
    store(&dir.path().join("store"));
    std::fs::write(dir.path().join("base.toml"), BASE).unwrap();
    let o = sw(
        dir.path(),
        &[
            "backtest",
            "base.toml",
            "--out",
            "bt",
            "--data-dir",
            "store",
        ],
        &[],
    );
    assert!(o.ok, "{}", o.stderr);
    assert!(
        o.stdout.starts_with("Trial\nBTC/USD: 71 bars\n"),
        "{}",
        o.stdout
    );
    assert!(
        o.stdout.ends_with("report: bt/report.html\n"),
        "{}",
        o.stdout
    );
    assert!(dir.path().join("bt/report.html").exists());

    std::fs::write(
        dir.path().join("grid.toml"),
        "base = \"base.toml\"\nmetric = \"total_return\"\n[grid]\n\"strategy.0.slow\" = [3, 4]\n\
         [walk_forward]\ntrain_days = 1\ntest_days = 1\n",
    )
    .unwrap();
    let o = sw(
        dir.path(),
        &[
            "sweep",
            "grid.toml",
            "--out",
            "sw",
            "--threads",
            "2",
            "--data-dir",
            "store",
        ],
        &[],
    );
    assert!(o.ok, "{}", o.stderr);
    assert!(
        o.stdout
            .starts_with("BTC/USD: 71 bars\n2 points on 2 threads: data "),
        "{}",
        o.stdout
    );
    assert!(
        o.stdout.contains("\nbest by TotalReturn: strategy.0.slow="),
        "{}",
        o.stdout
    );
    assert!(o.stdout.contains("\ngrid: sw/grid.md\n"), "{}", o.stdout);
    assert!(
        o.stdout
            .ends_with("walk-forward: 2 folds, sw/walk-forward.md\n"),
        "{}",
        o.stdout
    );
    let grid = std::fs::read_to_string(dir.path().join("sw/grid.md")).unwrap();
    assert!(
        grid.starts_with("# Trial\n\n2 points, ranked by TotalReturn\n"),
        "{grid}"
    );
    let wf = std::fs::read_to_string(dir.path().join("sw/walk-forward.md")).unwrap();
    assert!(
        wf.contains("2 folds, chosen by TotalReturn in sample"),
        "{wf}"
    );
}
