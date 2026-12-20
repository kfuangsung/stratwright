//! Parameter sweeps and walk-forward folds. Every run reads the same loaded
//! data; runs go in parallel (rayon) and come back in grid order, so the
//! result does not depend on the thread count.

use std::{fmt::Write as _, path::Path};

use jiff::civil::Date;
use rayon::prelude::*;
use serde::Deserialize;
use stratwright_core::Timestamp;

use crate::{
    backtest::{Data, simulate},
    config::Config,
};

/// A sweep file: a base config, the values to try, and how to rank them.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SweepSpec {
    /// The backtest config, relative to the sweep file.
    pub base: String,
    #[serde(default)]
    pub metric: Metric,
    /// Dotted paths into the base config (`strategy.0.fast`) and the
    /// values to try. Every combination runs.
    pub grid: toml::Table,
    pub walk_forward: Option<WalkForward>,
}

/// Rolling folds: rank on `train_days`, then run the winner on the next
/// `test_days`; step forward by `test_days`.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalkForward {
    pub train_days: u32,
    pub test_days: u32,
}

/// What a sweep ranks by; higher is better (drawdown is negated).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    #[default]
    Sharpe,
    Sortino,
    TotalReturn,
    MaxDrawdown,
}

impl Metric {
    pub fn of(self, r: &Outcome) -> f64 {
        let x = match self {
            Metric::Sharpe => r.sharpe,
            Metric::Sortino => r.sortino,
            Metric::TotalReturn => r.total_return,
            Metric::MaxDrawdown => -r.max_drawdown,
        };
        if x.is_nan() { f64::NEG_INFINITY } else { x }
    }
}

/// The headline numbers of one run.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    pub total_return: f64,
    pub sharpe: f64,
    pub sortino: f64,
    pub max_drawdown: f64,
    pub fills: usize,
    pub fees: f64,
    pub final_equity: f64,
}

/// One grid point: its settings and what came of them.
#[derive(Debug, Clone, PartialEq)]
pub struct Point {
    /// `(path, value)` in grid order.
    pub params: Vec<(String, String)>,
    /// The run's numbers, or why it could not run (e.g. fast ≥ slow).
    pub result: Result<Outcome, String>,
}

impl Point {
    pub fn label(&self) -> String {
        self.params
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// A grid point's `(path, value)` settings and the config they give.
pub type GridPoint = (Vec<(String, String)>, Config);

/// A fold's train and test windows, as `[start, end)` dates.
pub type FoldDates = ((Date, Date), (Date, Date));

/// Keys a sweep may not vary: they change what data is loaded.
const DATA_KEYS: [&str; 9] = [
    "venue", "data_dir", "start", "end", "bars", "quotes", "trades", "sessions", "symbol",
];

/// Every combination of the grid, applied to the base config's TOML, in
/// row-major order (the last key varies fastest).
pub fn expand(base: &toml::Table, grid: &toml::Table) -> Result<Vec<GridPoint>, String> {
    let mut axes: Vec<(&str, &Vec<toml::Value>)> = Vec::new();
    for (k, v) in grid {
        if k.split('.').any(|part| DATA_KEYS.contains(&part)) {
            return Err(format!(
                "grid: {k} changes the data loaded; sweep it in separate runs"
            ));
        }
        match v {
            toml::Value::Array(vals) if !vals.is_empty() => axes.push((k, vals)),
            _ => return Err(format!("grid: {k} needs a non-empty list of values")),
        }
    }
    let total: usize = axes.iter().map(|(_, v)| v.len()).product();
    if total > 100_000 {
        return Err(format!("grid: {total} combinations; keep it under 100000"));
    }
    let mut out = Vec::with_capacity(total);
    for n in 0..total {
        let mut doc = base.clone();
        let mut params = Vec::with_capacity(axes.len());
        let mut rest = n;
        let mut idx = vec![0; axes.len()];
        for (i, (_, vals)) in axes.iter().enumerate().rev() {
            idx[i] = rest % vals.len();
            rest /= vals.len();
        }
        for (i, (k, vals)) in axes.iter().enumerate() {
            let v = &vals[idx[i]];
            set(&mut doc, k, v.clone())?;
            params.push(((*k).to_owned(), value_text(v)));
        }
        let text = toml::to_string(&doc).map_err(|e| e.to_string())?;
        let cfg =
            Config::parse(&text).map_err(|e| format!("grid point {}: {e}", label(&params)))?;
        out.push((params, cfg));
    }
    Ok(out)
}

fn label(p: &[(String, String)]) -> String {
    p.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn value_text(v: &toml::Value) -> String {
    match v {
        toml::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Sets a dotted path (`strategy.0.fast`) in a TOML document. The path must
/// exist up to its last part, so a typo is an error rather than a new key.
fn set(doc: &mut toml::Table, path: &str, v: toml::Value) -> Result<(), String> {
    let parts: Vec<&str> = path.split('.').collect();
    let (last, init) = parts.split_last().ok_or("grid: empty key")?;
    let mut at = DocRef::Table(doc);
    for p in init {
        at = at
            .child(p)
            .ok_or_else(|| format!("grid: {path}: no {p} in the base config"))?;
    }
    match at {
        DocRef::Table(t) if t.contains_key(*last) => {
            t.insert((*last).to_owned(), v);
            Ok(())
        }
        DocRef::Array(a) => {
            let slot = last
                .parse::<usize>()
                .ok()
                .and_then(|i| a.get_mut(i))
                .ok_or_else(|| format!("grid: {path}: no element {last}"))?;
            *slot = v;
            Ok(())
        }
        DocRef::Table(_) => Err(format!("grid: {path}: the base config has no {last}")),
    }
}

enum DocRef<'a> {
    Table(&'a mut toml::Table),
    Array(&'a mut Vec<toml::Value>),
}

impl<'a> DocRef<'a> {
    fn child(self, key: &str) -> Option<DocRef<'a>> {
        let v = match self {
            DocRef::Table(t) => t.get_mut(key)?,
            DocRef::Array(a) => a.get_mut(key.parse::<usize>().ok()?)?,
        };
        match v {
            toml::Value::Table(t) => Some(DocRef::Table(t)),
            toml::Value::Array(a) => Some(DocRef::Array(a)),
            _ => None,
        }
    }
}

fn outcome(
    cfg: &Config,
    data: &Data,
    window: Option<(Timestamp, Timestamp)>,
) -> Result<Outcome, String> {
    let r = simulate(cfg, data, window)?.report;
    Ok(Outcome {
        total_return: r.total_return,
        sharpe: r.sharpe,
        sortino: r.sortino,
        max_drawdown: r.max_drawdown,
        fills: r.fills,
        fees: r.fees,
        final_equity: r.final_equity,
    })
}

/// Runs every point over `data` (restricted to `window`), in parallel.
pub fn run_grid(
    points: &[GridPoint],
    data: &Data,
    window: Option<(Timestamp, Timestamp)>,
) -> Vec<Point> {
    points
        .par_iter()
        .map(|(params, cfg)| Point {
            params: params.clone(),
            result: outcome(cfg, data, window),
        })
        .collect()
}

/// The best point by `metric`; ties go to the earlier point.
pub fn best(points: &[Point], metric: Metric) -> Option<usize> {
    let mut at: Option<(usize, f64)> = None;
    for (i, p) in points.iter().enumerate() {
        if let Ok(o) = &p.result {
            let m = metric.of(o);
            if at.is_none_or(|(_, b)| m > b) {
                at = Some((i, m));
            }
        }
    }
    at.map(|(i, _)| i)
}

/// One walk-forward fold.
#[derive(Debug, Clone, PartialEq)]
pub struct Fold {
    pub train: (Date, Date),
    pub test: (Date, Date),
    /// The winning point's settings and in-sample result.
    pub chosen: Option<Point>,
    /// The winner over the test window.
    pub test_result: Option<Result<Outcome, String>>,
}

/// `[start, end)` cut into folds of `train_days` then `test_days`, stepping
/// by `test_days`; a last test window shorter than `test_days` is dropped.
pub fn folds(start: Date, end: Date, wf: WalkForward) -> Result<Vec<FoldDates>, String> {
    if wf.train_days == 0 || wf.test_days == 0 {
        return Err("walk_forward: train_days and test_days must be positive".into());
    }
    let days = |n: u32| jiff::Span::new().days(i64::from(n));
    let mut out = Vec::new();
    let mut from = start;
    loop {
        let mid = from
            .checked_add(days(wf.train_days))
            .map_err(|e| e.to_string())?;
        let to = mid
            .checked_add(days(wf.test_days))
            .map_err(|e| e.to_string())?;
        if to > end {
            break;
        }
        out.push(((from, mid), (mid, to)));
        from = from
            .checked_add(days(wf.test_days))
            .map_err(|e| e.to_string())?;
    }
    if out.is_empty() {
        return Err(format!(
            "walk_forward: {start}..{end} is shorter than one fold ({} + {} days)",
            wf.train_days, wf.test_days
        ));
    }
    Ok(out)
}

/// Midnight UTC of a date.
pub fn midnight(d: Date) -> Timestamp {
    let epoch = Date::constant(1970, 1, 1);
    let days = d.since(epoch).map(|s| s.get_days()).unwrap_or(0);
    Timestamp::from_secs(i64::from(days) * 86_400)
}

/// Walk-forward over `data`: per fold, the grid on the train window, then
/// the winner on the test window. Folds run one after another; each fold's
/// grid runs in parallel.
pub fn walk_forward(
    points: &[GridPoint],
    data: &Data,
    start: Date,
    end: Date,
    wf: WalkForward,
    metric: Metric,
) -> Result<Vec<Fold>, String> {
    let mut out = Vec::new();
    for (train, test) in folds(start, end, wf)? {
        let ins = run_grid(points, data, Some((midnight(train.0), midnight(train.1))));
        let pick = best(&ins, metric);
        let test_result = pick.map(|i| {
            outcome(
                &points[i].1,
                data,
                Some((midnight(test.0), midnight(test.1))),
            )
        });
        out.push(Fold {
            train,
            test,
            chosen: pick.map(|i| ins[i].clone()),
            test_result,
        });
    }
    Ok(out)
}

fn pct(x: f64) -> String {
    format!("{:+.2}%", x * 100.0)
}

/// The grid as a Markdown table, best first by `metric`.
pub fn grid_markdown(title: &str, points: &[Point], metric: Metric) -> String {
    let mut order: Vec<usize> = (0..points.len()).collect();
    order.sort_by(|&a, &b| {
        let m = |i: usize| {
            points[i]
                .result
                .as_ref()
                .map(|o| metric.of(o))
                .unwrap_or(f64::NEG_INFINITY)
        };
        m(b).total_cmp(&m(a)).then(a.cmp(&b))
    });
    let mut s = format!(
        "# {title}\n\n{} points, ranked by {metric:?}\n\n",
        points.len()
    );
    s.push_str("| params | return | sharpe | sortino | max dd | fills | fees |\n|---|---:|---:|---:|---:|---:|---:|\n");
    for i in order {
        let p = &points[i];
        match &p.result {
            Ok(o) => {
                let _ = writeln!(
                    s,
                    "| {} | {} | {:.2} | {:.2} | {:.2}% | {} | {:.2} |",
                    p.label(),
                    pct(o.total_return),
                    o.sharpe,
                    o.sortino,
                    o.max_drawdown * 100.0,
                    o.fills,
                    o.fees
                );
            }
            Err(e) => {
                let _ = writeln!(
                    s,
                    "| {} | error: {} | | | | | |",
                    p.label(),
                    e.replace('|', "/")
                );
            }
        }
    }
    s
}

/// The folds as Markdown, with the out-of-sample returns compounded.
pub fn folds_markdown(title: &str, folds: &[Fold], metric: Metric) -> String {
    let mut s = format!(
        "# {title}: walk-forward\n\n{} folds, chosen by {metric:?} in sample\n\n",
        folds.len()
    );
    s.push_str("| train | test | chosen | in-sample return | in-sample metric | test return | test sharpe |\n|---|---|---|---:|---:|---:|---:|\n");
    let mut compound = 1.0;
    for f in folds {
        let (label, ins_ret, ins_m) = match &f.chosen {
            Some(p) => {
                let o = p.result.as_ref().ok();
                (
                    p.label(),
                    o.map(|o| pct(o.total_return)).unwrap_or_default(),
                    o.map(|o| format!("{:.2}", metric.of(o)))
                        .unwrap_or_default(),
                )
            }
            None => ("(no runnable point)".into(), String::new(), String::new()),
        };
        let (tr, ts) = match &f.test_result {
            Some(Ok(o)) => {
                compound *= 1.0 + o.total_return;
                (pct(o.total_return), format!("{:.2}", o.sharpe))
            }
            Some(Err(e)) => (format!("error: {}", e.replace('|', "/")), String::new()),
            None => (String::new(), String::new()),
        };
        let _ = writeln!(
            s,
            "| {}..{} | {}..{} | {label} | {ins_ret} | {ins_m} | {tr} | {ts} |",
            f.train.0, f.train.1, f.test.0, f.test.1
        );
    }
    let _ = writeln!(s, "\nOut of sample, compounded: {}", pct(compound - 1.0));
    s
}

/// Reads a sweep file and its base config (as TOML, for the grid).
pub fn read_spec(path: &Path) -> Result<(SweepSpec, toml::Table, Config), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let spec: SweepSpec = toml::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
    let base_path = path.parent().unwrap_or(Path::new(".")).join(&spec.base);
    let base_text =
        std::fs::read_to_string(&base_path).map_err(|e| format!("{}: {e}", base_path.display()))?;
    let base: toml::Table =
        toml::from_str(&base_text).map_err(|e| format!("{}: {e}", base_path.display()))?;
    let cfg = Config::parse(&base_text).map_err(|e| format!("{}: {e}", base_path.display()))?;
    Ok((spec, base, cfg))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outcome(total_return: f64, sharpe: f64, sortino: f64, max_drawdown: f64) -> Outcome {
        Outcome {
            total_return,
            sharpe,
            sortino,
            max_drawdown,
            fills: 2,
            fees: 1.5,
            final_equity: 100.0,
        }
    }

    fn point(label: &str, result: Result<Outcome, String>) -> Point {
        Point {
            params: vec![("fast".into(), label.into()), ("w".into(), "0.5".into())],
            result,
        }
    }

    #[test]
    fn metrics_read_their_number_and_drawdown_counts_down() {
        let o = outcome(0.1, 1.5, 2.5, 0.2);
        assert_eq!(Metric::Sharpe.of(&o), 1.5);
        assert_eq!(Metric::Sortino.of(&o), 2.5);
        assert_eq!(Metric::TotalReturn.of(&o), 0.1);
        assert_eq!(Metric::MaxDrawdown.of(&o), -0.2);
        assert_eq!(
            Metric::Sharpe.of(&outcome(0.1, f64::NAN, 0.0, 0.0)),
            f64::NEG_INFINITY
        );
        assert_eq!(point("3", Err("x".into())).label(), "fast=3 w=0.5");
        assert_eq!(label(&point("3", Err("x".into())).params), "fast=3 w=0.5");
        assert_eq!(pct(0.0123), "+1.23%");
        assert_eq!(pct(-0.005), "-0.50%");
    }

    #[test]
    fn the_best_is_the_highest_runnable_point_and_ties_go_first() {
        let pts = [
            point("1", Err("fast >= slow".into())),
            point("2", Ok(outcome(0.0, 1.0, 0.0, 0.0))),
            point("3", Ok(outcome(0.0, 3.0, 0.0, 0.0))),
            point("4", Ok(outcome(0.0, 3.0, 0.0, 0.0))),
            point("5", Ok(outcome(0.0, f64::NAN, 0.0, 0.0))),
        ];
        assert_eq!(best(&pts, Metric::Sharpe), Some(2));
        assert_eq!(best(&pts[3..], Metric::Sharpe), Some(0), "over NaN");
        assert_eq!(best(&pts[..1], Metric::Sharpe), None);
        // Ranked best first, ties in grid order; an error and a NaN tie at
        // the bottom.
        let md = grid_markdown("t", &pts, Metric::Sharpe);
        let order: Vec<&str> = md
            .lines()
            .filter_map(|l| l.strip_prefix("| fast="))
            .map(|l| &l[..1])
            .collect();
        assert_eq!(order, ["3", "4", "2", "1", "5"], "{md}");
        assert!(
            md.contains("| fast=1 w=0.5 | error: fast >= slow | | | | | |"),
            "{md}"
        );
        assert!(
            md.contains("| fast=3 w=0.5 | +0.00% | 3.00 | 0.00 | 0.00% | 2 | 1.50 |"),
            "{md}"
        );
    }

    #[test]
    fn folds_need_both_lengths_and_may_end_exactly_at_the_end() {
        let d = |m, dd| Date::constant(2025, m, dd);
        let wf = |train_days, test_days| WalkForward {
            train_days,
            test_days,
        };
        assert!(folds(d(1, 1), d(3, 1), wf(0, 10)).is_err());
        assert!(folds(d(1, 1), d(3, 1), wf(10, 0)).is_err());
        // 20 + 10 days from 1 January ends on 31 January, exactly the end.
        assert_eq!(
            folds(d(1, 1), d(1, 31), wf(20, 10)).unwrap(),
            [((d(1, 1), d(1, 21)), (d(1, 21), d(1, 31)))]
        );
        assert!(folds(d(1, 1), d(1, 30), wf(20, 10)).is_err());
    }

    #[test]
    fn the_folds_report_compounds_the_test_returns() {
        let d = |m, dd| Date::constant(2025, m, dd);
        let fold = |test_result| Fold {
            train: (d(1, 1), d(1, 21)),
            test: (d(1, 21), d(1, 31)),
            chosen: Some(point("3", Ok(outcome(0.2, 1.25, 0.0, 0.0)))),
            test_result,
        };
        let folds = [
            fold(Some(Ok(outcome(0.10, 0.5, 0.0, 0.0)))),
            fold(Some(Ok(outcome(-0.05, -0.25, 0.0, 0.0)))),
            fold(Some(Err("no | data".into()))),
            Fold {
                chosen: None,
                ..fold(None)
            },
        ];
        let md = folds_markdown("t", &folds, Metric::Sharpe);
        // 1.10 x 0.95 = 1.045.
        assert!(md.ends_with("Out of sample, compounded: +4.50%\n"), "{md}");
        assert!(
            md.contains("| fast=3 w=0.5 | +20.00% | 1.25 | +10.00% | 0.50 |"),
            "{md}"
        );
        assert!(md.contains("| error: no / data |  |"), "{md}");
        assert!(md.contains("| (no runnable point) |  |  |  |  |"), "{md}");
    }

    #[test]
    fn a_typo_in_the_last_part_of_a_path_is_named() {
        let base: toml::Table = toml::from_str(
            "start = \"2025-01-01\"\nend = \"2025-02-01\"\ninitial_cash = 1\nquotes = true\n\
             [[strategy]]\nkind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = 5\nslow = 10\nweight = 0.5\n",
        )
        .unwrap();
        let grid: toml::Table = toml::from_str("seeed = [1]").unwrap();
        assert_eq!(
            expand(&base, &grid).unwrap_err(),
            "grid: seeed: the base config has no seeed"
        );
        // A grid too big is refused before anything is built.
        let big: toml::Table = toml::from_str(&format!(
            "seed = [{0}]\nlatency_ms = [{0}]",
            (0..400)
                .map(|i| i.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ))
        .unwrap();
        assert_eq!(
            expand(&base, &big).unwrap_err(),
            "grid: 160000 combinations; keep it under 100000"
        );
    }
}
