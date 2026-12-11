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
