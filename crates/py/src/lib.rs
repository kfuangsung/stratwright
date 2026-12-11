//! Python bindings (`import stratwright`, built with maturin; see
//! `crates/py/README.md`).
//!
//! - `backtest`, `sweep` and `walk_forward` run the research crate from
//!   Python. The Python package turns their column dicts into polars frames.
//! - A strategy can be written in Python: any object with
//!   `on_event(ev, ctx)` (and optionally `on_start(ctx)`, `on_stop(ctx)`
//!   and `name`). [`PyStrategy`] runs it inside the engine like a Rust
//!   strategy, so it gets the same determinism, risk gate and fills.

use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

use pyo3::{
    exceptions::{PyRuntimeError, PyTypeError},
    prelude::*,
    types::PyDict,
};
use stratwright_core::{Event, LogLevel, Side};
use stratwright_data::Store;
use stratwright_engine::{Ctx, Strategy};
use stratwright_research::{Config, sweep as sw};

mod ctx;
mod event;

pub use ctx::{PyCtx, with_ctx};
pub use event::PyEvent;

/// A strategy written in Python, run by the engine.
#[derive(Debug)]
pub struct PyStrategy {
    obj: Py<PyAny>,
    name: String,
    has_start: bool,
    has_stop: bool,
    error: Arc<Mutex<Option<String>>>,
}

impl PyStrategy {
    pub fn new(py: Python<'_>, obj: Py<PyAny>) -> PyResult<Self> {
        let b = obj.bind(py);
        if !b.hasattr("on_event")? {
            return Err(PyTypeError::new_err(
                "a strategy needs an on_event(ev, ctx) method",
            ));
        }
        let name = match b.getattr("name") {
            Ok(n) => n.extract::<String>()?,
            Err(_) => b.get_type().name()?.to_string(),
        };
        Ok(Self {
            has_start: b.hasattr("on_start")?,
            has_stop: b.hasattr("on_stop")?,
            obj,
            name,
            error: Arc::default(),
        })
    }

    /// The first exception the strategy raised, if any. After one, the
    /// strategy is not called again.
    pub fn error_handle(&self) -> Arc<Mutex<Option<String>>> {
        self.error.clone()
    }

    fn call(&mut self, ctx: &mut Ctx<'_>, method: &str, ev: Option<&Event>) {
        if self.error.lock().map(|e| e.is_some()).unwrap_or(true) {
            return;
        }
        let res = Python::attach(|py| {
            let obj = self.obj.bind(py);
            let r = with_ctx(py, ctx, |h| match ev {
                Some(e) => obj.call_method1(method, (PyEvent::from(e), h)).map(drop),
                None => obj.call_method1(method, (h,)).map(drop),
            })
            .and_then(|r| r);
            r.map_err(|e| {
                let tb = e
                    .traceback(py)
                    .and_then(|t| t.format().ok())
                    .unwrap_or_default();
                format!("{tb}{e}")
            })
        });
        if let Err(msg) = res {
            ctx.log(
                LogLevel::Error,
                format!("python strategy {} raised in {method}: {msg}", self.name),
            );
            if let Ok(mut e) = self.error.lock() {
                *e = Some(msg);
            }
        }
    }
}

impl Strategy for PyStrategy {
    fn name(&self) -> &str {
        &self.name
    }

    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        if self.has_start {
            self.call(ctx, "on_start", None);
        }
    }

    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        self.call(ctx, "on_event", Some(ev));
    }

    fn on_stop(&mut self, ctx: &mut Ctx<'_>) {
        if self.has_stop {
            self.call(ctx, "on_stop", None);
        }
    }
}

fn read_config(path: &std::path::Path) -> PyResult<Config> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| PyRuntimeError::new_err(format!("{}: {e}", path.display())))?;
    Config::parse(&text).map_err(|e| PyRuntimeError::new_err(format!("{}: {e}", path.display())))
}

/// The store: the argument, else the config's `data_dir`, else
/// `$STRATWRIGHT_DATA`, else `./data` (as the CLI).
fn store_for(flag: Option<PathBuf>, cfg: Option<PathBuf>) -> Store {
    Store::new(
        flag.or(cfg)
            .or_else(|| std::env::var_os("STRATWRIGHT_DATA").map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("data")),
    )
}

fn err(e: String) -> PyErr {
    PyRuntimeError::new_err(e)
}

/// What a finished run hands back to Python, gathered without the GIL.
struct Plain {
    summary: String,
    returns: Vec<f64>,
    curve_ts: Vec<i64>,
    curve_equity: Vec<f64>,
    fills: [Vec<f64>; 3],
    fill_ts: Vec<i64>,
    fill_sym: Vec<String>,
    fill_side: Vec<&'static str>,
    logs: Vec<String>,
}

fn plain(done: &stratwright_sim::Finished, data: &stratwright_research::Data) -> Plain {
    let r = &done.report;
    let fills = done.bt.broker().fills();
    let name = |s| {
        data.instruments
            .get(s)
            .map(|i| i.id.to_string())
            .unwrap_or_default()
    };
    Plain {
        summary: r.summary(),
        returns: r.returns.clone(),
        curve_ts: r.curve.iter().map(|(t, _)| t.as_nanos()).collect(),
        curve_equity: r.curve.iter().map(|(_, e)| *e).collect(),
        fills: [
            fills.iter().map(|f| f.qty.to_f64()).collect(),
            fills.iter().map(|f| f.px.to_f64()).collect(),
            fills.iter().map(|f| f.fee.to_f64()).collect(),
        ],
        fill_ts: fills.iter().map(|f| f.ts.as_nanos()).collect(),
        fill_sym: fills.iter().map(|f| name(f.sym)).collect(),
        fill_side: fills
            .iter()
            .map(|f| match f.side {
                Side::Buy => "buy",
                Side::Sell => "sell",
            })
            .collect(),
        logs: done
            .bt
            .logs()
            .iter()
            .filter(|l| l.level >= LogLevel::Warn)
            .map(|l| format!("{:?} {}: {}", l.level, l.ts, l.msg))
            .collect(),
    }
}

/// Runs a backtest config. With `strategies` (Python objects), they replace
/// the config's own; the config still decides data, fills and costs.
/// Returns a dict: `summary`, `returns`, `curve` and `fills` (column dicts)
/// and `warnings`.
#[pyfunction]
#[pyo3(signature = (config, data_dir=None, strategies=None))]
fn backtest<'py>(
    py: Python<'py>,
    config: PathBuf,
    data_dir: Option<PathBuf>,
    strategies: Option<Vec<Py<PyAny>>>,
) -> PyResult<Bound<'py, PyDict>> {
    let cfg = read_config(&config)?;
    let store = store_for(data_dir, cfg.data_dir.clone());
    let data = py
        .detach(|| stratwright_research::load(&cfg, &store))
        .map_err(err)?;
    let out = match strategies {
        // Python strategies need the GIL as they run: keep it.
        Some(objs) => {
            let mut boxes: Vec<Box<dyn Strategy>> = Vec::new();
            let mut errors = Vec::new();
            for o in objs {
                let s = PyStrategy::new(py, o)?;
                errors.push(s.error_handle());
                boxes.push(Box::new(s));
            }
            let done =
                stratwright_research::simulate_with(&cfg, &data, None, Some(boxes)).map_err(err)?;
            for e in errors {
                if let Some(msg) = e.lock().ok().and_then(|e| e.clone()) {
                    return Err(PyRuntimeError::new_err(msg));
                }
            }
            plain(&done, &data)
        }
        None => py
            .detach(|| stratwright_research::simulate(&cfg, &data, None).map(|d| plain(&d, &data)))
            .map_err(err)?,
    };
    let d = PyDict::new(py);
    d.set_item("summary", out.summary)?;
    d.set_item("returns", out.returns)?;
    let curve = PyDict::new(py);
    curve.set_item("ts", out.curve_ts)?;
    curve.set_item("equity", out.curve_equity)?;
    d.set_item("curve", curve)?;
    let fills = PyDict::new(py);
    let [qty, price, fee] = out.fills;
    fills.set_item("ts", out.fill_ts)?;
    fills.set_item("symbol", out.fill_sym)?;
    fills.set_item("side", out.fill_side)?;
    fills.set_item("qty", qty)?;
    fills.set_item("price", price)?;
    fills.set_item("fee", fee)?;
    d.set_item("fills", fills)?;
    d.set_item("warnings", out.logs)?;
    Ok(d)
}

fn spec_points(spec: &std::path::Path) -> PyResult<(sw::SweepSpec, Config, Vec<sw::GridPoint>)> {
    let (spec, base, cfg) = sw::read_spec(spec).map_err(err)?;
    let points = sw::expand(&base, &spec.grid).map_err(err)?;
    Ok((spec, cfg, points))
}

fn outcome_columns<'py>(
    py: Python<'py>,
    d: &Bound<'py, PyDict>,
    results: &[Option<&sw::Outcome>],
    prefix: &str,
) -> PyResult<()> {
    let col = |f: fn(&sw::Outcome) -> f64| -> Vec<Option<f64>> {
        results.iter().map(|o| o.map(f)).collect()
    };
    d.set_item(format!("{prefix}total_return"), col(|o| o.total_return))?;
    d.set_item(format!("{prefix}sharpe"), col(|o| o.sharpe))?;
    d.set_item(format!("{prefix}sortino"), col(|o| o.sortino))?;
    d.set_item(format!("{prefix}max_drawdown"), col(|o| o.max_drawdown))?;
    d.set_item(format!("{prefix}fees"), col(|o| o.fees))?;
    d.set_item(format!("{prefix}final_equity"), col(|o| o.final_equity))?;
    let fills: Vec<Option<usize>> = results.iter().map(|o| o.map(|o| o.fills)).collect();
    d.set_item(format!("{prefix}fills"), fills)?;
    let _ = py;
    Ok(())
}

/// Runs a sweep file's grid in parallel (without the GIL). Returns columns:
/// one per grid path (values as text), the metrics, and `error`.
#[pyfunction]
#[pyo3(signature = (spec, data_dir=None))]
#[pyo3(name = "sweep")]
fn sweep_grid<'py>(
    py: Python<'py>,
    spec: PathBuf,
    data_dir: Option<PathBuf>,
) -> PyResult<Bound<'py, PyDict>> {
    let (_spec, cfg, points) = spec_points(&spec)?;
    let store = store_for(data_dir, cfg.data_dir.clone());
    let grid = py
        .detach(|| {
            stratwright_research::load(&cfg, &store).map(|data| sw::run_grid(&points, &data, None))
        })
        .map_err(err)?;
    let d = PyDict::new(py);
    if let Some(first) = grid.first() {
        for (i, (k, _)) in first.params.iter().enumerate() {
            let vals: Vec<&str> = grid.iter().map(|p| p.params[i].1.as_str()).collect();
            d.set_item(k, vals)?;
        }
    }
    let ok: Vec<Option<&sw::Outcome>> = grid.iter().map(|p| p.result.as_ref().ok()).collect();
    outcome_columns(py, &d, &ok, "")?;
    let errors: Vec<Option<&str>> = grid
        .iter()
        .map(|p| p.result.as_ref().err().map(String::as_str))
        .collect();
    d.set_item("error", errors)?;
    Ok(d)
}

/// Runs a sweep file's walk-forward folds. Returns columns: the fold dates,
/// the chosen point (`chosen`), its in-sample metrics (`is_…`) and its
/// out-of-sample metrics (`oos_…`).
#[pyfunction]
#[pyo3(signature = (spec, data_dir=None))]
fn walk_forward<'py>(
    py: Python<'py>,
    spec: PathBuf,
    data_dir: Option<PathBuf>,
) -> PyResult<Bound<'py, PyDict>> {
    let (spec, cfg, points) = spec_points(&spec)?;
    let wf = spec
        .walk_forward
        .ok_or_else(|| PyRuntimeError::new_err("the sweep file has no [walk_forward]"))?;
    let store = store_for(data_dir, cfg.data_dir.clone());
    let folds = py
        .detach(|| {
            stratwright_research::load(&cfg, &store).and_then(|data| {
                sw::walk_forward(&points, &data, cfg.start, cfg.end, wf, spec.metric)
            })
        })
        .map_err(err)?;
    let d = PyDict::new(py);
    let date = |f: fn(&sw::Fold) -> jiff::civil::Date| -> Vec<String> {
        folds.iter().map(|x| f(x).to_string()).collect()
    };
    d.set_item("train_start", date(|f| f.train.0))?;
    d.set_item("train_end", date(|f| f.train.1))?;
    d.set_item("test_start", date(|f| f.test.0))?;
    d.set_item("test_end", date(|f| f.test.1))?;
    let chosen: Vec<Option<String>> = folds
        .iter()
        .map(|f| f.chosen.as_ref().map(|p| p.label()))
        .collect();
    d.set_item("chosen", chosen)?;
    let ins: Vec<Option<&sw::Outcome>> = folds
        .iter()
        .map(|f| f.chosen.as_ref().and_then(|p| p.result.as_ref().ok()))
        .collect();
    outcome_columns(py, &d, &ins, "is_")?;
    let oos: Vec<Option<&sw::Outcome>> = folds
        .iter()
        .map(|f| f.test_result.as_ref().and_then(|r| r.as_ref().ok()))
        .collect();
    outcome_columns(py, &d, &oos, "oos_")?;
    Ok(d)
}

/// The native module, `stratwright._native`.
#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyCtx>()?;
    m.add_class::<PyEvent>()?;
    m.add_function(wrap_pyfunction!(backtest, m)?)?;
    m.add_function(wrap_pyfunction!(sweep_grid, m)?)?;
    m.add_function(wrap_pyfunction!(walk_forward, m)?)?;
    Ok(())
}
