//! Python strategies in the engine: orders and reads work, a `ctx` kept past
//! its callback raises instead of touching freed state, and an exception
//! stops the strategy and is reported.

use std::ffi::CString;

use pyo3::prelude::*;
use stratwright_core::{Bar, Event, EventKind, SymbolId, Timestamp};
use stratwright_py::PyStrategy;
use stratwright_research::{Config, Data, simulate_with};

const CFG: &str = r#"
start = "2025-01-01"
end = "2025-01-02"
initial_cash = 10000
[bars]
adjustment = "raw"
[[strategy]]
kind = "sma_cross"
symbol = "BTC/USD"
fast = 2
slow = 3
weight = 0.5
"#;

fn data() -> Data {
    let events = (1..=10)
        .map(|h: i64| {
            let px = 100.0 + h as f64;
            Event::new(
                Timestamp::from_secs(1_735_689_600 + h * 3600),
                EventKind::Bar(Bar {
                    sym: SymbolId(0),
                    span_secs: 3600,
                    open: px,
                    high: px,
                    low: px,
                    close: px,
                    volume: 1.0,
                }),
            )
        })
        .collect();
    Data::from_events(vec!["BTC/USD".into()], events)
}

const STRATEGIES: &str = r#"
from decimal import Decimal

class Buyer:
    name = "buyer"
    def __init__(self, tif="gtc"):
        self.tif = tif
        self.seen = []
        self.sym = None
    def on_start(self, ctx):
        self.sym = ctx.lookup("BTC/USD")
        ctx.subscribe(self.sym)
    def on_event(self, ev, ctx):
        self.seen.append(ev.kind if ev.kind != "order" else ev.update)
        if ev.update == "rejected":
            self.reason = ev.reason
        if ev.kind == "bar" and ctx.position(self.sym) == 0 and not ctx.open_orders():
            # Alpaca takes crypto orders as gtc or ioc only.
            self.cid = ctx.submit(self.sym, "buy", Decimal("0.5"), tif=self.tif)
        if ev.kind == "order" and ev.update == "fill":
            self.filled = (ev.cum_qty, ctx.order(ev.cid)["status"], ctx.position(self.sym))

class Keeper:
    def __init__(self):
        self.kept = None
        self.calls = 0
    def on_start(self, ctx):
        ctx.subscribe(ctx.lookup("BTC/USD"))
    def on_event(self, ev, ctx):
        self.calls += 1
        if self.kept is None:
            self.kept = ctx
        else:
            self.kept.now()

class Broken:
    def __init__(self):
        self.calls = 0
    def on_start(self, ctx):
        ctx.subscribe(ctx.lookup("BTC/USD"))
    def on_event(self, ev, ctx):
        self.calls += 1
        raise ValueError("boom")
"#;

fn run<'py>(
    py: Python<'py>,
    class: &str,
    args: &str,
) -> (Bound<'py, PyAny>, Option<String>, Vec<String>) {
    let m = PyModule::from_code(
        py,
        &CString::new(STRATEGIES).unwrap(),
        c"strategies.py",
        c"strategies",
    )
    .unwrap();
    let obj = py
        .eval(
            &CString::new(format!("{class}({args})")).unwrap(),
            Some(&m.dict()),
            None,
        )
        .unwrap();
    let s = PyStrategy::new(py, obj.clone().unbind()).unwrap();
    let err = s.error_handle();
    let cfg = Config::parse(CFG).unwrap();
    let done = simulate_with(&cfg, &data(), None, Some(vec![Box::new(s)])).unwrap();
    let logs = done.bt.logs().iter().map(|l| l.msg.clone()).collect();
    let e = err.lock().unwrap().clone();
    (obj, e, logs)
}

#[test]
fn a_python_strategy_trades_and_reads_state() {
    Python::attach(|py| {
        let (obj, err, _) = run(py, "Buyer", "");
        assert_eq!(err, None);
        let filled: (String, String, String) = obj
            .getattr("filled")
            .unwrap()
            .extract::<(Bound<'_, PyAny>, String, Bound<'_, PyAny>)>()
            .map(|(q, s, p)| {
                (
                    q.str().unwrap().to_string(),
                    s,
                    p.str().unwrap().to_string(),
                )
            })
            .unwrap();
        assert_eq!(filled, ("0.5".into(), "filled".into(), "0.5".into()));
        let seen: Vec<String> = obj.getattr("seen").unwrap().extract().unwrap();
        assert!(seen.iter().any(|k| k == "bar") && seen.iter().any(|k| k == "fill"));
        // A venue refusal reaches Python with its reason.
        let (obj, err, _) = run(py, "Buyer", "tif=\"day\"");
        assert_eq!(err, None);
        let reason: String = obj.getattr("reason").unwrap().extract().unwrap();
        assert!(reason.to_lowercase().contains("day"), "{reason}");
    });
}

#[test]
fn a_kept_ctx_raises_instead_of_reading_freed_state() {
    Python::attach(|py| {
        let (obj, err, logs) = run(py, "Keeper", "");
        let err = err.expect("using a kept ctx must raise");
        assert!(err.contains("ctx used outside the callback"), "{err}");
        assert!(logs.iter().any(|l| l.contains("raised in on_event")));
        // Stopped after the error: the first call kept it, the second raised.
        assert_eq!(obj.getattr("calls").unwrap().extract::<u32>().unwrap(), 2);
    });
}

#[test]
fn an_exception_stops_the_strategy_and_is_reported() {
    Python::attach(|py| {
        let (obj, err, _) = run(py, "Broken", "");
        let err = err.unwrap();
        assert!(err.contains("ValueError: boom"), "{err}");
        assert!(
            err.contains("strategies.py"),
            "the traceback names the file: {err}"
        );
        assert_eq!(obj.getattr("calls").unwrap().extract::<u32>().unwrap(), 1);
    });
}
