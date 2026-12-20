//! The engine's `Ctx` as a Python object, valid for one callback.
//!
//! A Python strategy needs the engine's live state during a callback (its
//! orders, equity, quotes), and `Ctx<'_>` borrows that state. Python objects
//! cannot hold borrows, so `PyCtx` holds a raw pointer to the `Ctx` and
//! [`with_ctx`] clears it when the callback returns, even by exception or
//! panic. Every method checks it first, so a `ctx` a strategy keeps past its
//! callback raises instead of reading freed memory. This is the crate's
//! only unsafe code.

use std::{cell::Cell, ptr};

use pyo3::{
    exceptions::{PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyDict, PyFloat},
};
use rust_decimal::Decimal;
use stratwright_core::{
    ClientOrderId, LogLevel, OrderIntent, OrderKind, PositionIntent, Price, Qty, Side, SymbolId,
    TimeInForce, Timestamp,
};
use stratwright_engine::Ctx;
use stratwright_research::instrument_id;

/// A bar as Python gets it: `(ts, open, high, low, close, volume)`.
type BarTuple = (i64, f64, f64, f64, f64, f64);

/// The engine, as one callback of a Python strategy sees it.
#[pyclass(name = "Ctx", unsendable, module = "stratwright")]
#[derive(Debug)]
pub struct PyCtx {
    ptr: Cell<*mut ()>,
}

/// Runs `f` with a `PyCtx` pointing at `ctx`; the pointer is cleared when
/// `f` returns or unwinds.
pub fn with_ctx<R>(
    py: Python<'_>,
    ctx: &mut Ctx<'_>,
    f: impl FnOnce(&Bound<'_, PyCtx>) -> R,
) -> PyResult<R> {
    let handle = Bound::new(
        py,
        PyCtx {
            ptr: Cell::new(ptr::from_mut(ctx).cast::<()>()),
        },
    )?;
    struct Clear<'a, 'py>(&'a Bound<'py, PyCtx>);
    impl Drop for Clear<'_, '_> {
        fn drop(&mut self) {
            self.0.borrow().ptr.set(ptr::null_mut());
        }
    }
    let _clear = Clear(&handle);
    Ok(f(&handle))
}

impl PyCtx {
    fn with<R>(&self, f: impl FnOnce(&mut Ctx<'_>) -> R) -> PyResult<R> {
        let p = self.ptr.get();
        if p.is_null() {
            return Err(PyRuntimeError::new_err(
                "ctx used outside the callback it was passed to",
            ));
        }
        // SAFETY: `p` is non-null only inside `with_ctx`, while the
        // `&mut Ctx` it came from is lent to the Python call and not used by
        // Rust. `PyCtx` is unsendable, so no other thread can reach it, and
        // `f` runs no Python code, so the borrow below is the only live one.
        // `f` is generic over the lifetime, so the reference cannot escape.
        #[allow(unsafe_code)]
        let ctx = unsafe { &mut *p.cast::<Ctx<'_>>() };
        Ok(f(ctx))
    }
}

fn side_of(s: &str) -> PyResult<Side> {
    match s {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        _ => Err(PyValueError::new_err(format!(
            "side {s:?}: use \"buy\" or \"sell\""
        ))),
    }
}

fn intent_of(s: &str) -> PyResult<PositionIntent> {
    Ok(match s {
        "buy_to_open" => PositionIntent::BuyToOpen,
        "buy_to_close" => PositionIntent::BuyToClose,
        "sell_to_open" => PositionIntent::SellToOpen,
        "sell_to_close" => PositionIntent::SellToClose,
        _ => {
            return Err(PyValueError::new_err(format!(
                "position_intent {s:?}: use buy_to_open, buy_to_close, sell_to_open or sell_to_close"
            )));
        }
    })
}

fn side_name(s: Side) -> &'static str {
    match s {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

fn tif_of(s: &str) -> PyResult<TimeInForce> {
    Ok(match s {
        "day" => TimeInForce::Day,
        "gtc" => TimeInForce::Gtc,
        "ioc" => TimeInForce::Ioc,
        "fok" => TimeInForce::Fok,
        "opg" => TimeInForce::Opg,
        "cls" => TimeInForce::Cls,
        _ => {
            return Err(PyValueError::new_err(format!(
                "tif {s:?}: use day, gtc, ioc, fok, opg or cls"
            )));
        }
    })
}

/// A `decimal.Decimal`, `int` or `str` exactly; a `float` through the
/// engine's one f64 path (`from_f64`).
fn decimal_of(
    v: &Bound<'_, PyAny>,
    what: &str,
    from_f64: fn(f64) -> Option<Decimal>,
) -> PyResult<Decimal> {
    let bad = || PyValueError::new_err(format!("{what}: {v} is not a valid amount"));
    if v.is_instance_of::<PyFloat>() {
        return from_f64(v.extract::<f64>()?).ok_or_else(bad);
    }
    v.extract::<Decimal>().map_err(|_| bad())
}

fn cid_of(s: &str) -> PyResult<ClientOrderId> {
    s.parse()
        .map_err(|_| PyValueError::new_err(format!("{s:?} is not an order id")))
}

fn snake(debug: String) -> String {
    let mut out = String::new();
    for (i, c) in debug.chars().enumerate() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

#[pymethods]
impl PyCtx {
    /// The current event's time, ns since the Unix epoch. There is no
    /// other clock.
    fn now(&self) -> PyResult<i64> {
        self.with(|c| c.now().as_nanos())
    }

    /// The symbol id of a ticker (`"SPY"`) or crypto pair (`"BTC/USD"`).
    fn lookup(&self, symbol: &str) -> PyResult<Option<u32>> {
        self.with(|c| c.lookup(&instrument_id(symbol)).map(|s| s.0))
    }

    /// Start receiving `sym`'s market data (bars, quotes, trades).
    fn subscribe(&self, sym: u32) -> PyResult<()> {
        self.with(|c| c.subscribe(SymbolId(sym)))
    }

    /// Account equity at current marks; `None` while a held symbol has no
    /// price yet.
    fn equity(&self) -> PyResult<Option<Decimal>> {
        self.with(|c| c.equity().ok().map(|m| m.0))
    }

    /// Account cash.
    fn cash(&self) -> PyResult<Decimal> {
        self.with(|c| c.portfolio().cash().0)
    }

    /// Signed position in `sym`.
    fn position(&self, sym: u32) -> PyResult<Decimal> {
        self.with(|c| c.portfolio().qty(SymbolId(sym)).0)
    }

    /// `(bid, ask, bid_size, ask_size)` of the latest quote.
    fn quote(&self, sym: u32) -> PyResult<Option<(f64, f64, f64, f64)>> {
        self.with(|c| {
            c.quote(SymbolId(sym))
                .map(|q| (q.bid, q.ask, q.bid_size, q.ask_size))
        })
    }

    /// The last `n` completed bars, oldest first, as
    /// `(ts, open, high, low, close, volume)`.
    fn bars(&self, sym: u32, n: usize) -> PyResult<Vec<BarTuple>> {
        self.with(|c| {
            c.bars(SymbolId(sym), n)
                .map(|(t, b)| (t.as_nanos(), b.open, b.high, b.low, b.close, b.volume))
                .collect()
        })
    }

    /// An order by id: a dict with `symbol`, `side`, `qty`, `filled` and
    /// `status`; `None` if unknown.
    fn order<'py>(&self, py: Python<'py>, cid: &str) -> PyResult<Option<Bound<'py, PyDict>>> {
        let cid = cid_of(cid)?;
        let found = self.with(|c| {
            c.order(cid).map(|o| {
                (
                    o.intent.sym.0,
                    side_name(o.intent.side),
                    o.intent.qty.0,
                    o.filled().0,
                    snake(format!("{:?}", o.status())),
                )
            })
        })?;
        let Some((sym, side, qty, filled, status)) = found else {
            return Ok(None);
        };
        let d = PyDict::new(py);
        d.set_item("symbol", sym)?;
        d.set_item("side", side)?;
        d.set_item("qty", qty)?;
        d.set_item("filled", filled)?;
        d.set_item("status", status)?;
        Ok(Some(d))
    }

    /// Ids of this strategy's open orders, oldest first.
    fn open_orders(&self) -> PyResult<Vec<String>> {
        self.with(|c| c.open_orders().map(|o| o.cid.to_string()).collect())
    }

    /// A float price as the engine converts it (`Price::from_f64`).
    fn price(&self, x: f64) -> PyResult<Option<Decimal>> {
        self.with(|_| Price::from_f64(x).map(|p| p.0))
    }

    /// Queues an order and returns its id. `qty` and prices take a
    /// `Decimal` (exact) or a `float`. `side`: buy or sell; `kind`: market,
    /// limit, stop or stop_limit; `tif`: day, gtc, ioc, fok, opg or cls.
    /// `position_intent`: buy_to_open, buy_to_close, sell_to_open or
    /// sell_to_close, agreeing with `side`; a close may only reduce the
    /// position. The risk gate may still reject it: watch for `order`
    /// events.
    #[pyo3(signature = (sym, side, qty, kind="market", limit=None, stop=None, tif="day", extended_hours=false, position_intent=None))]
    #[allow(clippy::too_many_arguments)]
    fn submit(
        &self,
        sym: u32,
        side: &str,
        qty: &Bound<'_, PyAny>,
        kind: &str,
        limit: Option<&Bound<'_, PyAny>>,
        stop: Option<&Bound<'_, PyAny>>,
        tif: &str,
        extended_hours: bool,
        position_intent: Option<&str>,
    ) -> PyResult<String> {
        let px = |v: Option<&Bound<'_, PyAny>>, what: &str| -> PyResult<Price> {
            let v =
                v.ok_or_else(|| PyValueError::new_err(format!("a {kind} order needs {what}")))?;
            Ok(Price(decimal_of(v, what, |x| {
                Price::from_f64(x).map(|p| p.0)
            })?))
        };
        let kind = match kind {
            "market" => OrderKind::Market,
            "limit" => OrderKind::Limit {
                limit: px(limit, "limit")?,
            },
            "stop" => OrderKind::Stop {
                stop: px(stop, "stop")?,
            },
            "stop_limit" => OrderKind::StopLimit {
                stop: px(stop, "stop")?,
                limit: px(limit, "limit")?,
            },
            _ => {
                return Err(PyValueError::new_err(format!(
                    "kind {kind:?}: use market, limit, stop or stop_limit"
                )));
            }
        };
        let intent = OrderIntent {
            sym: SymbolId(sym),
            side: side_of(side)?,
            qty: Qty(decimal_of(qty, "qty", |x| Qty::from_f64(x).map(|q| q.0))?),
            kind,
            tif: tif_of(tif)?,
            extended_hours,
            position_intent: position_intent.map(intent_of).transpose()?,
        };
        self.with(|c| c.submit(intent).to_string())
    }

    /// Asks to cancel one of this strategy's orders. The outcome arrives
    /// as an `order` event (`canceled` or `cancel_rejected`).
    fn cancel(&self, cid: &str) -> PyResult<()> {
        let cid = cid_of(cid)?;
        self.with(|c| c.cancel(cid))
    }

    /// Fires a `timer` event with `tag` once time reaches `at` (ns).
    fn schedule(&self, at: i64, tag: u64) -> PyResult<u64> {
        self.with(|c| c.schedule(Timestamp::from_nanos(at), tag).0)
    }

    /// Writes a log line. `level`: debug, info, warn or error.
    fn log(&self, level: &str, msg: String) -> PyResult<()> {
        let level = match level {
            "debug" => LogLevel::Debug,
            "info" => LogLevel::Info,
            "warn" => LogLevel::Warn,
            "error" => LogLevel::Error,
            _ => {
                return Err(PyValueError::new_err(format!(
                    "level {level:?}: use debug, info, warn or error"
                )));
            }
        };
        self.with(|c| c.log(level, msg))
    }

    /// Records a decision: what was decided (`outcome`) about what (`key`),
    /// with the inputs that decided it (`fields`: str keys; float, int,
    /// bool or str values). Never sent to a venue.
    #[pyo3(signature = (key, outcome, fields = None))]
    fn decide(
        &self,
        key: String,
        outcome: String,
        fields: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        use stratwright_core::Field;
        let mut out: Vec<(String, Field)> = vec![];
        if let Some(d) = fields {
            for (k, v) in d.iter() {
                let k: String = k.extract()?;
                // bool before numbers: a Python bool is an int.
                let f = if let Ok(b) = v.cast::<pyo3::types::PyBool>() {
                    Field::Flag(b.is_true())
                } else if let Ok(x) = v.extract::<f64>() {
                    Field::num(x)
                } else if let Ok(s) = v.extract::<String>() {
                    Field::Text(s)
                } else {
                    return Err(PyValueError::new_err(format!(
                        "field {k:?}: use a float, int, bool or str"
                    )));
                };
                out.push((k, f));
            }
        }
        self.with(|c| c.decide(key, outcome, out))
    }
}
