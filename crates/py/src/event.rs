//! Engine events as Python objects. One flat, read-only class: `kind` says
//! which fields apply; the rest are `None`. Market data is `float` (as in
//! the engine); quantities, prices and money from orders are
//! `decimal.Decimal`, exact.

use pyo3::prelude::*;
use rust_decimal::Decimal;
use stratwright_core::{Event, EventKind, OrderUpdate, SessionPhase};

/// An engine event, as a strategy written in Python sees it.
#[pyclass(name = "Event", frozen, module = "stratwright")]
#[derive(Debug, Clone, Default)]
pub struct PyEvent {
    /// Nanoseconds since the Unix epoch, UTC.
    #[pyo3(get)]
    pub ts: i64,
    /// `session`, `bar`, `quote`, `trade`, `timer`, `order`, `config`,
    /// `account`, `corporate`, `data` or `custom`.
    #[pyo3(get)]
    pub kind: &'static str,
    /// Market data and orders: the symbol id (see `Ctx.lookup`).
    #[pyo3(get)]
    pub sym: Option<u32>,
    /// Sessions: `pre_open`, `open` or `close`.
    #[pyo3(get)]
    pub phase: Option<&'static str>,
    /// Sessions: when an open session closes, in ns.
    #[pyo3(get)]
    pub closes_at: Option<i64>,
    /// Sessions: when an open session was scheduled to open, in ns (also
    /// when the `open` event itself came late).
    #[pyo3(get)]
    pub opens_at: Option<i64>,
    /// Bars: the span in seconds (`ts` is the bar's completion time).
    #[pyo3(get)]
    pub span_secs: Option<u32>,
    /// Bars: open price.
    #[pyo3(get)]
    pub open: Option<f64>,
    /// Bars: high price.
    #[pyo3(get)]
    pub high: Option<f64>,
    /// Bars: low price.
    #[pyo3(get)]
    pub low: Option<f64>,
    /// Bars: close price.
    #[pyo3(get)]
    pub close: Option<f64>,
    /// Bars: volume.
    #[pyo3(get)]
    pub volume: Option<f64>,
    /// Quotes: best bid.
    #[pyo3(get)]
    pub bid: Option<f64>,
    /// Quotes: best ask.
    #[pyo3(get)]
    pub ask: Option<f64>,
    /// Quotes: size at the bid.
    #[pyo3(get)]
    pub bid_size: Option<f64>,
    /// Quotes: size at the ask.
    #[pyo3(get)]
    pub ask_size: Option<f64>,
    /// Trades: the trade price.
    #[pyo3(get)]
    pub price: Option<f64>,
    /// Trades: the trade size.
    #[pyo3(get)]
    pub size: Option<f64>,
    /// Timers: the tag given to `ctx.schedule`.
    #[pyo3(get)]
    pub tag: Option<u64>,
    /// Orders: the client order id.
    #[pyo3(get)]
    pub cid: Option<String>,
    /// Orders: `accepted`, `fill`, `canceled`, `rejected`, `expired`,
    /// `replaced`, `cancel_rejected` or `replace_rejected`.
    #[pyo3(get)]
    pub update: Option<&'static str>,
    /// Orders, `fill`: the cumulative filled quantity.
    #[pyo3(get)]
    pub cum_qty: Option<Decimal>,
    /// Orders, `fill`: the average fill price so far.
    #[pyo3(get)]
    pub avg_px: Option<Decimal>,
    /// Orders, `fill`: the cumulative fee.
    #[pyo3(get)]
    pub cum_fee: Option<Decimal>,
    /// Orders, `rejected`: why.
    #[pyo3(get)]
    pub reason: Option<String>,
    /// Orders, `replaced`: the new id.
    #[pyo3(get)]
    pub new_cid: Option<String>,
    /// Config changes: the `key=value` lines.
    #[pyo3(get)]
    pub text: Option<String>,
}

#[pymethods]
impl PyEvent {
    /// Quotes: the midpoint.
    #[getter]
    fn mid(&self) -> Option<f64> {
        Some((self.bid? + self.ask?) / 2.0)
    }

    fn __repr__(&self) -> String {
        format!("Event({} at {})", self.kind, self.ts)
    }
}

impl From<&Event> for PyEvent {
    fn from(ev: &Event) -> Self {
        let mut e = PyEvent {
            ts: ev.ts.as_nanos(),
            ..PyEvent::default()
        };
        e.kind = match &ev.kind {
            EventKind::Session(s) => {
                e.phase = Some(match s.phase {
                    SessionPhase::PreOpen => "pre_open",
                    SessionPhase::Open => "open",
                    SessionPhase::Close => "close",
                });
                e.closes_at = s.closes_at.map(|t| t.as_nanos());
                e.opens_at = s.opens_at.map(|t| t.as_nanos());
                "session"
            }
            EventKind::Bar(b) => {
                e.sym = Some(b.sym.0);
                e.span_secs = Some(b.span_secs);
                e.open = Some(b.open);
                e.high = Some(b.high);
                e.low = Some(b.low);
                e.close = Some(b.close);
                e.volume = Some(b.volume);
                "bar"
            }
            EventKind::Quote(q) => {
                e.sym = Some(q.sym.0);
                e.bid = Some(q.bid);
                e.ask = Some(q.ask);
                e.bid_size = Some(q.bid_size);
                e.ask_size = Some(q.ask_size);
                "quote"
            }
            EventKind::Trade(t) => {
                e.sym = Some(t.sym.0);
                e.price = Some(t.price);
                e.size = Some(t.size);
                "trade"
            }
            EventKind::Timer(t) => {
                e.tag = Some(t.timer.tag);
                "timer"
            }
            EventKind::Order(o) => {
                e.cid = Some(o.cid.to_string());
                e.update = Some(match &o.update {
                    OrderUpdate::Accepted => "accepted",
                    OrderUpdate::Fill {
                        cum_qty,
                        avg_px,
                        cum_fee,
                    } => {
                        e.cum_qty = Some(cum_qty.0);
                        e.avg_px = Some(avg_px.0);
                        e.cum_fee = Some(cum_fee.0);
                        "fill"
                    }
                    OrderUpdate::Canceled => "canceled",
                    OrderUpdate::Rejected(r) => {
                        e.reason = Some(r.to_string());
                        "rejected"
                    }
                    OrderUpdate::Expired => "expired",
                    OrderUpdate::Replaced { new_cid } => {
                        e.new_cid = Some(new_cid.to_string());
                        "replaced"
                    }
                    OrderUpdate::CancelRejected => "cancel_rejected",
                    OrderUpdate::ReplaceRejected => "replace_rejected",
                });
                "order"
            }
            EventKind::Config(c) => {
                e.text = Some(c.text.clone());
                "config"
            }
            EventKind::Account(_) => "account",
            EventKind::Corporate(_) => "corporate",
            EventKind::Data(_) => "data",
            EventKind::Custom(_) => "custom",
        };
        e
    }
}
