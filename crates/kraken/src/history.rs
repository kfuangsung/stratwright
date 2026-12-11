//! Public market history from Kraken (no key needed).
//!
//! - **Bars.** `OHLC` keeps only the last 720 bars of each interval
//!   (1, 5, 15, 30, 60, 240 or 1440 minutes). A range inside that window
//!   is served from it; anything older, or any other span, is built from
//!   the public trade tape. Intervals without trades have no bar, as at
//!   Alpaca, and OHLC's zero-trade rows are dropped to match.
//! - **Trades.** The public `Trades` tape, paged 1000 at a time.
//! - **Quotes.** Kraken keeps no quote history: an error says so.
//! - **Calendar.** Crypto trades around the clock: no sessions.

use std::time::Duration;

use jiff::civil::Date;
use serde_json::Value;
use stratwright_core::{InstrumentId, Timestamp};
use stratwright_data::{
    Adjustment, BarRow, DataError, HistoricalSource, QuoteRow, SessionDay, TradeRow,
};

use crate::{pairs, rest::Rest};

const NS: i64 = 1_000_000_000;
const OHLC_MINUTES: [u32; 7] = [1, 5, 15, 30, 60, 240, 1440];

fn err(e: impl std::fmt::Display) -> DataError {
    DataError::Source(e.to_string())
}

/// The first non-`last` entry of a pair-keyed result.
fn rows_of(result: &Value) -> &[Value] {
    result
        .as_object()
        .and_then(|o| o.iter().find(|(k, _)| *k != "last").map(|(_, v)| v))
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn f(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

/// Committed bars from an `OHLC` result whose start (label) is in
/// `[start, end)`, stamped at completion. Rows after `last` are still
/// forming.
pub fn parse_ohlc(result: &Value, span_secs: u32, start: Timestamp, end: Timestamp) -> Vec<BarRow> {
    let last = result["last"].as_i64().unwrap_or(i64::MAX);
    let mut out = vec![];
    for r in rows_of(result) {
        let Some(a) = r.as_array() else { continue };
        let (Some(t), Some(o), Some(h), Some(l), Some(c), Some(v), Some(n)) = (
            a.first().and_then(Value::as_i64),
            a.get(1).and_then(f),
            a.get(2).and_then(f),
            a.get(3).and_then(f),
            a.get(4).and_then(f),
            a.get(6).and_then(f),
            a.get(7).and_then(Value::as_i64),
        ) else {
            continue;
        };
        let label = Timestamp::from_nanos(t * NS);
        if t > last || n == 0 || label < start || label >= end {
            continue;
        }
        out.push(BarRow {
            ts: Timestamp::from_nanos((t + i64::from(span_secs)) * NS),
            span_secs,
            open: o,
            high: h,
            low: l,
            close: c,
            volume: v,
        });
    }
    out
}

/// Trades from a `Trades` result, and the cursor for the next page
/// (nanoseconds).
pub fn parse_trades(result: &Value) -> (Vec<TradeRow>, Option<i64>) {
    let mut out = vec![];
    for r in rows_of(result) {
        let Some(a) = r.as_array() else { continue };
        let (Some(p), Some(q), Some(t)) = (
            a.first().and_then(f),
            a.get(1).and_then(f),
            a.get(2).and_then(Value::as_f64),
        ) else {
            continue;
        };
        // Seconds with a fraction: microsecond precision is what Kraken
        // gives; round there so the stamp does not wander in the last
        // digits of the float.
        let us = (t * 1e6).round() as i64;
        out.push(TradeRow {
            ts: Timestamp::from_nanos(us * 1000),
            price: p,
            size: q,
        });
    }
    let last = result["last"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .or_else(|| result["last"].as_i64());
    (out, last)
}

/// Bars of `span_secs` from trades sorted by time, labels in
/// `[start, end)`, stamped at completion. No trades, no bar.
pub fn bars_from_trades(
    trades: &[TradeRow],
    span_secs: u32,
    start: Timestamp,
    end: Timestamp,
) -> Vec<BarRow> {
    let span = i64::from(span_secs) * NS;
    let mut out: Vec<BarRow> = vec![];
    let mut cur: Option<i64> = None;
    for t in trades {
        let ns = t.ts.as_nanos();
        let label = ns.div_euclid(span) * span;
        if label < start.as_nanos() || label >= end.as_nanos() {
            continue;
        }
        match (cur, out.last_mut()) {
            (Some(c), Some(b)) if c == label => {
                b.high = b.high.max(t.price);
                b.low = b.low.min(t.price);
                b.close = t.price;
                b.volume += t.size;
            }
            _ => {
                cur = Some(label);
                out.push(BarRow {
                    ts: Timestamp::from_nanos(label + span),
                    span_secs,
                    open: t.price,
                    high: t.price,
                    low: t.price,
                    close: t.price,
                    volume: t.size,
                });
            }
        }
    }
    out
}

/// Public history over REST, for the downloader.
#[derive(Debug)]
pub struct KrakenHistory {
    rt: tokio::runtime::Runtime,
    rest: Rest,
    /// Between paged calls: Kraken's public limit is about one a second.
    pace: Duration,
}

impl KrakenHistory {
    pub fn new() -> Result<Self, String> {
        Self::with_base(None)
    }

    /// Against another host (a mock).
    pub fn with_base(base: Option<String>) -> Result<Self, String> {
        Ok(Self {
            rt: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?,
            rest: Rest::new(base, None)?,
            pace: Duration::from_millis(1100),
        })
    }

    pub fn with_pace(mut self, pace: Duration) -> Self {
        self.pace = pace;
        self
    }

    fn pair(symbol: &str) -> Result<String, DataError> {
        let id = pairs::instrument(symbol)
            .ok_or_else(|| err(format!("{symbol}: Kraken pairs are written BASE/QUOTE")))?;
        pairs::rest_pair(&id).ok_or_else(|| err(format!("{symbol}: not a Kraken pair")))
    }

    fn call(&self, method: &str, q: &[(&str, String)]) -> Result<Value, DataError> {
        let mut wait = Duration::from_secs(2);
        for _ in 0..6 {
            match self.rt.block_on(self.rest.public(method, q)) {
                Ok(v) => return Ok(v),
                Err(stratwright_live::VenueError::RateLimited)
                | Err(stratwright_live::VenueError::Transient(_))
                | Err(stratwright_live::VenueError::Timeout) => {
                    std::thread::sleep(wait);
                    wait *= 2;
                }
                Err(e) => return Err(err(format!("{method}: {e}"))),
            }
        }
        Err(err(format!("{method}: gave up after retries")))
    }

    /// Pair rules (tick, lot, minimums) for these instruments.
    pub fn pair_info(&self, ids: &[InstrumentId]) -> Result<Vec<pairs::PairInfo>, DataError> {
        let names: Vec<String> = ids.iter().filter_map(pairs::rest_pair).collect();
        let r = self.call("AssetPairs", &[("pair", names.join(","))])?;
        pairs::parse_asset_pairs(&serde_json::json!({"error": [], "result": r})).map_err(err)
    }
}

impl HistoricalSource for KrakenHistory {
    fn bars(
        &mut self,
        symbol: &str,
        span_secs: u32,
        adjustment: Adjustment,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<BarRow>, DataError> {
        if adjustment != Adjustment::Raw {
            return Err(err("crypto has no corporate actions: use raw bars"));
        }
        let pair = Self::pair(symbol)?;
        if span_secs.is_multiple_of(60) && OHLC_MINUTES.contains(&(span_secs / 60)) {
            let r = self.call(
                "OHLC",
                &[
                    ("pair", pair.clone()),
                    ("interval", (span_secs / 60).to_string()),
                ],
            )?;
            // Served from the window only if it reaches back to `start`.
            let first = rows_of(&r)
                .first()
                .and_then(|x| x.get(0))
                .and_then(Value::as_i64);
            if first.is_some_and(|t| t * NS <= start.as_nanos()) {
                return Ok(parse_ohlc(&r, span_secs, start, end));
            }
        }
        let t = self.trades(symbol, start, end)?;
        Ok(bars_from_trades(&t, span_secs, start, end))
    }

    fn quotes(
        &mut self,
        symbol: &str,
        _: Timestamp,
        _: Timestamp,
    ) -> Result<Vec<QuoteRow>, DataError> {
        Err(err(format!("{symbol}: Kraken keeps no quote history")))
    }

    fn trades(
        &mut self,
        symbol: &str,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<TradeRow>, DataError> {
        let pair = Self::pair(symbol)?;
        let mut since = start.as_nanos();
        let mut out = vec![];
        loop {
            let r = self.call(
                "Trades",
                &[
                    ("pair", pair.clone()),
                    ("since", since.to_string()),
                    ("count", "1000".into()),
                ],
            )?;
            let (rows, last) = parse_trades(&r);
            let done = rows.is_empty() || last.is_none_or(|l| l <= since);
            out.extend(rows.into_iter().filter(|t| t.ts >= start && t.ts < end));
            match last {
                Some(l) if !done && l < end.as_nanos() => since = l,
                _ => break,
            }
            std::thread::sleep(self.pace);
        }
        out.sort_by_key(|t| t.ts);
        Ok(out)
    }

    fn calendar(&mut self, _: Date, _: Date) -> Result<Vec<SessionDay>, DataError> {
        Ok(vec![])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(s: i64) -> Timestamp {
        Timestamp::from_nanos(s * NS)
    }

    /// The tail of a real hourly OHLC response: the row after `last` is
    /// still forming and is left out.
    #[test]
    fn ohlc_keeps_committed_bars_stamped_at_completion() {
        let body: Value = serde_json::from_str(include_str!("../tests/ohlc_tail.json")).unwrap();
        let r = &body["result"];
        let b = parse_ohlc(r, 3600, ts(0), ts(i64::MAX / NS));
        assert_eq!(b.len(), 3);
        assert_eq!(b[0].ts, ts(1796958000 + 3600));
        assert_eq!((b[0].open, b[0].close), (46707.5, 46613.7));
        assert_eq!(b[2].ts, ts(1796965200 + 3600));
        // Labels select: only the middle bar's start is in range.
        let mid = parse_ohlc(r, 3600, ts(1796961600), ts(1796965200));
        assert_eq!(mid.len(), 1);
        assert_eq!(mid[0].volume, 176.94027802);
    }

    #[test]
    fn trades_page_and_aggregate() {
        let r = serde_json::json!({
            "XXBTZUSD": [
                ["100.0", "1.0", 3600.25, "b", "l", "", 1],
                ["101.5", "0.5", 3700.0, "s", "m", "", 2],
                ["99.0", "2.0", 7300.0, "b", "l", "", 3],
            ],
            "last": "7300000000000"
        });
        let (t, last) = parse_trades(&r);
        assert_eq!(t.len(), 3);
        assert_eq!(t[0].ts, Timestamp::from_nanos(3_600_250_000_000));
        assert_eq!(last, Some(7_300_000_000_000));
        let b = bars_from_trades(&t, 3600, ts(0), ts(10_800));
        assert_eq!(b.len(), 2);
        assert_eq!(b[0].ts, ts(7200));
        assert_eq!(
            (b[0].open, b[0].high, b[0].low, b[0].close),
            (100.0, 101.5, 100.0, 101.5)
        );
        assert_eq!(b[0].volume, 1.5);
        assert_eq!((b[1].ts, b[1].open, b[1].volume), (ts(10_800), 99.0, 2.0));
        assert!(bars_from_trades(&t, 3600, ts(7200), ts(7300)).len() == 1);
    }
}
