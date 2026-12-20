//! Historical market data: a Parquet cache, the [`HistoricalSource`] port
//! that fills it, and [`Feed`](stratwright_core::Feed)s that replay it into a backtest.
//!
//! Layout: `root/{venue}/{kind}/{symbol}/{YYYY-MM-DD}.parquet`, one file per
//! symbol per UTC day. `kind` names everything that changes the numbers:
//! `bars_60s_raw` and `bars_60s_split` are different data, so price
//! adjustment is part of every bar path and every bar call. There is no
//! default adjustment.
//!
//! Bars are stored stamped at their **close** (when they became complete),
//! never at their opening label; sources that label bars by their start
//! (Alpaca does) shift them on the way in. See ADR-0005.

pub mod download;

use std::{
    fmt, fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema};
use jiff::civil::Date;
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use stratwright_core::{
    Bar, Event, EventKind, Quote, SessionEvent, SessionPhase, SymbolId, Timestamp, Trade, VecFeed,
};

/// How bar prices are adjusted for corporate actions (defined in core, so
/// a bar request can name one).
pub use stratwright_core::Adjustment;

/// What a file holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    Bars {
        span_secs: u32,
        adjustment: Adjustment,
    },
    Quotes,
    Trades,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Kind::Bars {
                span_secs,
                adjustment,
            } => write!(f, "bars_{span_secs}s_{}", adjustment.as_str()),
            Kind::Quotes => f.write_str("quotes"),
            Kind::Trades => f.write_str("trades"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BarRow {
    /// When the bar closed.
    pub ts: Timestamp,
    pub span_secs: u32,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QuoteRow {
    pub ts: Timestamp,
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TradeRow {
    pub ts: Timestamp,
    pub price: f64,
    pub size: f64,
}

/// One regular session from an exchange calendar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionDay {
    pub date: Date,
    pub open: Timestamp,
    pub close: Timestamp,
}

#[derive(Debug)]
pub enum DataError {
    Io(std::io::Error),
    Parquet(String),
    Schema(String),
    Source(String),
}

impl fmt::Display for DataError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataError::Io(e) => write!(f, "i/o: {e}"),
            DataError::Parquet(e) => write!(f, "parquet: {e}"),
            DataError::Schema(e) => write!(f, "schema: {e}"),
            DataError::Source(e) => write!(f, "source: {e}"),
        }
    }
}

impl std::error::Error for DataError {}

impl From<std::io::Error> for DataError {
    fn from(e: std::io::Error) -> Self {
        DataError::Io(e)
    }
}
impl From<parquet::errors::ParquetError> for DataError {
    fn from(e: parquet::errors::ParquetError) -> Self {
        DataError::Parquet(e.to_string())
    }
}
impl From<arrow_schema::ArrowError> for DataError {
    fn from(e: arrow_schema::ArrowError) -> Self {
        DataError::Parquet(e.to_string())
    }
}

/// A source of history: a broker's data API, a vendor, a file dump. The
/// Alpaca implementation lives in `stratwright-alpaca`; this crate only
/// defines the port. Ranges are `[start, end)`.
pub trait HistoricalSource {
    fn bars(
        &mut self,
        symbol: &str,
        span_secs: u32,
        adjustment: Adjustment,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<BarRow>, DataError>;
    fn quotes(
        &mut self,
        symbol: &str,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<QuoteRow>, DataError>;
    fn trades(
        &mut self,
        symbol: &str,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<TradeRow>, DataError>;
    fn calendar(&mut self, start: Date, end: Date) -> Result<Vec<SessionDay>, DataError>;
}

const DAY_NS: i64 = 86_400_000_000_000;

/// The answer to a bar request, the same live and in backtests: the bars
/// whose completion time is in `[start, end)` and not after `now` (a bar
/// still forming, or one a backtest has not reached, is left out), oldest
/// first.
pub fn completed_bars(
    rows: impl IntoIterator<Item = BarRow>,
    sym: stratwright_core::SymbolId,
    start: Timestamp,
    end: Timestamp,
    now: Timestamp,
) -> Vec<(Timestamp, stratwright_core::Bar)> {
    let mut out: Vec<_> = rows
        .into_iter()
        .filter(|r| r.ts >= start && r.ts < end && r.ts <= now)
        .map(|r| {
            (
                r.ts,
                stratwright_core::Bar {
                    sym,
                    span_secs: r.span_secs,
                    open: r.open,
                    high: r.high,
                    low: r.low,
                    close: r.close,
                    volume: r.volume,
                },
            )
        })
        .collect();
    out.sort_by_key(|(t, _)| *t);
    out.dedup_by_key(|(t, _)| *t);
    out
}

/// The UTC date a timestamp falls on.
pub fn utc_date(t: Timestamp) -> Date {
    let days = t.as_nanos().div_euclid(DAY_NS);
    Date::new(1970, 1, 1)
        .expect("epoch")
        .checked_add(jiff::Span::new().days(days))
        .expect("date in range")
}

fn date_start(d: Date) -> Timestamp {
    let epoch = Date::new(1970, 1, 1).expect("epoch");
    let days = (d - epoch).get_days() as i64;
    Timestamp::from_nanos(days * DAY_NS)
}

/// The on-disk cache.
#[derive(Debug, Clone)]
pub struct Store {
    root: PathBuf,
}

/// `BTC/USD` → `BTC-USD`; equity and OCC symbols pass through.
pub fn file_symbol(symbol: &str) -> String {
    symbol
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

fn f64s(v: impl Iterator<Item = f64>) -> ArrayRef {
    Arc::new(Float64Array::from_iter_values(v))
}

impl Store {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn dir(&self, venue: &str, kind: Kind, symbol: &str) -> PathBuf {
        self.root
            .join(venue)
            .join(kind.to_string())
            .join(file_symbol(symbol))
    }

    pub fn path(&self, venue: &str, kind: Kind, symbol: &str, date: Date) -> PathBuf {
        self.dir(venue, kind, symbol)
            .join(format!("{date}.parquet"))
    }

    pub fn has(&self, venue: &str, kind: Kind, symbol: &str, date: Date) -> bool {
        self.path(venue, kind, symbol, date).exists()
    }

    /// Dates present for a symbol, sorted.
    pub fn dates(&self, venue: &str, kind: Kind, symbol: &str) -> Vec<Date> {
        let mut out: Vec<Date> = fs::read_dir(self.dir(venue, kind, symbol))
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().into_string().ok()?;
                name.strip_suffix(".parquet")?.parse().ok()
            })
            .collect();
        out.sort();
        out
    }

    fn write(
        &self,
        path: PathBuf,
        batch: RecordBatch,
        meta: &[(&str, String)],
    ) -> Result<(), DataError> {
        fs::create_dir_all(path.parent().expect("has parent"))?;
        let tmp = path.with_extension("parquet.tmp");
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_key_value_metadata(Some(
                meta.iter()
                    .map(|(k, v)| parquet::file::metadata::KeyValue::new(k.to_string(), v.clone()))
                    .collect(),
            ))
            .build();
        let mut w = ArrowWriter::try_new(fs::File::create(&tmp)?, batch.schema(), Some(props))?;
        w.write(&batch)?;
        w.close()?;
        // Atomic replace: a crash mid-write never leaves a half file under
        // the real name.
        fs::rename(tmp, path)?;
        Ok(())
    }

    fn read(&self, path: &Path) -> Result<Vec<RecordBatch>, DataError> {
        let r = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(path)?)?.build()?;
        Ok(r.collect::<Result<Vec<_>, _>>()?)
    }

    /// Writes one UTC day of bars. Rows must be sorted by time and belong to
    /// `date`.
    pub fn write_bars(
        &self,
        venue: &str,
        symbol: &str,
        span: u32,
        adjustment: Adjustment,
        date: Date,
        rows: &[BarRow],
    ) -> Result<(), DataError> {
        // The span is the caller's, not the first row's: an empty day (a
        // weekend) must be filed with its own bars, or it marks another
        // span's day as cached.
        if let Some(r) = rows.iter().find(|r| r.span_secs != span) {
            return Err(DataError::Schema(format!(
                "a {}s bar in a {span}s file",
                r.span_secs
            )));
        }
        check_day(date, rows.iter().map(|r| r.ts))?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts_ns", DataType::Int64, false),
            Field::new("span_secs", DataType::UInt32, false),
            Field::new("open", DataType::Float64, false),
            Field::new("high", DataType::Float64, false),
            Field::new("low", DataType::Float64, false),
            Field::new("close", DataType::Float64, false),
            Field::new("volume", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|r| r.ts.as_nanos()),
                )),
                Arc::new(UInt32Array::from_iter_values(
                    rows.iter().map(|r| r.span_secs),
                )),
                f64s(rows.iter().map(|r| r.open)),
                f64s(rows.iter().map(|r| r.high)),
                f64s(rows.iter().map(|r| r.low)),
                f64s(rows.iter().map(|r| r.close)),
                f64s(rows.iter().map(|r| r.volume)),
            ],
        )?;
        let kind = Kind::Bars {
            span_secs: span,
            adjustment,
        };
        self.write(
            self.path(venue, kind, symbol, date),
            batch,
            &[
                ("stratwright.symbol", symbol.to_owned()),
                ("stratwright.adjustment", adjustment.as_str().to_owned()),
                ("stratwright.ts", "bar close".to_owned()),
            ],
        )
    }

    pub fn read_bars(
        &self,
        venue: &str,
        symbol: &str,
        span_secs: u32,
        adjustment: Adjustment,
        date: Date,
    ) -> Result<Vec<BarRow>, DataError> {
        let kind = Kind::Bars {
            span_secs,
            adjustment,
        };
        let mut out = Vec::new();
        for b in self.read(&self.path(venue, kind, symbol, date))? {
            let ts = col::<Int64Array>(&b, "ts_ns")?;
            let sp = col::<UInt32Array>(&b, "span_secs")?;
            let [o, h, l, c, v] =
                ["open", "high", "low", "close", "volume"].map(|n| col::<Float64Array>(&b, n));
            let (o, h, l, c, v) = (o?, h?, l?, c?, v?);
            for i in 0..b.num_rows() {
                out.push(BarRow {
                    ts: Timestamp::from_nanos(ts.value(i)),
                    span_secs: sp.value(i),
                    open: o.value(i),
                    high: h.value(i),
                    low: l.value(i),
                    close: c.value(i),
                    volume: v.value(i),
                });
            }
        }
        Ok(out)
    }

    pub fn write_quotes(
        &self,
        venue: &str,
        symbol: &str,
        date: Date,
        rows: &[QuoteRow],
    ) -> Result<(), DataError> {
        check_day(date, rows.iter().map(|r| r.ts))?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts_ns", DataType::Int64, false),
            Field::new("bid", DataType::Float64, false),
            Field::new("ask", DataType::Float64, false),
            Field::new("bid_size", DataType::Float64, false),
            Field::new("ask_size", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|r| r.ts.as_nanos()),
                )),
                f64s(rows.iter().map(|r| r.bid)),
                f64s(rows.iter().map(|r| r.ask)),
                f64s(rows.iter().map(|r| r.bid_size)),
                f64s(rows.iter().map(|r| r.ask_size)),
            ],
        )?;
        self.write(
            self.path(venue, Kind::Quotes, symbol, date),
            batch,
            &[("stratwright.symbol", symbol.to_owned())],
        )
    }

    pub fn read_quotes(
        &self,
        venue: &str,
        symbol: &str,
        date: Date,
    ) -> Result<Vec<QuoteRow>, DataError> {
        let mut out = Vec::new();
        for b in self.read(&self.path(venue, Kind::Quotes, symbol, date))? {
            let ts = col::<Int64Array>(&b, "ts_ns")?;
            let [bp, ap, bs, az] =
                ["bid", "ask", "bid_size", "ask_size"].map(|n| col::<Float64Array>(&b, n));
            let (bp, ap, bs, az) = (bp?, ap?, bs?, az?);
            for i in 0..b.num_rows() {
                out.push(QuoteRow {
                    ts: Timestamp::from_nanos(ts.value(i)),
                    bid: bp.value(i),
                    ask: ap.value(i),
                    bid_size: bs.value(i),
                    ask_size: az.value(i),
                });
            }
        }
        Ok(out)
    }

    pub fn write_trades(
        &self,
        venue: &str,
        symbol: &str,
        date: Date,
        rows: &[TradeRow],
    ) -> Result<(), DataError> {
        check_day(date, rows.iter().map(|r| r.ts))?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts_ns", DataType::Int64, false),
            Field::new("price", DataType::Float64, false),
            Field::new("size", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|r| r.ts.as_nanos()),
                )),
                f64s(rows.iter().map(|r| r.price)),
                f64s(rows.iter().map(|r| r.size)),
            ],
        )?;
        self.write(
            self.path(venue, Kind::Trades, symbol, date),
            batch,
            &[("stratwright.symbol", symbol.to_owned())],
        )
    }

    pub fn read_trades(
        &self,
        venue: &str,
        symbol: &str,
        date: Date,
    ) -> Result<Vec<TradeRow>, DataError> {
        let mut out = Vec::new();
        for b in self.read(&self.path(venue, Kind::Trades, symbol, date))? {
            let ts = col::<Int64Array>(&b, "ts_ns")?;
            let (p, s) = (
                col::<Float64Array>(&b, "price")?,
                col::<Float64Array>(&b, "size")?,
            );
            for i in 0..b.num_rows() {
                out.push(TradeRow {
                    ts: Timestamp::from_nanos(ts.value(i)),
                    price: p.value(i),
                    size: s.value(i),
                });
            }
        }
        Ok(out)
    }

    fn calendar_path(&self, venue: &str) -> PathBuf {
        self.root.join(venue).join("calendar.parquet")
    }

    /// Stores (replaces) a venue's session calendar.
    pub fn write_calendar(&self, venue: &str, days: &[SessionDay]) -> Result<(), DataError> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("date", DataType::Utf8, false),
            Field::new("open_ns", DataType::Int64, false),
            Field::new("close_ns", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from_iter_values(
                    days.iter().map(|d| d.date.to_string()),
                )),
                Arc::new(Int64Array::from_iter_values(
                    days.iter().map(|d| d.open.as_nanos()),
                )),
                Arc::new(Int64Array::from_iter_values(
                    days.iter().map(|d| d.close.as_nanos()),
                )),
            ],
        )?;
        self.write(self.calendar_path(venue), batch, &[])
    }

    pub fn read_calendar(&self, venue: &str) -> Result<Vec<SessionDay>, DataError> {
        let mut out = Vec::new();
        for b in self.read(&self.calendar_path(venue))? {
            let d = col::<StringArray>(&b, "date")?;
            let (o, c) = (
                col::<Int64Array>(&b, "open_ns")?,
                col::<Int64Array>(&b, "close_ns")?,
            );
            for i in 0..b.num_rows() {
                out.push(SessionDay {
                    date: d
                        .value(i)
                        .parse()
                        .map_err(|e| DataError::Schema(format!("calendar date: {e}")))?,
                    open: Timestamp::from_nanos(o.value(i)),
                    close: Timestamp::from_nanos(c.value(i)),
                });
            }
        }
        Ok(out)
    }

    /// Bars for `[start, end)` dates as a feed for `sym`. Missing days are
    /// skipped (a holiday has no file); `missing` reports how many.
    pub fn bar_feed(
        &self,
        venue: &str,
        symbol: &str,
        sym: SymbolId,
        (span_secs, adjustment): (u32, Adjustment),
        start: Date,
        end: Date,
    ) -> Result<(VecFeed, usize), DataError> {
        let mut events = Vec::new();
        let mut missing = 0;
        let kind = Kind::Bars {
            span_secs,
            adjustment,
        };
        for d in days(start, end) {
            if !self.has(venue, kind, symbol, d) {
                missing += 1;
                continue;
            }
            events.extend(
                self.read_bars(venue, symbol, span_secs, adjustment, d)?
                    .into_iter()
                    .map(|r| {
                        Event::new(
                            r.ts,
                            EventKind::Bar(Bar {
                                sym,
                                span_secs: r.span_secs,
                                open: r.open,
                                high: r.high,
                                low: r.low,
                                close: r.close,
                                volume: r.volume,
                            }),
                        )
                    }),
            );
        }
        Ok((VecFeed::new(events), missing))
    }

    /// Quotes for `[start, end)` dates as a feed for `sym`.
    pub fn quote_feed(
        &self,
        venue: &str,
        symbol: &str,
        sym: SymbolId,
        start: Date,
        end: Date,
    ) -> Result<VecFeed, DataError> {
        let mut events = Vec::new();
        for d in days(start, end) {
            if self.has(venue, Kind::Quotes, symbol, d) {
                events.extend(self.read_quotes(venue, symbol, d)?.into_iter().map(|r| {
                    Event::new(
                        r.ts,
                        EventKind::Quote(Quote {
                            sym,
                            bid: r.bid,
                            ask: r.ask,
                            bid_size: r.bid_size,
                            ask_size: r.ask_size,
                        }),
                    )
                }));
            }
        }
        Ok(VecFeed::new(events))
    }

    /// Trades for `[start, end)` dates as a feed for `sym`.
    pub fn trade_feed(
        &self,
        venue: &str,
        symbol: &str,
        sym: SymbolId,
        start: Date,
        end: Date,
    ) -> Result<VecFeed, DataError> {
        let mut events = Vec::new();
        for d in days(start, end) {
            if self.has(venue, Kind::Trades, symbol, d) {
                events.extend(self.read_trades(venue, symbol, d)?.into_iter().map(|r| {
                    Event::new(
                        r.ts,
                        EventKind::Trade(Trade {
                            sym,
                            price: r.price,
                            size: r.size,
                        }),
                    )
                }));
            }
        }
        Ok(VecFeed::new(events))
    }
}

/// A column for [`write_table`].
#[derive(Debug)]
pub enum Column {
    I64(Vec<i64>),
    F64(Vec<f64>),
    Str(Vec<String>),
    Bool(Vec<bool>),
}

/// Writes a small ad-hoc table (run reports: equity curve, fills) as one
/// zstd Parquet file. All columns must have the same length.
pub fn write_table(path: &Path, cols: Vec<(&str, Column)>) -> Result<(), DataError> {
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = cols
        .into_iter()
        .map(|(name, c)| match c {
            Column::I64(v) => (
                Field::new(name, DataType::Int64, false),
                Arc::new(Int64Array::from(v)) as ArrayRef,
            ),
            Column::F64(v) => (
                Field::new(name, DataType::Float64, false),
                Arc::new(Float64Array::from(v)) as ArrayRef,
            ),
            Column::Str(v) => (
                Field::new(name, DataType::Utf8, false),
                Arc::new(StringArray::from(v)) as ArrayRef,
            ),
            Column::Bool(v) => (
                Field::new(name, DataType::Boolean, false),
                Arc::new(arrow_array::BooleanArray::from(v)) as ArrayRef,
            ),
        })
        .unzip();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
    Store::new(path.parent().unwrap_or(Path::new("."))).write(path.to_path_buf(), batch, &[])
}

/// Session events for a calendar: `PreOpen` 30 minutes before the open,
/// `Open` (carrying the scheduled open and close), `Close`.
pub fn session_feed(days: &[SessionDay], start: Date, end: Date) -> VecFeed {
    let half_hour = std::time::Duration::from_secs(1800);
    VecFeed::new(
        days.iter()
            .filter(|d| d.date >= start && d.date < end)
            .flat_map(|d| {
                [
                    Event::new(
                        d.open.saturating_sub(half_hour),
                        EventKind::Session(SessionEvent::new(SessionPhase::PreOpen)),
                    ),
                    Event::new(
                        d.open,
                        EventKind::Session(SessionEvent {
                            phase: SessionPhase::Open,
                            closes_at: Some(d.close),
                            opens_at: Some(d.open),
                        }),
                    ),
                    Event::new(
                        d.close,
                        EventKind::Session(SessionEvent::new(SessionPhase::Close)),
                    ),
                ]
            })
            .collect(),
    )
}

/// `[start, end)` as dates.
pub fn days(start: Date, end: Date) -> impl Iterator<Item = Date> {
    std::iter::successors(Some(start), |d| d.tomorrow().ok()).take_while(move |d| *d < end)
}

fn check_day(date: Date, mut ts: impl Iterator<Item = Timestamp>) -> Result<(), DataError> {
    let (lo, hi) = (
        date_start(date),
        date_start(date.tomorrow().expect("date in range")),
    );
    let mut prev = None;
    ts.try_for_each(|t| {
        if t < lo || t >= hi {
            return Err(DataError::Schema(format!("{t} is not on {date} (UTC)")));
        }
        if prev.is_some_and(|p| t < p) {
            return Err(DataError::Schema(format!("rows out of order at {t}")));
        }
        prev = Some(t);
        Ok(())
    })
}

fn col<'a, T: 'static>(b: &'a RecordBatch, name: &str) -> Result<&'a T, DataError> {
    b.column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| DataError::Schema(format!("column {name} missing or mistyped")))
}

#[cfg(test)]
mod tests {

    #[test]
    fn completed_bars_never_show_the_future() {
        let row = |s: i64| BarRow {
            ts: Timestamp::from_secs(s),
            span_secs: 60,
            open: 1.0,
            high: 1.0,
            low: 1.0,
            close: s as f64,
            volume: 1.0,
        };
        let rows = vec![row(180), row(60), row(120), row(240), row(120)];
        let sym = stratwright_core::SymbolId(3);
        let ts = |s| Timestamp::from_secs(s);
        let got = completed_bars(rows.clone(), sym, ts(60), ts(240), ts(1000));
        let at: Vec<i64> = got
            .iter()
            .map(|(t, _)| t.as_nanos() / 1_000_000_000)
            .collect();
        assert_eq!(
            at,
            vec![60, 120, 180],
            "[start, end), sorted, no duplicates"
        );
        assert_eq!(got[0].1.sym, sym);
        // Asked at 150: the bar completing at 180 has not happened yet.
        let early = completed_bars(rows, sym, ts(0), ts(1000), ts(150));
        assert_eq!(early.len(), 2);
    }

    use stratwright_core::Feed;

    use super::*;

    fn ts(date: &str, h: i8, m: i8) -> Timestamp {
        let d: Date = date.parse().unwrap();
        Timestamp::from_jiff(
            jiff::tz::Offset::UTC
                .to_timestamp(d.at(h, m, 0, 0))
                .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn bars_round_trip_and_adjustment_is_part_of_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::new(dir.path());
        let d: Date = "2024-03-04".parse().unwrap();
        let rows: Vec<BarRow> = (0..3)
            .map(|i| BarRow {
                ts: ts("2024-03-04", 14, 31 + i),
                span_secs: 60,
                open: 100.0 + i as f64,
                high: 101.0,
                low: 99.0,
                close: 100.5,
                volume: 1000.0,
            })
            .collect();
        s.write_bars("alpaca", "BTC/USD", 60, Adjustment::Raw, d, &rows)
            .unwrap();
        assert_eq!(
            s.read_bars("alpaca", "BTC/USD", 60, Adjustment::Raw, d)
                .unwrap(),
            rows
        );
        assert!(
            s.path(
                "alpaca",
                Kind::Bars {
                    span_secs: 60,
                    adjustment: Adjustment::Raw
                },
                "BTC/USD",
                d
            )
            .ends_with("alpaca/bars_60s_raw/BTC-USD/2024-03-04.parquet")
        );
        assert!(
            s.read_bars("alpaca", "BTC/USD", 60, Adjustment::Split, d)
                .is_err(),
            "split-adjusted bars are different data"
        );
        let next: Date = "2024-03-05".parse().unwrap();
        let (mut f, missing) = s
            .bar_feed(
                "alpaca",
                "BTC/USD",
                SymbolId(3),
                (60, Adjustment::Raw),
                d,
                next.tomorrow().unwrap(),
            )
            .unwrap();
        assert_eq!((f.len(), missing), (3, 1));
        assert!(
            matches!(f.next().unwrap().kind, EventKind::Bar(b) if b.sym == SymbolId(3) && b.open == 100.0)
        );
        assert_eq!(
            s.dates(
                "alpaca",
                Kind::Bars {
                    span_secs: 60,
                    adjustment: Adjustment::Raw
                },
                "BTC/USD"
            ),
            [d]
        );
    }

    #[test]
    fn rows_must_belong_to_the_day_and_be_sorted() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::new(dir.path());
        let d: Date = "2024-03-04".parse().unwrap();
        let q = |t| QuoteRow {
            ts: t,
            bid: 1.0,
            ask: 1.1,
            bid_size: 1.0,
            ask_size: 1.0,
        };
        assert!(
            s.write_quotes("a", "X", d, &[q(ts("2024-03-05", 0, 0))])
                .is_err()
        );
        assert!(
            s.write_quotes(
                "a",
                "X",
                d,
                &[q(ts("2024-03-04", 2, 0)), q(ts("2024-03-04", 1, 0))]
            )
            .is_err()
        );
        let ok = [q(ts("2024-03-04", 1, 0)), q(ts("2024-03-04", 2, 0))];
        s.write_quotes("a", "X", d, &ok).unwrap();
        assert_eq!(s.read_quotes("a", "X", d).unwrap(), ok);
        let t = [TradeRow {
            ts: ts("2024-03-04", 1, 0),
            price: 5.0,
            size: 2.0,
        }];
        s.write_trades("a", "X", d, &t).unwrap();
        assert_eq!(s.read_trades("a", "X", d).unwrap(), t);
        // Midnight opens the day, a repeated time is in order, and the
        // last minute before midnight belongs to the day before.
        let edge = [
            q(ts("2024-03-04", 0, 0)),
            q(ts("2024-03-04", 5, 0)),
            q(ts("2024-03-04", 5, 0)),
        ];
        s.write_quotes("a", "Y", d, &edge).unwrap();
        let err = s
            .write_quotes("a", "Y", d, &[q(ts("2024-03-03", 23, 59))])
            .unwrap_err()
            .to_string();
        assert!(
            err.starts_with("schema: ") && err.contains("is not on 2024-03-04"),
            "{err}"
        );
    }

    #[test]
    fn quote_and_trade_feeds_span_the_stored_days() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::new(dir.path());
        let day = |d: &str| d.parse::<Date>().unwrap();
        for (d, px) in [
            ("2024-03-04", 1.0),
            ("2024-03-06", 2.0),
            ("2024-03-07", 3.0),
        ] {
            let quote = QuoteRow {
                ts: ts(d, 15, 0),
                bid: px,
                ask: px + 0.1,
                bid_size: 3.0,
                ask_size: 4.0,
            };
            s.write_quotes("a", "X", day(d), &[quote]).unwrap();
            let trade = TradeRow {
                ts: ts(d, 15, 1),
                price: px,
                size: 5.0,
            };
            s.write_trades("a", "X", day(d), &[trade]).unwrap();
        }
        // [03-04, 03-07): the missing 03-05 is skipped, 03-07 is past the end.
        let (start, end) = (day("2024-03-04"), day("2024-03-07"));
        let mut f = s.quote_feed("a", "X", SymbolId(7), start, end).unwrap();
        let quotes: Vec<(Timestamp, Quote)> = std::iter::from_fn(|| f.next())
            .map(|e| match e.kind {
                EventKind::Quote(q) => (e.ts, q),
                _ => unreachable!(),
            })
            .collect();
        let quote = |bid: f64| Quote {
            sym: SymbolId(7),
            bid,
            ask: bid + 0.1,
            bid_size: 3.0,
            ask_size: 4.0,
        };
        assert_eq!(
            quotes,
            [
                (ts("2024-03-04", 15, 0), quote(1.0)),
                (ts("2024-03-06", 15, 0), quote(2.0))
            ]
        );
        let mut f = s.trade_feed("a", "X", SymbolId(7), start, end).unwrap();
        let trades: Vec<(Timestamp, Trade)> = std::iter::from_fn(|| f.next())
            .map(|e| match e.kind {
                EventKind::Trade(t) => (e.ts, t),
                _ => unreachable!(),
            })
            .collect();
        let trade = |price: f64| Trade {
            sym: SymbolId(7),
            price,
            size: 5.0,
        };
        assert_eq!(
            trades,
            [
                (ts("2024-03-04", 15, 1), trade(1.0)),
                (ts("2024-03-06", 15, 1), trade(2.0))
            ]
        );
    }

    #[test]
    fn a_table_is_written_whole_and_errors_name_their_kind() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run").join("fills.parquet");
        write_table(
            &path,
            vec![
                ("ts", Column::I64(vec![1, 2])),
                ("px", Column::F64(vec![1.5, 2.5])),
                ("side", Column::Str(vec!["buy".into(), "sell".into()])),
                ("maker", Column::Bool(vec![true, false])),
            ],
        )
        .unwrap();
        let batches = Store::new(dir.path()).read(&path).unwrap();
        let b = &batches[0];
        assert_eq!((batches.len(), b.num_rows(), b.num_columns()), (1, 2, 4));
        assert_eq!(col::<Int64Array>(b, "ts").unwrap().values(), &[1, 2]);
        assert_eq!(col::<Float64Array>(b, "px").unwrap().values(), &[1.5, 2.5]);
        let side = col::<StringArray>(b, "side").unwrap();
        assert_eq!((side.value(0), side.value(1)), ("buy", "sell"));
        let maker = col::<arrow_array::BooleanArray>(b, "maker").unwrap();
        assert_eq!((maker.value(0), maker.value(1)), (true, false));
        // Columns of different lengths are refused.
        let bad = write_table(
            &dir.path().join("bad.parquet"),
            vec![("a", Column::I64(vec![1])), ("b", Column::I64(vec![1, 2]))],
        );
        assert!(bad.is_err());

        let io = std::io::Error::new(std::io::ErrorKind::NotFound, "gone");
        let texts = [
            DataError::Io(io).to_string(),
            DataError::Parquet("p".into()).to_string(),
            DataError::Schema("s".into()).to_string(),
            DataError::Source("x".into()).to_string(),
        ];
        assert_eq!(texts, ["i/o: gone", "parquet: p", "schema: s", "source: x"]);
    }

    #[test]
    fn calendar_and_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::new(dir.path());
        let cal = vec![SessionDay {
            date: "2024-11-29".parse().unwrap(),
            open: ts("2024-11-29", 14, 30),
            close: ts("2024-11-29", 18, 0),
        }];
        s.write_calendar("alpaca", &cal).unwrap();
        assert_eq!(s.read_calendar("alpaca").unwrap(), cal);
        let mut f = session_feed(
            &cal,
            "2024-11-01".parse().unwrap(),
            "2024-12-01".parse().unwrap(),
        );
        let phases: Vec<_> = std::iter::from_fn(|| f.next())
            .map(|e| match e.kind {
                EventKind::Session(x) => (e.ts, x.phase, x.closes_at, x.opens_at),
                _ => unreachable!(),
            })
            .collect();
        let (open, close) = (cal[0].open, cal[0].close);
        assert_eq!(
            phases,
            [
                (
                    open.saturating_sub(std::time::Duration::from_secs(1800)),
                    SessionPhase::PreOpen,
                    None,
                    None
                ),
                (open, SessionPhase::Open, Some(close), Some(open)),
                (close, SessionPhase::Close, None, None),
            ]
        );
        assert_eq!(utc_date(ts("2024-11-29", 23, 59)), cal[0].date);
        // Only days in [start, end).
        let day = |d: &str, h| SessionDay {
            date: d.parse().unwrap(),
            open: ts(d, h, 30),
            close: ts(d, 21, 0),
        };
        let cal = [
            day("2024-12-02", 14),
            day("2024-12-03", 15),
            day("2024-12-04", 16),
        ];
        let mut f = session_feed(
            &cal,
            "2024-12-03".parse().unwrap(),
            "2024-12-04".parse().unwrap(),
        );
        let ts_: Vec<Timestamp> = std::iter::from_fn(|| f.next()).map(|e| e.ts).collect();
        assert_eq!(
            ts_,
            [
                ts("2024-12-03", 15, 0),
                ts("2024-12-03", 15, 30),
                ts("2024-12-03", 21, 0)
            ]
        );
    }
}
