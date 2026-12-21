//! Alpaca market-data history through alpacars' REST clients, which work
//! (unlike its 0.10 streams: see docs/phase0/alpacars-stream-issues.html).

use std::time::Duration;

use alpacars::{
    data::{
        Adjustment as AAdj, CryptoFeed, DataFeed, TimeFrame, TimeFrameUnit,
        historical::{
            CryptoHistoricalDataClient,
            crypto::{CryptoBarsRequest, CryptoQuotesRequest},
            stock::{
                StockBarsRequest, StockHistoricalDataClient, StockQuotesRequest, StockTradesRequest,
            },
        },
    },
    trading::{GetCalendarRequest, TradingClient},
};
use jiff::{civil::Date, tz::TimeZone};
use stratwright_core::Timestamp;
use stratwright_data::{
    Adjustment, BarRow, DataError, HistoricalSource, QuoteRow, SessionDay, TradeRow,
};

use crate::Credentials;

/// Which consolidated feed stock data comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StockFeed {
    /// IEX only: free, a few percent of volume.
    Iex,
    /// All US exchanges. Free plans may only query it up to 15 minutes ago.
    Sip,
}

/// Alpaca history as a [`HistoricalSource`]. Crypto symbols contain a `/`
/// (`BTC/USD`); everything else is a stock.
pub struct AlpacaHistory {
    rt: tokio::runtime::Runtime,
    stocks: StockHistoricalDataClient,
    crypto: CryptoHistoricalDataClient,
    trading: TradingClient,
    feed: StockFeed,
    eastern: TimeZone,
}

impl std::fmt::Debug for AlpacaHistory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlpacaHistory")
            .field("feed", &self.feed)
            .finish_non_exhaustive()
    }
}

fn err(e: impl std::fmt::Display) -> DataError {
    DataError::Source(e.to_string())
}

fn j(t: Timestamp) -> Result<jiff::Timestamp, DataError> {
    t.to_jiff().map_err(err)
}

fn s(t: jiff::Timestamp) -> Result<Timestamp, DataError> {
    Timestamp::from_jiff(t).ok_or_else(|| err(format!("{t} out of range")))
}

pub(crate) fn timeframe(span_secs: u32) -> Result<TimeFrame, DataError> {
    Ok(match span_secs {
        86_400 => TimeFrame::day(),
        s if s % 3600 == 0 && s / 3600 <= 23 => TimeFrame::new(s / 3600, TimeFrameUnit::Hour),
        s if s % 60 == 0 && s / 60 <= 59 => TimeFrame::new(s / 60, TimeFrameUnit::Minute),
        s => return Err(err(format!("no Alpaca timeframe for {s}s bars"))),
    })
}

impl AlpacaHistory {
    /// Data clients plus a **paper** trading client (for the calendar only).
    pub fn new(creds: &Credentials, feed: StockFeed) -> Result<Self, String> {
        let k = (Some(creds.key_id.as_str()), Some(creds.secret.as_str()));
        Self::with_clients(
            StockHistoricalDataClient::new(k.0, k.1, false).map_err(|e| e.to_string())?,
            CryptoHistoricalDataClient::new(k.0, k.1).map_err(|e| e.to_string())?,
            TradingClient::new(&creds.key_id, &creds.secret, true).map_err(|e| e.to_string())?,
            feed,
        )
    }

    /// [`Self::new`] against other hosts, such as a mock or a proxy:
    /// `data_url` for the market data API and `trading_url` for the
    /// calendar, each without a version path (`http://127.0.0.1:8080`).
    pub fn with_urls(
        creds: &Credentials,
        feed: StockFeed,
        data_url: &str,
        trading_url: &str,
    ) -> Result<Self, String> {
        let (k, s) = (creds.key_id.as_str(), creds.secret.as_str());
        Self::with_clients(
            StockHistoricalDataClient::new_with_url(k, s, data_url).map_err(|e| e.to_string())?,
            CryptoHistoricalDataClient::new_with_url(k, s, data_url).map_err(|e| e.to_string())?,
            TradingClient::new_with_url(k, s, trading_url).map_err(|e| e.to_string())?,
            feed,
        )
    }

    fn with_clients(
        stocks: StockHistoricalDataClient,
        crypto: CryptoHistoricalDataClient,
        trading: TradingClient,
        feed: StockFeed,
    ) -> Result<Self, String> {
        Ok(Self {
            rt: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?,
            stocks,
            crypto,
            trading,
            feed,
            eastern: TimeZone::get("America/New_York").map_err(|e| e.to_string())?,
        })
    }

    fn stock_feed(&self) -> DataFeed {
        match self.feed {
            StockFeed::Iex => DataFeed::Iex,
            StockFeed::Sip => DataFeed::Sip,
        }
    }
}

fn crypto(symbol: &str) -> bool {
    symbol.contains('/')
}

impl HistoricalSource for AlpacaHistory {
    /// Alpaca labels a bar by its start; it is stored stamped at its end
    /// (label + span), so it can never be seen before it completed. Daily
    /// bars end at the label + 24 h: later than the real close, never
    /// earlier.
    fn bars(
        &mut self,
        symbol: &str,
        span_secs: u32,
        adjustment: Adjustment,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<BarRow>, DataError> {
        let tf = timeframe(span_secs)?;
        let (start, end) = (Some(j(start)?), Some(j(end)?));
        let syms = vec![symbol.to_owned()];
        let set = if crypto(symbol) {
            self.rt
                .block_on(self.crypto.get_crypto_bars(&CryptoBarsRequest {
                    symbols: syms,
                    timeframe: Some(tf),
                    start,
                    end,
                    loc: Some(CryptoFeed::Us),
                    ..Default::default()
                }))
                .map_err(err)?
        } else {
            let adj = match adjustment {
                Adjustment::Raw => AAdj::Raw,
                Adjustment::Split => AAdj::Split,
                Adjustment::All => AAdj::All,
            };
            self.rt
                .block_on(self.stocks.get_stock_bars(&StockBarsRequest {
                    symbols: syms,
                    timeframe: Some(tf),
                    start,
                    end,
                    adjustment: Some(vec![adj]),
                    feed: Some(self.stock_feed()),
                    ..Default::default()
                }))
                .map_err(err)?
        };
        let span = Duration::from_secs(u64::from(span_secs));
        set.get(symbol)
            .into_iter()
            .flatten()
            .map(|b| {
                Ok(BarRow {
                    ts: s(b.timestamp)?.saturating_add(span),
                    span_secs,
                    open: b.open,
                    high: b.high,
                    low: b.low,
                    close: b.close,
                    volume: b.volume,
                })
            })
            .collect()
    }

    fn quotes(
        &mut self,
        symbol: &str,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<QuoteRow>, DataError> {
        let (start, end) = (Some(j(start)?), Some(j(end)?));
        let syms = vec![symbol.to_owned()];
        let set = if crypto(symbol) {
            self.rt
                .block_on(self.crypto.get_crypto_quotes(&CryptoQuotesRequest {
                    symbols: syms,
                    start,
                    end,
                    loc: Some(CryptoFeed::Us),
                    ..Default::default()
                }))
                .map_err(err)?
        } else {
            self.rt
                .block_on(self.stocks.get_stock_quotes(&StockQuotesRequest {
                    symbols: syms,
                    start,
                    end,
                    feed: Some(self.stock_feed()),
                    ..Default::default()
                }))
                .map_err(err)?
        };
        set.get(symbol)
            .into_iter()
            .flatten()
            .map(|q| {
                Ok(QuoteRow {
                    ts: s(q.timestamp)?,
                    bid: q.bid_price,
                    ask: q.ask_price,
                    bid_size: q.bid_size,
                    ask_size: q.ask_size,
                })
            })
            .collect()
    }

    fn trades(
        &mut self,
        symbol: &str,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Vec<TradeRow>, DataError> {
        let (start, end) = (Some(j(start)?), Some(j(end)?));
        let syms = vec![symbol.to_owned()];
        let set = if crypto(symbol) {
            self.rt
                .block_on(self.crypto.get_crypto_trades(&CryptoQuotesRequest {
                    symbols: syms,
                    start,
                    end,
                    loc: Some(CryptoFeed::Us),
                    ..Default::default()
                }))
                .map_err(err)?
        } else {
            self.rt
                .block_on(self.stocks.get_stock_trades(&StockTradesRequest {
                    symbols: syms,
                    start,
                    end,
                    feed: Some(self.stock_feed()),
                    ..Default::default()
                }))
                .map_err(err)?
        };
        set.get(symbol)
            .into_iter()
            .flatten()
            .map(|t| {
                Ok(TradeRow {
                    ts: s(t.timestamp)?,
                    price: t.price,
                    size: t.size,
                })
            })
            .collect()
    }

    /// US equity sessions (Eastern open and close, half-days included),
    /// from the paper trading API's calendar.
    fn calendar(&mut self, start: Date, end: Date) -> Result<Vec<SessionDay>, DataError> {
        let days = self
            .rt
            .block_on(self.trading.get_calendar(Some(&GetCalendarRequest {
                start: Some(start),
                end: Some(end),
                ..Default::default()
            })))
            .map_err(err)?;
        days.into_iter()
            .map(|d| {
                let at = |hhmm: &str| -> Result<Timestamp, DataError> {
                    let t: jiff::civil::Time = hhmm.parse().map_err(err)?;
                    s(self
                        .eastern
                        .to_timestamp(d.date.to_datetime(t))
                        .map_err(err)?)
                };
                Ok(SessionDay {
                    date: d.date,
                    open: at(&d.open)?,
                    close: at(&d.close)?,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeframes() {
        assert_eq!(timeframe(60).unwrap().value(), "1Min");
        assert_eq!(timeframe(300).unwrap().value(), "5Min");
        assert_eq!(timeframe(3600).unwrap().value(), "1Hour");
        assert_eq!(timeframe(86_400).unwrap().value(), "1Day");
        assert!(timeframe(90).is_err());
        assert_eq!(timeframe(7200).unwrap().value(), "2Hour");
        assert_eq!(timeframe(120).unwrap().value(), "2Min");
        // Past the largest count of each unit.
        assert!(timeframe(48 * 3600).is_err());
        assert!(timeframe(61 * 60).is_err());
    }
}
