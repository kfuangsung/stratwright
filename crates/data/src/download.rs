//! Fill the [`Store`] from a [`HistoricalSource`], a chunk of days at a time,
//! skipping days already cached.

use jiff::civil::Date;
use stratwright_core::Timestamp;

use crate::{Adjustment, DataError, HistoricalSource, Kind, Store, days, utc_date};

/// What to download. Ranges are `[start, end)` UTC dates. Days on or after
/// `complete_before` are never cached: they may still be filling in.
#[derive(Debug, Clone)]
pub struct Plan {
    pub venue: String,
    pub symbols: Vec<String>,
    pub start: Date,
    pub end: Date,
    pub bars: Option<(u32, Adjustment)>,
    pub quotes: bool,
    pub trades: bool,
    pub complete_before: Date,
    /// Days per request for bars; quotes and trades go a day at a time.
    pub bar_chunk_days: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub requests: usize,
    pub days_written: usize,
    pub days_cached: usize,
    pub rows: usize,
}

fn day_start(d: Date) -> Timestamp {
    let epoch = Date::new(1970, 1, 1).expect("epoch");
    Timestamp::from_nanos((d - epoch).get_days() as i64 * 86_400_000_000_000)
}

/// Downloads everything in `plan` that the store lacks. `log` receives one
/// line per request.
pub fn download(
    store: &Store,
    src: &mut dyn HistoricalSource,
    plan: &Plan,
    mut log: impl FnMut(&str),
) -> Result<Stats, DataError> {
    let end = plan.end.min(plan.complete_before);
    let all: Vec<Date> = days(plan.start, end).collect();
    let mut st = Stats::default();
    for symbol in &plan.symbols {
        let mut kinds = Vec::new();
        if let Some((span_secs, adjustment)) = plan.bars {
            kinds.push((
                Kind::Bars {
                    span_secs,
                    adjustment,
                },
                plan.bar_chunk_days.max(1),
            ));
        }
        if plan.quotes {
            kinds.push((Kind::Quotes, 1));
        }
        if plan.trades {
            kinds.push((Kind::Trades, 1));
        }
        for (kind, chunk) in kinds {
            for group in all.chunks(chunk) {
                let todo: Vec<Date> = group
                    .iter()
                    .copied()
                    .filter(|d| !store.has(&plan.venue, kind, symbol, *d))
                    .collect();
                st.days_cached += group.len() - todo.len();
                let (Some(&first), Some(&last)) = (todo.first(), todo.last()) else {
                    continue;
                };
                let (from, to) = (
                    day_start(first),
                    day_start(last.tomorrow().expect("in range")),
                );
                log(&format!("{symbol} {kind} {first}..={last}"));
                st.requests += 1;
                let for_day = |d: Date, ts: Timestamp| utc_date(ts) == d;
                match kind {
                    Kind::Bars {
                        span_secs,
                        adjustment,
                    } => {
                        // Bars are filed by completion time, but the source
                        // selects them by label (completion − span): ask for
                        // the labels whose bars complete on these days.
                        let back = std::time::Duration::from_secs(u64::from(span_secs));
                        let rows = src.bars(
                            symbol,
                            span_secs,
                            adjustment,
                            from.saturating_sub(back),
                            to.saturating_sub(back),
                        )?;
                        for d in &todo {
                            let mut day: Vec<_> =
                                rows.iter().copied().filter(|r| for_day(*d, r.ts)).collect();
                            day.sort_by_key(|r| r.ts);
                            st.rows += day.len();
                            store.write_bars(
                                &plan.venue,
                                symbol,
                                span_secs,
                                adjustment,
                                *d,
                                &day,
                            )?;
                            st.days_written += 1;
                        }
                    }
                    Kind::Quotes => {
                        let mut rows = src.quotes(symbol, from, to)?;
                        rows.sort_by_key(|r| r.ts);
                        st.rows += rows.len();
                        store.write_quotes(&plan.venue, symbol, first, &rows)?;
                        st.days_written += 1;
                    }
                    Kind::Trades => {
                        let mut rows = src.trades(symbol, from, to)?;
                        rows.sort_by_key(|r| r.ts);
                        st.rows += rows.len();
                        store.write_trades(&plan.venue, symbol, first, &rows)?;
                        st.days_written += 1;
                    }
                }
            }
        }
    }
    Ok(st)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BarRow, QuoteRow, SessionDay, TradeRow};

    /// Two bars a day at 14:31 and 14:32 UTC, every day; a quote and a
    /// trade at the start of each request.
    #[derive(Default)]
    struct Fake {
        calls: usize,
    }

    impl HistoricalSource for Fake {
        fn bars(
            &mut self,
            _: &str,
            span: u32,
            _: Adjustment,
            start: Timestamp,
            end: Timestamp,
        ) -> Result<Vec<BarRow>, DataError> {
            self.calls += 1;
            let mut out = vec![];
            let mut d = start.as_nanos();
            while d < end.as_nanos() {
                for m in [871i64, 872] {
                    out.push(BarRow {
                        ts: Timestamp::from_nanos(d + m * 60_000_000_000),
                        span_secs: span,
                        open: 1.0,
                        high: 1.0,
                        low: 1.0,
                        close: 1.0,
                        volume: 1.0,
                    });
                }
                d += 86_400_000_000_000;
            }
            Ok(out)
        }
        fn quotes(
            &mut self,
            _: &str,
            from: Timestamp,
            _: Timestamp,
        ) -> Result<Vec<QuoteRow>, DataError> {
            self.calls += 1;
            Ok(vec![QuoteRow {
                ts: from,
                bid: 1.0,
                ask: 1.1,
                bid_size: 1.0,
                ask_size: 1.0,
            }])
        }
        fn trades(
            &mut self,
            _: &str,
            from: Timestamp,
            _: Timestamp,
        ) -> Result<Vec<TradeRow>, DataError> {
            self.calls += 1;
            Ok(vec![TradeRow {
                ts: from,
                price: 1.0,
                size: 1.0,
            }])
        }
        fn calendar(&mut self, _: Date, _: Date) -> Result<Vec<SessionDay>, DataError> {
            Ok(vec![])
        }
    }

    /// Daily bars as Alpaca serves them: the request bounds select bar
    /// *labels* (midnight New York, 05:00 UTC), and a bar's time is its
    /// completion, a day later.
    struct Daily;

    impl HistoricalSource for Daily {
        fn bars(
            &mut self,
            _: &str,
            span: u32,
            _: Adjustment,
            start: Timestamp,
            end: Timestamp,
        ) -> Result<Vec<BarRow>, DataError> {
            let day = 86_400_000_000_000i64;
            let five = 5 * 3_600_000_000_000i64;
            let mut label = start.as_nanos().div_euclid(day) * day + five;
            let mut out = vec![];
            while label < end.as_nanos() {
                // No sessions on Saturdays or Sundays (1970-01-01 was a Thursday).
                let weekday = (label.div_euclid(day) + 4) % 7;
                if label >= start.as_nanos() && weekday != 6 && weekday != 0 {
                    out.push(BarRow {
                        ts: Timestamp::from_nanos(label + i64::from(span) * 1_000_000_000),
                        span_secs: span,
                        open: 1.0,
                        high: 1.0,
                        low: 1.0,
                        close: 1.0,
                        volume: 1.0,
                    });
                }
                label += day;
            }
            Ok(out)
        }
        fn quotes(
            &mut self,
            _: &str,
            _: Timestamp,
            _: Timestamp,
        ) -> Result<Vec<QuoteRow>, DataError> {
            Ok(vec![])
        }
        fn trades(
            &mut self,
            _: &str,
            _: Timestamp,
            _: Timestamp,
        ) -> Result<Vec<TradeRow>, DataError> {
            Ok(vec![])
        }
        fn calendar(&mut self, _: Date, _: Date) -> Result<Vec<SessionDay>, DataError> {
            Ok(vec![])
        }
    }

    /// A bar completing a day after its label must not be lost at a chunk
    /// boundary, and a day with no rows is filed under its own span.
    #[test]
    fn daily_bars_survive_chunk_boundaries_and_empty_days_keep_their_span() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let plan = Plan {
            venue: "fake".into(),
            symbols: vec!["SPY".into()],
            start: "2024-01-01".parse().unwrap(),
            end: "2024-01-11".parse().unwrap(),
            bars: Some((86_400, Adjustment::All)),
            quotes: false,
            trades: false,
            complete_before: "2024-01-11".parse().unwrap(),
            bar_chunk_days: 3,
        };
        download(&store, &mut Daily, &plan, |_| {}).unwrap();
        let daily = Kind::Bars {
            span_secs: 86_400,
            adjustment: Adjustment::All,
        };
        let minute = Kind::Bars {
            span_secs: 60,
            adjustment: Adjustment::All,
        };
        // Every bar completing 2024-01-01..=01-10 is stored exactly once, on
        // its completion day. Weekend labels (2023-12-31, 01-06, 01-07) have
        // no bar, leaving the following days empty.
        let empty: [Date; 3] =
            ["2024-01-01", "2024-01-07", "2024-01-08"].map(|d| d.parse().unwrap());
        let mut n = 0;
        for d in days("2024-01-01".parse().unwrap(), "2024-01-11".parse().unwrap()) {
            let rows = store
                .read_bars("fake", "SPY", 86_400, Adjustment::All, d)
                .unwrap();
            let want = usize::from(!empty.contains(&d));
            assert_eq!(rows.len(), want, "{d}");
            n += rows.len();
        }
        assert_eq!(n, 7);
        // The empty days went to the daily directory, not the minute one.
        assert!(empty.iter().all(|d| store.has("fake", daily, "SPY", *d)));
        assert!(store.dates("fake", minute, "SPY").is_empty());
    }

    #[test]
    fn downloads_once_splits_by_day_and_never_caches_incomplete_days() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let plan = Plan {
            venue: "fake".into(),
            symbols: vec!["SPY".into()],
            start: "2024-01-01".parse().unwrap(),
            end: "2024-01-11".parse().unwrap(),
            bars: Some((60, Adjustment::Raw)),
            quotes: true,
            trades: true,
            complete_before: "2024-01-09".parse().unwrap(),
            bar_chunk_days: 5,
        };
        let mut src = Fake::default();
        let st = download(&store, &mut src, &plan, |_| {}).unwrap();
        // 8 complete days: bars in 2 chunks, quotes and trades 1 request
        // per day; 2 bars, a quote and a trade a day.
        assert_eq!(
            st,
            Stats {
                requests: 2 + 8 + 8,
                days_written: 24,
                days_cached: 0,
                rows: 32,
            }
        );
        let kind = Kind::Bars {
            span_secs: 60,
            adjustment: Adjustment::Raw,
        };
        assert_eq!(store.dates("fake", kind, "SPY").len(), 8);
        assert!(!store.has("fake", kind, "SPY", "2024-01-09".parse().unwrap()));
        // Second run: everything cached, no requests.
        let before = src.calls;
        let st = download(&store, &mut src, &plan, |_| {}).unwrap();
        assert_eq!(
            (src.calls, st),
            (
                before,
                Stats {
                    days_cached: 24,
                    ..Stats::default()
                }
            )
        );
    }
}
