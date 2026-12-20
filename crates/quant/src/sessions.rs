//! Daily bars built from intraday bars, including the session in progress.
//!
//! A strategy that wants "today so far" next to completed days (a daily
//! volatility estimate that includes the current session, say) feeds every
//! event to [`DailyBars`]. Bars are stamped at completion (label + span),
//! as everywhere in stratwright, so a bar belongs to a session when its
//! stamp is after the open and at or before the close.

use std::collections::VecDeque;

use stratwright_core::{Event, EventKind, SessionPhase, SymbolId, Timestamp};

use crate::Ohlc;

const DAY_NS: i64 = 86_400 * 1_000_000_000;

/// How days are cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DayMode {
    /// Regular hours, from the feed's session `Open` to its `Close`. Bars
    /// outside the session (pre-market, after hours) are left out.
    Session,
    /// UTC calendar days, for venues that never close.
    Utc,
}

/// One day's bar.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DayBar {
    /// The stamp of the day's first bar.
    pub first: Timestamp,
    /// The stamp of the day's latest bar.
    pub last: Timestamp,
    pub ohlc: Ohlc,
    pub volume: f64,
    /// How many intraday bars went in.
    pub bars: u32,
}

/// Aggregates one symbol's intraday bars into daily bars.
#[derive(Debug, Clone)]
pub struct DailyBars {
    sym: SymbolId,
    mode: DayMode,
    keep: usize,
    done: VecDeque<DayBar>,
    cur: Option<DayBar>,
    cur_day: i64,
    open_at: Option<Timestamp>,
    close_at: Option<Timestamp>,
}

impl DailyBars {
    /// Keeps up to `keep` completed days.
    pub fn new(sym: SymbolId, mode: DayMode, keep: usize) -> Self {
        Self {
            sym,
            mode,
            keep: keep.max(1),
            done: VecDeque::new(),
            cur: None,
            cur_day: i64::MIN,
            open_at: None,
            close_at: None,
        }
    }

    /// Feeds any event; only session events and this symbol's intraday bars
    /// (span under a day) matter.
    pub fn on_event(&mut self, ev: &Event) {
        if self.mode == DayMode::Session && self.close_at.is_some_and(|c| ev.ts > c) {
            self.finish();
            self.open_at = None;
            self.close_at = None;
        }
        match &ev.kind {
            EventKind::Session(s) if self.mode == DayMode::Session => match s.phase {
                SessionPhase::Open => {
                    self.finish();
                    self.open_at = Some(ev.ts);
                    self.close_at = None;
                }
                SessionPhase::Close => self.close_at = Some(ev.ts),
                SessionPhase::PreOpen => {}
            },
            EventKind::Bar(b) if b.sym == self.sym && b.span_secs < 86_400 => {
                let inside = match self.mode {
                    DayMode::Session => self.open_at.is_some_and(|o| ev.ts > o),
                    DayMode::Utc => {
                        // A bar stamped exactly at midnight ends the day before.
                        let day = (ev.ts.as_nanos() - 1).div_euclid(DAY_NS);
                        if day != self.cur_day {
                            self.finish();
                            self.cur_day = day;
                        }
                        true
                    }
                };
                if inside {
                    self.add(ev.ts, b.open, b.high, b.low, b.close, b.volume);
                }
            }
            _ => {}
        }
    }

    fn add(&mut self, ts: Timestamp, o: f64, h: f64, l: f64, c: f64, v: f64) {
        match &mut self.cur {
            None => {
                self.cur = Some(DayBar {
                    first: ts,
                    last: ts,
                    ohlc: Ohlc::new(o, h, l, c),
                    volume: v,
                    bars: 1,
                })
            }
            Some(d) => {
                d.last = ts;
                d.ohlc.high = d.ohlc.high.max(h);
                d.ohlc.low = d.ohlc.low.min(l);
                d.ohlc.close = c;
                d.volume += v;
                d.bars += 1;
            }
        }
    }

    fn finish(&mut self) {
        if let Some(d) = self.cur.take() {
            self.done.push_back(d);
            while self.done.len() > self.keep {
                self.done.pop_front();
            }
        }
    }

    /// Completed days, oldest first. A session moves here at the first
    /// event after its close; until then it is [`DailyBars::today`].
    pub fn history(&self) -> impl ExactSizeIterator<Item = &DayBar> {
        self.done.iter()
    }

    /// The day in progress (or just closed), if any bar has arrived.
    pub fn today(&self) -> Option<&DayBar> {
        self.cur.as_ref()
    }

    /// Completed days then today, as OHLC for the estimators in
    /// [`crate::vol`].
    pub fn ohlc_with_today(&self) -> Vec<Ohlc> {
        self.done
            .iter()
            .chain(self.cur.as_ref())
            .map(|d| d.ohlc)
            .collect()
    }

    /// Completed days only.
    pub fn ohlc(&self) -> Vec<Ohlc> {
        self.done.iter().map(|d| d.ohlc).collect()
    }
}

#[cfg(test)]
mod tests {
    use stratwright_core::{Bar, SessionEvent};

    use super::*;

    const D0: i64 = 1_704_067_200; // 2024-01-01T00:00Z

    fn bar(secs: i64, px: f64) -> Event {
        Event::new(
            Timestamp::from_secs(secs),
            EventKind::Bar(Bar {
                sym: SymbolId(0),
                span_secs: 60,
                open: px,
                high: px + 1.0,
                low: px - 1.0,
                close: px + 0.5,
                volume: 10.0,
            }),
        )
    }

    fn session(secs: i64, phase: SessionPhase) -> Event {
        Event::new(
            Timestamp::from_secs(secs),
            EventKind::Session(SessionEvent::new(phase)),
        )
    }

    #[test]
    fn regular_hours_only_and_the_closing_bar_counts() {
        let open = D0 + 14 * 3600 + 30 * 60;
        let close = D0 + 21 * 3600;
        let mut d = DailyBars::new(SymbolId(0), DayMode::Session, 10);
        let evs = [
            bar(open - 60, 1.0), // pre-market
            session(open, SessionPhase::Open),
            bar(open, 2.0), // stamped at the open: the pre-market's last minute
            bar(open + 60, 100.0),
            bar(open + 120, 105.0),
            session(close, SessionPhase::Close),
            bar(close, 98.0), // the last minute, stamped at the close
        ];
        for e in &evs {
            d.on_event(e);
        }
        assert_eq!(d.history().len(), 0, "not moved until after the close");
        let t = *d.today().unwrap();
        assert_eq!(t.bars, 3);
        assert_eq!(t.ohlc, Ohlc::new(100.0, 106.0, 97.0, 98.5));
        assert_eq!(t.volume, 30.0);
        d.on_event(&bar(close + 60, 50.0)); // after hours
        assert_eq!(d.history().len(), 1);
        assert!(d.today().is_none());
        assert_eq!(d.ohlc(), vec![t.ohlc]);
        // Next session.
        d.on_event(&session(open + 86_400, SessionPhase::Open));
        d.on_event(&bar(open + 86_400 + 60, 200.0));
        assert_eq!(d.ohlc_with_today().len(), 2);
        assert_eq!(d.today().unwrap().ohlc.open, 200.0);
    }

    #[test]
    fn utc_days_and_retention() {
        let mut d = DailyBars::new(SymbolId(0), DayMode::Utc, 2);
        for day in 0..4 {
            d.on_event(&bar(D0 + day * 86_400 + 3600, day as f64 * 10.0 + 10.0));
            // Stamped at midnight: still the same UTC day.
            d.on_event(&bar(D0 + (day + 1) * 86_400, day as f64 * 10.0 + 12.0));
        }
        assert_eq!(d.history().len(), 2, "keeps two");
        let opens: Vec<f64> = d.ohlc_with_today().iter().map(|o| o.open).collect();
        assert_eq!(opens, vec![20.0, 30.0, 40.0]);
        assert_eq!(d.today().unwrap().ohlc.close, 42.5);
        assert_eq!(d.today().unwrap().bars, 2);
        // Other symbols and daily bars are ignored.
        let mut other = bar(D0 + 10 * 86_400, 1.0);
        if let EventKind::Bar(b) = &mut other.kind {
            b.sym = SymbolId(1);
        }
        d.on_event(&other);
        let mut daily = bar(D0 + 3 * 86_400 + 7200, 1.0);
        if let EventKind::Bar(b) = &mut daily.kind {
            b.span_secs = 86_400;
        }
        d.on_event(&daily);
        // Session events mean nothing to UTC days.
        d.on_event(&session(D0 + 3 * 86_400 + 7200, SessionPhase::Open));
        assert_eq!(d.today().unwrap().bars, 2);
        assert_eq!(d.history().len(), 2);
    }
}
