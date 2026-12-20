//! Option-chain analytics over a `DataPayload::OptionChain`: time to
//! expiry, mid and spread, implied volatility and Greeks from the mid, and
//! picking contracts by delta. Pure: the spot, rates and clock are inputs.

use jiff::civil::{Date, Weekday};
use stratwright_core::{ChainQuote, InstrumentId, Right, Timestamp};

use crate::bsm;

const YEAR_SECS: f64 = 365.0 * 86_400.0;

/// 16:00 New York on `date`, in UTC, under the US daylight-saving rule in
/// force since 2007 (second Sunday of March to first Sunday of November).
/// Computed, not looked up, so results never depend on a tz database.
pub fn us_close(date: Date) -> Timestamp {
    let nth_sunday = |month: i8, n: i8| {
        let first = jiff::civil::date(date.year(), month, 1);
        let to_sun = (7 - first.weekday().to_sunday_zero_offset()) % 7;
        first.day() + to_sun + 7 * (n - 1)
    };
    let (m, d) = (date.month(), date.day());
    let dst = (m > 3 && m < 11)
        || (m == 3 && d >= nth_sunday(3, 2))
        || (m == 11 && d < nth_sunday(11, 1));
    let hour = if dst { 20 } else { 21 };
    let secs = (date - jiff::civil::date(1970, 1, 1)).get_days() as i64 * 86_400 + hour * 3600;
    Timestamp::from_secs(secs)
}

/// Years from `now` to the 16:00 New York close on `expiry` (365-day
/// years); 0 once it has passed.
pub fn time_to_expiry(now: Timestamp, expiry: Date) -> f64 {
    let ns = us_close(expiry).as_nanos().saturating_sub(now.as_nanos());
    (ns.max(0) as f64 / 1e9) / YEAR_SECS
}

/// One contract with what can be derived from its quote.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub quote: ChainQuote,
    pub expiry: Date,
    pub right: Right,
    pub strike: f64,
    /// Years to the expiry close.
    pub t: f64,
    /// Calendar days to expiry, from `now`'s UTC date.
    pub dte: i32,
    /// `None` unless both sides are quoted and not crossed.
    pub mid: Option<f64>,
    /// `(ask − bid) / mid`.
    pub spread: Option<f64>,
    /// Implied volatility from the mid.
    pub iv: Option<f64>,
    /// Greeks at that volatility.
    pub greeks: Option<bsm::Greeks>,
}

/// Market inputs for [`annotate`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Inputs {
    pub spot: f64,
    pub now: Timestamp,
    /// Continuously compounded risk-free rate.
    pub rate: f64,
    /// Continuous dividend yield.
    pub div: f64,
}

/// Annotates every option contract in `chain` (anything else is skipped).
pub fn annotate(chain: &[ChainQuote], m: Inputs) -> Vec<Row> {
    let today = m
        .now
        .to_jiff()
        .map(|t| jiff::tz::TimeZone::UTC.to_datetime(t).date())
        .ok();
    chain
        .iter()
        .filter_map(|q| {
            let InstrumentId::EquityOption {
                expiry,
                right,
                strike,
                ..
            } = &q.id
            else {
                return None;
            };
            let k = rust_decimal::prelude::ToPrimitive::to_f64(&strike.0)?;
            let t = time_to_expiry(m.now, *expiry);
            let two_sided = q.bid > 0.0 && q.ask >= q.bid && q.ask.is_finite();
            let mid = two_sided.then_some(0.5 * (q.bid + q.ask));
            let iv = mid.and_then(|p| bsm::implied_vol(*right, p, m.spot, k, t, m.rate, m.div));
            Some(Row {
                quote: q.clone(),
                expiry: *expiry,
                right: *right,
                strike: k,
                t,
                dte: today.map_or(0, |d| (*expiry - d).get_days()),
                mid,
                spread: mid.filter(|p| *p > 0.0).map(|p| (q.ask - q.bid) / p),
                iv,
                greeks: iv.map(|v| bsm::greeks(*right, m.spot, k, t, m.rate, m.div, v)),
            })
        })
        .collect()
}

/// The row of `right` whose |delta| is closest to `target` (0..1), among
/// rows with Greeks. Ties go to the earlier row (chain order).
pub fn nearest_delta(rows: &[Row], right: Right, target: f64) -> Option<&Row> {
    rows.iter()
        .filter(|r| r.right == right)
        .filter_map(|r| Some((r, (r.greeks?.delta.abs() - target).abs())))
        .fold(None::<(&Row, f64)>, |best, (r, d)| match best {
            Some((_, bd)) if bd <= d => best,
            _ => Some((r, d)),
        })
        .map(|(r, _)| r)
}

/// The listed expiry nearest to `days` out, among `rows`.
pub fn nearest_expiry(rows: &[Row], days: i32) -> Option<Date> {
    rows.iter()
        .map(|r| (r.expiry, (r.dte - days).abs()))
        .fold(None::<(Date, i32)>, |best, (e, d)| match best {
            Some((_, bd)) if bd <= d => best,
            _ => Some((e, d)),
        })
        .map(|(e, _)| e)
}

/// Is `date` a Friday? (Most equity options expire on one.)
pub fn is_friday(date: Date) -> bool {
    date.weekday() == Weekday::Friday
}

#[cfg(test)]
mod tests {
    use jiff::civil::date;
    use rust_decimal::Decimal;
    use stratwright_core::Price;

    use super::*;

    fn contract(right: Right, strike: i64, expiry: Date, bid: f64, ask: f64) -> ChainQuote {
        ChainQuote::new(
            InstrumentId::EquityOption {
                underlying: "XYZ".into(),
                expiry,
                right,
                strike: Price(Decimal::from(strike)),
            },
            bid,
            ask,
            1.0,
            1.0,
        )
    }

    #[test]
    fn us_close_follows_daylight_saving() {
        let utc = |d: Date| us_close(d).to_jiff().unwrap().to_string();
        assert_eq!(utc(date(2025, 1, 17)), "2025-01-17T21:00:00Z");
        assert_eq!(utc(date(2025, 3, 7)), "2025-03-07T21:00:00Z");
        assert_eq!(utc(date(2025, 3, 9)), "2025-03-09T20:00:00Z", "DST starts");
        assert_eq!(utc(date(2025, 7, 3)), "2025-07-03T20:00:00Z");
        assert_eq!(utc(date(2025, 10, 31)), "2025-10-31T20:00:00Z");
        assert_eq!(utc(date(2025, 11, 2)), "2025-11-02T21:00:00Z", "DST ends");
        assert_eq!(utc(date(2024, 3, 10)), "2024-03-10T20:00:00Z");
        assert_eq!(utc(date(2024, 11, 1)), "2024-11-01T20:00:00Z");
        // The day before each change, in years whose month starts on a
        // Saturday (2025), a Friday (2024) and a Sunday (2026).
        for (d, h) in [
            (date(2025, 3, 8), 21),
            (date(2025, 11, 1), 20),
            (date(2024, 3, 9), 21),
            (date(2024, 3, 10), 20),
            (date(2024, 11, 2), 20),
            (date(2024, 11, 3), 21),
            (date(2026, 3, 7), 21),
            (date(2026, 3, 8), 20),
            (date(2026, 10, 31), 20),
            (date(2026, 11, 1), 21),
        ] {
            assert_eq!(utc(d), format!("{d}T{h}:00:00Z"));
        }
    }

    #[test]
    fn time_to_expiry_is_in_365_day_years_to_the_close() {
        let exp = date(2027, 1, 15);
        let close = us_close(exp);
        let ago = |secs: i64| Timestamp::from_nanos(close.as_nanos() - secs * 1_000_000_000);
        assert_eq!(time_to_expiry(ago(365 * 86_400), exp), 1.0);
        assert_eq!(time_to_expiry(ago(36_500 * 864), exp), 1.0);
        assert_eq!(time_to_expiry(ago(0), exp), 0.0);
        assert_eq!(time_to_expiry(ago(-60), exp), 0.0, "after the close");
    }

    #[test]
    fn spreads_expiries_and_fridays() {
        let now = Timestamp::from_secs(1_736_172_000); // 2025-01-06T14:00Z
        let m = Inputs {
            spot: 100.0,
            now,
            rate: 0.04,
            div: 0.0,
        };
        let (e10, e24, e38) = (date(2025, 1, 16), date(2025, 1, 30), date(2025, 2, 13));
        let rows = annotate(
            &[
                contract(Right::Put, 95, e10, 1.0, 1.5),
                contract(Right::Put, 95, e24, 2.0, 2.0),
                contract(Right::Put, 95, e38, 3.0, 2.9),
            ],
            m,
        );
        assert_eq!(rows.iter().map(|r| r.dte).collect::<Vec<_>>(), [10, 24, 38]);
        assert_eq!((rows[0].mid, rows[0].spread), (Some(1.25), Some(0.4)));
        assert_eq!(
            (rows[1].mid, rows[1].spread),
            (Some(2.0), Some(0.0)),
            "locked"
        );
        assert_eq!((rows[2].mid, rows[2].spread), (None, None), "crossed");
        assert_eq!(nearest_expiry(&rows, 30), Some(e24));
        assert_eq!(
            nearest_expiry(&rows, 31),
            Some(e24),
            "a tie goes to the earlier row"
        );
        assert_eq!(nearest_expiry(&rows, 36), Some(e38));
        assert_eq!(nearest_expiry(&rows, 0), Some(e10));
        assert_eq!(nearest_expiry(&[], 30), None);
        assert!(!is_friday(e10), "a Thursday");
    }

    #[test]
    fn annotate_recovers_iv_and_picks_by_delta() {
        let now = Timestamp::from_secs(1_736_172_000); // 2025-01-06T14:00Z
        let exp = date(2025, 2, 21);
        let m = Inputs {
            spot: 100.0,
            now,
            rate: 0.04,
            div: 0.0,
        };
        let t = time_to_expiry(now, exp);
        assert!((t - (46.0 * 86_400.0 + 7.0 * 3600.0) / YEAR_SECS).abs() < 1e-12);
        // Quote each strike at a 30 % vol price ± 1 cent.
        let chain: Vec<ChainQuote> = (80..=100)
            .step_by(5)
            .map(|k| {
                let p = bsm::price(Right::Put, 100.0, k as f64, t, 0.04, 0.0, 0.30);
                contract(Right::Put, k, exp, p - 0.01, p + 0.01)
            })
            .chain([contract(Right::Put, 70, exp, 0.0, 0.05)])
            .collect();
        let rows = annotate(&chain, m);
        assert_eq!(rows.len(), 6);
        for r in &rows[..5] {
            assert!((r.iv.unwrap() - 0.30).abs() < 1e-6, "{r:?}");
            assert_eq!(r.dte, 46);
        }
        let dead = &rows[5];
        assert_eq!(
            (dead.mid, dead.iv, dead.greeks),
            (None, None, None),
            "one-sided quote"
        );
        let pick = nearest_delta(&rows, Right::Put, 0.25).unwrap();
        let deltas: Vec<f64> = rows[..5].iter().map(|r| r.greeks.unwrap().delta).collect();
        let best = deltas
            .iter()
            .map(|d| (d.abs() - 0.25).abs())
            .fold(f64::INFINITY, f64::min);
        assert!(((pick.greeks.unwrap().delta.abs() - 0.25).abs() - best).abs() < 1e-15);
        assert!(pick.greeks.unwrap().delta < 0.0);
        assert_eq!(nearest_delta(&rows, Right::Call, 0.25), None);
        assert_eq!(nearest_expiry(&rows, 30), Some(exp));
        assert!(is_friday(exp));
    }
}
