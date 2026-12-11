//! US equity option listings: which expiries exist and where strikes sit.

use jiff::civil::{Date, Weekday};

/// The third Friday of a month: the standard monthly expiry.
pub fn third_friday(year: i16, month: i8) -> Date {
    let first = Date::new(year, month, 1).expect("valid month");
    let to_friday =
        (Weekday::Friday.to_monday_zero_offset() - first.weekday().to_monday_zero_offset() + 7) % 7;
    first
        .checked_add(jiff::Span::new().days(i64::from(to_friday) + 14))
        .expect("in range")
}

/// Third-Friday expiries in `months` (1–12) strictly after `from` and at
/// most `ahead` months out, in date order.
pub fn monthly_expiries(from: Date, ahead: i32, months: &[i8]) -> Vec<Date> {
    let mut out = Vec::new();
    let (y0, m0) = (i32::from(from.year()), i32::from(from.month()));
    for k in 0..=ahead {
        let mm = m0 - 1 + k;
        let (y, m) = (y0 + mm.div_euclid(12), (mm.rem_euclid(12) + 1) as i8);
        if months.contains(&m) {
            let e = third_friday(y as i16, m);
            if e > from {
                out.push(e);
            }
        }
    }
    out
}

/// Long-dated (LEAPS-style) listing: January plus the March quarterly cycle.
pub const LONG_DATED_MONTHS: [i8; 5] = [1, 3, 6, 9, 12];

/// The coarsest standard strike step no wider than `frac` of spot (one of
/// 1, 2, 5, 10; 1 when spot is small).
pub fn strike_step(spot: f64, frac: f64) -> f64 {
    [10.0, 5.0, 2.0, 1.0]
        .into_iter()
        .find(|g| *g <= frac * spot)
        .unwrap_or(1.0)
}

/// Nearest grid strike.
pub fn snap(x: f64, step: f64) -> f64 {
    (x / step).round() * step
}

/// The first grid strike at or above `x`.
pub fn snap_up(x: f64, step: f64) -> f64 {
    (x / step).ceil() * step
}

/// Calendar years between two dates, ACT/365.
pub fn years(from: Date, to: Date) -> f64 {
    (to - from).get_days() as f64 / 365.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn third_fridays_and_cycles() {
        assert_eq!(third_friday(2026, 12), Date::new(2026, 12, 18).unwrap());
        assert_eq!(third_friday(2027, 1), Date::new(2027, 1, 15).unwrap());
        // A month starting on Friday: the 15th.
        assert_eq!(third_friday(2026, 5), Date::new(2026, 5, 15).unwrap());
        let from = Date::new(2026, 11, 20).unwrap();
        let e = monthly_expiries(from, 7, &LONG_DATED_MONTHS);
        assert_eq!(
            e,
            [
                Date::new(2026, 12, 18).unwrap(),
                Date::new(2027, 1, 15).unwrap(),
                Date::new(2027, 3, 19).unwrap(),
                Date::new(2027, 6, 18).unwrap()
            ]
        );
        assert!(monthly_expiries(Date::new(2026, 12, 18).unwrap(), 0, &[12]).is_empty());
    }

    #[test]
    fn strike_grids() {
        assert_eq!(strike_step(700.0, 0.015), 10.0);
        assert_eq!(strike_step(200.0, 0.015), 2.0);
        assert_eq!(strike_step(40.0, 0.015), 1.0);
        assert_eq!(snap(703.0, 5.0), 705.0);
        assert_eq!(snap_up(701.0, 10.0), 710.0);
    }
}
