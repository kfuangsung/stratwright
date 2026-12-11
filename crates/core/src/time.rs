//! Engine time. A [`Timestamp`] is nanoseconds since the Unix epoch, UTC.
//!
//! There is no clock in the core: time arrives inside events. In a backtest
//! the driver stamps events from history; live, the ingest edge stamps them
//! on receipt and journals them, so a replay sees the same times.

use std::{fmt, time::Duration};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Timestamp(i64);

impl Timestamp {
    pub const MIN: Self = Self(i64::MIN);
    pub const MAX: Self = Self(i64::MAX);
    pub const EPOCH: Self = Self(0);

    pub const fn from_nanos(ns: i64) -> Self {
        Self(ns)
    }

    pub const fn from_secs(s: i64) -> Self {
        Self(s.saturating_mul(1_000_000_000))
    }

    pub const fn as_nanos(self) -> i64 {
        self.0
    }

    /// `self + d`, saturating at [`Timestamp::MAX`].
    pub fn saturating_add(self, d: Duration) -> Self {
        let ns = i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
        Self(self.0.saturating_add(ns))
    }

    /// `self - d`, saturating at [`Timestamp::MIN`].
    pub fn saturating_sub(self, d: Duration) -> Self {
        let ns = i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
        Self(self.0.saturating_sub(ns))
    }

    /// The time elapsed from `earlier` to `self`, or `None` if `earlier` is later.
    pub fn since(self, earlier: Self) -> Option<Duration> {
        let ns = self.0.checked_sub(earlier.0)?;
        u64::try_from(ns).ok().map(Duration::from_nanos)
    }

    /// Converts to `jiff` at the edges (calendars, display). Fails only
    /// outside jiff's range (years −9999..=9999).
    pub fn to_jiff(self) -> Result<jiff::Timestamp, jiff::Error> {
        jiff::Timestamp::from_nanosecond(i128::from(self.0))
    }

    pub fn from_jiff(t: jiff::Timestamp) -> Option<Self> {
        i64::try_from(t.as_nanosecond()).ok().map(Self)
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.to_jiff() {
            Ok(t) => fmt::Display::fmt(&t, f),
            Err(_) => write!(f, "{}ns", self.0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arithmetic_saturates() {
        assert_eq!(
            Timestamp::MAX.saturating_add(Duration::from_secs(1)),
            Timestamp::MAX
        );
        assert_eq!(
            Timestamp::MIN.saturating_sub(Duration::from_secs(1)),
            Timestamp::MIN
        );
        let t = Timestamp::from_secs(10);
        assert_eq!(
            t.saturating_add(Duration::from_millis(1500)).as_nanos(),
            11_500_000_000
        );
        assert_eq!(
            t.since(Timestamp::from_secs(4)),
            Some(Duration::from_secs(6))
        );
        assert_eq!(Timestamp::from_secs(4).since(t), None);
    }

    #[test]
    fn jiff_round_trip_and_display() {
        let t = Timestamp::from_secs(1_765_324_800); // 2025-12-10T00:00:00Z
        assert_eq!(Timestamp::from_jiff(t.to_jiff().unwrap()), Some(t));
        assert_eq!(t.to_string(), "2025-12-10T00:00:00Z");
    }
}
