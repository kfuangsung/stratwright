//! Wall time for the live edge only. The engine never reads it: inputs are
//! stamped here, journaled, and the engine sees the stamp.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use stratwright_core::Timestamp;
use tokio::time::Instant;

/// Maps tokio's monotonic clock onto Unix time, fixed at construction. In
/// tests with a paused tokio clock, time only moves when the test says so.
#[derive(Debug, Clone, Copy)]
pub struct Clock {
    base_ts: Timestamp,
    base: Instant,
}

impl Clock {
    /// Unix time now, from the system clock.
    #[allow(clippy::disallowed_methods)] // the live edge is where wall time enters
    pub fn system() -> Self {
        let ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as i64);
        Self::starting_at(Timestamp::from_nanos(ns))
    }

    /// A clock reading `ts` now.
    pub fn starting_at(ts: Timestamp) -> Self {
        Self {
            base_ts: ts,
            base: Instant::now(),
        }
    }

    pub fn now(&self) -> Timestamp {
        self.base_ts.saturating_add(self.base.elapsed())
    }

    /// The tokio instant at which this clock will read `ts`.
    pub fn instant_at(&self, ts: Timestamp) -> Instant {
        match ts.since(self.base_ts) {
            Some(d) => self.base + d,
            None => self.base,
        }
    }

    pub fn until(&self, ts: Timestamp) -> Duration {
        ts.since(self.now()).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A started clock runs on tokio's time: `now` moves with it, and
    /// `until` and `instant_at` agree with it, before and after.
    #[tokio::test(start_paused = true)]
    async fn a_started_clock_follows_tokio_time() {
        let t = Timestamp::from_secs(1_800_000_000);
        let c = Clock::starting_at(t);
        let later = t.saturating_add(Duration::from_secs(5));
        assert_eq!(c.now(), t);
        assert_eq!(c.until(later), Duration::from_secs(5));
        assert_eq!(c.instant_at(later), Instant::now() + Duration::from_secs(5));
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(c.now(), t.saturating_add(Duration::from_secs(2)));
        assert_eq!(c.until(later), Duration::from_secs(3));
        // A time already past: now, not before.
        assert_eq!(c.until(t), Duration::ZERO);
        assert_eq!(c.instant_at(Timestamp::from_secs(1)), c.instant_at(t));
    }
}
