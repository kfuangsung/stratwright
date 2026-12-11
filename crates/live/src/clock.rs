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
