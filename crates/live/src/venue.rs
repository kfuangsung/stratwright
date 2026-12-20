//! The venue port: what an adapter does for the live runtime.

use std::{fmt, future::Future};

use rust_decimal::Decimal;
use stratwright_core::{
    ClientOrderId, Command, DataPayload, DataRequest, InstrumentId, Money, OrderUpdate,
    RejectReason,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VenueError {
    /// The venue refused the request (4xx): final.
    Rejected(RejectReason),
    /// Too many requests: retry later.
    RateLimited,
    /// Network or 5xx: the outcome is unknown.
    Transient(String),
    /// The call did not finish in time: the outcome is unknown.
    Timeout,
}

impl fmt::Display for VenueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(r) => write!(f, "rejected: {r}"),
            Self::RateLimited => f.write_str("rate limited"),
            Self::Transient(s) => write!(f, "transient: {s}"),
            Self::Timeout => f.write_str("timed out"),
        }
    }
}

impl std::error::Error for VenueError {}

/// An open order at the venue, as the reconciler sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct VenueOrder {
    pub client_id: String,
    pub instrument: InstrumentId,
    pub filled: Decimal,
}

/// An order's state at the venue, as the reports that lead to it: e.g.
/// `[Accepted, Fill { cum_qty: 3, .. }]`. The engine ignores the ones it
/// already has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderState {
    pub updates: Vec<OrderUpdate>,
    /// Still working at the venue.
    pub open: bool,
}

/// The account as the venue reports it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Snapshot {
    pub cash: Money,
    pub equity: Money,
    pub positions: Vec<(InstrumentId, Decimal)>,
    pub open_orders: Vec<VenueOrder>,
}

/// A venue adapter. Order reports (acks, fills, cancels) and account events
/// do not come back from `execute`: the adapter pushes them, as events, into
/// the report channel it was built with, from its own stream.
pub trait Venue: Send + Sync + 'static {
    /// Carries out one order command (`Submit`, `SubmitCombo`, `Cancel`,
    /// `Replace`) or `Register`. `Ok` means the venue took the request.
    fn execute(&self, cmd: &Command) -> impl Future<Output = Result<(), VenueError>> + Send;

    /// Answers a strategy's data request.
    fn answer(&self, req: &DataRequest) -> impl Future<Output = DataPayload> + Send;

    fn snapshot(&self) -> impl Future<Output = Result<Snapshot, VenueError>> + Send;

    /// Sees each market input (quote, trade, bar, session) as the runtime
    /// is about to step it, stamped. A venue that fills in-process (a dry
    /// run) needs the market; a real one ignores it.
    fn observe(&self, _ts: stratwright_core::Timestamp, _ev: &stratwright_core::EventKind) {}

    /// The current state of an order the runtime lost track of (after a
    /// timeout or reconnect). `None`: the venue has never seen it.
    fn order_state(
        &self,
        cid: ClientOrderId,
    ) -> impl Future<Output = Result<Option<OrderState>, VenueError>> + Send;

    /// Look for account activity the venue books without streaming it
    /// (option expiries, assignments, exercises) now, rather than at the
    /// next poll: the reconciler holds a position mismatch such activity
    /// may explain. Its events arrive as reports. A venue that streams
    /// everything ignores it.
    fn poll_activity(&self) {}

    /// The account an adoption is planned from ([`crate::adopt`]): this
    /// venue's own, except a dry run's, which reads the real one.
    fn adoption_account(&self) -> impl Future<Output = DataPayload> + Send {
        self.answer(&DataRequest::Account)
    }

    /// The engine as rebuilt at startup (replayed, or with its adoptions
    /// booked), before anything is sent: a venue that keeps its books
    /// in-process (a dry run's) starts them from the engine's cash and
    /// positions. A real venue has its own, and ignores it. An error
    /// refuses the start.
    fn seed(
        &self,
        _ledger: &stratwright_core::Ledger,
        _instruments: &stratwright_core::Instruments,
    ) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What an error says, as logs and halt reasons show it.
    #[test]
    fn venue_errors_say_what_happened() {
        let said = |e: VenueError| e.to_string();
        assert_eq!(
            said(VenueError::Rejected(RejectReason::MarketClosed)),
            format!("rejected: {}", RejectReason::MarketClosed)
        );
        assert_eq!(said(VenueError::RateLimited), "rate limited");
        assert_eq!(said(VenueError::Transient("502".into())), "transient: 502");
        assert_eq!(said(VenueError::Timeout), "timed out");
    }
}
