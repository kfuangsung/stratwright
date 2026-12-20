//! Alpaca, the first venue.
//!
//! - [`capabilities`]: what Alpaca accepts, per asset class (ADR-0002,
//!   `docs/phase0/venue-capabilities.md`). The engine's risk gate and
//!   SimBroker both load it, so a backtest cannot use an order Alpaca would
//!   refuse.
//! - [`AlpacaFees`]: commission-free equities with regulatory pass-through,
//!   crypto maker/taker.
//! - [`AlpacaHistory`]: the [`HistoricalSource`](stratwright_data::HistoricalSource)
//!   behind `stratwright download`.
//! - [`Credentials`]: keys from the environment, never printed. Trading API
//!   calls go to the **paper** host only, until phase 5's `--live` gate.
//!
//! - [`AlpacaVenue`]: the live adapter, paper account only (phase 4).

mod creds;
mod fees;
mod historical;
pub mod map;
mod profile;
mod venue;

pub use creds::{Credentials, PAPER_TRADING_HOST};
pub use fees::AlpacaFees;
pub use historical::{AlpacaHistory, StockFeed};
pub use profile::capabilities;
pub use venue::{
    AdapterConfig, AlpacaVenue, CLOCK_WARN_AFTER, OnFatal, OnNote, PaperGuard, SessionClock,
};
