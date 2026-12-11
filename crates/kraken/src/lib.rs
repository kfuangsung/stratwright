//! Kraken spot: capability profile, fees, public history, and the live
//! adapter.
//!
//! - [`capabilities`] and [`fees`]: what Kraken accepts and charges, for
//!   SimBroker and the risk gate.
//! - [`KrakenHistory`]: public bars and trades for the downloader.
//! - [`KrakenVenue`]: orders over signed REST, reports from the WebSocket
//!   v2 `executions` channel, market data from the public v2 feed.
pub mod history;
pub mod pairs;
pub mod profile;
pub mod rest;
pub mod sign;

pub use history::KrakenHistory;
pub use pairs::PairInfo;
pub use profile::{capabilities, fees};
pub use sign::KrakenKey;
pub mod venue;

pub use venue::{KrakenConfig, KrakenVenue};
