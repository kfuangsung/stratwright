//! The backtest side of stratwright: a [`SimBroker`] that behaves like a
//! venue, pluggable fill, fee and latency [`models`], a k-way [`Merge`] of
//! event feeds, the single-threaded [`Backtest`] driver, its [`Report`], and
//! the [`lookahead`] harness.
//!
//! Nothing here does I/O or reads a clock: a backtest is a pure function of
//! its feeds, its strategies and its seed.

mod backtest;
mod broker;
pub mod chain;
pub mod lookahead;
mod merge;
pub mod metrics;
pub mod models;

pub use backtest::{Backtest, DataProvider, Finished, LogLine, NoData};
pub use broker::{BrokerStats, ComboQuotes, FillRecord, SimBroker};
pub use chain::{ChainModel, ModelChain};
pub use merge::Merge;
pub use metrics::Report;
