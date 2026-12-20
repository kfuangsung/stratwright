//! The deterministic heart of stratwright.
//!
//! A [`Strategy`] is a synchronous state machine: it reads events and emits
//! intents through a [`Ctx`]. [`Engine::step`] feeds it one event at a time,
//! runs every intent through the risk gate, books fills in the decimal ledger
//! and returns the [`Command`]s for the driver to carry out. The same engine
//! runs under the backtest driver (phase 2) and the live driver (phase 4);
//! only the event source changes.
//!
//! The determinism contract: no I/O, no wall clock, no randomly ordered
//! collections, a seeded ChaCha RNG for order ids, and every input arriving
//! as an event. Two engines with the same config, strategies and events
//! produce the same commands.
//!
//! [`Command`]: stratwright_core::Command

mod cache;
mod engine;
pub mod indicators;
mod risk;
mod snapshot;
mod strategy;

pub use cache::MarketCache;
pub use engine::{Engine, EngineConfig, EngineError, HaltKind, Stats};
pub use risk::{RiskLimits, RiskReject};
pub use snapshot::{EngineSnapshot, RestoreError, StrategyState};
pub use strategy::{Ctx, Strategy};
