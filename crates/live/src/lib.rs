//! The live runtime. The engine is the same `Engine::step` the backtest
//! drives; this crate supplies its inputs from a venue and the clock, and
//! carries its commands out.
//!
//! - [`run`]: one task owns the engine and selects, biased, over control,
//!   venue reports, due timers and market data. Every input is stamped on
//!   receipt and written to the [`Journal`] before the engine sees it, so a
//!   session replays to identical commands ([`replay`]).
//! - [`exec`]: the execution actor. Rate-limited (token bucket), with a
//!   timeout per call; a failed submit comes back to the engine as a
//!   rejection, never silence.
//! - [`Venue`]: the port an adapter implements (Alpaca in
//!   `stratwright-alpaca`; SimBroker in `stratwright-venue-tests`).
//! - Safety: a kill switch ([`Handles::kill`]) and a daily loss limit both
//!   halt the engine (no new orders) as a journaled input. Shutdown leaves
//!   open orders open.

pub mod adopt;
pub mod archive;
pub mod clock;
pub mod exec;
pub mod journal;
pub mod recon;
pub mod runner;
pub mod sim_venue;
pub mod venue;

pub use clock::Clock;
pub use journal::{
    Input, Journal, Record, ReplayReport, Seeded, read, read_valid, replay, seed_of,
};
pub use recon::{CID_PREFIX, parse_cid, render_cid};
pub use runner::{
    Control, DataTimeouts, Handles, Health, Inputs, LiveConfig, LiveError, MarketTx, Summary,
    channels, run, spawn_watchdog,
};
pub use sim_venue::{DryRun, SimVenue};
pub use venue::{OrderState, Snapshot, Venue, VenueError, VenueOrder};
