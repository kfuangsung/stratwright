//! Options maths and listings, pure functions only.
//!
//! - [`bsm`]: European Black-Scholes-Merton with a continuous dividend
//!   yield: prices, Greeks, implied vol. The normal CDF is Hart (1968) as
//!   given by West (2005), |err| ~ 1e-14.
//! - [`listing`]: US equity option expiries (third Fridays, quarterly
//!   cycles) and strike grids.
//!
//! Expiry, exercise and assignment are the venue's job: SimBroker settles
//! them at the session close (OCC auto-exercise at $0.01 in the money).

pub mod bsm;
pub mod chain;
pub mod listing;
