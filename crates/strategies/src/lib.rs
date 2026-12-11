//! Reference strategies. Each is ordinary user code against the
//! `stratwright-engine` API: if one of these needs a private hook, the API
//! is wrong.

pub mod exerciser;
pub mod sma_cross;

pub use exerciser::{Exerciser, ExerciserConfig};
pub use sma_cross::SmaCross;
