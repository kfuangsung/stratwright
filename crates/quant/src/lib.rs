//! Published quant building blocks, for any strategy: historical
//! volatility estimators ([`vol`]), ranking against history and drawdown
//! ([`stats`]), and daily bars that include the session in progress
//! ([`sessions`]). Pure and deterministic: f64 market data in, f64 out.
//! Option pricing and implied volatility live in `stratwright-options`.

pub mod sessions;
pub mod stats;
pub mod vol;

pub use sessions::{DailyBars, DayBar, DayMode};
pub use stats::{Drawdown, percentile, rank};
pub use vol::{Ewma, Ohlc};
