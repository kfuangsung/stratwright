//! Research runs: a backtest from a config, parameter sweeps over a grid,
//! and walk-forward folds. Data is loaded once and shared by every run.

pub mod backtest;
pub mod config;
pub mod decisions;
pub mod sweep;

pub use backtest::{
    Data, History, StoreBars, backtest, instrument_id, load, simulate, simulate_with, store_symbol,
};
pub use config::Config;
pub use sweep::{Fold, Metric, Outcome, Point, SweepSpec, WalkForward};
