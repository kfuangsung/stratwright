# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before
1.0, minor versions may break APIs and config formats.

## [Unreleased]

## [0.1.0] - 2026-12-11

The first public release. Read [DISCLAIMER](DISCLAIMER.md) before using it:
nothing here has traded real money.

### Added

- **Core and engine.** Venue-neutral instruments (equities, crypto, OCC
  options), decimal money, seeded order ids, a ledger with per-strategy
  attribution, a risk gate in front of every order, and one deterministic
  `Engine::step()` for every mode. No wall clock and no hash maps on the
  decision path, which clippy configuration and an invariants script
  enforce.
- **Backtesting.**
  - Parquet market-data store with an Alpaca downloader. Adjustment is
    always explicit.
  - k-way merged feeds; SimBroker with fill, fee, latency and
    volume-participation models.
  - Metrics with Parquet and HTML reports.
  - A no-lookahead harness, run in CI. Throughput is 6–8 M events/s on
    one core.
- **Options.**
  - Black-Scholes pricing, Greeks and implied volatility.
  - Chain reconstruction with modelled spreads.
  - Multi-leg combos with atomic net-price fills.
  - Expiry at the close, OCC auto-exercise, assignment and split
    adjustment.
- **Live runtime.**
  - Async engine loop, a write-ahead JSONL journal and crash recovery.
  - An execution actor that settles unknown outcomes with the venue, and
    a reconciler that is aware of shared accounts.
  - Kill switch, daily loss limit, watchdog and dead-feed halt.
  - A venue test kit that every adapter must pass.
- **Alpaca adapter.**
  - Paper trading for equities, crypto and options under hard caps.
  - Live and REST-polled market data.
  - Bar requests answered live.
  - Combos sent as one multi-leg (`mleg`) order, with reports per leg and
    recovery after a restart.
  - A gated `live` command that needs `--live`, `STRATWRIGHT_MODE=live`, a
    terminal, and a typed confirmation.
- **Parity and operations.** `replay`, `shadow` (fill-gap report),
  calibration, config hot reload, a cross-strategy conflict detector,
  status JSON, a Prometheus textfile, and notifications (a dry-run log
  unless configured).
- **Research.** Parallel parameter sweeps and walk-forward folds.
  Backtests answer bar requests from the store, including warm-up history
  from before the run's start.
- **Python bindings.** Backtests, sweeps and walk-forward as polars
  frames. Strategies written in Python run inside the engine, and a
  parity test holds them to the Rust ones.
- **Quant toolkit.**
  - Volatility estimators: close-to-close, Parkinson, Garman-Klass,
    Rogers-Satchell, Yang-Zhang and EWMA.
  - IV rank and percentile, drawdowns, and daily bars from intraday ones.
  - Decision logs and day-by-day diffs.
- **Dry runs.** `--dry-run` runs paper configs on live data with
  in-process simulated fills, keeping a separate journal.
- **Kraken adapter** (spot). Profile, fees, request signing, public
  history and data, and the trading adapter. It passes the venue kit on
  mocks but has **never placed a real order**.
- **Project.** Dual MIT / Apache-2.0 license; CI with tests, lint, docs,
  MSRV, cargo-deny, invariants, Python and spikes; a docs site; release
  binaries and Python wheels.

[Unreleased]: https://github.com/kfuangsung/stratwright/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/kfuangsung/stratwright/releases/tag/v0.1.0
