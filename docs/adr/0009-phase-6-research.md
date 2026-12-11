# ADR-0009: Phase 6, research ergonomics

Status: Proposed (autonomous run, 2026-12-11)

## Context
The design asks for parallel parameter sweeps and walk-forward folds over
shared data, and Python access (PyO3) whose strategy ports behave exactly
like the Rust ones.

## Decisions
1. **A `research` crate.**
   - It holds the backtest config, the runner (moved from `cli`, with its
     history), sweeps and walk-forward. `cli` keeps only the commands.
   - The runner is split into three parts:
     - `load`: reads the store once.
     - `simulate`: engine plus SimBroker over an optional `[from, to)`
       window.
     - `backtest`: as before; its numbers are unchanged on the SPY example.
2. **Shared decoded events, not Arrow.**
   - Each stream is decoded once into an `Arc<[Event]>`. Runs read windows
     of it through `core::SliceFeed`, a binary search plus a cursor with no
     copy.
   - Arrow would mean re-decoding into events on every run. The events are
     the engine's input format already.
3. **Sweeps.**
   - A sweep file names a base config and a `[grid]` of dotted paths
     (`strategy.0.fast`) with values to try.
   - Each combination is applied to the base TOML and parsed with the same
     validation as a normal config.
   - Paths must already exist, so a typo is an error. Keys that change the
     data loaded (dates, symbols, venue, data kinds) are refused.
   - Points that cannot run (fast ≥ slow) are reported in the table, not
     fatal.
   - rayon runs the points. Results come back in grid order, so the output
     does not depend on the thread count. A test compares the parallel
     results with a one-thread pool, and `grid.md` is byte-identical for 1,
     4 and 16 threads.
4. **Walk-forward.**
   - Rolling folds: `train_days`, then `test_days`, stepping by
     `test_days`. Dates are UTC midnights. A short last fold is dropped.
   - Each fold ranks the grid in sample by the chosen metric (Sharpe,
     Sortino, total return or drawdown), with ties going to the earlier
     point, then runs the winner out of sample.
   - Every window starts from the initial cash with fresh state. The
     report compounds the out-of-sample returns.

5. **Python (`crates/py`, PyO3 0.30 + maturin, project `.venv`).**
   - `backtest`, `sweep` and `walk_forward` return column dicts. The
     Python package wraps them as polars frames. Sweeps release the GIL.
   - Python strategies run inside the engine through `PyStrategy`, a Rust
     `Strategy` that calls the object.
   - Events are a flat read-only class. Market data are floats. Order
     quantities, prices and money are `decimal.Decimal`, so an exit can
     close exactly what filled. A Python float passes through the engine's
     one f64 path (`from_f64`).
   - `ctx` points at the engine's live `Ctx` for one callback. This is the
     one place unsafe code is allowed in the crate, which denies it rather
     than forbidding it. The pointer is cleared on return, even on unwind,
     and every method checks it, so a kept `ctx` raises (tested).
   - The first exception is logged and stops the strategy. `backtest`
     re-raises it with the traceback.
   - `extension-module` is set by maturin, not by a cargo feature. A
     workspace `--all-features` build therefore still links the tests,
     which embed an interpreter.
6. **Golden parity for Python.**
   - The Python SMA cross must produce exactly the Rust `SmaCross`'s fills
     and equity curve on seeded synthetic bars, crypto and equity
     (`py/tests/python_sma_parity.rs`, in CI).
   - It also equals the Rust one on 22,727 real SPY bars: identical fills,
     curve and summary (pytest).

## Evidence
- `stratwright sweep examples/sweeps/sma-spy.toml`: 16 points and 4 folds.
- Python SMA parity: three configurations equal the Rust strategy fill for
  fill. A one-digit change to the port's crypto sizing fails it.
- A 768-point grid on SPY minute bars (22,727 bars each, about 17M events
  in total) runs in 1.9 s on one thread and 0.2 s on 16.
