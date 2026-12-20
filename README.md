<div align="center">

# ⚙️ stratwright

**Write a trading strategy once. Run it unchanged in backtests, on paper, and live.**

A broker-neutral, deterministic trading engine in Rust, with Python bindings.

[![CI](https://github.com/kfuangsung/stratwright/actions/workflows/ci.yml/badge.svg)](https://github.com/kfuangsung/stratwright/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/kfuangsung/stratwright?color=blue&logo=github)](https://github.com/kfuangsung/stratwright/releases)
[![Docs](https://img.shields.io/badge/docs-rust%20%7C%20python-8A2BE2?logo=readthedocs&logoColor=white)](https://kfuangsung.github.io/stratwright/)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-green)](#-license)
[![MSRV](https://img.shields.io/badge/rust-1.89%2B-orange?logo=rust)](https://www.rust-lang.org)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](crates/py/README.md)

</div>

> [!CAUTION]
> **Experimental software for research and education. Not financial advice.**
> Trading can lose more money than you put in. stratwright comes with **no
> warranty**, and its `live` path has **never traded real money**. Bugs can
> send, fail to cancel, or duplicate orders. You alone are responsible for
> anything it does with your accounts. Read the full
> [**DISCLAIMER**](DISCLAIMER.md) before you use it.

---

## ✨ Why

Most trading bots end up as three programs: a backtester, a paper bot and a
live bot, which slowly disagree. In stratwright a strategy is a
**deterministic state machine with no I/O**. One `Engine::step()` drives
every mode; only the event source changes. Whatever a backtest decided, the
same events produce the same decisions on paper and live, and a recorded
journal replays to **identical commands**.

```mermaid
flowchart LR
    subgraph Sources["📥 Event sources"]
        P[(Parquet store)]
        W[[Venue streams + REST]]
        J[(Journal replay)]
    end
    P --> E
    W --> E
    J --> E
    E["⚙️ Engine::step()<br/>strategies · risk gate · ledger"] --> C{{Commands}}
    C --> S["🧪 SimBroker<br/>fills · fees · latency"]
    C --> V["🏦 Venue adapter<br/>Alpaca · Kraken"]
    S -. order events .-> E
    V -. order events .-> E
```

## 🧰 Features

| | |
|---|---|
| 🧪 **Backtests** | Parquet store, a k-way merge of feeds, SimBroker with fill models (next bar open, quote touch, mid plus slippage, limit trade-through) and fee and latency models. 6–8 M events/s on one core, checked by a no-lookahead harness in CI. |
| 📜 **Options** | OCC instruments, Black-Scholes pricing and Greeks, implied volatility, chains, multi-leg combos with atomic net-price fills, expiry, auto-exercise and assignment. |
| 📈 **Quant toolkit** | Volatility estimators (close-to-close, Parkinson, Garman-Klass, Rogers-Satchell, Yang-Zhang, EWMA), IV rank, drawdowns, decision logs and day-by-day diffs. |
| 📝 **Paper trading** | Alpaca paper adapter: a write-ahead journal with state checkpoints, crash recovery, adoption of positions the account already holds (by `[[adopt]]` rules), a reconciler that leaves other bots' orders alone, and a kill switch. Hard caps that a config can only tighten. |
| 🔁 **Parity tools** | `replay` (journal → identical commands and checkpoint states; `--verify-checkpoints` restores from each), `shadow` (live fills against the simulator's), `--dry-run` (live data, simulated fills). |
| 🐍 **Python** | Backtests, sweeps and walk-forward as polars frames; strategies written in Python run inside the same engine. |
| 🔌 **Venues** | Alpaca (equities, crypto, options, multi-leg). Kraken spot (built and mock-tested only). New venues must pass a shared venue test kit. |
| 🔒 **Live (gated)** | `live` needs `--live`, `STRATWRIGHT_MODE=live`, a terminal, and the account number typed back. A supervisor may resume it with `--unattended`, but only for a journal and account a person consented to at that prompt (ADR-0012). Never run by the project's own automation. |

## 🚀 Quickstart

### Install

Prebuilt CLI binaries (Linux x86_64, macOS arm64) and Python wheels are on
the [releases page](https://github.com/kfuangsung/stratwright/releases).
Or build from source (Rust 1.89+):

```sh
git clone https://github.com/kfuangsung/stratwright && cd stratwright
cargo build --release -p stratwright-cli     # → target/release/stratwright
```

### Backtest

```sh
# Kraken's public data needs no account (the dates are the example config's):
stratwright download --venue kraken --symbols BTC/USD \
  --start 2026-11-12 --end 2026-12-10 --bars 3600 --adjustment raw
stratwright backtest examples/sma-btc-hourly-kraken.toml
```

### Paper trade (Alpaca)

Put your **paper** keys in a `.env` file at the repo root (git ignores it):

```sh
ALPACA_PAPER_API_KEY=PK...
ALPACA_PAPER_SECRET_KEY=...
SW_BLOCKED_SYMBOLS=        # optional: symbols another bot trades on this account
```

```sh
stratwright check examples/paper/soak.toml                              # would it start? (no keys)
scripts/paper-env.sh stratwright paper examples/paper/soak.toml          # trade on paper
scripts/paper-env.sh stratwright paper examples/paper/sma-dry-run.toml --dry-run
scripts/paper-env.sh stratwright paper examples/paper/sma-adopt.toml --dry-run --seed-account book.json  # from a recorded book
scripts/paper-env.sh stratwright paper examples/paper/soak.toml --seed-state states.json  # strategies' states, first start
stratwright replay examples/paper/soak.toml                             # replay check
stratwright shadow examples/paper/soak.toml --day 2026-12-11            # fill-gap report
stratwright journal archive examples/paper/soak.toml                    # archive history
```

`scripts/paper-env.sh` exports the paper keys and nothing else, refuses
anything that is not a paper key, and never prints a value.

### Python

```python
import stratwright as sw
from stratwright.strategies import SmaCross

r = sw.backtest("examples/sma-spy-minute.toml")
r.curve, r.fills                    # polars DataFrames
sw.sweep("examples/sweeps/sma-spy.toml")
```

See the [Python guide](crates/py/README.md) and the
[API docs](https://kfuangsung.github.io/stratwright/python/).

## 🛡️ Safety rails

- **Paper first.** Hard caps on paper: $50 per order, $250 per position, 5
  open orders, $100 daily loss. A config may tighten them, never loosen
  them. For one paper journal, the operator can raise them with
  `SW_PAPER_CAPS` (e.g. `order=2000,position=60000`). The journal keeps
  those caps, and `live` never reads the variable. A live journal's caps
  are raised only by `SW_LIVE_CAPS` at its first start, and the typed
  confirmation then names them (ADR-0013). A close that the
  account's live position covers is never held to the per-order cap.
- **Shared accounts.** Orders are cancelled one by one and only if they
  carry stratwright's id prefix. Bulk cancel and close-all are banned by a
  CI check. Positions stratwright did not open are left alone.
- **Determinism.** No wall clock and no hash maps on the decision path;
  decimal money. Enforced by clippy configuration and an invariants script.
- **Secrets.** Keys come only from the environment; credential types
  redact themselves. CI fails on key-shaped strings.

## 🗺️ Project layout

| Path | What |
|---|---|
| [`crates/core`](crates/core), [`crates/engine`](crates/engine) | Types, ledger, risk gate; the deterministic engine |
| [`crates/data`](crates/data), [`crates/sim`](crates/sim) | Parquet store and feeds; SimBroker and its models |
| [`crates/options`](crates/options), [`crates/quant`](crates/quant) | Option pricing and chains; published estimators |
| [`crates/live`](crates/live), [`crates/alpaca`](crates/alpaca), [`crates/kraken`](crates/kraken) | Live runtime; venue adapters |
| [`crates/venue-tests`](crates/venue-tests) | The venue kit every adapter must pass |
| [`crates/parity`](crates/parity), [`crates/research`](crates/research) | Shadow and calibration; backtests, sweeps, walk-forward |
| [`crates/strategies`](crates/strategies), [`crates/cli`](crates/cli), [`crates/py`](crates/py) | Reference strategies; the `stratwright` CLI; Python bindings |
| [`docs/adr`](docs/adr) | Architecture decision records |
| [`docs/v1.md`](docs/v1.md) | What this release is, and its known limits |
| [`examples`](examples) | Backtest, sweep and paper configs |

## 📚 Docs

- 🦀 Rust API: <https://kfuangsung.github.io/stratwright/rust/>
- 🐍 Python API: <https://kfuangsung.github.io/stratwright/python/>
- 🧭 Design decisions: [`docs/adr/`](docs/adr)
- 📝 Changes: [CHANGELOG](CHANGELOG.md)

## 🤝 Contributing

Contributions are welcome. Read [CONTRIBUTING](CONTRIBUTING.md) for the
local gate and the determinism rules. Report security issues privately:
see [SECURITY](SECURITY.md).

## ⚖️ License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or
  <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in the work by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.

---

<sub>stratwright is an independent project, not affiliated with, endorsed by
or sponsored by Alpaca, Kraken or any other venue. All product names are
trademarks of their respective owners.</sub>
