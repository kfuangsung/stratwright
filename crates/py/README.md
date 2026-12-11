# stratwright for Python

Backtests, sweeps and walk-forward from Python, with polars results. Strategies
can be written in Python and run inside the engine. They get the same event
order, risk gate, fills and determinism as Rust strategies.

> [!CAUTION]
> Experimental, not financial advice, no warranty. Read the
> [disclaimer](../../DISCLAIMER.md).

API reference: <https://kfuangsung.github.io/stratwright/python/>

## Install a release wheel

Wheels for CPython 3.10–3.13 (Linux x86_64, macOS arm64) are attached to
each [GitHub release](https://github.com/kfuangsung/stratwright/releases):

```sh
pip install polars
pip install stratwright-0.1.0-cp312-cp312-<platform>.whl   # the file for your platform
```

## Build from source (project `.venv`)

```sh
uv venv .venv --python 3.12
VIRTUAL_ENV=$PWD/.venv uv pip install polars pytest maturin
source .venv/bin/activate
cd crates/py && maturin develop --release   # under conda: env -u CONDA_PREFIX maturin develop --release
```

## Use

```python
import stratwright as sw
from stratwright.strategies import SmaCross

r = sw.backtest("examples/sma-spy-minute.toml")
r.curve, r.fills          # polars frames, ts as Datetime(ns, UTC)
py = sw.backtest("examples/sma-spy-minute.toml", strategies=[SmaCross("SPY", 20, 50, 0.5)])
sw.sweep("examples/sweeps/sma-spy.toml")         # one row per grid point
sw.walk_forward("examples/sweeps/sma-spy.toml")  # one row per fold
```

A strategy is any object with `on_event(ev, ctx)`. It may also have
`on_start(ctx)`, `on_stop(ctx)` and `name`.

- `ev`: an `Event`. Its `kind` field says which other fields apply.
- `ctx` offers `now`, `lookup`, `subscribe`, `equity`, `cash`, `position`,
  `quote`, `bars`, `order`, `open_orders`, `price`, `submit`, `cancel`,
  `schedule` and `log`.
- `ctx` is valid only during the call. Keeping it and using it later raises
  an error.
- Quantities, prices and money are `decimal.Decimal`; market data are floats.
- An exception stops the strategy, and `backtest` raises it with the
  traceback.

## Tests

- `cargo test -p stratwright-py` embeds an interpreter. It runs:
  - the parity test: the Python SMA cross
    (`python/stratwright/strategies/sma_cross.py`) must produce exactly the
    Rust `SmaCross`'s fills and equity curve on seeded synthetic bars
    (crypto and equity);
  - the `ctx` safety and error tests.
- `.venv/bin/pytest crates/py/tests_py` checks the installed package against
  the CLI. It also checks that the Python SMA cross equals the Rust one on the
  cached SPY data.
