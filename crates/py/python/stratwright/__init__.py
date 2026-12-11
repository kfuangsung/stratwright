"""stratwright from Python.

    import stratwright as sw
    r = sw.backtest("examples/sma-spy-minute.toml")
    r.curve            # polars: ts, equity
    sw.sweep("examples/sweeps/sma-spy.toml")         # one row per grid point
    sw.walk_forward("examples/sweeps/sma-spy.toml")  # one row per fold

A strategy can be any object with `on_event(ev, ctx)`; pass instances as
`backtest(config, strategies=[...])` and they replace the config's own (the
config still decides data, venue, fills and costs). `ev` is an `Event`, `ctx`
a `Ctx` valid only during the call. Quantities, prices and money are
`decimal.Decimal`; market data are floats.
"""

from dataclasses import dataclass, field
from os import PathLike
from typing import Any, Optional, Sequence, Union

import polars as pl

from . import _native
from ._native import Ctx, Event

__all__ = ["Ctx", "Event", "Result", "backtest", "sweep", "walk_forward"]

Path = Union[str, PathLike]


def _ts(df: pl.DataFrame, *cols: str) -> pl.DataFrame:
    return df.with_columns(
        pl.from_epoch(pl.col(c), time_unit="ns").dt.replace_time_zone("UTC") for c in cols
    )


@dataclass
class Result:
    """A finished backtest. `str(result)` is the summary."""

    summary: str
    """The text summary the CLI prints: return, drawdown, fills, fees."""
    returns: list
    """Per-period returns of the equity curve."""
    curve: pl.DataFrame
    """The equity curve: `ts` (Datetime ns, UTC) and `equity`."""
    fills: pl.DataFrame
    """One row per fill: time, symbol, side, quantity, price, fee."""
    warnings: list = field(default_factory=list)
    """The run's warning and error log lines (engine and strategies)."""

    def __str__(self) -> str:
        return self.summary


def backtest(
    config: Path,
    data_dir: Optional[Path] = None,
    strategies: Optional[Sequence[Any]] = None,
) -> Result:
    """Runs a backtest config (TOML, see `examples/`).

    Args:
        config: path to the backtest config.
        data_dir: the market-data store; default `$STRATWRIGHT_DATA`, else
            `./data`. Fill it with `stratwright download`.
        strategies: objects with `on_event(ev, ctx)` (and optionally
            `on_start(ctx)`, `on_stop(ctx)`, `name`). When given, they run
            instead of the config's own strategies; the config still
            decides data, venue, fills and costs.

    Returns:
        A `Result`. An exception raised by a strategy stops the run and is
        re-raised here with its traceback.
    """
    d = _native.backtest(
        str(config),
        None if data_dir is None else str(data_dir),
        None if strategies is None else list(strategies),
    )
    return Result(
        summary=d["summary"],
        returns=d["returns"],
        curve=_ts(pl.DataFrame(d["curve"]), "ts"),
        fills=_ts(pl.DataFrame(d["fills"]), "ts"),
        warnings=d["warnings"],
    )


def sweep(spec: Path, data_dir: Optional[Path] = None) -> pl.DataFrame:
    """Runs a sweep file's parameter grid in parallel over one loaded
    dataset.

    Returns one row per grid point, in grid order: the parameters and their
    metrics. Failed points have `error` set and null metrics."""
    return pl.DataFrame(
        _native.sweep(str(spec), None if data_dir is None else str(data_dir)),
        strict=False,
    )


def walk_forward(spec: Path, data_dir: Optional[Path] = None) -> pl.DataFrame:
    """Runs a sweep file's `[walk_forward]` folds: on each training window,
    picks the best grid point, then scores it on the following test window.

    Returns one row per fold: the dates (`train_start`, `train_end`,
    `test_start`, `test_end`), the chosen point, and its in-sample (`is_`)
    and out-of-sample (`oos_`) numbers."""
    df = pl.DataFrame(
        _native.walk_forward(str(spec), None if data_dir is None else str(data_dir)),
        strict=False,
    )
    return df.with_columns(
        pl.col(c).str.to_date() for c in ("train_start", "train_end", "test_start", "test_end")
    )
