"""The Python package against the CLI and the Rust strategies, on the cached
example data (skipped without it). Run from the repo root after
`maturin develop` (see crates/py/README.md):

    .venv/bin/pytest crates/py/tests_py
"""

import subprocess
from pathlib import Path

import polars as pl
import pytest

import stratwright as sw
from stratwright.strategies import SmaCross

ROOT = Path(__file__).resolve().parents[3]
SPY = ROOT / "examples" / "sma-spy-minute.toml"
SWEEP = ROOT / "examples" / "sweeps" / "sma-spy.toml"
DATA = ROOT / "data"
CLI = ROOT / "target" / "release" / "stratwright"

needs_data = pytest.mark.skipif(
    not (DATA / "alpaca" / "bars_60s_split" / "SPY").exists(),
    reason="no cached SPY minute bars (see examples/sma-spy-minute.toml)",
)


@needs_data
def test_backtest_returns_polars_frames_matching_the_cli(tmp_path):
    r = sw.backtest(SPY, data_dir=DATA)
    assert isinstance(r.curve, pl.DataFrame) and isinstance(r.fills, pl.DataFrame)
    assert r.curve.schema["ts"] == pl.Datetime("ns", "UTC")
    assert r.fills.height == 481
    assert set(r.fills["side"].unique()) == {"buy", "sell"}
    if CLI.exists():
        out = subprocess.run(
            [str(CLI), "backtest", str(SPY), "--out", str(tmp_path)],
            capture_output=True, text=True, check=True, cwd=ROOT,
        ).stdout
        assert r.summary in out


@needs_data
def test_the_python_sma_cross_equals_the_rust_one_on_real_data():
    rust = sw.backtest(SPY, data_dir=DATA)
    py = sw.backtest(SPY, data_dir=DATA, strategies=[SmaCross("SPY", 20, 50, 0.5)])
    assert py.warnings == rust.warnings
    assert py.fills.equals(rust.fills)
    assert py.curve.equals(rust.curve)
    assert py.summary == rust.summary


@needs_data
def test_sweep_and_walk_forward_frames():
    g = sw.sweep(SWEEP, data_dir=DATA)
    assert g.height == 16
    assert {"strategy.0.fast", "strategy.0.slow", "sharpe", "error"} <= set(g.columns)
    assert g["error"].null_count() == 16
    best = g.sort("sharpe", descending=True).row(0, named=True)
    assert (best["strategy.0.fast"], best["strategy.0.slow"]) == ("40", "50")
    wf = sw.walk_forward(SWEEP, data_dir=DATA)
    assert wf.height == 4
    assert wf.schema["test_start"] == pl.Date
    assert wf["oos_total_return"].null_count() == 0


def test_a_broken_strategy_raises_with_its_traceback():
    class Broken:
        def on_start(self, ctx):
            ctx.subscribe(ctx.lookup("SPY"))

        def on_event(self, ev, ctx):
            raise KeyError("nope")

    if not (DATA / "alpaca" / "bars_60s_split" / "SPY").exists():
        pytest.skip("no cached data")
    with pytest.raises(RuntimeError, match="KeyError: 'nope'"):
        sw.backtest(SPY, data_dir=DATA, strategies=[Broken()])


def test_an_object_without_on_event_is_refused():
    if not (DATA / "alpaca" / "bars_60s_split" / "SPY").exists():
        pytest.skip("no cached data")
    with pytest.raises(TypeError, match="on_event"):
        sw.backtest(SPY, data_dir=DATA, strategies=[object()])
