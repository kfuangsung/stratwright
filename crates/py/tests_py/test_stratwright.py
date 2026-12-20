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


def test_position_intents_reach_the_risk_gate():
    if not (DATA / "alpaca" / "bars_60s_split" / "SPY").exists():
        pytest.skip("no cached data")

    class Closer:
        def __init__(self):
            self.reasons, self.errors, self.sent = [], [], False

        def on_start(self, ctx):
            self.spy = ctx.lookup("SPY")
            ctx.subscribe(self.spy)

        def on_event(self, ev, ctx):
            if ev.kind == "order" and ev.update == "rejected":
                self.reasons.append(ev.reason)
            if ev.kind == "bar" and not self.sent:
                self.sent = True
                try:
                    ctx.submit(self.spy, "sell", 1, position_intent="close_everything")
                except ValueError as e:
                    self.errors.append(str(e))
                ctx.submit(self.spy, "sell", 1, position_intent="sell_to_close")
                ctx.submit(self.spy, "buy", 1, position_intent="sell_to_open")

    c = Closer()
    r = sw.backtest(SPY, data_dir=DATA, strategies=[c])
    assert len(c.errors) == 1 and "sell_to_close" in c.errors[0]
    assert len(c.reasons) == 2, c.reasons
    assert "exceeds the account's position of 0" in c.reasons[0]
    assert "disagrees with side Buy" in c.reasons[1]
    assert r.fills.height == 0


def test_a_repeating_timer_ends_with_the_backtest():
    if not (DATA / "alpaca" / "bars_60s_split" / "SPY").exists():
        pytest.skip("no cached data")
    hour = 3600 * 10**9
    # 2025-04-01 00:00 UTC: the example config's end, exclusive.
    end = 1_743_465_600 * 10**9

    class Hourly:
        def __init__(self):
            self.timers, self.stopped = [], None

        def on_start(self, ctx):
            ctx.subscribe(ctx.lookup("SPY"))
            ctx.schedule(ctx.now() + hour, 0)

        def on_event(self, ev, ctx):
            if ev.kind == "timer":
                self.timers.append(ev.ts)
                ctx.schedule(ev.ts + hour, 0)

        def on_stop(self, ctx):
            self.stopped = ctx.now()

    h = Hourly()
    sw.backtest(SPY, data_dir=DATA, strategies=[h])
    assert len(h.timers) > 1000
    assert h.timers[-1] < end <= h.timers[-1] + hour
    assert h.stopped is not None and h.stopped < end


@needs_data
def test_session_opens_carry_their_scheduled_open_and_close():
    class Sessions:
        def __init__(self):
            self.opens = []

        def on_start(self, ctx):
            ctx.subscribe(ctx.lookup("SPY"))

        def on_event(self, ev, ctx):
            if ev.kind == "session":
                self.opens.append((ev.phase, ev.ts, ev.opens_at, ev.closes_at))

    s = Sessions()
    sw.backtest(SPY, data_dir=DATA, strategies=[s])
    opens = [o for o in s.opens if o[0] == "open"]
    assert len(opens) > 20
    # A backtest's open comes on time: its scheduled open is its own time.
    assert all(at == ts and close > ts for _, ts, at, close in opens)
    assert all(at is None for p, _, at, _ in s.opens if p != "open")
