"""Strategies written in Python. Each is a plain class with `on_event(ev, ctx)`
(and optionally `on_start(ctx)`, `on_stop(ctx)`, `name`)."""

from .sma_cross import SmaCross

__all__ = ["SmaCross"]
