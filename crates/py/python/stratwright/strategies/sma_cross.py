"""A long-only moving-average cross: the Python port of
`stratwright_strategies::SmaCross`, kept bit-for-bit equal to it (the
pytest suite compares the two on real data). Not a recommendation."""

from collections import deque
from decimal import ROUND_DOWN, ROUND_FLOOR, Decimal


class Sma:
    """Simple moving average with the engine's running sum, so values match
    `stratwright_engine::indicators::Sma` exactly."""

    def __init__(self, n):
        if n <= 0:
            raise ValueError("window must be positive")
        self.n = n
        self.window = deque()
        self.sum = 0.0

    def update(self, x):
        if x == x and x not in (float("inf"), float("-inf")):
            if len(self.window) == self.n:
                self.sum -= self.window.popleft()
            self.window.append(x)
            self.sum += x
        return self.sum / self.n if len(self.window) == self.n else None


class SmaCross:
    """Long `weight` of equity in `symbol` while the `fast`-bar SMA of
    closes is above the `slow`-bar SMA; flat otherwise. Trades on bar
    events, at market."""

    def __init__(self, symbol, fast, slow, weight):
        if not (0 < fast < slow):
            raise ValueError("need 0 < fast < slow")
        self.name = f"pysma{fast}x{slow}"
        self.symbol = symbol
        self.crypto = "/" in symbol
        self.fast = Sma(fast)
        self.slow = Sma(slow)
        self.weight = Decimal(str(weight))
        self.long = False
        self.sym = None

    def _sized(self, qty):
        # Crypto in millionths, equities in whole shares.
        if self.crypto:
            return qty.quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
        return qty.to_integral_value(rounding=ROUND_FLOOR)

    def _tif(self):
        return "gtc" if self.crypto else "day"

    def on_start(self, ctx):
        self.sym = ctx.lookup(self.symbol)
        if self.sym is None:
            ctx.log("error", f"{self.symbol} is not registered")
        else:
            ctx.subscribe(self.sym)

    def on_event(self, ev, ctx):
        if self.sym is None or ev.kind != "bar" or ev.sym != self.sym:
            return
        f, s = self.fast.update(ev.close), self.slow.update(ev.close)
        if f is None or s is None:
            return
        if any(ctx.order(c)["symbol"] == self.sym for c in ctx.open_orders()):
            return
        held = ctx.position(self.sym)
        if f > s and not self.long:
            eq, px = ctx.equity(), ctx.price(ev.close)
            if eq is None or px is None:
                return
            qty = self._sized(eq * self.weight / px)
            if qty > 0:
                ctx.submit(self.sym, "buy", qty, tif=self._tif())
                self.long = True
                ctx.decide(f"cross/{self.symbol}", "long",
                           {"fast": f, "slow": s, "close": ev.close})
        elif f < s and self.long:
            if held > 0:
                ctx.submit(self.sym, "sell", held, tif=self._tif())
            self.long = False
            ctx.decide(f"cross/{self.symbol}", "flat",
                       {"fast": f, "slow": s, "close": ev.close})
