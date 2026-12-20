"""The compiled core of `stratwright` (Rust, via PyO3). Use the wrappers in
`stratwright` rather than this module directly; `Ctx` and `Event` are
re-exported there."""

from decimal import Decimal
from typing import Any, Optional, Sequence

Bar = tuple[int, float, float, float, float, float]
"""`(ts, open, high, low, close, volume)`; `ts` in ns since the Unix epoch."""

class Event:
    """An engine event, as a strategy written in Python sees it.

    One flat, read-only class: `kind` says which fields apply; the others
    are `None`. Market data are floats; quantities, prices and money from
    orders are exact `Decimal`s."""

    ts: int
    """Nanoseconds since the Unix epoch, UTC."""
    kind: str
    """`session`, `bar`, `quote`, `trade`, `timer`, `order`, `config`,
    `account`, `corporate`, `data` or `custom`."""
    sym: Optional[int]
    """Market data and orders: the symbol id (see `Ctx.lookup`)."""
    phase: Optional[str]
    """Sessions: `pre_open`, `open` or `close`."""
    closes_at: Optional[int]
    """Sessions: when an open session closes, in ns."""
    opens_at: Optional[int]
    """Sessions: when an open session was scheduled to open, in ns (also
    when the `open` event itself came late)."""
    span_secs: Optional[int]
    """Bars: the span in seconds (`ts` is the bar's completion time)."""
    open: Optional[float]
    """Bars: open price."""
    high: Optional[float]
    """Bars: high price."""
    low: Optional[float]
    """Bars: low price."""
    close: Optional[float]
    """Bars: close price."""
    volume: Optional[float]
    """Bars: volume."""
    bid: Optional[float]
    """Quotes: best bid."""
    ask: Optional[float]
    """Quotes: best ask."""
    bid_size: Optional[float]
    """Quotes: size at the bid."""
    ask_size: Optional[float]
    """Quotes: size at the ask."""
    price: Optional[float]
    """Trades: the trade price."""
    size: Optional[float]
    """Trades: the trade size."""
    tag: Optional[int]
    """Timers: the tag given to `Ctx.schedule`."""
    cid: Optional[str]
    """Orders: the client order id."""
    update: Optional[str]
    """Orders: `accepted`, `fill`, `canceled`, `rejected`, `expired`,
    `replaced`, `cancel_rejected` or `replace_rejected`."""
    cum_qty: Optional[Decimal]
    """Orders, `fill`: the cumulative filled quantity."""
    avg_px: Optional[Decimal]
    """Orders, `fill`: the average fill price so far."""
    cum_fee: Optional[Decimal]
    """Orders, `fill`: the cumulative fee."""
    reason: Optional[str]
    """Orders, `rejected`: why."""
    new_cid: Optional[str]
    """Orders, `replaced`: the new id."""
    text: Optional[str]
    """Config changes: the `key=value` lines."""
    @property
    def mid(self) -> Optional[float]:
        """Quotes: the midpoint."""

class Ctx:
    """The engine, as one callback of a Python strategy sees it.

    Valid only during the call it was passed to: keeping it and using it
    later raises an error."""

    def now(self) -> int:
        """The current event's time, ns since the Unix epoch. There is no
        other clock."""
    def lookup(self, symbol: str) -> Optional[int]:
        """The symbol id of a ticker (`"SPY"`) or crypto pair (`"BTC/USD"`)."""
    def subscribe(self, sym: int) -> None:
        """Start receiving `sym`'s market data (bars, quotes, trades)."""
    def equity(self) -> Optional[Decimal]:
        """Account equity at current marks; `None` while a held symbol has
        no price yet."""
    def cash(self) -> Decimal:
        """Account cash."""
    def position(self, sym: int) -> Decimal:
        """Signed position in `sym`."""
    def quote(self, sym: int) -> Optional[tuple[float, float, float, float]]:
        """`(bid, ask, bid_size, ask_size)` of the latest quote."""
    def bars(self, sym: int, n: int) -> list[Bar]:
        """The last `n` completed bars, oldest first."""
    def order(self, cid: str) -> Optional[dict[str, Any]]:
        """An order by id: a dict with `symbol`, `side`, `qty`, `filled` and
        `status`; `None` if unknown."""
    def open_orders(self) -> list[str]:
        """Ids of this strategy's open orders, oldest first."""
    def price(self, x: float) -> Optional[Decimal]:
        """A float price as the engine converts it (`Price::from_f64`)."""
    def submit(
        self,
        sym: int,
        side: str,
        qty: Decimal | float,
        kind: str = "market",
        limit: Optional[Decimal | float] = None,
        stop: Optional[Decimal | float] = None,
        tif: str = "day",
        extended_hours: bool = False,
        position_intent: Optional[str] = None,
    ) -> str:
        """Queues an order and returns its id. `side`: buy or sell; `kind`:
        market, limit, stop or stop_limit; `tif`: day, gtc, ioc, fok, opg
        or cls; `position_intent`: buy_to_open, buy_to_close, sell_to_open
        or sell_to_close, agreeing with `side` (a close may only reduce the
        position). The risk gate may still reject it: watch for `order`
        events."""
    def cancel(self, cid: str) -> None:
        """Asks to cancel one of this strategy's orders. The outcome arrives
        as an `order` event (`canceled` or `cancel_rejected`)."""
    def schedule(self, at: int, tag: int) -> int:
        """Fires a `timer` event with `tag` once time reaches `at` (ns)."""
    def log(self, level: str, msg: str) -> None:
        """Writes a log line. `level`: debug, info, warn or error."""
    def decide(
        self, key: str, outcome: str, fields: Optional[dict[str, float | int | bool | str]] = None
    ) -> None:
        """Records a decision: what was decided (`outcome`) about what
        (`key`), with the inputs that decided it. Never sent to a venue."""

def backtest(
    config: str, data_dir: Optional[str] = None, strategies: Optional[Sequence[Any]] = None
) -> dict[str, Any]: ...
def sweep(spec: str, data_dir: Optional[str] = None) -> list[dict[str, Any]]: ...
def walk_forward(spec: str, data_dir: Optional[str] = None) -> list[dict[str, Any]]: ...
