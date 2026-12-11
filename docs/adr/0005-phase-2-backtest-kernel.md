# ADR-0005: Phase 2 backtest kernel: data layout, clocks and the driver loop

- **Status:** Proposed
- **Date:** 2026-12-10
- **Phase:** 2

## Context
Phase 2 built the backtest path:
- `stratwright-data`: the Parquet store, the `HistoricalSource` port and the downloader.
- `stratwright-sim`: the merge, SimBroker, fill/fee/latency models, metrics and the lookahead harness.
- `stratwright-strategies`, plus the Alpaca historical source and the `stratwright` CLI.

Building it settled questions the design left open. It also added a few fields to the phase 1 core types. Each one is recorded here.

## Decisions
1. **Store layout: `root/{venue}/{kind}/{symbol}/{YYYY-MM-DD}.parquet`.**
   - Each file holds one symbol for one UTC day, compressed with zstd.
   - `kind` names everything that changes the numbers: `bars_60s_split` and `bars_60s_raw` are different data in different directories.
   - Price adjustment has **no default** anywhere: not in the store API, the downloader, the CLI or the config. A run states which numbers it used.
   - Symbols are made path-safe: `BTC/USD` becomes `BTC-USD`.
   - Writes go to a temp file and are then renamed, so a crash never leaves a half file under the real name.
   - The calendar is stored per venue in `calendar.parquet`.
2. **A day is cached once it is complete, including empty days.**
   - The downloader writes a file for every requested day it fetched, even an empty weekend, so the next run skips it.
   - It never caches today (UTC) or later, because those days may still be filling in.
   - Downside: a day that Alpaca later backfills stays empty until its file is deleted.
3. **Bars are stamped at their close.**
   - Alpaca labels a bar by its start. The source adds the span, so a bar never reaches a strategy before it was complete.
   - Daily bars end at label + 24 h. For US equities that is the next morning, later than the real close but never earlier. Strategies that need the official close on the same day must use the session `Close` event and intraday bars (see 7).
   - `Bar.span_secs` was added to core (60 for minute bars, 86 400 for daily, 0 when unknown). Strategies and SimBroker use it to tell daily bars from intraday ones without guessing from timestamps.
4. **`SessionEvent.closes_at`.** `Open` carries the scheduled close, so half-days need no calendar lookup inside a strategy. `SessionEvent::new(phase)` builds one without it.
5. **`FeeInput` carries the TIF.** Auction prints are priced differently, so fee models get to see `Cls` and `Opg`.
6. **One f64 → Decimal crossing.**
   - `Price::from_f64` and `Qty::from_f64` in `core/src/num.rs` are the only place market data becomes money. The engine's `to_price` delegates to them.
   - The invariants script fails on any other conversion in `crates/*/src`.
   - Config numbers in the CLI are parsed from their decimal text instead.
7. **SimBroker auctions.**
   - A `Cls` order fills at the close of the first daily bar after it arrives.
   - An `Opg` order fills at the open of the first bar after the session `Open`.
   - With real Alpaca data, the daily bar arrives the next morning, so a `Cls` fill is *stamped* then, at the correct price. It moves cash a few hours late. No strategy so far reads equity overnight, but phase 3 may switch to filling on the session `Close` event plus a closing-print source.
8. **The driver loop's order at one timestamp.**
   1. Commands that arrive at the venue.
   2. The broker sees the market event and queues its fills at priority 2 (Order).
   3. Those fills are stepped before the market event itself.
   4. The market event is stepped.
   5. Timers fire through `advance_to(ts + 1 ns)`, and their commands leave 1 ns later.

   As a result, a strategy cannot trade at a price it has not seen yet. The lookahead harness (9) checks this.
9. **No-lookahead harness.**
   - `sim::lookahead::check` reruns a backtest with every price after a cut point perturbed (±5 %).
   - It asserts that every command up to the cut is identical.
   - It runs in CI on a reference strategy. A deliberately cheating strategy proves the harness catches peeking.
10. **Equity sampling.**
    - Equity is sampled once per instant that contains a session `Close`, giving 252 periods a year.
    - Without sessions (crypto), it is sampled per UTC day, giving 365 periods.
    - Sharpe and Sortino are computed per period, so they are comparable within a mode, not across modes.
11. **Open-order index.**
    - `Book.open` (an `IndexSet`) holds the ids of open orders, oldest first.
    - The risk gate, `Ctx::open_orders` and replace rejection walk it, not the whole order history.
    - Without it, throughput was 27 k events/s and fell as runs placed more orders. With it, throughput is 6–8 M events/s.
    - Debug builds check the index against the full history after every step.
12. **No private strategies in the repo.** The owner's own strategies and studies are private and are never ported or checked in, not even as golden tests. Reference strategies are public textbook ones (an SMA cross), and tests use seeded synthetic data.
13. **Run outputs.** `stratwright backtest` writes these to `runs/<config stem>/`:
    - `summary.txt`
    - `report.html` (self-contained, with an inline SVG equity curve)
    - `curve.parquet`
    - `fills.parquet`

    `data/` and `runs/` are git-ignored.

## Consequences
- Core gained two fields (`Bar.span_secs`, `SessionEvent.closes_at`) and one method pair (`to_f64` / `from_f64`). Phase 1's tests were updated in place.
- The design document should take decisions 3, 7 and 8 as the definition of bar clocks and auction fills.
- Alpaca IEX minute bars are sparse (about 385 a day for SPY). Backtests on IEX data are cheap but optimistic about liquidity. SIP bars need a plan that allows recent SIP queries.
