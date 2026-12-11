# Adopt spike: barter-rs and NautilusTrader

Phase 0, 2026-12-10. The question: could an existing framework carry
stratwright's requirements instead of building it?

The barter-rs spike was hands-on: `spikes/barter-alpaca` implements barter's
`ExecutionClient` for Alpaca through alpacars 0.10 and compiles. Each
`FRICTION(n)` comment in that file matches findings 1–10 below (11–12 come from reading barter itself). NautilusTrader
was a docs-only read. The spike stopped early because the decision was made
to build (see [ADR-0001](../adr/0001-build-vs-adopt.md)). The findings stay
here as the record.

## Scorecard

| Must-have (from the design) | barter-rs 0.14 | NautilusTrader (docs) |
|---|---|---|
| Alpaca support | None. No connector in barter-data or barter-execution | None official. Five unverified community repos, one marked WIP since 2023 |
| Equity options + OCC | `OptionContract` exists (crypto-shaped: `settlement_asset`, ms expiry) | `OptionContract`, `OptionSpread`; American/physical modelled |
| Multi-leg orders | No | `OptionSpread`, generic spread ids in the sim |
| Order types beyond market/limit | No: `OrderKind { Market, Limit }` | 9 types, OCO/OTO/bracket, modify |
| Replace with fresh client id | No replace in the trait | `modify_order` where the venue supports it |
| Decimal money | Yes (`rust_decimal`) | Yes (fixed-point 10^9 or 10^16) |
| Same strategy code in backtest and live | Yes in principle; the backtest is async (tokio) | Yes ("same strategy and execution-algorithm code") |
| Deterministic replay | Partly: `FnvHashMap` order state; `HistoricalClock` behind `RwLock` | Claimed ("deterministic event-driven architecture") |
| Timers / request-reply inside the strategy | No. `AlgoStrategy::generate_algo_orders(&self, state)` only | Yes: `set_time_alert`, `set_timer`, `request_bars` |
| Broker is the truth for positions | No positions in `AccountSnapshot` | Yes: "an explicit position report is authoritative" |
| Rust-only, no Python | Yes | Possible, but "the Rust API is under active development … signatures may change" |
| Toolchain fit (MSRV 1.89, local rustc 1.98) | Fits | **MSRV 1.100.0** per docs: above the default stable 1.98 (1.100.1 is installed but not the default) |
| Licence | MIT | LGPL-3.0 |

## barter-rs findings (crate versions: barter 0.14.0, barter-execution 0.9.0, barter-instrument 0.3.3, barter-data 0.13.0)

1. **Order kinds.** `barter-execution/src/order/mod.rs:158`: `enum OrderKind { Market, Limit }`.
   There is no stop, stop-limit, trailing stop, bracket or `mleg`, so an option roll or
   a spread cannot be expressed.
2. **Time in force.** `order/mod.rs:166`: `GoodUntilCancelled { post_only }`,
   `GoodUntilEndOfDay`, `FillOrKill`, `ImmediateOrCancel`. There is no OPG or CLS,
   and nowhere to set extended hours.
3. **No venue extension.** Alpaca's `position_intent` has no field to travel in
   (asserted in the spike's unit test).
4. **Closed error enum.** `error.rs:74`: `ApiError` has `RateLimit`,
   `OrderRejected(String)`, …. Alpaca's reasons collapse to text.
5. **Closed `ExchangeId`.** `barter-instrument/src/exchange.rs` lists 40 crypto venues
   plus `Other`, `Simulated` and `Mock`. Alpaca must use `Other`. A second
   non-crypto venue means forking barter-instrument. barter-data's
   `Connector` (`barter-data/src/exchange/mod.rs:68`) also keys on
   `const ID: ExchangeId`.
6. **No positions from the venue.** `AccountSnapshot` (`barter-execution/src/lib.rs:119`)
   holds balances and open orders. Positions come from barter's own trades, so an
   option assignment (shares with no order of ours) is invisible to it.
7. **Streams.** `account_stream` wants a `Stream`. alpacars offers sync callbacks,
   which is the same gap as [ADR-0003](../adr/0003-live-market-data-ingestion.md).
   Reconnect is the adapter's job; `OnDisconnectStrategy` only reacts afterwards.
8. **Two time crates.** barter uses chrono and alpacars uses jiff, so every edge converts.
9. **No replace.** The `ExecutionClient` trait (`client/mod.rs:24`) has
   `open_order` and `cancel_order` only. A replace becomes cancel + open: two
   round trips, with a window where no order is working.
10. **No multiplier on `Trade`.** `trade.rs:22`, and `value_quote()` is
    `price * qty`. That gives option P&L per share, the exact per-share P&L bug the
    design builds out.
11. **Sim depth.** barter-execution's mock exchange supports market orders only
    (`exchange/mock/mod.rs:295`, "Currently we only supported MarketKind
    orders") and fills at the requested price. It has no quotes, latency
    model or partial fills.
12. **Strategy shape.** `AlgoStrategy::generate_algo_orders(&self, state)`
    (`barter/src/strategy/algo.rs:10`) is a pure function of engine state with
    no timers and no data requests. A bot's waits (chain fetches, ladders)
    have nowhere to go.

Verdict: barter's engine/strategy split is close to the design's in spirit,
but adopting it means forking at least barter-instrument and barter-execution.
That would replace its order model, add positions and add multi-leg orders,
which is most of the design's `core` crate anyway.

## NautilusTrader findings (docs read 2026-12-10)

- Covers far more of the requirement list: order types, options, spreads,
  timers, request/reply, reconciliation that treats the venue as truth.
- Blockers for this project:
  - There is no Alpaca adapter. Writing one follows a 9-phase developer guide
    against a Rust API the docs call unstable.
  - MSRV is 1.100.0, far above the project's 1.89 floor and the default
    stable 1.98 (a 1.100.1 toolchain is installed, so it is a floor, not a wall).
  - The licence is LGPL-3.0.
  - The project is large and fast-moving (README: "breaking changes can occur
    between releases").
- Worth borrowing:
  - The reconciliation rules ("a missing report is not flat"; startup fails
    if an in-scope position cannot be reconciled).
  - Fixed-point value types with explicit precision.
  - Options expiry simulated "for every exercise_style".

Sources: nautilustrader.io/docs/latest/ pages on integrations, concepts/adapters,
concepts/rust, concepts/options, concepts/orders, concepts/value_types,
concepts/live, concepts/execution/reconciliation; ADAPTERS.md on GitHub (updated
2026-12-04); the GitHub README.
