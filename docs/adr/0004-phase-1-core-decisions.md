# ADR-0004: Phase 1 refinements to the core design

- **Status:** Proposed
- **Date:** 2026-12-10
- **Phase:** 1

## Context
Phase 1 built `stratwright-core` and `stratwright-engine`: domain types, the
order state machine, the decimal ledger, the risk gate, `Strategy` and `Ctx`,
`Engine::step` and the indicators. Writing the code settled some questions
the design left open. In a few places it also departed from the design, and
this ADR records each change so the design document can be brought in line.

## Decisions
1. **No `Clock` type parameter. Engine time is event time.** The design
   sketched `Engine<C: Clock>`. In practice the engine needs no clock:
   - `now` is the timestamp of the event being processed.
   - Drivers call `advance_to(t)` to fire timers due strictly before `t`.
     A timer at exactly `t` therefore fires after `t`'s events, which
     matches the tie-break order where timers sort last.
   - The live edge stamps events on receipt and journals them, so a replay
     sees identical times.
   - A `Clock` would be a second source of time that a replay could
     disagree with.
2. **Fills carry `qty × price`, not a per-unit price.** Fills arrive as
   cumulative reports (`cum_qty`, `avg_px`). The new part's value,
   `cum × avg − prev_cum × prev_avg`, is exact, but its per-unit price
   usually is not: 70 / 6 cannot be represented. So `FillDelta` and the
   ledger's `Fill` both carry `value`, and cash moves by exactly
   `sign × value × multiplier + fee`. A proptest checks this to the last
   digit.
3. **Terminal statuses absorb the *status*, not the fill quantity.** A fill
   reported after `Canceled` (a cancel racing a fill) is booked, because the
   broker is the truth for what traded. It comes back as `LateFill`, is
   counted, and the status stays `Canceled`. An overfill (`cum_qty > qty`)
   is refused and halts the engine.
4. **Order ids are UUIDv4 bits drawn from a seeded ChaCha8.**
   - `ClientOrderId(u128)` is `Copy` and deterministic per seed.
   - The adapter renders it as `{strategy}-{uuid}`, or maps it where the
     venue needs something else (ADR-0002).
   - Timer and request ids are plain counters, since they never leave the
     process.
5. **Risk rejections are events.** A refused `submit` still returns its id,
   and the strategy receives `Order { Rejected(Risk(reason)) }` within the
   same step. That is the same path as a venue rejection, so strategies
   handle one case. A bus message travels the same way, through the
   engine's internal FIFO, bounded per step. Overrunning the bound halts
   the engine (feedback-loop guard).
6. **Capabilities per asset class; tick and lot per instrument** (from
   ADR-0002). `capabilities::check` runs first inside the risk gate.
7. **Risk gate contents.** In order, the gate checks:
   - halted
   - capability violations
   - a reference price for market orders
   - order notional
   - price band against the mark
   - opposing open orders on the same symbol
   - open-order counts, per strategy and in total
   - shorting
   - projected position notional
   - cash for buys net of open buys

   Valuation always applies the instrument's multiplier. `RiskLimits::default()`
   is the single home of the defaults:
   - 20 open orders per strategy and 100 in total
   - a 10% price band
   - cash required for buys
   - no notional caps
8. **`Strategy::name()` replaces `id()`.** The engine assigns `StrategyId`s
   in registration order. The name is what prefixes order ids at the venue.
9. **`save`/`load` use a JSON `String`, not `serde_json::Value`.** This
   keeps serde out of the engine until the journal needs it (phase 4).
10. **Events are `Clone`, records are `Copy`.** `Bar`, `Quote`, `Trade` and
    `OrderIntent` are `Copy`. `Event` is `Clone` because `Data` and `Custom`
    hold `Arc` payloads. The bar ring and the reused output buffer keep the
    step allocation-free for market data once warm. Order paths allocate,
    and they are rare.
11. **Money is `rust_decimal`.** ADR-0001 left fixed-point (Nautilus-style)
    open. Decimal only appears on the order and fill path, and the
    phase 2 criterion benchmarks will show whether that matters before
    anything changes.
12. **Determinism is enforced, not just intended.**
    - The `clippy.toml` in `core` and `engine` bans `HashMap`, `HashSet`
      and wall-clock reads.
    - `scripts/check-invariants.sh` bans broker SDKs, HTTP and async
      runtimes from core, engine, sim and options in the resolved graph.
      It also confines the `f64 → Decimal` crossing to `cache::to_price`.

    Every check was A/B-tested.

## Consequences
- The design's "Strategy API" and "Crates" sections should say
  `advance_to` and `name()` instead of `Clock` and `id()`.
- Phase 2's backtest driver merges `engine.next_timer_at()` into its heap,
  or simply calls `advance_to` before each event.
- The live driver (phase 4) must stamp every input before it reaches the
  engine and journal those stamps. Otherwise replay determinism is lost.
