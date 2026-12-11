# ADR-0001: Build stratwright rather than adopt an existing framework

- **Status:** Accepted
- **Date:** 2026-12-10
- **Phase:** 0 (the go/no-go gate)

## Context
The design's devil's advocate asked for a time-boxed check before building:
could barter-rs or NautilusTrader carry the requirements? The requirements are:
- equities, crypto and US equity options with multi-leg orders
- a deterministic strategy core that runs unchanged in backtest, paper and live
- the broker as the truth for positions
- Alpaca first, with a broker-neutral core

Both were examined. The notes are in
[`docs/phase0/adopt-spike-notes.md`](../phase0/adopt-spike-notes.md).
- barter-rs got a compiling Alpaca `ExecutionClient` spike
  (`spikes/barter-alpaca`).
- NautilusTrader got a docs read.

## Decision
**Build.** The owner made this call on 2026-12-10, before the spike had run
its full time box. The evidence collected up to then supports it.

## Alternatives considered
- **Adopt barter-rs.** Its order model has market and limit orders only, no
  replace, no multi-leg, no venue extensions, no positions from the venue and
  no multiplier on trades. Its exchange id is a closed enum of crypto venues.
  Fitting the design means forking barter-instrument and barter-execution and
  rewriting what would become stratwright's `core`. The fork would cost about
  the same as building, without the design's determinism and replay
  guarantees.
- **Adopt NautilusTrader.** Functionally closest. Against it:
  - It has no Alpaca adapter.
  - Its Rust API is documented as unstable.
  - Its MSRV of 1.100 is far above this project's 1.89 floor and the default
    stable toolchain here (1.98), though a 1.100.1 toolchain is also installed.
  - Its LGPL-3.0 licence is a mismatch with this MIT repo.
  - It is a large, fast-moving codebase to track for a single-person project.

  The learning goal also points to building.

## Consequences
- Phases 1 to 5 go ahead as designed.
- Ideas borrowed on purpose, each credited where it lands:
  - Nautilus's reconciliation rules ("a missing report is not flat"; fail
    startup on an unexplained position).
  - Nautilus's fixed-point value types with explicit precision. These are an
    option alongside `rust_decimal`, to settle in phase 1.
  - barter's split of strategy, risk and execution.
- The scorecard in the spike notes is the checklist for "are we
  re-inventing something worse?" Revisit this ADR if, by the end of phase 4,
  a Rust-stable Nautilus with an Alpaca adapter exists.
