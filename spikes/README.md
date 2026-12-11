# Phase 0 spikes

Throwaway, standalone Cargo projects; none is a member of the future workspace.
Each passes `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`
and `cargo test`.

| Spike | Question | Status |
|---|---|---|
| `barter-alpaca/` | How much friction is there plugging Alpaca into barter-rs? | Done: compiles, 1 test; 12 findings in `docs/phase0/adopt-spike-notes.md` |
| `venue-port/` | Does the channel-protocol venue port and `VenueCapabilities` fit three real brokers? | Done: 8 tests; ADR-0002 |
| `alpaca-probe/` | What data does Alpaca have, and how fast do feeds run? | Built, 4 tests; awaiting runs with keys |
