# ADR-0002: A venue is an actor behind a channel protocol

- **Status:** Proposed
- **Date:** 2026-12-10
- **Phase:** 0

## Context
The core must never import a broker SDK, never await a broker, and still use
each broker's native features. The design proposed channel protocols in
place of async traits. Phase 0 tested that shape in compiling code
(`spikes/venue-port`, 8 tests). It filled in three capability profiles:
- Alpaca: the first venue.
- Interactive Brokers: a very different equities and options broker.
- Kraken: a crypto-only exchange.

## Decision
1. **Port shape.** The sketch's `lib.rs` is the reference:
   ```rust
   trait Venue: Send + 'static {
       fn id(&self) -> VenueId;
       fn capabilities(&self) -> VenueCapabilities;
       fn spawn(self, cmds: mpsc::Receiver<VenueCommand>,
                events: mpsc::Sender<VenueEvent>,
                cancel: CancellationToken) -> JoinHandle<()>;
   }
   ```
   - `VenueCommand` is `Submit`, `Cancel`, `Replace { new_cid, .. }` or
     `Reconcile`.
   - `VenueEvent` is one of:
     - `Order { cid, venue_order_id, venue_ts_ns, update }`
     - `Snapshot`
     - `Connected`
     - `Disconnected`
   - Fill updates carry **cumulative** `filled_qty`, never deltas, so a
     duplicate from the WebSocket + REST merge is a no-op.
2. **Capabilities are per asset class**, not per venue. The spike found the
   same broker differs by class:
   - Alpaca crypto takes GTC and IOC only.
   - Alpaca options take DAY and GTC only.
   - Alpaca stop and stop-limit orders on options are single-leg only.

   `VenueCapabilities` holds:
   - `assets: Vec<(AssetClass, AssetCaps)>`
   - `account_model`
   - `client_ids`
   - `rate_limit`
   - `replace_supported`

   `AssetCaps` holds:
   - order types and TIFs
   - fractional qty and shorting
   - hours
   - `max_legs`
   - tick and lot
   - exercise style
3. **Client ids belong to the adapter.** The engine always uses
   `{strategy}-{uuid}`, fresh on every replace. `ClientIdRules` covers two
   cases:
   - `FreeText { max_len }`: Alpaca allows 128 (unverified). Kraken allows
     18, too short for our ids.
   - `VenueIntegerWithRef`: IBKR requires rising integer ids starting at
     `nextValidId`.

   The adapter keeps the id mapping in the intent journal. Attribution
   travels in a venue reference field (IBKR `orderRef`, Kraken `userref`).
4. **The capability check runs in the risk gate and in SimBroker**
   (`check::check`). It refuses:
   - an unsupported class, order type or TIF
   - fractional qty where not allowed
   - extended hours where not allowed
   - too many legs
   - an off-tick price or off-lot qty
   - an over-long client id
   - a `VenueExt` meant for another venue
5. **`VenueExt` is a closed enum, one variant per adapter.** It holds
   Alpaca `position_intent`, IBKR `order_ref` / `outside_rth`, and Kraken
   `post_only`. The Kraken API spells post-only as `oflags=post`, so the
   adapter maps it.

## Alternatives considered
- **`async fn` in a `dyn Venue` trait** (or `async_trait`). This puts broker
  latency on the engine's await path, and it boxes every call. Rejected.
- **One flat capability set per venue.** It cannot express Alpaca's
  per-class TIF rules, and the spike's
  `same_venue_different_class_different_tif` test fails with it. Rejected.
- **Passing our client id straight through.** It breaks on IBKR (integer ids)
  and Kraken (18 chars). Rejected.

## Consequences
- Tick and lot are per instrument in reality: crypto pairs, sub-$1 stocks
  and the penny pilot. In phase 1 `AssetCaps.tick` becomes a default, and
  per-instrument overrides load from the venue's instrument list.
- Some rules are finer than the struct can say. These become explicit
  predicates in phase 1, not more flags:
  - Alpaca fractional orders are DAY only.
  - Alpaca option stop orders are single-leg only.
- Kraken order types the neutral `OrderType` lacks (take-profit, iceberg,
  settle-position) wait until a strategy needs them, per the design's
  "no imagined-broker abstractions" rule.
- Every `[unverified]` value in `profiles.rs` must be confirmed before that
  adapter ships. Sources and gaps are in
  [`venue-capabilities.md`](../phase0/venue-capabilities.md).
