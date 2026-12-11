# ADR-0011: Phase 8, Kraken

Status: Proposed (autonomous run, 2026-12-11)

## Context
The design's test of broker neutrality is a second venue added without
touching `core` or `engine`. Kraken spot was chosen in phase 0. No Kraken
account or key is available yet, so the trading half is built against the
documented API and a mock. Public market data is real.

## Decisions
1. **A `kraken` crate.** It is an adapter like `alpaca`, with no SDK: Kraken's
   API is small enough to call directly. It uses the HTTP and WebSocket
   stacks already in the tree (reqwest 0.13 and tokio-tungstenite 0.30,
   both native-tls), plus `hmac` and `sha2` for signing.
2. **Profile and fees.**
   - Spot crypto only: market, limit, stop-loss and stop-loss-limit orders;
     GTC and IOC; fractional quantities; no shorting (margin is not
     modelled).
   - Fees are Kraken Pro's lowest-volume tier, 0.25 % maker and 0.40 % taker
     in the quote currency, as published. An account with more volume pays
     less and passes its own rates.
   - Tick and lot are per pair, from the public `AssetPairs`
     (`KrakenHistory::pair_info`, `PairInfo::instrument`). BTC/USD trades
     in 0.1 USD steps and 1e-8 BTC lots.
3. **Signing.**
   - `API-Sign` is the HMAC-SHA512 (keyed by the decoded secret) of the
     path followed by SHA-256(nonce + form body), base64-encoded.
   - It is tested against the worked example in Kraken's authentication
     guide and matched on the first run.
   - The nonce is microseconds since the epoch, forced strictly
     increasing, so it also rises across restarts.
   - Keys come from `KRAKEN_API_KEY` and `KRAKEN_API_SECRET`. `Debug`
     hides both.
4. **Client ids.**
   - Kraken's `cl_ord_id` takes a UUID, and our `ClientOrderId` prints as
     one, so ids pass straight through, with no mapping journal.
   - ADR-0002's 18-character limit applied to free-text ids; Kraken has
     since added UUID ids.
   - A bare UUID cannot carry the `sw-` prefix that marks our orders on
     Alpaca, so every order also carries `userref` 0x53570001 ("SW" plus a
     version).
   - Only orders this process placed, or ones carrying that `userref`
     (placed by an earlier run), are adopted. Another program's orders,
     even with UUID ids, never reach the engine.
   - In snapshots, ours appear under their `sw-` id, which the reconciler
     parses, and foreign ones under their txid.
5. **Orders and reports.**
   - Orders go over REST: `AddOrder` and `CancelOrder`.
   - Reports come from the WebSocket v2 `executions` channel, with a fresh
     `GetWebSocketsToken` token on every connect and `snap_orders` on.
   - Orders we believe open but missing from the snapshot closed while we
     were away. REST says how: `QueryOrders` by txid, else `OpenOrders`
     and then `ClosedOrders` filtered by `cl_ord_id`.
   - One `advance` function turns either source into reports, emitting
     only what is new: Accepted once and before any fill, each new
     cumulative fill, then the ending. A fee is counted once per execution
     id.
6. **Replace is cancel-then-submit.**
   - `AmendOrder` changes an order in place and keeps its id, while the
     engine's replace gives the new order a fresh id. So the adapter
     cancels the old order. Once the cancel is seen, it places the new id,
     and only then reports `Replaced`.
   - If the new order is refused, the old one is reported `Canceled`. The
     engine then refuses the replacement itself, as it does for any order
     that ends while a replace is pending.
   - If the old order filled first, the cancel fails and the replace is
     refused.
   - An unknown outcome on the new order is looked up for up to 10 s.
   - It is not atomic: between the two calls nothing works, so exposure
     only shrinks. A crash in that gap leaves the old order cancelled and
     the new one never placed; the reconciler sees the result.
7. **Safety without a paper account.**
   - Every Kraken order is real. The adapter refuses any order whose
     notional, at the limit price or else the far touch, is over a cap the
     caller must set; there is no default.
   - `validate_only` sends `validate=true`, so Kraken checks the order and
     places nothing.
   - The invariants script now also bans Kraken's `CancelAll` and
     `CancelAllOrdersAfter`.
   - Signed calls run one at a time, from nonce to response, because
     Kraken refuses a nonce lower than one it has seen. A refused nonce
     is reported as transient, so the runtime resyncs instead of treating
     the order as rejected.
   - The CLI has no Kraken trading command yet. It waits for keys and the
     owner's go-ahead.
8. **Post-only is adapter-wide.** Core has no per-order venue extension
   (ADR-0002's `VenueExt` was never built), and phase 8 must not change
   core. So `KrakenConfig::post_only` puts `oflags=post` on every limit
   order. A per-order flag waits for `VenueExt`.
9. **Market data.**
   - The public WebSocket v2 feed: `ticker` with `event_trigger=bbo` for
     quotes, `trade`, and one-minute `ohlc`.
   - A candle becomes a `Bar` when the next minute's first update shows it
     has closed, never earlier.
   - `answer(Quotes)` uses the REST `Ticker`, one pair per call, because
     Kraken keys its answer by its own pair names. Other data requests are
     not served yet.
   - Reconnect backoff starts over after a connection that ran a minute.
10. **History.**
    - `KrakenHistory` implements `HistoricalSource`: OHLC when the range
      fits its 720-bar window, else bars built from the public trade tape.
    - Kraken keeps no quote history, and crypto has no session calendar.
    - `stratwright download --venue kraken` needs no key.
    - Zero-trade OHLC rows are dropped, matching Alpaca, where a minute
      without trades has no bar.
11. **Venue-tests kit.** The scenarios' time in force is now the harness's
    choice (`Harness::TIF`, default DAY), because Kraken has no DAY.
12. **`live::Inputs::drain_market`.** It lets an adapter test read what the
    adapter fed the runtime without running an engine.

13. **Fees and balances.**
    - A fill's fee counts in the pair's quote currency: a fee in the base
      asset is valued at the fill price, and other assets (KFEE credits)
      are skipped.
    - Snapshot positions are the balances of the registered pairs' base
      assets.
    - Equity is USD cash plus those positions at the mid, for USD pairs
      with a quote seen.
    - Only Kraken's known legacy codes (`XXBT`, `ZUSD`, …) lose their
      prefix, so a modern code like `ZEUS` stays as it is.

## Evidence
- **Kit.** The adapter passes all seven scenarios against a mock Kraken
  that checks every request's signature and nonce. A/B checks:
  - without the gap-fill, `reconnect_with_replay` fails;
  - without the replace continuation, `replace_with_fresh_id` fails;
  - a signature without the nonce fails every request.
- **The replace race.** The first A/B also showed that reporting
  `Replaced` before placing the new id lets a caller find nothing at
  Kraken. Decision 6's ordering is the fix.
- **Real public data (no key).**
  - 48 of 48 hourly bars for two days.
  - Tape-built one-minute bars match Kraken's OHLC in close and volume on
    9 of 10 minutes. The tenth differs by one 0.00075 BTC trade at a
    minute boundary.
  - 75 s of the live feed reached the runtime as 164 quote batches, 105
    trades and 2 closed one-minute bars.
- **One strategy, two venues.**
  - SMA 12/48 on BTC/USD hourly, 2026-11-12 to 2026-12-10, with configs
    identical except `venue`. Each venue's own data held all 672 hours.
  - Both runs made the same 13 fills. Fees were 281.70 (Alpaca) and
    447.39 (Kraken), and returns −1.05 % and −2.82 %.
  - A synthetic-data test pins this: same fills, a fee ratio of 1.6, and
    a stock strategy that never trades on Kraken.
- **Code review (medium) before tagging.** It found 5 important issues
  and 3 nits, all fixed:
  - the snapshot's ids lacked the `sw-` prefix the reconciler needs;
  - quotes for several pairs could be mismatched;
  - overlapping signed calls could trip the nonce check;
  - other programs' UUID orders were adopted;
  - snapshot balances and equity were wrong;
  - fees in the base asset were miscounted;
  - modern 4-letter asset codes were mangled;
  - the market-data backoff never reset.

  A test now places a foreign order that fills and reappears in a
  reconnect snapshot. Nothing of it reaches the engine. With the old
  "any UUID is ours" rule, the test fails.
- **No core or engine change.** `git diff phase-7-done -- crates/core
  crates/engine` is empty.

## Unverified until a key exists
- **Error text.** Kraken's exact wording for a reused `cl_ord_id`. The
  adapter maps any error containing "duplicate", and also refuses an id
  it has already used.
- **Filters.** That `OpenOrders` and `ClosedOrders` filter by `cl_ord_id`,
  as documented.
- **Number precision.** WebSocket v2 sends numbers, not strings. They are
  read as f64 and converted through their shortest decimal text, which is
  exact for the ≤ 15 significant digits Kraken sends.
- **Account fields.** `Balance` asset codes outside the legacy list. Staked
  variants (`.S`, `.F`) are skipped.
- **`userref` echoes.** That `order_userref` appears in v2 execution
  reports and `userref` in REST orders, as documented.
