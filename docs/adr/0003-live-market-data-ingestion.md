# ADR-0003: Ingest alpacars streams through non-blocking callbacks now, `Stream`s later

- **Status:** Proposed
- **Date:** 2026-12-10
- **Phase:** 0

## Context
The design rule is that a slow consumer may fill a queue but never stall the
socket or the engine. alpacars 0.10's market-data streams work against that
in four ways, read in source:
- **Sync callbacks in the read loop.** `Handler<T> = Arc<dyn Fn(T) + Send + Sync>`.
  `DataStreamConnection::run` (`data/live/websocket.rs:114`) calls handlers
  inline in the `while let Some(msg) = read.next().await` loop. A blocking
  handler stalls the socket, and `blocking_send` inside the runtime panics.
- **No reconnect.** `run()` returns `Err` on the first socket error, and
  resubscribing is the caller's job.
- **Double parse.** Every frame goes to `RawStreamEvent`, then
  `into_payload()` gives a `serde_json::Value`, then `from_value::<T>`. That
  is two passes per message on the hot path.
- **The option stream is likely broken against the live server.**
  `OptionDataStream::run` (`data/live/option.rs:80`) has two problems:
  - It connects to `wss://stream.data.alpaca.markets/v2/options/opra`. The
    docs give `/v1beta1/{indicative|opra}`.
  - `websocket.rs` never sends `Content-Type: application/msgpack`. Alpaca
    documents the options stream as msgpack-only, and JSON gets error 412.

  The receive side already decodes msgpack, so only the URL and the header
  are missing. Pending confirmation by the `alpaca-probe feed-rates` run.

## Decision
1. **Until upstream changes, the Alpaca adapter's callbacks only do
   non-blocking work.** Each one does one of:
   - write a per-symbol conflation slot plus a `Notify` (quotes)
   - `try_send` to a bounded `mpsc` (bars, trades, order updates)
   - bump an `AtomicU64` counter

   On a full `mpsc`, data channels count the drop and latch `data_gap`. A
   full order-update channel halts trading, per the design's overflow table.
   `alpaca-probe feed-rates` already runs this pattern (atomics only) against
   the live feeds.
2. **The adapter supervises reconnects itself.** It wraps `run()` in a loop
   with exponential backoff and jitter. After a reconnect it emits
   `VenueEvent::Disconnected` and then `Connected`, and gap-fills bars over
   REST, deduplicated on `(symbol, ts)`.
3. **Propose the additive alpacars changes** in
   [`alpacars-upstream-proposal.md`](../phase0/alpacars-upstream-proposal.md):
   - `into_stream()`
   - reconnect hooks
   - single-pass decode
   - the option stream URL and msgpack fixes

   alpacars is the owner's crate, so this is a proposal to accept or not, not
   an outside dependency risk.

## Alternatives considered
- **Bypass alpacars streams with our own WebSocket client.** Possible, and
  the option-stream fix is small. But it duplicates auth, subscription and
  decoding that alpacars already has and tests. Use it only if upstream
  declines.
- **`blocking_send` from callbacks.** It panics inside the tokio runtime.
  Rejected.

## Consequences
- The adapter carries a small bridge (callback to channel) and a supervisor.
  Both shrink to almost nothing once `into_stream()` and reconnect hooks
  land.
- Live options data through alpacars is blocked until the option-stream fix
  ships. The phase 4 paper run needs it, so it is on the critical path for
  options and not for equities or crypto.

## Update, 10 Dec 2026: confirmed against the live servers
`alpaca-probe ws-diag` (paper keys) showed the problems are wider than the
option stream. Details, repros and fixes are in
[`alpacars-stream-issues.html`](../phase0/alpacars-stream-issues.html),
published to the owner as an artifact.
1. **Every data stream fails.** `websocket.rs:126,137` sends auth and
   subscribe as JSON arrays. Alpaca replies `400 invalid syntax` and resets
   the socket. alpacars' mock test asserts the array form.
2. `updatedBars` and `dailyBars` go out as snake_case and are refused.
3. `/v2/options/opra` returns HTTP 404.
4. The option stream needs msgpack frames.

`TradingStream` (order updates on paper) works.

**Consequence for this ADR.** The owner fixes alpacars. Until then, the
Alpaca adapter feeds market data from **REST polling** (latest quotes and
bars, one multi-symbol call per interval), behind the same port. It switches
back to the alpacars streams once fixed. Order updates use `TradingStream`
as planned. Live options stay off until fixes 3 and 4 ship.

**Update (2026-12-10): fixed in alpacars 0.11.0.** On paper, all three data
streams authenticate and subscribe, and crypto data flows through them; the
option stream uses `/v1beta1/indicative` with msgpack. The adapter uses the
alpacars streams with their `ReconnectPolicy`. REST stays only as the
gap-fill after a `Reconnected` event, and live options are enabled.
