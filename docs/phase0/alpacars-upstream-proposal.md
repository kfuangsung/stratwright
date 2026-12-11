# Proposal: streaming changes to alpacars (draft, not filed)

From stratwright phase 0, 2026-12-10, against alpacars 0.10.0. Every change is
additive: the callback API keeps working. This is a draft for the alpacars
owner to accept, reshape or decline. Nothing has been filed or pushed.

## 1. Fix the option data stream (bug)
`OptionDataStream::run` (`src/data/live/option.rs:80`) has two problems:
- It defaults to `{MARKET_DATA_STREAM}/v2/options/opra`. Alpaca documents
  `wss://stream.data.alpaca.markets/v1beta1/{indicative|opra}`.
- The connection (`src/data/live/websocket.rs`, `connect_async(&self.ws_url)`)
  sends no `Content-Type: application/msgpack` header. Alpaca says the option
  stream "is only available in msgpack format", and JSON clients get error
  412 ([docs](https://docs.alpaca.markets/docs/real-time-option-data)).

The receive side already decodes msgpack frames. Proposed fix:
- `OptionDataStream::new(key, secret, feed: OptionsFeed)` picks
  `/v1beta1/{feed}`. That gives indicative access on free plans, which today
  is reachable only through `#[doc(hidden)] new_with_url`.
- `DataStreamConnection` takes an `Encoding { Json, Msgpack }`. For msgpack
  it builds the request with `into_client_request()`, adds the header, and
  msgpack-encodes the auth and subscribe frames.
- Add a wiremock-style test: a mock server that answers 412 without the
  header.

To confirm: `alpaca-probe feed-rates --alpacars-default-option-url` against
the live server. A connect or auth error confirms the bug.

## 2. `into_stream()`
```rust
impl StockDataStream {
    /// Consumes the builder; yields every subscribed event in arrival order.
    pub fn into_stream(self) -> impl Stream<Item = Result<StockEvent, AlpacaError>> + Send + 'static;
}
pub enum StockEvent { Trade(Trade), Quote(Quote), Bar(Bar), UpdatedBar(Bar), DailyBar(Bar),
                      TradingStatus(TradingStatus), TradeCancel(..), TradeCorrection(..) }
```
The same applies to `CryptoDataStream`, `OptionDataStream`, `NewsDataStream`
and `TradingStream` (`TradeUpdate`).
- Backpressure becomes natural. The socket is read only as fast as the
  consumer polls, so the consumer picks its overflow policy instead of
  alpacars picking none.
- Callbacks can be re-implemented on top of `into_stream()`, so there is one
  code path.

## 3. Reconnect hooks
`run()` returns on the first socket error today. Proposed changes:
- Add `ReconnectPolicy { initial, max, multiplier, jitter }`. It is off by
  default so current behaviour stays the same.
- On reconnect, re-auth and resubscribe the current symbol sets.
- Surface `StockEvent::Disconnected { reason }` and `StockEvent::Reconnected`
  (or the callback equivalents) so the consumer can gap-fill over REST.
- `subscribe_*` and `unsubscribe_*` work on a running stream, through a
  control handle.

`TradingStream::stop(&self)` (`src/trading/stream.rs:175`) is currently an
empty body. A control handle would give it a real job, or it should be
removed so callers don't rely on it.

## 4. Single-pass decode
Each message is decoded three times today:
1. The frame becomes `Vec<RawStreamEvent>`, whose `fields` is a
   `HashMap<String, Value>`.
2. `into_payload()` rebuilds a `Value`.
3. `serde_json::from_value::<T>` produces the typed struct.

An internally tagged `#[serde(tag = "T")] enum` over the event types decodes
each message once, from both JSON and msgpack. This matters at the message
rates `feed-rates` measures; numbers to follow.

## 5. Quote-friendly handler signature (optional)
`Fn(Quote)` moves an owned `Quote` per message. If profiling shows it
matters, `Fn(&Quote)` lets a conflation slot copy only what it needs. This is
low priority.

## Order of value for stratwright
1 (blocks live options) > 3 (reconnect) > 2 (`Stream`) > 4 > 5.
