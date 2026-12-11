# Venue capability sources (checked 2026-12-10)

Backs the profiles in `spikes/venue-port/src/profiles.rs`. Several doc pages
failed to load. Values from those pages are tagged `[unverified]` in code and
listed under each venue's gaps here.

## Alpaca
Confirmed:
- Equity order types are market, limit, stop, stop_limit and trailing_stop.
  Source: [orders-at-alpaca](https://docs.alpaca.markets/docs/orders-at-alpaca).
  The same page's intro says "four types", which conflicts.
- Options order types are market, limit, stop and stop_limit. Stop and
  stop-limit are single-leg only. TIF is day or gtc. Source:
  [options-trading](https://docs.alpaca.markets/docs/options-trading).
  *The design and the first profile draft said market/limit and DAY only;
  both were wrong.*
- Crypto TIF is gtc and ioc only. Source: orders-at-alpaca.
- Fractional trading takes market, limit, stop and stop-limit orders, DAY
  only. Source: [fractional-trading](https://docs.alpaca.markets/docs/fractional-trading).
- Equity price increments: 2 decimals at or above $1.00, 4 below. Source:
  orders-at-alpaca.
- The option stream URL is `wss://stream.data.alpaca.markets/v1beta1/{indicative|opra}`.
  The stream is **msgpack only**; JSON gets error 412. Source:
  [real-time-option-data](https://docs.alpaca.markets/docs/real-time-option-data).
  See the alpacars finding in [ADR-0003](../adr/0003-live-market-data-ingestion.md).

Gaps, because pages returned 404:
- crypto order types (believed market, limit, stop_limit)
- the multi-leg leg limit (believed 4)
- the `client_order_id` max length (believed 128)
- the trading API rate limit (believed 200/min)
- the option tick size ($0.01 or $0.05, penny program)

## Interactive Brokers (TWS API)
Confirmed:
- Order ids start at `nextValidId` and must increase. With several clients, a
  new id must exceed every id seen. Source:
  [order_submission](https://interactivebrokers.github.io/tws-api/order_submission.html),
  a page now marked deprecated in favour of IBKR Campus.

Gaps: IBKR Campus returned 403 and the combo and pacing pages returned 404,
so these are unconfirmed:
- order types and TIFs
- the 50 msg/s pacing limit
- the BAG combo leg limit
- the `orderRef` length
- `outsideRth`
- API fractional shares

## Kraken spot
- Order types are market, limit, iceberg, stop-loss, take-profit,
  stop-loss-limit, take-profit-limit, trailing-stop, trailing-stop-limit and
  settle-position. Source:
  [add-order](https://docs.kraken.com/api/docs/rest-api/add-order).
- TIF is GTC, IOC, GTD or FOK. Post-only is `oflags=post` (limit orders only).
  `cl_ord_id` is a UUID or free text up to 18 chars. `userref` is int32 and
  excludes `cl_ord_id`. Source: add-order.
- Rate limits use a per-pair counter shared across REST, WebSocket and FIX.
  Add Order costs +1. Source:
  [spot-ratelimits](https://docs.kraken.com/api/docs/guides/spot-ratelimits).

  | Tier | Threshold | Decay | Max open orders per pair |
  |---|---|---|---|
  | Starter | 60 | −1/s | 60 |
  | Intermediate | 125 | −2.34/s | 80 |
  | Pro | 180 | −3.75/s | 225 |
- Per pair, AssetPairs returns `tick_size`, `pair_decimals`, `lot_decimals`,
  `ordermin` and `costmin`. Source:
  [get-tradable-asset-pairs](https://docs.kraken.com/api/docs/rest-api/get-tradable-asset-pairs).
