# Alpaca feed message rates

> `XYZ` below stands for one ETF whose ticker is not published here.

**Status: pending a market-hours run** (US open is 09:30 ET = 21:30 ICT). Run
~30 minutes spanning the open or the close:

```sh
cd spikes/alpaca-probe
APCA_API_KEY_ID=… APCA_API_SECRET_KEY=… cargo run --release -- feed-rates --minutes 30
# defaults: --stocks XYZ,QQQ,SPY --stock-feed iex --crypto BTC/USD,ETH/USD
#           --options-underlying XYZ --options 20 --options-feed indicative
# add --stock-feed sip / --options-feed opra if your plan includes them
# add --alpacars-default-option-url once to confirm the alpacars option-stream bug (ADR-0003)
```

Callbacks only bump atomics (the ADR-0003 rule); a 1 s sampler reports total,
mean, p50, p99 and max messages per second per channel, the busiest second,
and peak quotes per second per stock symbol.

Expected caveat: the option stream may fail to connect or authenticate, because
alpacars sends no msgpack header (ADR-0003). That failure is itself the
confirmation; option rates then wait for the alpacars fix.

## Results

_(paste probe output here)_

## Channel sizing (to fill from results)

| Channel | Rule (design) | Proposed capacity |
|---|---|---|
| Quotes | per-symbol conflation slot | n/a (one slot per symbol) |
| Bars, trades | bounded mpsc, counted, latches `data_gap` | ≥ 10 × p99/s × 1 s of headroom |
| Order updates | bounded mpsc, never dropped | ≥ open-order cap × 4 |
