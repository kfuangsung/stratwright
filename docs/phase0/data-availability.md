# Alpaca data availability

> `XYZ` below stands for one ETF whose ticker is not published here.

**Status: measured 10 Dec 2026** with paper keys (data endpoints only), by
`scripts/paper-env.sh spikes/alpaca-probe/target/release/alpaca-probe options-history`.

## Findings

- **No historical option quotes.** `/v1beta1/options/quotes` returns 404 for
  every contract tried. The options sim (phase 3) prices fills from bars and
  trades plus a **modelled spread**, as the design planned for this case.
- **Option bars and trades start in January 2024.** The Jan 2023 SPY put has
  none. The first bar for every later contract is 2024-01-18 or after (inside
  the requested 400-day window), so options backtests start in 2024.
- **Stocks:** SIP goes back to Dec 2015 (trades) and Jan 2016 (bars, quotes).
  IEX goes back to Nov 2018 for bars and trades, and to Jul 2020 for quotes.
  Free plans may query SIP history only up to 15 minutes ago, which is fine
  for backtests.
- **Crypto (`us`):** bars and trades from Jan 2021; quotes only from Mar 2023.

## Raw probe output

## Earliest record per data kind

| Asset | Kind | Feed | HTTP | Earliest record | Note |
|---|---|---|---|---|---|
| SPY | bars 1Day | iex | 200 | 2018-11-01T04:00:00Z |  |
| SPY | trades | iex | 200 | 2018-11-01T13:30:00.0348Z |  |
| SPY | quotes | iex | 200 | 2020-07-27T13:30:02.377141504Z |  |
| SPY | bars 1Day | sip | 200 | 2016-01-04T05:00:00Z |  |
| SPY | trades | sip | 200 | 2015-12-01T14:30:00.1618Z |  |
| SPY | quotes | sip | 200 | 2016-01-04T09:00:00.02Z |  |
| BTC/USD | bars 1Day | us | 200 | 2021-01-01T00:00:00Z |  |
| BTC/USD | trades | us | 200 | 2021-01-01T06:00:00.959Z |  |
| BTC/USD | quotes | us | 200 | 2023-03-08T09:42:20.244941377Z |  |

## Option contracts: last 30 days before expiry

| Contract | Expiry | First bar (from expiry − 400d) | 1Day bars | Trades | Quotes HTTP | Quotes | Note |
|---|---|---|---|---|---|---|---|
| SPY230120P00380000 | 2023-01-20 | none | 0 | 0 | 404 | 0 | quotes: Not Found |
| SPY240119P00470000 | 2024-01-19 | 2024-01-18T05:00:00Z | 2 | 3265 | 404 | 0 | quotes: Not Found |
| SPY240315P00500000 | 2024-03-15 | 2024-01-19T05:00:00Z | 22 | 10000+ | 404 | 0 | quotes: Not Found |
| XYZ240621P00060000 | 2024-06-21 | 2024-01-18T05:00:00Z | 22 | 2427 | 404 | 0 | quotes: Not Found |
| SPY250620P00580000 | 2025-06-20 | 2024-05-20T04:00:00Z | 21 | 10000+ | 404 | 0 | quotes: Not Found |
| XYZ250620P00070000 | 2025-06-20 | 2024-05-20T04:00:00Z | 21 | 8564 | 404 | 0 | quotes: Not Found |

`N+` means the first page was full (more pages exist).
