# ADR-0010: Phase 7, a quant toolkit instead of a strategy port

Status: Proposed (autonomous run, 2026-12-11)

## Context
The plan's phase 7 was a port of a private options strategy, to be run
as a decision-only shadow and diffed against its own decisions. The owner
then ruled that their strategies are private: no strategy logic, and no
code derived from their studies, goes into this repository, which is
public. What they asked for instead is that stratwright has every tool
such a strategy needs, with the strategy itself kept outside.

## Decisions
1. **No private strategies, ever.** The port was dropped before it was
   committed. The study-derived strategies and golden tests from
   phases 2, 3 and 6 were removed. Their history was squashed so the
   history holds none of them either. Reference strategies are public
   textbook ones (an SMA cross, the paper exerciser). Tests use seeded
   synthetic data.
2. **`quant` crate: published estimators.**
   - Volatility estimators: close-to-close, Parkinson, Garman-Klass,
     Rogers-Satchell, Yang-Zhang, and RiskMetrics EWMA.
   - Rank and percentile against history (IV rank), and a drawdown tracker.
   - `DailyBars`: daily bars built from intraday bars, regular hours or
     UTC days, including the session in progress.
   - It is pure, f64 in and out. There are no defaults tuned to any
     strategy.
3. **Option chains as data.**
   - `DataRequest::OptionChain(ChainRequest)` and
     `DataPayload::OptionChain(Vec<ChainQuote>)` are in core. Contracts come
     back unregistered; a strategy registers the ones it trades.
   - Live, Alpaca's chain snapshots serve them (indicative feed).
   - In backtests, `sim::ModelChain` serves them: weekly Friday expiries, a
     standard strike grid, BSM with a linear skew, and a half-spread. Bids
     are floored at 0, so every quote is one a venue could show. It also
     quotes the subscribed contracts as the underlying trades, so SimBroker
     can fill them.
   - `options::chain` annotates a chain: mid, spread, IV and Greeks from the
     mid, and time to the 16:00 New York close. The close is computed from
     the US daylight-saving rule, not looked up, so results never depend on
     a tz database. It also picks a contract by delta or by expiry.
4. **Decision records.**
   - `Ctx::decide(key, outcome, fields)` emits `Command::Decision`. The live
     journal keeps it, backtests collect it, and the no-lookahead harness
     compares it. It is never sent to a venue. Non-finite numbers become
     text, so a journal always round-trips.
   - Python strategies get `ctx.decide`.
   - The log format is JSON lines: `ts`, `strategy`, `key`, `outcome` and
     `fields`. Any system can write it, so two implementations of the same
     rules can be compared without either one seeing the other's code.
   - Backtests write `decisions.jsonl`. `stratwright decisions export`
     reads a paper journal. `stratwright decisions diff A B` pairs
     decisions by key, nearest in time within a window, per day (with an
     optional UTC offset). It reports agreement, numeric-field differences
     and the mismatches.
5. **Live option expiries.**
   - Alpaca books expiries, assignments and exercises overnight as account
     activities (`OPEXP`, `OPASN`, `OPEXC`); nothing streams them. The
     adapter polls the last 7 days every 10 minutes and maps them to
     `AccountEvent::OptionExpiry`.
   - Only contracts the process registered count, and none on a blocked
     underlying. The contract closes at zero; an assignment or exercise
     delivers `qty × multiplier` shares at the strike. Alpaca's separate
     `OPTRD` activity for the delivery is not needed.
   - `OptionExpiry` gained `venue_ref`. The engine applies a venue id once:
     the set of applied ids is rebuilt by journal replay, so a restart may
     re-poll safely. It also ignores any expiry whose closing fill does not
     close the position held (nothing held, the wrong side, or more than
     held): that is someone else's position on a shared account.
6. **User strategies on paper and live: a registry.**
   - Paper configs take `[[strategy]]` tables, built by the factory their
     `kind` names. The built-in kind is `sma_cross`.
   - The CLI is also a library (`stratwright_cli::main_with(registry)`), so
     a private program adds its kinds and runs the whole command line, with
     its safety rails, without its code living here.
   - Replay, shadow and decision export rebuild strategies from the config,
     so they run in the same program.
   - A `[[strategy]]` table that changed means a restart, not a hot reload.
7. **Dry run.**
   - `paper --dry-run` takes market data from Alpaca, and SimBroker fills
     the orders in-process (QuoteTouch, Alpaca's fees). The adapter is
     never asked to trade; its order reports go nowhere.
   - Market data is polled over REST every 5 s (latest quotes, each new
     minute bar once), not streamed. Alpaca allows one market-data stream
     per key: the first live run got `406 connection limit exceeded`
     because the soak held the crypto stream. Polling lets a dry run sit
     beside any session on the same keys. The adapter now logs the error
     that ends a stream; it used to drop it.
   - The journal is `<journal>.dry.jsonl`, so a dry run never resumes, and
     is never replayed as, a real session. `replay`, `shadow` and
     `decisions export` take `--dry-run`.
   - Because no order can reach the account, a dry run may follow blocked
     symbols. A real paper session still refuses them at startup, now
     checked across every instrument, options included.
   - To make this possible, `SimVenue` moved from the conformance kit into
     `live`, and `Venue` gained `observe(ts, event)`. The runtime shows each
     market input to the venue just before stepping it; real venues ignore
     it.

## Consequences
- Running a private strategy next to another bot comes down to three
  steps:
  1. Implement it in a private crate and register its kind.
  2. Run `paper --dry-run` on the bot's symbols.
  3. Export the decisions and diff them against the bot's own log,
     converted to the JSON-lines format.
- Options end-to-end coverage is no longer a golden test against a
  study. It is the expiry test plus a chain test (request, pick by delta,
  buy, settle), with an A/B that removes the provider's quotes.
- A dry run sees quotes 5 s apart and bars up to a few seconds late:
  fine for decisions on minute bars, too coarse for anything that reacts
  to the book.
- Core changed: `DataRequest`, `DataPayload`, `Command` and
  `AccountEvent::OptionExpiry`. Journals written before this phase still
  read, apart from `OptionExpiry` records, which no paper journal has.
