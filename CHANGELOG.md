# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before
1.0, minor versions may break APIs and config formats.

## [Unreleased]

### Changed

- **Releases are for Linux x86_64 only**, from 0.3.0 on: no more macOS CLI
  or wheels. GitHub's macOS runners were too scarce to build 0.3.0. On
  macOS, build from source.

## [0.3.0] - 2026-12-25

Fixes found by running bots for days on Alpaca paper. In short:

- **Option orders can be replaced more than once on Alpaca.** Confirmed on
  the paper account: one order replaced six times in a row.
- **A journal resumes after an upgrade** that only words the engine's own
  log lines differently.
- **Less noise.** Another bot's orders on the same account stay out of the
  journal, and an order that ends during an account check no longer logs a
  false error.
- **A session's last line says what its account checks found.**

Before 1.0, minor versions may break: `AdapterConfig` and `ReplayReport`
literals need a new field each, and `DataError` converts from newer arrow
and parquet errors. Journals and snapshots from 0.2.0 resume as before.

### Added

- **`AlpacaHistory::with_urls`**: the history source against other hosts
  (a mock or a proxy), as `AdapterConfig`'s URLs do for the venue.
- **`AdapterConfig::data_stream_url`**: the market-data streams against
  another host, each stream at its own path under it (`/stocks`,
  `/crypto`, `/options`). **Breaking:** `AdapterConfig` literals need
  `data_stream_url` (`None` keeps Alpaca's).

### Changed

- **A session's last line says what its account checks found**: how many
  reconciliations ran, and the unexpected open orders, missing orders and
  position mismatches they counted (`Summary::reconcile`). `paper` and
  `live` print it, dry runs included, and send it to the notifier. The
  rest of the line is unchanged.
- **Another bot's orders on the same account no longer fill the journal and
  the log.** The live runner journaled every report on an order it does
  not hold, and the engine warned of each. Such reports are now dropped
  before the journal: the first of a session is logged, and
  `Summary::foreign_order_events` counts them (`Stats::unknown_order_events`
  no longer grows in a live session). Older journals replay unchanged.
- **Mutation testing on GitHub's runners**: a hand-started `Mutants`
  workflow runs `cargo mutants` on a package (optionally one file or a
  name regex), split across up to 16 runners, and lists what no test
  caught in the run's summary.
- **Dependencies.** arrow-array, arrow-schema and parquet 57 → 60,
  rand_core and rand_chacha 0.9 → 0.10, base64 0.22 → 0.23. The MSRV
  stays 1.89. The engine's id stream is unchanged (a test now pins it),
  so journals and snapshots from 0.2.0 resume as before. `DataError`'s
  `From` impls take arrow 60's `ArrowError` and parquet 60's
  `ParquetError`.

### Fixed

- **A journal resumes and replays across versions that word the engine's
  own log lines differently.** Such a line counted as a mismatch, so a bot
  could not restart on its journal after an upgrade (0.2.0 refused every
  0.1.0 journal holding a config change: "risk limits changed" had
  gained `band_max_age`). `ReplayReport::first_log_mismatch` now holds
  the first such difference, `stratwright replay` and the start's log
  mention it, and only orders, requests, decisions and strategies' own
  logs must match. **Breaking:** `ReplayReport` literals need the new
  field.
- **Alpaca: an option order could be replaced only once.** The paper
  account's stream reports such an order as `replaced` but says nothing
  of its replacement, which the engine then held as pending and refused
  to replace again. The adapter now accepts the replacement when it
  reports the old order `Replaced`, unless something was already reported
  on it. No API or journal format change.
- **A false error when an order ended during a reconciliation.** The
  venue's answer still listed the order, so the live runner took it for an
  orphan and asked about it at once; its history came again and the engine
  logged "order is already terminal: Accepted". An orphan is now asked
  about when two reconciliations in a row list it, as a missing order
  already was.

## [0.2.0] - 2026-12-21

Work toward running a strategy for days on a paper or live account,
unattended. In short:

- **Live operation.** Unattended live starts under a person's recorded
  consent (ADR-0012), caps a deployment sizes (ADR-0013), and
  `stratwright check` to vet a config before a start.
- **Journals.** Checkpoints and engine snapshots, archives, reads in
  bounded memory on restart, and `journal::records_from` for programs that
  tail a journal.
- **Starting from an account.** `[[adopt]]` rules take positions another
  program opened. Dry runs start from the real account, or from a
  recorded account and saved strategy states.
- **Strategies.** The built-in strategies save and load their state, and
  `[[strategy]]` tables reload without a restart.
- **Orders and risk.** Open and close intents, account requests, paper
  caps an operator can raise, and reducing closes that pass the caps
  and automatic halts (never the kill switch).
- **Options.** Venue quotes in backtests and dry runs, option chain
  replies in the market cache, and quotes requests past 100 contracts.

Before 1.0, minor versions may break: several APIs and record formats
changed, each marked **Breaking:** below.

### Added

- **Live caps a deployment sizes** (ADR-0013). `SW_LIVE_CAPS`, with
  `SW_PAPER_CAPS`'s syntax, raises a live journal's hard caps at its first
  start.
  - The banner shows them, and the phrase becomes `TRADE LIVE <account>
    WITH <caps>`.
  - The journal keeps them in its `.caps` file, marked `live:`. Every
    later start, unattended ones included, must agree.
  - A live start still refuses a journal that ran under raised paper caps.
    Paper and dry runs refuse one a live session began.
  - `check --live` reports them. Unset, nothing changes.

- **Unattended live starts** (ADR-0012), for a supervisor that restarts
  the process after a crash or on a schedule.
  - `live CONFIG --live --allow-unattended` is attended as before. Once the
    phrase is typed, it writes `<journal>.live-consent` (0600), consenting
    to unattended starts of that journal on that account.
  - `live CONFIG --live --unattended` then needs no terminal. It only
    resumes a journal that began, under a consent naming that journal and
    the account the keys reach (checked before the adapter is built).
  - The config must be the one the journal runs, or the one consented to.
    A `[[strategy]]` key a registry lets differ is the exception
    (`Registry::with_unattended_keys`): data another program refreshes,
    sent as a reload would send it.
  - It is refused if the journal's last session ended under the kill
    switch. An automatic halt resumes in force.
  - Each unattended start shows a banner, notifies, and journals a note.
  - `check CONFIG --live --unattended` runs the same checks, except the
    account and the kill switch.
  - API: `LiveConfig::keep_kill_switch`, `LiveError::Refused`,
    `archive::config_history` (a journal's config changes across its
    archives), `stratwright_cli::consent_path` (where a journal's consent
    is kept, for a monitor).

- **The session clock on the status page.** `<journal>.status.json` now
  has a `session` object: `phase` ("open" or "closed"), `open`,
  `closes_at`, `next_open`, `clock_at` (the last successful read of
  Alpaca's clock, by this machine's time) and `failing_since`. A monitor
  can then tell a shut market from a clock nobody can read. Until the
  clock reads, no session is announced, so nothing that waits for an open
  trades, and nothing else says so. Alpaca's adapter logs one warning
  when its clock has failed for 10 minutes (which notifies), and a note
  when it reads again. API: `AlpacaVenue::{session_clock, on_note,
  warn_clock_after}`, `SessionClock`, `CLOCK_WARN_AFTER`.
- **The Prometheus textfile** (`<journal>.prom`) also has every time in
  the status, as `stratwright_<key>_seconds` (Unix), and an object's
  numbers as `stratwright_<object>_<key>`: for example
  `stratwright_last_step_seconds`, `stratwright_session_open` and
  `stratwright_session_clock_at_seconds`.
- **Seeded strategy states** (`paper|live [--dry-run] CONFIG --seed-state
  FILE`, and `check CONFIG --seed-state FILE`). On a journal's first
  start, strategies start from states given in FILE: a JSON object from a
  strategy, by id (`"1"`) or name, to the text its `load` takes. That's for
  a cutover from another program, or a new journal after a change that a
  replay can't cross, when strategies keep risk inputs only the old run
  knows. Each state is loaded before the engine starts (so `on_start` sees
  it) and before anything is adopted. It is journaled in that first
  `Start` (`seeded`), so a replay or restart takes it from there and never
  reads the file again. With `--seed-account`, a dry run rehearses the
  whole cutover. Refused, before keys are read or anything is written:
  - a key that names no strategy, or a name two strategies share;
  - a strategy that saves no state;
  - a state its strategy doesn't take: its `load` panics, it reports a
    `load_error`, or it then saves nothing.

  A journal that began from the same states treats the flag as done (a
  restart can keep it); one that began from other states, or none,
  refuses it.
- **`Engine::seed_state(id, state)`** and **`Strategy::load_error()`**.
  `seed_state` loads a strategy's state before the engine first starts;
  `load_error` (default `None`) lets a strategy say why a load didn't
  take. `LiveConfig::seed_state` and `journal::Seeded` carry them through
  the runtime.
- **`stratwright check CONFIG [--dry-run | --live]`** checks a config as
  a start would, without starting. It runs the registry's check, the
  config, every strategy's factory and the exercisers' checks, the caps,
  the blocked symbols (not for a dry run), and, on a journal that began,
  what only a new journal can change. It reads no keys, opens no socket
  and writes nothing. It reports each strategy in id order with what it
  trades, the caps and limits in force, and whether the journal began; if
  it did, it says what in the file differs from the config it began with
  (the settings a start sends that change something). A refusal exits 1
  with the start's own message. A program that adds strategy kinds
  through `main_with` gets it as is.
- **`journal::records_from(path, offset, index)`**: reads a journal from
  a record in the middle, without reading what comes before it, so a
  reader that tails a journal resumes where it stopped. It resumes from
  `Records::valid()` and the new `Records::index()`. A partly written last
  line is not read, and the place stays at its start until the line is
  complete. An offset past the end or in the middle of a line, or record
  0 anywhere but offset 0, is an `InvalidInput` error. The check reads one
  byte.
- **`[[strategy]]` tables reload.** Each registry strategy's table reaches
  it as a config event targeted at it: the whole table as TOML, keys
  sorted, values as typed, `kind` included. It goes out at every start
  on an existing journal, as the limits and exercisers do (an unchanged
  table gives identical text), and on a reload for each table that
  changed. The text stays the same if toml's `preserve_order` is on
  (CI tests both). Before, any change to a table needed a new journal. A
  table its kind's factory would refuse is refused on reload as at a
  start. Changing the number of tables, or a table's `kind`, still needs
  a restart or a new journal. **Breaking:** registry strategies now
  receive these config events (the built-in ones ignore them).
- **`Registry::with_check`**: a check on the whole config text, run
  before a paper, dry-run or live session starts and before each reload
  is sent. An error refuses the start or the reload. It is for rules
  across tables that no one table's factory can see.
- **Seeded dry runs** (`paper --dry-run --seed-account FILE`). On the dry
  journal's first start, a dry run adopts from a recorded account instead
  of the real one, by the same `[[adopt]]` rules and refusals, and takes
  that account's cash in place of `budget_usd`. The startup note shows
  both when they differ. The file is an account reply as JSON (decimals
  as text): `cash`, plus `positions` with `id`, `qty` and
  `avg_entry_price`. The first `Start` records the adoptions and the cash
  (`Record::Start.cash`), so a restart or a replay never reads the file
  again, and a journal that already began ignores it. `paper` and `live`
  refuse it. Underneath: `DryRun::with_seed_account`,
  `LiveConfig::adopt_cash` and `Engine::set_cash` (only on a fresh engine,
  before any adoption). An `AccountSnapshot` may now leave out empty
  `positions` and `orders`. **Breaking:** `Record::Start` literals need
  `cash`, and `paper::live_config` and `paper::dry_run` take one more
  argument.
- **The built-in strategies save their state.** `SmaCross` saves its
  averages, running sums included, and whether it is long. The exerciser
  saves where it is in its cycle, what it knows of the session, and the
  settings a reload may have changed. Their journals now get
  checkpoints, a restart resumes from the latest, and `journal archive`
  can cut them. Each state carries a format version. A state the build
  cannot read makes the restore panic, naming the strategy, rather than
  carry on without it. A `SmaCross` whose average overflowed (past 1e308,
  which JSON cannot hold) saves nothing, so no checkpoint is written.
- **Indicators serialize** (engine feature `serde`). `Sma`, `Ema`,
  `RollingStd`, `Rsi` and `Atr` derive `Serialize`, `Deserialize` and
  `PartialEq`, whole, running sums included. A strategy can keep them in
  its saved state, and restored they go on bit for bit.
- **Per-kind data timeouts.** `LiveConfig.data_timeouts: DataTimeouts`
  holds one limit each for bars, quotes, option chains and the account,
  with `DataTimeouts::all(limit)` and `of(&request)`. A timed-out request
  is answered with an error that names its kind and limit, for example
  `option chain request timed out after 60s`. The adoption account read
  at a journal's first start uses the account limit. Paper configs take
  `[data_timeouts]` with `bars_seconds`, `quotes_seconds`,
  `option_chain_seconds` and `account_seconds` (more than zero; a change
  needs a restart). **Breaking:** this replaces `LiveConfig.data_timeout`.
- **`SessionEvent.opens_at`**: an `Open` carries the session's scheduled
  open as well as its close, also when it is announced late by a process
  started mid-session, whose event time is then the start. Alpaca takes
  it from the clock's next open, or from that day's calendar when started
  mid-session or after sleeping through a session; if the calendar cannot
  be read, the `Open` still comes, without it. Backtests set it from the
  stored calendar. Python events have `opens_at` too. Journals are
  unchanged: the field is written only when set. **Breaking:**
  `SessionEvent` literals need `opens_at` (`SessionEvent::new` sets
  `None`). `AlpacaVenue::spawn_sessions` starts the session events alone.
- **Per-request bar adjustment.** `DataRequest::Bars` takes
  `adjustment: Option<Adjustment>`. With `Some(Raw | Split | All)` a
  strategy chooses per request, for example split-adjusted history for a
  signal while trading at raw prices. With `None` the venue's configured
  default applies, as before. Alpaca honours it for equity bars; crypto
  bars are as traded whatever is asked. A backtest's store reads that
  adjustment's files, and says so when they were never downloaded.
  `Adjustment` moves to `stratwright_core`, and `stratwright_data`
  re-exports it. Journals are unchanged: the field is written only when
  set. **Breaking:** literals of `DataRequest::Bars` need
  `adjustment: None` for today's behaviour.
- **Journal archives** (`stratwright journal archive <config> [--dry-run]`;
  `stratwright_live::archive`). This cuts a cleanly stopped journal at its
  latest checkpoint. The records up to and including that checkpoint are
  copied byte for byte to `<stem>.<n>.jsonl` beside it. The journal is then
  replaced atomically with a `Record::Link` to that file, followed by the
  checkpoint and anything after it. The link records the file's SHA-256,
  record count, seed and build target.
  - A restart restores from that checkpoint and never reads the archive.
  - Before changing anything, `archive::verify` checks that this build
    restores the checkpoint and replays what follows to the journaled
    commands and state.
  - `archive::plan` refuses a journal that crashed, is running or has a
    torn tail.
  - `archive::archive` refuses if the journal changed since it was planned.
    It also refuses an unrelated file in the archive's place. It takes over
    an identical one, as left by an attempt that crashed.
  - `replay`, `shadow` and `decisions export` follow the links back
    (`archive::read_chain`). They check each archive's hash and read the
    whole history, record for record.
  - Archiving again extends the chain.
- **The price band's age limit** (`RiskLimits::band_max_age`, default
  60 s; config `band_max_age=<seconds|none>`; paper
  `[limits] band_max_age_seconds`). The market cache now records when it
  got each quote and trade (`MarketCache::quote_at`, `touch_since`,
  `mark_since`). A quote from a data reply is timed by when the venue took
  it, but never later than it arrived. The band measures only from a
  quote, trade or bar no older than the limit. An older one counts as no
  price, so the order passes, as it does with no quote. Before, a quote
  from a one-off request stayed in the cache unchanged, and weeks later it
  could refuse a good price (or pass a bad one). Marks, notional caps and
  the cash check still take the latest price of any age. State saved
  before this change restores unchanged. Its quotes have no time, so the
  band treats them as too old whenever an age limit is set.
- **Option chain replies update the market cache.** A chain's quotes for
  contracts already registered are cached with their times, the same way
  `Quotes` replies are. Marks and the band follow the chain's prices.
- **Reconciler grace for option activity** (`LiveConfig::reconcile_grace`,
  default 5 minutes). Venues book option expiries, assignments and
  exercises overnight, so positions change before the activity is
  reported. A position mismatch on an option, or on the shares of an
  underlying the engine holds options on, now halts only once it has
  lasted the grace window, as well as the usual two runs. Until then,
  every reconciliation asks the venue to look for account activity at
  once (`Venue::poll_activity`, which is a no-op by default). Alpaca's
  10-minute option-activity poll wakes early, and its expiry and
  assignment events arrive as usual. Other mismatches halt as before.
  `Counts::graced` counts mismatches held back.
  `AlpacaVenue::spawn_option_activities` starts that poll alone.
- **Venue quotes in dry runs** (`DryRun::spawn_venue_quotes`), the live
  twin of `DataProvider::venue_quotes`. Every 5 s, `paper --dry-run`
  asks the real venue for quotes for the symbols its in-process venue
  works an order on or holds that the session does not subscribe to
  (`SimVenue::interest`). The quotes go to that venue only, for its
  fills, marks and account replies, and never to strategies or the
  journal. A request-driven strategy's orders now fill in a dry run, and
  adopted positions have marks. Quotes that aren't two-sided are dropped,
  as the adapter's polled market data drops them.
  `DryRun::poll_venue_quotes` polls once, and `DryRun::venue_quotes()`
  counts.
- **Dry runs start from the real account.** A `--dry-run` with
  `[[adopt]]` rules reads the account (only reads it), and on its
  journal's first start its in-process venue takes the positions they
  adopt. A restart starts that venue from the replayed books. Before, it
  came back with the budget and no positions, so its account replies and
  reconciliation disagreed with the engine. The hooks are
  `Venue::adoption_account` and `Venue::seed`, which are no-ops for a real
  venue, plus `SimBroker::seed`. A venue that cannot take the books
  refuses the start (`LiveError::Seed`) with nothing journaled. The first
  start's `Start` record is now written after its adoptions are booked.
- **Venue quotes in backtests** (`DataProvider::venue_quotes`). A
  strategy that never subscribes, reading quotes only through requests,
  can now trade in a backtest as it does live. Once per feed event the
  provider is asked for quotes for the symbols the venue has an interest
  in that no strategy subscribes to: those with a working order (combo
  legs included), an order on its way, or a position. That set is
  `SimBroker::interest`. The quotes reach the simulated venue only, for
  its fills, marks and account replies. Strategies never see them, and
  neither does the engine's quote cache, just as live. The default
  provider is never asked, and the set is built only when it holds such a
  symbol, so a backtest without venue quotes runs as fast as before.
  `Backtest::venue_quotes()` counts them.
- **Streaming journal reads.** `journal::records` reads a journal one
  record at a time, each with its byte offset. `journal::resume_path`
  resumes from a journal file in bounded memory, however long the
  journal: one pass shows every record to an observer and notes the
  latest checkpoint, keeping what follows it while it fits in
  `journal::KEEP` (16 MiB) and reading it again from the checkpoint's
  offset if it doesn't. A replay from the start (no checkpoint, or one
  that can't be restored) streams too. It replays exactly as `resume`
  does on the records read whole.
- **Adopting positions the account already holds.** When a journal first
  starts, `[[adopt]]` rules in a paper config (`LiveConfig::adopt`) take
  positions another program opened into the books of the strategy each
  rule names. They are booked at the venue's average entry price, with no
  cash moving and no event to strategies, so each strategy sees them from
  `on_start`. A rule names a `root` (an equity's ticker or an option's
  underlying), an `asset` (`equity` or `option`), a `direction` (`long` or
  `short`), for options optionally a `right` (`call` or `put`), and a
  `strategy`. Example: `examples/paper/sma-adopt.toml`.
  - Positions on a rule's root must each match exactly one rule. Otherwise
    the start is refused, naming every problem, and nothing is journaled.
    It is also refused for an open order on a rule's root, for a position
    there that the venue reported but that could not be read, for a
    missing average entry price, for a market value that implies a
    multiplier other than the contract's, and when the account cannot be
    read in `data_timeout`. Positions on other roots are left alone.
  - The adoptions are journaled in the journal's first `Record::Start`
    (`adopted`; older journals read unchanged). Replays book them again
    without a venue. No restart asks again: not a clean restart, a resume
    after a crash, or a checkpoint restore. `Summary::adopted` and a log
    line report them.
  - A dry run reads its own in-process account, which starts empty, so it
    adopts nothing.
  - Building blocks: `adopt::plan` (rules and an `AccountSnapshot` give
    `Adoption`s or every reason not to), `Engine::adopt` (before the
    first start only; a new contract is registered with the venue), and
    `Ledger::adopt`.
- **Journal checkpoints.** The live runtime journals the engine's whole
  state (`Record::Checkpoint`: an `EngineSnapshot` as JSON text, with its
  SHA-256). It writes one once `LiveConfig::checkpoint_every` (default
  15 minutes of engine time) has passed, at the next input, and one at
  every clean stop. It writes them only when every strategy saves its
  state. A strategy that declines (`save()` returns `None`, say mid-task)
  is asked again at each input until it saves.
  `Engine::restorable_snapshot()` makes declining cheap: it asks the
  strategies first and copies nothing else when one declines.
  - A restart restores the latest checkpoint and replays only the records
    after it (`journal::resume`). `Summary::restored_from` and a log line
    say so.
  - If that checkpoint cannot be restored (damaged, from another version,
    a strategy saved nothing), the restart replays the whole journal.
    `Summary::checkpoint_skipped` and a warning say why.
  - `journal::replay` checks each checkpoint against the state it
    rebuilt. `journal::replay_from` begins at any checkpoint.
  - `stratwright replay` reports the checkpoints.
    `--verify-checkpoints` restores from each one and requires the same
    commands and the same end state as the replay from the start.
  - `Strategy::save` and `load` document what restoring needs.
- **Engine snapshots.** `Engine::snapshot()` returns the engine's whole
  decision state between two steps: the books, every order, the
  instruments, the market cache, pending timers, subscriptions and data
  requests, the id generator's position, the halt, the risk limits, and
  each strategy's `Strategy::save()`. `Engine::restore(snapshot)` puts a
  freshly built engine (same strategies, same seed) into that state, and
  hands each strategy its state through `load()`. It refuses a snapshot in
  which any strategy saved `None`. `EngineSnapshot` serializes with the
  engine's new `serde` feature. `Ledger`, `Position`, `Order`,
  `OrderStatus` and `Instruments` serialize with core's.
- `ChainQuote::tradable`: whether the venue takes orders in the
  contract, from Alpaca's contract list (`None` when it leaves the flag
  out). It is journaled only when present. `stratwright_alpaca::map`'s
  `open_interest` is now `contract_info`, which returns both facts, and
  a failed contract list now reads `contract list: …`.
- **`Backtest::until(ts)`** ends a run once the next item (market data,
  a report or reply, a timer, a command reaching the venue) is after
  `ts`, and still stops the strategies. Before this, a strategy with a
  repeating timer kept a backtest going forever. Config backtests (CLI,
  Python, sweeps and walk-forward folds) end at the config's `end` date,
  or the fold's end, exclusive.
- **Option chains carry the source's IV, Greeks, open interest and quote
  time.** `ChainQuote` gains `ts`, `iv`, `greeks` (`ChainGreeks`) and
  `open_interest`, each `None` when the source reports nothing.
  - Live (Alpaca): IV and Greeks from the option snapshots, open interest
    from the trading API's contract list, fetched alongside them and
    paged. If either call fails, the whole chain is refused, never
    answered with fields missing. Alpaca's per-point vega and rho and
    per-day theta are rescaled to `bsm::Greeks` units (per 1.00 of vol,
    per year, per 1.00 of rate).
  - Backtests (`ModelChain`): the model's volatility and its
    Black-Scholes Greeks, the time of asking, and no open interest.
- **`Quotes` replies carry the venue's quote time.** `DataPayload::Quotes`
  holds `QuoteAt { quote, ts }`, with `QuoteAt::age_secs`. Live, `ts` is
  Alpaca's quote time; in backtests, when SimBroker received the quote.
- `bsm::Greeks::rho`, `ChainQuote::new` and `ChainQuote::mid`.
- **Paper caps an operator can raise.** `SW_PAPER_CAPS`, for example
  `order=2000,position=60000,open_orders=20,daily_loss=1000`, raises the
  hard caps for a `paper` or `--dry-run` journal. Keys left out keep the
  default.
  - `[limits]` can still only tighten below the caps.
  - The journal keeps the caps it began with, in a `.caps` file beside
    it. A later session that sets different caps is refused, and replays
    build under the saved caps.
  - Each session prints the caps it runs under and journals them as a
    comment-only config change.
  - `live` never reads the variable, and it refuses a journal that ran
    under raised caps. The public defaults are unchanged.
- **Covered closes skip the Alpaca guard's notional cap.** A close is
  checked against the account's live position (one lookup per close or
  replace). If the position is on the side the close reduces, and its
  `qty_available` plus what a replaced order already held covers the
  quantity, the close skips the per-order notional cap. Blocked roots and
  the position intent's side are still checked. Anything else, including
  any doubt (no position, a failed lookup), is held to the cap. The guard
  also now refuses a position intent that disagrees with the side.
- **Automatic halts let closes out; the kill switch does not.** Halts
  have a kind (`HaltKind`):
  - `Automatic`: the daily loss limit, a dead feed, a reconcile mismatch,
    the watchdog, and the engine's own halts (an overfill, an
    internal-event runaway). New orders are refused, except closes that
    pass the reduce-only check and their replaces.
  - `Operator`: the kill switch. Nothing new goes out, closes included.
    An automatic halt never softens it.

  `Engine::halt_automatic`, `Engine::halt_kind`, `Handles::halt_automatic`
  and `Control::AutoHalt` are new. `Engine::halt` and `Handles::kill` stay
  the operator's. Journals record `AutoHalt` inputs; older journals replay
  their halts as they ran.
- **Reducing closes skip the caps.** A close that passes the reduce-only
  check, and its replaces, skips the notional caps, price band,
  open-order counts, cash check and reference-price need, halted or not.
  The capability, intent and opposing-order checks still apply, and so
  does the Alpaca paper guard.
- `paper`: `[limits] price_band` takes a fraction or `"none"`, and
  reloads live. `Engine::risk` shows the limits in force.
- **Open and close intents.** `OrderIntent::position_intent` and
  `ComboLeg::position_intent` (`PositionIntent`: buy/sell to open/close)
  say whether an order opens or closes. `OrderIntent::with_position_intent`
  sets the side to match.
  - The risk gate refuses an intent that names the other side. It also
    refuses a close larger than the account's position, with the open
    orders on its side counted as filled. That position is the most any of
    three views gives:
    - the engine's own fills;
    - the venue's latest `Account` reply;
    - that reply moved by the engine's fills since.

    So a position the engine never traded (an earlier program's, an
    assignment) can be closed once the strategy has asked for the account,
    and a fill racing the reply never makes a close look too big. The
    venue keeps the final say. The strategy's own position is not checked:
    closing what another strategy opened shows in `Engine::conflicts`.
  - A replace does not count the order it replaces, so an exit stepped by
    replaces is checked once, at its new size. An order whose replace is
    unconfirmed and its replacement count once, as the larger.
  - Alpaca gets `position_intent` on option orders and multi-leg legs.
    Equity and crypto orders keep their plain shape.
  - SimBroker refuses, as Alpaca does, a close its books cannot cover, and
    refuses a replace that would leave such a close (the old order stays).
  - Python: `Ctx.submit(..., position_intent="sell_to_close")`.
  - Journals from before the field read back without an intent, unchanged.
- **Account requests.** `DataRequest::Account` is answered with
  `DataPayload::Account(AccountSnapshot)`, the venue's own view of the
  whole account:
  - balances: cash, equity, last equity, buying power, options buying
    power and maintenance margin;
  - `as_of`, when the answer was taken;
  - every position (`AccountPosition`): instrument, registered symbol,
    signed quantity, quantity available, average entry, current price,
    market value, unrealized P&L and unrealized P&L as a fraction of cost;
  - every open order (`AccountOrder`): venue id, client id (and ours,
    when it is ours), instrument, side, open/close intent
    (`PositionIntent`), quantity, filled quantity, limit and the venue's
    status (`VenueOrderStatus`, whose `is_working` holds only for pending
    new, new, accepted and partially filled). A combo is listed as its
    legs.
  - `unmodelled` (`UnmodelledEntry`): every position or open order the
    venue reported that could not be read as a modelled instrument
    (unparseable symbol, unmodelled asset class, unreadable quantity or
    side), with the venue's symbol unchanged and the reason. Nothing is
    dropped silently, so a strategy can fail closed on these.
  
  A figure the venue does not give is `None`, never zero.
  - Live (Alpaca): the account, positions and open orders, fetched
    together. A failure of any of them refuses the answer, and so do 500
    or more open orders, since one page might not hold them all. Quantities
    are signed by the position's side. Alpaca puts no time on these, so
    `as_of` is this machine's clock when the replies arrived.
  - Backtests: SimBroker now keeps its own books (`SimBroker::book`), fed
    the same fills and account events it reports, and answers from them as
    a cash account:
    - open buys hold buying power; short puts also hold their strike ×
      multiplier from options buying power;
    - a position with no quote, trade or bar to mark it has no price,
      value or P&L, and equity counts it at cost;
    - `last_equity` is taken at each close; maintenance margin is not
      modelled;
    - orders still in flight read as pending (new, replace or cancel);
    - the books start with the engine's cash.
  - `paper --dry-run` answers it from the in-process venue, which starts
    with the configured budget, not from the real account.
- **Journals record the platform that wrote them.** `Record::Start` gains
  `target` (`journal::build_target()`, e.g. `x86_64-linux-gnu`), and
  replay refuses a journal written on another target, in any session:
  libm's `exp`, `ln` and `powf` round differently across C libraries.
  Journals from before this have no target and still replay.

### Changed

- `EngineError` has a `SeedState` variant, and `Record::Start` a
  `seeded` field (omitted when empty, so older journals read as before).
- An option chain request now waits up to 60 s for its answer, not 15 s:
  on Alpaca it takes the snapshots and the contract list (open interest),
  page by page. Other data requests keep 15 s.
- **Backtest reports value a one-sided book.** A position with no mark is
  valued at what closing it would take, first by the venue's quote and then
  by the engine's: a long at the bid (zero with no bid), a short at the ask
  (`Quote::close_price`, `SimBroker::close_mark`). Before, its sample was
  NaN, and so was the whole run's drawdown. This is the case of a
  far-from-the-money option with no bid left to expire. It is only a last
  fallback after every mark, so a sample that was finite before is
  unchanged. A short with no ask is still unknown. Account replies still
  fall back to average cost.
- **The engine forgets closed orders after a day.** A filled, cancelled,
  rejected, expired or replaced order leaves the books once its last
  update is `EngineConfig::forget_closed_after` old (default 24 hours;
  `None` keeps every order). Until then `order()` finds it and a late fill
  on it is booked; a late fill restarts the window. Before this, every
  checkpoint carried every order ever placed, so checkpoints grew with
  history and journals roughly quadratically. On a synthetic 17-day
  journal with 1,500 filled orders, the last checkpoint is 39 KB instead
  of 661 KB, the journal 294 MB instead of 782 MB, and a restart takes
  1.08 s instead of 1.58 s. Forgetting runs on engine time (each step,
  and each timer's instant within `advance_to`), so a live run, its
  replay and a checkpoint restore forget the same orders at the same
  step. `Engine::orders()` now lists the orders still held. A report for
  a forgotten order counts as one for an unknown order. The new
  `Stats::forgotten_orders` is left out of a snapshot while it is zero,
  so existing checkpoint texts read and write unchanged. `stratwright
  replay` reports it.
- **A live restart reads its journal in bounded memory.** It used to hold
  the whole journal in memory before replaying from the latest checkpoint:
  about 4–5× the file's size at peak. On a synthetic 781 MB journal of
  1.5 million records, peak RSS went from 822 MB to 7.6 MB, and the
  restart got slightly faster (1.90 s to 1.75 s). `journal::seed_of` now
  reads only up to the first `Start`; a paper start used to read the
  whole journal twice just for its seed.
- `journal::ReplayError` has a new variant, `Io`, for `resume_path`'s read
  errors.
- **Breaking:** `DataPayload::Quotes` holds `Vec<QuoteAt>`, not
  `Vec<Quote>`. Journals written before this still replay: the old shape
  reads as `ts: None`, and a reply with no new fields is written in the
  old shape.
- `bsm::implied_vol` uses Newton steps inside a bisection bracket: about
  5× faster on a typical chain (4 to 6 evaluations instead of about 33),
  and more accurate. `bsm::price` no longer computes the Greeks.
- Alpaca chain requests fetch 1,000 snapshots per page instead of 100: a
  1,700-contract chain went from 6.2 s to 2.8 s on paper.
- **The price band is measured from the far touch.** A limit buy is
  refused only above the ask × (1 + band), and a limit sell only below the
  bid × (1 − band). A limit at or inside the touch is never refused, so a
  passive order far from the market, or a fair price in a wide market, now
  passes. With no two-sided quote, the mark stands in for the touch. Stop
  and stop-limit prices keep the two-way band around the mark.
  **Breaking:** `RiskReject::PriceBand`'s `mark` field is now `reference`.

### Fixed

- The live banner counted only exercisers as strategies. It now comes
  after the start's checks, and shows the caps in force (raised ones
  included).

- **Alpaca: a replace sent as soon as a fill arrives is held to that
  fill.** The adapter reported a fill before recording it: on the trade
  stream for an instant, and for a second when the fill came from an
  order lookup. A strategy that replaced the order on seeing the fill had
  the paper guard's close cover computed from the old fill: what the old
  order "still held" was too much. So a close bigger than the position
  could pass the notional cap, and open the other way. Fills are now
  recorded before they are reported. Crypto asset-fee checks still
  follow their fills.
- A strategy table whose value its factory refuses was refused at start
  as "… since <journal> began; start a new journal", even on a new
  journal, where a new journal would not help. It is now refused in the
  factory's words. Only what a new journal can change gets that advice.
- A start now runs every config check before it reads keys or writes
  anything: the strategies' and exercisers' settings and the data
  timeouts were checked after the journal's starting-config copy and caps
  file were written. So a config error comes before a missing-key error.
- **Quotes requests for more than 100 option contracts.** Alpaca takes
  at most 100 symbols per latest-option-quotes request and refuses a
  larger one outright, so the whole reply was an error. The adapter now
  asks in chunks of 100, concurrently. One failing chunk still fails the
  reply, and contracts Alpaca has no quote for are still just left out.
- **Backtest equity for positions only the venue marks.** The report
  valued positions at the engine's marks. A request-driven strategy's
  contracts, quoted to the venue alone (`DataProvider::venue_quotes`),
  had none, so every equity sample was NaN. Equity is now valued at the
  simulated venue's mark (`SimBroker::mark`, now public, from all it has
  seen), as a live account values it, else at the engine's. Streamed
  symbols are valued as before, since both see the stream. A data
  reply's old quote no longer stands in for the venue's current one.
- **`max_drawdown` is NaN, not 0, when an equity sample is missing**
  (or any return isn't finite). A run with missing marks reported no
  drawdown, and parameter sweeps, which rank NaN last, ranked it best on
  drawdown.
- **A restarted session's venue knows the contracts earlier sessions
  registered.** A venue adapter built by a new process knows only the
  instruments the engine was built with. Rebuilding the engine from the
  journal never sent it the contracts strategies had registered as they
  ran. So after a restart (a crash-resume, or a new session after a clean
  stop):
  - orders on those contracts were refused as `unknown instrument`;
  - subscriptions to them were dropped;
  - a contract registered after the restart failed with `instrument ids
    diverged`.

  The runtime now registers every instrument with the venue again, in
  order, before anything trades or subscribes.
- `SimBroker`'s account snapshots report each open order's position
  intent, as Alpaca does. Before, they always reported none. That covers
  orders in flight, working and mid-replace, replacements, and combo
  legs.
- **Journals now read back the exact floats they wrote.** serde_json's
  default float parser is off by one bit for about one 17-digit float in
  ten, so a replay could see different numbers from the live run it
  replays. The workspace now builds serde_json with `float_roundtrip`, and
  a property test checks that floats come back bit for bit.

## [0.1.0] - 2026-12-11

The first public release. Read [DISCLAIMER](DISCLAIMER.md) before using it:
nothing here has traded real money.

### Added

- **Core and engine.** Venue-neutral instruments (equities, crypto, OCC
  options), decimal money, seeded order ids, a ledger with per-strategy
  attribution, a risk gate in front of every order, and one deterministic
  `Engine::step()` for every mode. No wall clock and no hash maps on the
  decision path, which clippy configuration and an invariants script
  enforce.
- **Backtesting.**
  - Parquet market-data store with an Alpaca downloader. Adjustment is
    always explicit.
  - k-way merged feeds; SimBroker with fill, fee, latency and
    volume-participation models.
  - Metrics with Parquet and HTML reports.
  - A no-lookahead harness, run in CI. Throughput is 6–8 M events/s on
    one core.
- **Options.**
  - Black-Scholes pricing, Greeks and implied volatility.
  - Chain reconstruction with modelled spreads.
  - Multi-leg combos with atomic net-price fills.
  - Expiry at the close, OCC auto-exercise, assignment and split
    adjustment.
- **Live runtime.**
  - Async engine loop, a write-ahead JSONL journal and crash recovery.
  - An execution actor that settles unknown outcomes with the venue, and
    a reconciler that is aware of shared accounts.
  - Kill switch, daily loss limit, watchdog and dead-feed halt.
  - A venue test kit that every adapter must pass.
- **Alpaca adapter.**
  - Paper trading for equities, crypto and options under hard caps.
  - Live and REST-polled market data.
  - Bar requests answered live.
  - Combos sent as one multi-leg (`mleg`) order, with reports per leg and
    recovery after a restart.
  - A gated `live` command that needs `--live`, `STRATWRIGHT_MODE=live`, a
    terminal, and a typed confirmation.
- **Parity and operations.** `replay`, `shadow` (fill-gap report),
  calibration, config hot reload, a cross-strategy conflict detector,
  status JSON, a Prometheus textfile, and notifications (a dry-run log
  unless configured).
- **Research.** Parallel parameter sweeps and walk-forward folds.
  Backtests answer bar requests from the store, including warm-up history
  from before the run's start.
- **Python bindings.** Backtests, sweeps and walk-forward as polars
  frames. Strategies written in Python run inside the engine, and a
  parity test holds them to the Rust ones.
- **Quant toolkit.**
  - Volatility estimators: close-to-close, Parkinson, Garman-Klass,
    Rogers-Satchell, Yang-Zhang and EWMA.
  - IV rank and percentile, drawdowns, and daily bars from intraday ones.
  - Decision logs and day-by-day diffs.
- **Dry runs.** `--dry-run` runs paper configs on live data with
  in-process simulated fills, keeping a separate journal.
- **Kraken adapter** (spot). Profile, fees, request signing, public
  history and data, and the trading adapter. It passes the venue kit on
  mocks but has **never placed a real order**.
- **Project.** Dual MIT / Apache-2.0 license; CI with tests, lint, docs,
  MSRV, cargo-deny, invariants, Python and spikes; a docs site; release
  binaries and Python wheels.

[Unreleased]: https://github.com/kfuangsung/stratwright/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/kfuangsung/stratwright/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/kfuangsung/stratwright/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/kfuangsung/stratwright/releases/tag/v0.1.0
