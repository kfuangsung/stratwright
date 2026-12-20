# ADR-0008: Phase 5: parity and operations

- **Status:** Proposed
- **Date:** 2026-12-11
- **Phase:** 5

## Decisions
1. **Shadow mode holds the decisions fixed.**
   - SimBroker receives the live journal's own order commands, at their
     live times, with the journaled market data. Every live order gets a
     simulated twin with the same id.
   - The gap is then the fill model's error alone. Running the strategies
     again in the sim would mix in divergence: one different fill changes
     every later decision. `replay` already shows that the decisions
     reproduce.
   - Report:
     - counts: live only (model too strict), sim only (too generous);
     - the price gap in bps, positive when live was worse;
     - slippage of marketable orders against the mid when sent;
     - seconds to first fill.
   - An order sent on a quote over 60 s old is flagged and kept out of the
     statistics: the sim would be filling against a dead feed.
   - `--fill mid-slippage --slippage-bps X` checks a calibrated model on
     the same orders.
   - First data (BTC/USD, 6 fresh fills): live pays 2–5 bps more than
     QuoteTouch fills at the touch; about 3 bps of mid slippage closes the
     gap. Too few fills to fix a default yet.
2. **A daily record of the soak.** `scripts/soak-daily.sh` runs at 00:15
   UTC as a user timer. It writes, per UTC day, the shadow report, a
   replay check and the status file to `runs/shadow/`.
3. **`live` exists, gated, and is never run by stratwright's own
   automation.** (Amended by ADR-0012: a supervisor may resume a journal
   that a person consented to at this prompt, without a terminal.
   Amended by ADR-0013: `SW_LIVE_CAPS` may raise a new live journal's
   caps, which the confirmation then names.)
   - Before reading a key it needs all three:
     - `--live`;
     - `STRATWRIGHT_MODE=live` (`paper-env.sh` sets `paper`);
     - a terminal on stdin and stderr.
   - Then a banner with the caps.
   - The adapter's `connect_live`:
     - refuses anything but an `AK` key;
     - refuses the paper host and any `PA` account;
     - shows the account number and equity, and needs
       `TRADE LIVE <account>` typed back.
   - The paper caps, the blocked symbols, the journal and the
     kill switch all apply unchanged.
   - Tests: the pre-flight checks as unit tests; the binary itself, with no
     keys in its environment, refusing at each gate; the adapter against a
     mock account (every refusal, "no", "yes").
4. **Per-strategy ledgers, for attribution only.**
   - Each strategy has its own `Ledger`, from zero cash. Its own fills
     book there as well as on the account.
   - Account events are shared out so the parts sum to the whole (the last
     holder takes the rounding):
     - a split goes to every strategy;
     - a dividend goes by signed position (a short pays its share);
     - an asset fee or option expiry goes to holders on the net side, by
       size;
     - interest and other cash stay with the account.
   - Quantities always sum to the account's. Realized P&L can differ while
     strategies hold opposite positions: the account nets, and the
     strategies don't.
   - The risk gate still sees only the account. It already refuses an
     order that opposes any strategy's open order on the same symbol, so
     two strategies cannot trade with each other.
5. **Conflicts are reported, not blocked.** When strategies come to hold
   opposite positions in one symbol, the engine logs a warning once and
   counts it in `Stats::conflicts`. `Engine::conflicts()` lists the
   current ones. Blocking would make one strategy's fills depend on
   another's position.
6. **Crypto sell fees: none seen on paper.** Two days of paper fills
   (20 fills) posted no `CFEE` activity: paper only keeps the buy fee in
   the asset, which ADR-0007 books. Whether live posts a USD fee on sells
   can only be seen on a live account. It stays unmodelled until a live
   activity shows it.
7. **Hot reload is a journaled event.**
   - Shape: `EventKind::Config { target, text }`, with `key=value` lines.
     A strategy target goes to that strategy only. No target goes to the
     engine's risk limits, all or nothing: a bad line refuses the whole
     change, with a warning.
   - Journaled as `Input::Config`, so a replay applies the same change at
     the same instant.
   - `paper` and `live` poll their config file every 10 s. Changes that
     can apply hot:
     - the risk limits, still clamped to the hard caps;
     - each exerciser's qty, cadence and distance.
   - Anything structural is refused with "restart needed", and the running
     config stays: journal, seed, budget, the strategy list, symbols,
     ticks, the daily loss limit.
   - A journal keeps the config it began with (`<journal>.config0.toml`).
     Replay, shadow and resume build the engine from that copy, and the
     journaled changes bring it forward.
   - A restart on an existing journal sends every hot setting from the
     current file as absolute values. Each session therefore runs on the
     file, and a reverted edit is reverted.
   - A structural difference from the starting config refuses to start
     ("start a new journal").
   - Reloads validate and clamp exactly as startup does. The file is
     compared by content, so an edit made while connecting is not missed.
   - The adapter's per-order guard keeps its startup value, so loosening
     only reaches the venue after a restart. Tightening takes effect at
     once in the engine.
8. **Notifications are a dry-run log until you configure them.**
   - Sent: engine and strategy warnings and errors (halts, kill switch,
     stale feed, conflicts, refused reloads), and session start and stop.
   - All go to `<journal>.notify.log`. They go to Telegram only when both
     `STRATWRIGHT_TELEGRAM_TOKEN` and `STRATWRIGHT_TELEGRAM_CHAT` are set.
     No other variables are read.
   - Limits: the same text at most once per 10 minutes, and 30 messages an
     hour.
   - The token never appears in Debug output or the log. A failed send
     logs only its status.
9. **Metrics as a Prometheus textfile.** `<journal>.prom` is written next
   to the status JSON each minute: every number and flag, as
   `stratwright_<key>`, for node_exporter's textfile collector. No
   listening port.

## Review
The `/code-review` at medium on phase 5 found nine issues. All are fixed:
- reloads broke replay (the starting config is now kept, as above);
- a crash-resume never re-subscribed and had no stale-feed watch (the
  resumed process now subscribes to what the engine holds and restores the
  session state);
- the stale check could be starved by a busy feed (it now runs ahead of
  the data branches);
- the stop notification could be cut off;
- reload clamps differed from startup;
- an edit made during connect was missed;
- the shadow report's fill state;
- the live banner.

Journals from before the restart fix are archived rather than versioned
(`docs/v1.md`).
