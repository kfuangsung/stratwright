# ADR-0007: Phase 4: the live runtime on paper

- **Status:** Proposed
- **Date:** 2026-12-10
- **Phase:** 4

## Context
Phase 4 runs the same `Engine::step` live, against the Alpaca paper
account. It needs to be safe on a shared account, deterministic enough to
replay, and honest about every failure.

## Decisions
1. **One engine task, biased select.**
   - Order of the select: control → venue reports → the earliest timer →
     market events (bounded; dropped and counted when full) → quotes,
     conflated per symbol (latest wins).
   - Reports are unbounded and never dropped.
   - Each input is stamped `max(wall clock, engine time)`.
2. **Write-ahead JSONL journal, not SQLite.**
   - Every input is written before the engine sees it. The commands it
     produced are written after (only when there are any), and synced to
     disk before an order command leaves the process.
   - Replaying the inputs reproduces the commands exactly. That is the
     record → replay test, and `stratwright replay`.
   - On restart:
     - the journal is replayed;
     - a torn last line is cut off;
     - commands the crash left unwritten are journaled (they were never
       sent);
     - every open order is resynced with the venue.
   - A journal that does not replay (strategy code changed) is refused:
     start a new one.
   - Resume also:
     - resyncs each open order with the reason the engine is waiting
       (new, cancel, replace), so a torn cancel or replace still settles;
     - asks again any data request with no reply in the journal.
   - Sessions: `stop` drops pending timers and subscriptions, and
     `start` clears a halt. A
     crash-resume keeps the halt (same session). A clean restart is a new
     session, which resyncs whatever the last one left open.
   - JSONL needs no C dependency and greps. The engine's state is a
     function of the journal, so no separate state store is needed.
     `Strategy::save/load` stays unused.
3. **Ids never repeat on an account.**
   - A new journal draws a fresh seed (the config seed mixed with the
     start time) and records it in `Start`; resume and replay take it from
     there.
   - Found on paper: a fresh journal with a reused seed regenerated
     yesterday's ids, which Alpaca refused as duplicates.
4. **Client ids are `sw-{uuid}`.**
   - The prefix marks ours on a shared account. Strategy attribution comes
     from the journal, not the id (ADR-0002's `{strategy}-{uuid}` is
     superseded).
   - Nothing without the prefix is ever cancelled or replaced, and there is
     no cancel-all or close-all anywhere (the invariants check bans them).
5. **Execution actor: one call at a time, in engine order.**
   - Token bucket: 150/min, burst 10.
   - Timeouts: 10 s on submits and replaces, 5 s on cancels.
   - A 429 is retried with backoff, then rejected.
   - A refusal becomes `Rejected` / `CancelRejected` / `ReplaceRejected`.
   - A timeout or transport error is an unknown outcome. The actor asks
     the venue for the order's state, and adds `CancelRejected` /
     `ReplaceRejected` when the order still works. A submit is rejected as
     never seen only after about 15 s of lookups (0.5, 1, 2, 4, 8 s), since
     a request that timed out can still land.
6. **Safety is layered, and paper only.**
   - Startup:
     - `paper-env.sh` exports only the paper keys;
     - `paper` refuses to run outside it;
     - the adapter refuses non-`PK` keys and non-`PA` accounts.
   - Limits:
     - the engine's risk gate enforces $50 per order, $250 per position
       and 5 open orders;
     - the adapter's `PaperGuard` re-checks the order notional and the
       blocked symbols (another bot's, on a shared account);
     - a $100 daily loss halts.
   - These caps are constants that a config can only tighten.
   - The kill switch (`Handles::kill`, the watchdog, the adapter's fatal
     hook) stops new orders at the actor at once, and in the engine as a
     journaled `Halt`.
7. **A dead feed halts.** `stale_after` (default 5 min) halts when a
   subscribed symbol that should be trading has had no quote, trade or
   bar: crypto always, anything else while the session is open. Found in
   the soak: a restart that never re-subscribed traded for three hours on
   replayed quotes.
8. **Reconciliation knows the account is shared.**
   - Orders without our prefix are ignored.
   - A venue position larger than ours, in the same direction, is ours
     plus a foreign part.
   - These are problems:
     - an orphan (our order open at the venue but closed in the engine),
       twice running: resynced;
     - an engine-open order the venue doesn't list, twice running:
       resynced;
     - a position the account cannot contain, twice running: halt.
9. **Alpaca keeps crypto fees in the asset.**
   - Found on paper: a 0.0003 BTC buy delivers 0.00029925.
   - Booking: a new `AccountEvent::AssetFee` shrinks the position, with
     the fee valued at the average cost, which keeps the P&L identity.
   - Measuring: the adapter keeps, per symbol, the venue's last position
     and the fills since. After a crypto buy fill (from the stream, a
     gap-fill or a resync) it reads the venue's position and books the
     shortfall, which is bounded at 1% of the buys. A failed lookup carries
     the total to the next fill, and a position above the total (fills not
     yet reported) waits.
   - Known gap: if the process dies between a buy fill and its fee, the
     next process starts from the venue's position and never books that
     fee. The engine then holds slightly more than the venue, and the
     reconciler halts. That is visible and safe, but needs an operator.
   - USD fees on crypto sells are not booked yet: they post as end-of-day
     CFEE activities (phase 5 reads activities).
10. **Market data through alpacars 0.11 streams.**
   - Reconnect uses its `ReconnectPolicy`.
   - Bars are stamped on receipt, which is after their close.
   - Session events come from Alpaca's clock.
   - Multi-leg orders and bar data requests are not wired to Alpaca yet.
     They are refused, not faked.
11. **One conformance kit.** Seven scenarios: ack/fill, partial and cancel,
    replace with a fresh id, reject, duplicate id, reconnect replay, crash
    recovery. SimBroker passes it (through `SimVenue`); the Alpaca adapter
    passes it against a stateful mock Alpaca (REST plus trade stream).

## Review
The `/code-review` at medium found eight order-path bugs and two minor
ones. All are fixed with tests where the mock allows:
- torn cancels and replaces resynced as new orders;
- lost data requests;
- duplicate timers after a clean restart;
- a halt that outlived its session;
- adapter state lost on restart (intents, open set, fill totals);
- lost crypto fees;
- a possible spin at the open;
- an unknown-outcome replace dropped from tracking;
- a too-early "never reached the venue";
- other stratwright processes' orders taken as orphans;
- the blocked-symbol list only splitting on commas.

## Consequences
- `stratwright-core` has an optional `serde` feature for journaled types,
  and `ClientOrderId` parses its text form.
- The trading stream runs handlers on its read loop. The adapter's
  handler only enqueues, and one consumer delivers in order: a per-message
  task had let a fill overtake its acknowledgement.
