# ADR-0013: Live caps a deployment sizes

- **Status:** Accepted
- **Date:** 2026-12-20
- **Phase:** 5 (amends ADR-0008, decision 3)

## Context
ADR-0008 runs `live` under paper's hard caps, unchanged: $50 an order,
$250 a position, 5 open orders and a $100 daily loss (which halts
automatically). These caps fit a soak, not a deployment. A book of a
realistic size has ordinary orders above $50. It also has ordinary days
that lose more than $100, and on those days the automatic halt would
stop new entries for the rest of the day. Under such caps, a strategy
moved to live behaves differently from the same strategy anywhere else,
so the caps aren't a margin of safety.

Paper already lets the operator raise its caps for one journal
(`SW_PAPER_CAPS`), and the journal keeps them.

## Decision
1. **`SW_LIVE_CAPS`**, with `SW_PAPER_CAPS`'s syntax
   (`order=…,position=…,open_orders=…,daily_loss=…`; keys left out keep
   the default), raises a live journal's caps at its first start. `live`
   never reads `SW_PAPER_CAPS`, and paper and dry runs never read
   `SW_LIVE_CAPS`.
2. **The person confirming types them.** When the caps are raised, the
   phrase becomes `TRADE LIVE <account> WITH <caps>`, as the banner shows
   them. Every later attended start of that journal types them too.
3. **The journal keeps them.**
   - They are saved in its `.caps` file, marked `live:`.
   - A later start must agree: `SW_LIVE_CAPS` unset, or equal to the saved
     caps. Anything else is refused ("start a new journal"). Unattended
     starts (ADR-0012) follow the same rule, so they run under the caps a
     person typed.
   - A live start refuses a journal that ran under raised paper caps.
   - Paper and dry runs refuse a journal a live session began.
4. `check --live` reads `SW_LIVE_CAPS` as a live start would, and reports
   the caps in force.
5. Unset, nothing changes: live runs under paper's defaults, as before.
   A config's `[limits]` can still only tighten the caps.

## Alternatives considered
- **Caps in the config file.** A reload or an edit could then raise them
  with no person involved. The environment, read only at a journal's
  first start and typed back, keeps raising them a deliberate act.
- **A second prompt for the caps.** One phrase that names both the account
  and the caps is harder to confirm by reflex than two short ones.
- **Raising the defaults.** The right values depend on the book. The
  defaults stay a soak's, and a deployment chooses its own.

## Consequences
- A deployment can size its caps. Raising them takes a new journal, a
  deliberate step taken at a terminal.
- The values are the owner's to choose. They should come from the
  strategy's own measured orders and daily P&L, with headroom above the
  worst day it should trade through.
