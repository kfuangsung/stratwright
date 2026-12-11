# ADR-0006: Phase 3: options, combos and account events

- **Status:** Proposed
- **Date:** 2026-12-10
- **Phase:** 3

## Context
Phase 3 put options into the backtest. It added the core types ADR-0004
deferred (corporate actions, option expiry, multi-leg orders), plus
and runtime contract registration.

## Decisions
1. **Corporate actions are data; account events are bookings.**
   - `EventKind::Corporate` (split, cash dividend) arrives on a feed and
     touches nothing.
   - `EventKind::Account` (option expiry, split, cash) is the venue's
     booking for this account, and only it changes the ledger.
   - Live, account events will come from the broker's account activity.
     In a backtest, SimBroker derives them from the feed and its own
     positions.
   - Both rank 1 in the tie-break, before anything trades at their instant.
2. **Expiry is the venue's job.**
   - SimBroker settles options on the session `Close` of their expiry date
     (UTC date of the close; US closes are before midnight UTC).
   - It applies OCC auto-exercise at ≥ $0.01 in the money against the
     underlying's mark, with physical delivery at the strike.
   - Long contracts are exercised and short ones assigned; the rest expire
     at zero.
   - Without an underlying price the position is left open and counted
     (`unsettled_expiries`).
   - Early assignment is not modelled.
3. **Combos are N ordinary leg orders tied by a combo id.**
   - `Ctx::submit_combo` returns one id per leg. The engine risk-checks
     every leg and sends all of them or rejects all of them.
   - SimBroker fills all legs in one instant at their touch, within a net
     limit per unit (positive = debit). Cancelling any leg cancels the
     combo.
   - Fills and the ledger stay per leg, so nothing downstream changed. The
     live adapter maps a combo to Alpaca's `mleg` order.
4. **Contracts are registered at run time.**
   - `Ctx::register` returns an id usable in the same callback.
   - `Command::Register` tells the venue and data drivers, which intern the
     contract under the same id.
5. **Modelled quotes come from the data provider.**
   - `DataProvider::quotes_before` prices subscribed symbols at each feed
     event, and `DataRequest::Quotes` answers probes for contracts not yet
     held.
   - The engine caches quotes from such replies, so marks and the risk gate
     see what the strategy saw.
6. **Next-close fills.** `NextQuote` (single orders) and
   `ComboQuotes::AfterArrival` (combos) fill only on quotes newer than the
   order. A decision on today's close fills on the next close, never the
   one it saw.
7. **Modelled quotes must be venue-realizable.** A model that quotes a
   far out-of-the-money leg with a negative bid (`mid − half-spread < 0`)
   describes a price no venue can show; floor bids at a tick before
   pricing a spread on them.

## Consequences
- `Order` gained `combo: Option<ClientOrderId>`.
- `Command` gained `SubmitCombo` and `Register`.
- `DataRequest` gained `Quotes`.
- `DataProvider::answer` now returns `Option`.
- Splits cancel resting orders on the symbol. Option contracts are not
  split-adjusted yet; OCC deliverable adjustments are left for when a
  strategy needs them.
