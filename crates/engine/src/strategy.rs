//! The strategy contract.
//!
//! In Python terms a strategy is a reducer: it never touches the network and
//! only yields intents. Every wait a bot would block on becomes an event:
//! polling a fill becomes `Order` events, a price-escalation ladder becomes
//! [`Ctx::schedule`] timers, fetching a chain becomes [`Ctx::request`] and an
//! `Event::Data` reply, and `Notify` re-entry becomes [`Ctx::publish`]. All
//! strategies share one thread, so they share state through plain fields and
//! the bus, never locks.

use std::{any::Any, sync::Arc};

use stratwright_core::{
    Bar, ClientOrderId, ComboIntent, DataRequest, Event, Instrument, InstrumentId, Ledger,
    LogLevel, MissingMark, Money, Order, OrderIntent, OrderKind, Qty, Quote, RequestId, StrategyId,
    SymbolId, TimerId, Timestamp, Trade,
};

use crate::{
    cache::to_price,
    engine::{Action, Book, IdGen},
};

pub trait Strategy: Send {
    /// A short, stable name for logs and reports. Order ids at the venue
    /// are `sw-{uuid}` (ADR-0007); the journal attributes them to strategies.
    fn name(&self) -> &str;

    fn on_start(&mut self, _ctx: &mut Ctx<'_>) {}

    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>);

    fn on_stop(&mut self, _ctx: &mut Ctx<'_>) {}

    /// Everything this strategy needs to carry on as if it had never
    /// stopped (counters, latches, indicator windows, anything it decides
    /// on), as text, JSON for instance. The engine's own state (orders,
    /// positions, timers, subscriptions) is saved with it, so leave that
    /// out.
    ///
    /// It goes into [`Engine::snapshot`](crate::Engine::snapshot), which
    /// the live runtime journals as checkpoints: a restart restores the
    /// latest and replays only what followed it. `None`, the default, means
    /// the strategy cannot be restored, so no checkpoints are written and a
    /// restart replays the whole journal.
    ///
    /// The same state must always give the same text: replays compare
    /// checkpoints by hash, and `load` of `save`'s text must lead `save`
    /// back to that text.
    fn save(&self) -> Option<String> {
        None
    }

    /// Takes back what [`save`](Self::save) returned, on a freshly built
    /// strategy, when an engine is restored. After a mid-session restore
    /// `on_start` is not called again: the strategy goes on from the next
    /// event.
    fn load(&mut self, _state: &str) {}

    /// Why the last [`load`](Self::load) did not take, if it did not: a
    /// state from another version, a value out of range. `None`, the
    /// default, if it took or the strategy cannot tell. Asked after a
    /// seeded state is loaded ([`Engine::seed_state`](crate::Engine::seed_state)),
    /// which is then refused with this reason.
    fn load_error(&self) -> Option<String> {
        None
    }
}

/// A strategy's view of the engine during one callback. Reads see the state
/// as of this event; actions are queued and applied, in order, when the
/// callback returns.
pub struct Ctx<'a> {
    pub(crate) now: Timestamp,
    pub(crate) me: StrategyId,
    pub(crate) book: &'a Book,
    pub(crate) ids: &'a mut IdGen,
    pub(crate) actions: &'a mut Vec<Action>,
}

impl std::fmt::Debug for Ctx<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ctx")
            .field("now", &self.now)
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl Ctx<'_> {
    /// The current event's time. There is no other clock.
    pub fn now(&self) -> Timestamp {
        self.now
    }

    pub fn me(&self) -> StrategyId {
        self.me
    }

    // ── Reads ───────────────────────────────────────────────────────────────

    pub fn portfolio(&self) -> &Ledger {
        &self.book.ledger
    }

    /// Account equity at current marks (quote mid, else last trade, else last bar).
    pub fn equity(&self) -> Result<Money, MissingMark> {
        let cache = &self.book.cache;
        self.book
            .ledger
            .equity(|s| cache.mark(s).and_then(to_price))
    }

    pub fn instrument(&self, sym: SymbolId) -> Option<&Instrument> {
        self.book.instruments.get(sym)
    }

    pub fn lookup(&self, id: &InstrumentId) -> Option<SymbolId> {
        self.book.instruments.lookup(id)
    }

    pub fn quote(&self, sym: SymbolId) -> Option<&Quote> {
        self.book.cache.quote(sym)
    }

    pub fn last_trade(&self, sym: SymbolId) -> Option<&Trade> {
        self.book.cache.last_trade(sym)
    }

    /// The last `n` completed bars with their completion times, oldest first.
    pub fn bars(&self, sym: SymbolId, n: usize) -> impl Iterator<Item = &(Timestamp, Bar)> {
        self.book.cache.bars(sym, n)
    }

    pub fn order(&self, cid: ClientOrderId) -> Option<&Order> {
        self.book.orders.get(&cid)
    }

    /// This strategy's open orders, oldest first.
    pub fn open_orders(&self) -> impl Iterator<Item = &Order> {
        let me = self.me;
        self.book.open_orders().filter(move |o| o.strategy == me)
    }

    // ── Actions ─────────────────────────────────────────────────────────────

    /// Registers an instrument discovered at run time (an option contract
    /// picked from a chain) and returns its id, which is usable at once in
    /// the same callback. Already registered: its existing id.
    pub fn register(&mut self, instrument: Instrument) -> SymbolId {
        if let Some(s) = self.book.instruments.lookup(&instrument.id) {
            return s;
        }
        let base = self.book.instruments.len();
        if let Some(i) = self.ids.pending.iter().position(|p| p.id == instrument.id) {
            return SymbolId((base + i) as u32);
        }
        let sym = SymbolId((base + self.ids.pending.len()) as u32);
        self.ids.pending.push(instrument.clone());
        self.actions.push(Action::Register { sym, instrument });
        sym
    }

    /// Queues a multi-leg order. Returns one id per leg, in leg order; the
    /// first also names the combo. The venue fills all legs together or
    /// none; cancelling any leg cancels the combo.
    pub fn submit_combo(&mut self, combo: ComboIntent) -> Vec<ClientOrderId> {
        let cids: Vec<ClientOrderId> = combo.legs.iter().map(|_| self.ids.cid()).collect();
        if !cids.is_empty() {
            self.actions.push(Action::SubmitCombo {
                cids: cids.clone(),
                combo,
            });
        }
        cids
    }

    /// Queues an order. The id is final; if the risk gate refuses the order,
    /// an `Order` event with `Rejected(Risk(..))` for this id follows within
    /// the same step.
    pub fn submit(&mut self, intent: OrderIntent) -> ClientOrderId {
        let cid = self.ids.cid();
        self.actions.push(Action::Submit { cid, intent });
        cid
    }

    pub fn cancel(&mut self, cid: ClientOrderId) {
        self.actions.push(Action::Cancel { cid });
    }

    /// Queues a replace of `cid` with new terms. Returns the replacement's
    /// fresh id.
    pub fn replace(&mut self, cid: ClientOrderId, qty: Qty, kind: OrderKind) -> ClientOrderId {
        let new_cid = self.ids.cid();
        self.actions.push(Action::Replace {
            cid,
            new_cid,
            qty,
            kind,
        });
        new_cid
    }

    /// Fires an `Event::Timer` carrying `tag` once time passes `at`. A time
    /// in the past fires at the next opportunity.
    pub fn schedule(&mut self, at: Timestamp, tag: u64) -> TimerId {
        let id = self.ids.timer();
        self.actions.push(Action::Schedule { id, at, tag });
        id
    }

    pub fn cancel_timer(&mut self, id: TimerId) {
        self.actions.push(Action::CancelTimer { id });
    }

    /// Delivers market events for `sym` to this strategy from now on.
    pub fn subscribe(&mut self, sym: SymbolId) {
        self.actions.push(Action::Subscribe { sym });
    }

    /// Asks the driver for data; the reply arrives as `Event::Data` with
    /// the returned id.
    pub fn request(&mut self, request: DataRequest) -> RequestId {
        let req = self.ids.request();
        self.actions.push(Action::Request { req, request });
        req
    }

    /// Publishes on the internal bus to every other strategy, within this step.
    pub fn publish(&mut self, topic: u32, payload: Arc<dyn Any + Send + Sync>) {
        self.actions.push(Action::Publish { topic, payload });
    }

    pub fn log(&mut self, level: LogLevel, msg: impl Into<String>) {
        self.actions.push(Action::Log {
            level,
            msg: msg.into(),
        });
    }

    /// Records a decision (see [`stratwright_core::Decision`]): journaled
    /// live, collected by backtests, compared by the no-lookahead harness,
    /// never sent to a venue.
    pub fn decide<K, V>(
        &mut self,
        key: impl Into<String>,
        outcome: impl Into<String>,
        fields: impl IntoIterator<Item = (K, V)>,
    ) where
        K: Into<String>,
        V: Into<stratwright_core::Field>,
    {
        self.actions
            .push(Action::Decision(stratwright_core::Decision {
                key: key.into(),
                outcome: outcome.into(),
                fields: fields
                    .into_iter()
                    .map(|(k, v)| (k.into(), v.into()))
                    .collect(),
            }));
    }
}
