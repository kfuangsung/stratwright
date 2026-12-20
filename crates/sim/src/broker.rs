//! SimBroker: a venue in a box. It accepts the engine's commands, applies
//! the venue's capability profile, waits out the latency, then fills against
//! the market data the backtest feeds it, reporting cumulative fills exactly
//! as a live venue does.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use indexmap::IndexMap;
use rust_decimal::Decimal;
use stratwright_core::{
    AccountEvent, AccountOrder, AccountPosition, AccountSnapshot, Bar, CashReason, ClientOrderId,
    Command, CorporateAction, Event, EventKind, ExpiryKind, Fill, InstrumentId, Instruments,
    Ledger, Money, OrderEvent, OrderIntent, OrderKind, OrderUpdate, Price, Qty, RejectReason,
    Right, SessionPhase, Side, SymbolId, TimeInForce, Timestamp, VenueCapabilities,
    VenueOrderStatus, capabilities,
};

use crate::models::{
    Effective, FeeInput, FeeModel, FillAt, FillModel, FixedLatency, LatencyModel, NoFees,
    OrderView, SymMarket, Trigger,
};

/// Bars at least this long are daily: market-on-close orders fill at their close.
const DAILY_SECS: u32 = 86_400;

#[derive(Debug, Clone)]
struct Working {
    intent: OrderIntent,
    arrived: Timestamp,
    triggered: bool,
    filled: Qty,
    value: Decimal,
    fees: Money,
    /// Market-on-open orders wait for the session to open.
    session_opened: bool,
}

impl Working {
    fn remaining(&self) -> Qty {
        self.intent.qty - self.filled
    }
}

/// A multi-leg order working at the venue.
#[derive(Debug, Clone)]
struct ComboWorking {
    /// Leg ids and intents; each intent's qty is units × ratio.
    legs: Vec<(ClientOrderId, OrderIntent)>,
    units: Qty,
    net_limit: Option<Price>,
    tif: TimeInForce,
    arrived: Timestamp,
}

/// Which quotes a combo may fill against.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ComboQuotes {
    /// Whatever two-sided quotes the venue has, from the moment it arrives.
    #[default]
    Latest,
    /// Only quotes that arrived after the order did: a decision made on
    /// today's close fills on the next quotes, never the ones it saw.
    AfterArrival,
}

/// One fill, for reports.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FillRecord {
    pub ts: Timestamp,
    pub cid: ClientOrderId,
    pub sym: SymbolId,
    pub side: Side,
    pub qty: Qty,
    pub px: Price,
    pub fee: Money,
    pub maker: bool,
    /// The quote mid when it filled, for slippage reports.
    pub mid: Option<f64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BrokerStats {
    pub accepted: u64,
    pub rejected: u64,
    pub fills: u64,
    pub canceled: u64,
    pub expired: u64,
    pub replaced: u64,
    pub option_expiries: u64,
    /// Expiring positions left open because the underlying had no price.
    pub unsettled_expiries: u64,
}

#[derive(Debug)]
pub struct SimBroker {
    caps: VenueCapabilities,
    instruments: Instruments,
    fill: Box<dyn FillModel>,
    fee: Box<dyn FeeModel>,
    latency: Box<dyn LatencyModel>,
    market: Vec<SymMarket>,
    inflight: BTreeMap<(Timestamp, u64), Command>,
    seq: u64,
    working: IndexMap<ClientOrderId, Working>,
    /// Every id the venue has ever seen, to refuse duplicates.
    seen: BTreeMap<ClientOrderId, ()>,
    out: VecDeque<Event>,
    fills: Vec<FillRecord>,
    stats: BrokerStats,
    combos: IndexMap<ClientOrderId, ComboWorking>,
    /// Leg id → combo id.
    leg_of: BTreeMap<ClientOrderId, ClientOrderId>,
    combo_quotes: ComboQuotes,
    /// The venue's own view of the account's positions, from its fills.
    positions: BTreeMap<SymbolId, Decimal>,
    /// The venue's books: every fill and account event it reports, booked
    /// as it reports them. What `DataRequest::Account` is answered from.
    book: Ledger,
    /// Equity at the last session close.
    last_close_equity: Option<Money>,
}

impl SimBroker {
    pub fn new(
        caps: VenueCapabilities,
        instruments: Instruments,
        fill: Box<dyn FillModel>,
    ) -> Self {
        Self {
            caps,
            instruments,
            fill,
            fee: Box::new(NoFees),
            latency: Box::new(FixedLatency::default()),
            market: Vec::new(),
            inflight: BTreeMap::new(),
            seq: 0,
            working: IndexMap::new(),
            seen: BTreeMap::new(),
            out: VecDeque::new(),
            fills: Vec::new(),
            stats: BrokerStats::default(),
            combos: IndexMap::new(),
            leg_of: BTreeMap::new(),
            combo_quotes: ComboQuotes::default(),
            positions: BTreeMap::new(),
            book: Ledger::new(Money::ZERO),
            last_close_equity: None,
        }
    }

    /// The account's starting cash (zero by default; `Backtest::new` sets
    /// it to the engine's starting cash).
    pub fn with_cash(mut self, cash: Money) -> Self {
        self.set_cash(cash);
        self
    }

    /// Restarts the venue's books at `cash`. Only before anything fills.
    pub fn set_cash(&mut self, cash: Money) {
        debug_assert!(self.fills.is_empty(), "books restarted after fills");
        self.book = Ledger::new(cash);
    }

    /// Starts the venue's books as `ledger`'s: its cash, and its positions
    /// at their average costs, with the instruments numbered as in
    /// `instruments` (which must extend this venue's). For a venue that
    /// takes over an engine's books (a dry run restarted, or one that
    /// adopted positions). Only before anything fills; refused, changing
    /// nothing, otherwise.
    pub fn seed(&mut self, ledger: &Ledger, instruments: &Instruments) -> Result<(), String> {
        if !self.fills.is_empty() {
            return Err("the venue has filled orders already".into());
        }
        let mut numbered = self.instruments.clone();
        for (sym, i) in instruments.iter() {
            let got = numbered.intern(i.clone());
            if got != sym {
                return Err(format!("{} is {got} here, {sym} in the engine", i.id));
            }
        }
        let mut book = Ledger::new(ledger.cash());
        let mut positions = BTreeMap::new();
        for (sym, p) in ledger.positions().filter(|(_, p)| !p.qty.is_zero()) {
            book.adopt(sym, p.qty, p.avg_cost, p.multiplier)?;
            positions.insert(sym, p.qty.0);
        }
        self.instruments = numbered;
        self.book = book;
        self.positions = positions;
        Ok(())
    }

    /// The venue's books: cash, positions and cost basis, from what it has
    /// reported.
    pub fn book(&self) -> &Ledger {
        &self.book
    }

    /// The account as this venue books it at `now`, the answer to
    /// `DataRequest::Account`. SimBroker models a cash account:
    ///
    /// - a position is marked at its mid, else last trade, else last bar
    ///   close; with none of those its price, value and unrealized P&L are
    ///   `None`, and equity counts it at its cost;
    /// - `buying_power` is cash less what open buy orders would cost (at
    ///   their limit, else the ask, else the mark; a combo at its net debit
    ///   limit, a market combo at nothing);
    /// - `options_buying_power` further sets aside strike × multiplier for
    ///   every short put contract;
    /// - `last_equity` is equity at the last session close (`None` before
    ///   the first);
    /// - `qty_available` is the position less what open orders on the
    ///   closing side hold;
    /// - `maintenance_margin` is not modelled (`None`);
    /// - orders: everything sent and not finished. One still in flight is
    ///   `PendingNew`; one with a cancel or replace in flight is
    ///   `PendingCancel` or `PendingReplace`. The venue id is the client id.
    pub fn account_snapshot(&self, now: Timestamp) -> AccountSnapshot {
        let mut equity = self.book.cash();
        let mut positions = vec![];
        let mut short_puts = Money::ZERO;
        for (sym, p) in self.book.positions() {
            if p.qty.is_zero() {
                continue;
            }
            let Some(inst) = self.instruments.get(sym) else {
                continue;
            };
            let mark = self.mark(sym);
            let value = mark.map(|m| stratwright_core::notional(p.qty, m, p.multiplier));
            equity += value.unwrap_or(stratwright_core::notional(p.qty, p.avg_cost, p.multiplier));
            if let InstrumentId::EquityOption {
                right: Right::Put,
                strike,
                ..
            } = &inst.id
                && p.qty.0.is_sign_negative()
            {
                short_puts += stratwright_core::notional(Qty(-p.qty.0), *strike, p.multiplier);
            }
            let upl = mark.map(|m| stratwright_core::notional(p.qty, m - p.avg_cost, p.multiplier));
            let basis = stratwright_core::notional(p.qty, p.avg_cost, p.multiplier)
                .0
                .abs();
            positions.push(AccountPosition {
                id: inst.id.clone(),
                sym: Some(sym),
                qty: p.qty,
                qty_available: Some(self.available(sym, p.qty)),
                avg_entry_price: Some(p.avg_cost),
                current_price: mark,
                market_value: value,
                unrealized_pl: upl,
                unrealized_plpc: upl.and_then(|u| (!basis.is_zero()).then(|| u.0 / basis)),
            });
        }
        positions.sort_by(|a, b| a.id.cmp(&b.id));
        let open_buys = self.open_buy_cost();
        let cash = self.book.cash();
        AccountSnapshot {
            as_of: Some(now),
            cash: Some(cash),
            equity: Some(equity),
            last_equity: self.last_close_equity,
            buying_power: Some(cash - open_buys),
            options_buying_power: Some(cash - open_buys - short_puts),
            maintenance_margin: None,
            positions,
            orders: self.open_order_list(),
            // Everything SimBroker holds is a registered instrument.
            unmodelled: vec![],
        }
    }

    /// Why the venue refuses an order's position intent, if it does: one
    /// naming the other side, or a close larger than what this venue's books
    /// hold to close, less what working orders on its side already hold.
    fn intent_refusal(&self, o: &OrderIntent) -> Option<RejectReason> {
        let intent = o.position_intent?;
        if intent.side() != o.side {
            return Some(RejectReason::Other(format!(
                "position intent {intent:?} disagrees with side {:?}",
                o.side
            )));
        }
        if !intent.is_close() {
            return None;
        }
        let pos = self.book.qty(o.sym);
        // Held on the side this order closes: long for a sell.
        let held = (-o.side.sign() * pos.0).max(Decimal::ZERO);
        let avail = if held.is_zero() {
            Decimal::ZERO
        } else {
            self.available(o.sym, pos).0.abs()
        };
        (o.qty.0 > avail).then(|| {
            RejectReason::Other(format!(
                "close of {} exceeds the {avail} available to close",
                o.qty
            ))
        })
    }

    /// `qty` less what open orders on the closing side hold, signed like
    /// `qty`.
    fn available(&self, sym: SymbolId, qty: Qty) -> Qty {
        let closing = if qty.0.is_sign_negative() {
            Side::Buy
        } else {
            Side::Sell
        };
        let held: Decimal = self
            .working
            .values()
            .filter(|w| w.intent.sym == sym && w.intent.side == closing)
            .map(|w| w.remaining().0)
            .chain(self.combos.values().flat_map(|c| {
                c.legs
                    .iter()
                    .filter(|(_, l)| l.sym == sym && l.side == closing)
                    .map(|(_, l)| l.qty.0)
            }))
            .sum();
        let avail = (qty.0.abs() - held).max(Decimal::ZERO);
        Qty(if qty.0.is_sign_negative() {
            -avail
        } else {
            avail
        })
    }

    /// Every order sent and not finished, as an account snapshot lists it.
    fn open_order_list(&self) -> Vec<AccountOrder> {
        let mut pending: BTreeMap<ClientOrderId, VenueOrderStatus> = BTreeMap::new();
        let mut out = vec![];
        let entry = |cid: ClientOrderId,
                     intent: &OrderIntent,
                     filled: Qty,
                     status: VenueOrderStatus|
         -> Option<AccountOrder> {
            let inst = self.instruments.get(intent.sym)?;
            Some(AccountOrder {
                venue_id: cid.to_string(),
                client_id: cid.to_string(),
                cid: Some(cid),
                id: inst.id.clone(),
                sym: Some(intent.sym),
                side: intent.side,
                position_intent: intent.position_intent,
                qty: Some(intent.qty),
                filled_qty: filled,
                limit_price: intent.kind.limit(),
                status,
            })
        };
        for cmd in self.inflight.values() {
            match cmd {
                Command::Submit { cid, intent, .. } => {
                    out.extend(entry(*cid, intent, Qty::ZERO, VenueOrderStatus::PendingNew));
                }
                Command::SubmitCombo { legs, .. } => {
                    for (cid, intent) in legs {
                        out.extend(entry(*cid, intent, Qty::ZERO, VenueOrderStatus::PendingNew));
                    }
                }
                Command::Cancel { cid, .. } => {
                    pending.insert(*cid, VenueOrderStatus::PendingCancel);
                }
                Command::Replace { cid, .. } => {
                    pending.insert(*cid, VenueOrderStatus::PendingReplace);
                }
                _ => {}
            }
        }
        let status = |cid: &ClientOrderId, filled: Qty| {
            pending.get(cid).cloned().unwrap_or(if filled.is_zero() {
                VenueOrderStatus::Accepted
            } else {
                VenueOrderStatus::PartiallyFilled
            })
        };
        for (cid, w) in &self.working {
            out.extend(entry(*cid, &w.intent, w.filled, status(cid, w.filled)));
        }
        for (combo, c) in &self.combos {
            for (cid, intent) in &c.legs {
                // A cancel aimed at the combo covers every leg.
                let st = pending
                    .get(combo)
                    .cloned()
                    .unwrap_or_else(|| status(cid, Qty::ZERO));
                out.extend(entry(*cid, intent, Qty::ZERO, st));
            }
        }
        out.sort_by(|a, b| (&a.id, &a.venue_id).cmp(&(&b.id, &b.venue_id)));
        out
    }

    /// Cash plus every position at its mark (else its cost), as in
    /// [`SimBroker::account_snapshot`].
    fn equity(&self) -> Money {
        let mut e = self.book.cash();
        for (sym, p) in self.book.positions() {
            if !p.qty.is_zero() {
                let mark = self.mark(sym).unwrap_or(p.avg_cost);
                e += stratwright_core::notional(p.qty, mark, p.multiplier);
            }
        }
        e
    }

    /// The venue's mark for `sym`: mid, else last trade, else last bar
    /// close, from the market it has seen (venue quotes included).
    pub fn mark(&self, sym: SymbolId) -> Option<Price> {
        Price::from_f64(self.market.get(sym.0 as usize)?.mark()?)
    }

    /// What a position of `qty` in `sym` could be closed at against the
    /// venue's latest quote ([`Quote::close_price`]): a long at the bid, or
    /// at zero with only an ask; a short at the ask. `None` without such a
    /// quote. A one-sided book has no [`SimBroker::mark`]; this bounds it.
    ///
    /// [`Quote::close_price`]: stratwright_core::Quote::close_price
    pub fn close_mark(&self, sym: SymbolId, qty: Qty) -> Option<Price> {
        let q = self.market.get(sym.0 as usize)?.quote?;
        close_px(q.close_price(!qty.0.is_sign_negative())?)
    }

    /// What every open buy order would cost if it filled now.
    fn open_buy_cost(&self) -> Money {
        let mut cost = Money::ZERO;
        for w in self.working.values() {
            if w.intent.side != Side::Buy {
                continue;
            }
            let Some(inst) = self.instruments.get(w.intent.sym) else {
                continue;
            };
            let m = self.market.get(w.intent.sym.0 as usize);
            let px = w.intent.kind.limit().or_else(|| {
                let m = m?;
                m.two_sided()
                    .and_then(|q| Price::from_f64(q.ask))
                    .or_else(|| Price::from_f64(m.mark()?))
            });
            if let Some(px) = px {
                cost += stratwright_core::notional(w.remaining(), px, inst.multiplier);
            }
        }
        for c in self.combos.values() {
            let (Some(net), Some((_, leg))) = (c.net_limit, c.legs.first()) else {
                continue;
            };
            if net.0.is_sign_positive() {
                let mult = self.instruments.get(leg.sym).map_or(1, |i| i.multiplier);
                cost += stratwright_core::notional(c.units, net, mult);
            }
        }
        cost
    }

    pub fn with_combo_quotes(mut self, q: ComboQuotes) -> Self {
        self.combo_quotes = q;
        self
    }

    /// The instruments the venue knows, including those registered at run
    /// time.
    pub fn instruments(&self) -> &Instruments {
        &self.instruments
    }

    /// The latest two-sided quote the venue has for `sym`.
    pub fn latest_quote(&self, sym: SymbolId) -> Option<stratwright_core::Quote> {
        self.market
            .get(sym.0 as usize)
            .and_then(SymMarket::two_sided)
    }

    /// [`SimBroker::latest_quote`] with the time it arrived: what a venue
    /// answers a `Quotes` request with.
    pub fn latest_quote_at(&self, sym: SymbolId) -> Option<stratwright_core::QuoteAt> {
        let m = self.market.get(sym.0 as usize)?;
        Some(stratwright_core::QuoteAt::new(m.two_sided()?, m.quote_at))
    }

    /// Positions as the venue books them.
    pub fn position(&self, sym: SymbolId) -> Decimal {
        self.positions.get(&sym).copied().unwrap_or_default()
    }

    pub fn with_fees(mut self, fee: Box<dyn FeeModel>) -> Self {
        self.fee = fee;
        self
    }

    pub fn with_latency(mut self, latency: Box<dyn LatencyModel>) -> Self {
        self.latency = latency;
        self
    }

    pub fn capabilities(&self) -> &VenueCapabilities {
        &self.caps
    }

    pub fn fills(&self) -> &[FillRecord] {
        &self.fills
    }

    pub fn stats(&self) -> BrokerStats {
        self.stats
    }

    pub fn open_orders(&self) -> usize {
        self.working.len()
    }

    /// The symbols the venue needs quotes for: those of its working orders
    /// (combo legs included), of orders on their way to it, and of the
    /// positions it holds.
    pub fn interest(&self) -> BTreeSet<SymbolId> {
        let mut out = BTreeSet::new();
        self.each_interest(|s| {
            out.insert(s);
            false
        });
        out
    }

    /// Whether [`interest`](Self::interest) holds a symbol outside `known`:
    /// without allocating, so it can be asked at every event.
    pub fn has_interest_outside(&self, known: &BTreeSet<SymbolId>) -> bool {
        self.each_interest(|s| !known.contains(&s))
    }

    /// Calls `f` with each symbol of interest, perhaps more than once,
    /// until it returns true; returns whether it did.
    fn each_interest(&self, mut f: impl FnMut(SymbolId) -> bool) -> bool {
        self.working.values().any(|w| f(w.intent.sym))
            || self
                .combos
                .values()
                .any(|c| c.legs.iter().any(|(_, l)| f(l.sym)))
            || self.inflight.values().any(|cmd| match cmd {
                Command::Submit { intent, .. } => f(intent.sym),
                Command::SubmitCombo { legs, .. } => legs.iter().any(|(_, l)| f(l.sym)),
                _ => false,
            })
            || self.positions.iter().any(|(s, q)| !q.is_zero() && f(*s))
    }

    /// A command leaves the engine at `now`; it reaches the venue after the
    /// latency model's delay. Non-order commands are ignored.
    pub fn send(&mut self, now: Timestamp, cmd: &Command) {
        match cmd {
            Command::Submit { .. }
            | Command::SubmitCombo { .. }
            | Command::Cancel { .. }
            | Command::Replace { .. } => {}
            // Instruments are known at once: the venue's symbol table is not
            // subject to order latency.
            Command::Register { sym, instrument } => {
                let got = self.instruments.intern(instrument.clone());
                debug_assert_eq!(got, *sym, "engine and venue registries diverged");
                return;
            }
            _ => return,
        }
        let at = now.saturating_add(self.latency.delay(cmd));
        self.seq += 1;
        self.inflight.insert((at, self.seq), cmd.clone());
    }

    /// When the next in-flight command reaches the venue.
    pub fn next_arrival(&self) -> Option<Timestamp> {
        self.inflight.first_key_value().map(|(&(t, _), _)| t)
    }

    /// Delivers every command due at or before `t`, in order.
    pub fn arrive_until(&mut self, t: Timestamp) {
        while let Some(entry) = self.inflight.first_entry() {
            if entry.key().0 > t {
                break;
            }
            let ((at, _), cmd) = entry.remove_entry();
            self.arrive(at, cmd);
        }
    }

    /// The next order report, if one is ready.
    pub fn pop_report(&mut self) -> Option<Event> {
        self.out.pop_front()
    }

    pub fn peek_report(&self) -> Option<&Event> {
        self.out.front()
    }

    fn report(&mut self, ts: Timestamp, cid: ClientOrderId, update: OrderUpdate) {
        self.out
            .push_back(Event::new(ts, EventKind::Order(OrderEvent { cid, update })));
    }

    fn reject(&mut self, ts: Timestamp, cid: ClientOrderId, why: RejectReason) {
        self.stats.rejected += 1;
        self.report(ts, cid, OrderUpdate::Rejected(why));
    }

    fn arrive(&mut self, at: Timestamp, cmd: Command) {
        match cmd {
            Command::Submit { cid, intent, .. } => self.accept(at, cid, intent),
            Command::SubmitCombo {
                combo,
                legs,
                units,
                net_limit,
                tif,
                ..
            } => self.accept_combo(at, combo, legs, (units, net_limit), tif),
            Command::Cancel { cid, .. } => {
                if let Some(&combo) = self.leg_of.get(&cid) {
                    if self.combos.contains_key(&combo) {
                        self.end_combo(at, combo, OrderUpdate::Canceled);
                    } else {
                        self.report(at, cid, OrderUpdate::CancelRejected);
                    }
                } else if self.working.shift_remove(&cid).is_some() {
                    self.stats.canceled += 1;
                    self.report(at, cid, OrderUpdate::Canceled);
                } else {
                    self.report(at, cid, OrderUpdate::CancelRejected);
                }
            }
            Command::Replace {
                cid,
                new_cid,
                qty,
                kind,
                ..
            } => {
                let Some(old) = self.working.get(&cid) else {
                    self.report(at, cid, OrderUpdate::ReplaceRejected);
                    return;
                };
                let intent = OrderIntent {
                    qty,
                    kind,
                    ..old.intent
                };
                if self.seen.contains_key(&new_cid) || !self.caps.replace_supported {
                    self.report(at, cid, OrderUpdate::ReplaceRejected);
                    return;
                }
                // A close the venue cannot cover without the old order
                // refuses the replace; the old order stays as it was.
                let (i, _, w) = self.working.shift_remove_full(&cid).expect("checked above");
                if self.intent_refusal(&intent).is_some() {
                    self.working.shift_insert(i, cid, w);
                    self.report(at, cid, OrderUpdate::ReplaceRejected);
                    return;
                }
                self.stats.replaced += 1;
                self.report(at, cid, OrderUpdate::Replaced { new_cid });
                self.accept(at, new_cid, intent);
            }
            _ => {}
        }
    }

    fn accept(&mut self, at: Timestamp, cid: ClientOrderId, intent: OrderIntent) {
        if self.seen.insert(cid, ()).is_some() {
            return self.reject(at, cid, RejectReason::DuplicateClientId);
        }
        let Some(inst) = self.instruments.get(intent.sym) else {
            return self.reject(at, cid, RejectReason::Other("unknown instrument".into()));
        };
        if let Err(v) = capabilities::check(&self.caps, inst, &intent) {
            return self.reject(at, cid, RejectReason::Unsupported(v.to_string()));
        }
        if let Some(r) = self.intent_refusal(&intent) {
            return self.reject(at, cid, r);
        }
        self.stats.accepted += 1;
        self.report(at, cid, OrderUpdate::Accepted);
        self.working.insert(
            cid,
            Working {
                intent,
                arrived: at,
                triggered: false,
                filled: Qty::ZERO,
                value: Decimal::ZERO,
                fees: Money::ZERO,
                session_opened: false,
            },
        );
        self.try_fill(at, cid, Trigger::Arrival);
        // Immediate-or-cancel and fill-or-kill never rest.
        if let Some(w) = self.working.get(&cid) {
            match w.intent.tif {
                TimeInForce::Ioc | TimeInForce::Fok => {
                    self.working.shift_remove(&cid);
                    self.stats.canceled += 1;
                    self.report(at, cid, OrderUpdate::Canceled);
                }
                _ => {}
            }
        }
    }

    fn accept_combo(
        &mut self,
        at: Timestamp,
        combo: ClientOrderId,
        legs: Vec<(ClientOrderId, OrderIntent)>,
        (units, net_limit): (Qty, Option<Price>),
        tif: TimeInForce,
    ) {
        let mut why = None;
        for (cid, intent) in &legs {
            if self.seen.insert(*cid, ()).is_some() {
                why.get_or_insert(RejectReason::DuplicateClientId);
                continue;
            }
            match self.instruments.get(intent.sym) {
                None => {
                    why.get_or_insert(RejectReason::Other("unknown instrument".into()));
                }
                Some(inst) => {
                    if let Err(v) = capabilities::check(&self.caps, inst, intent) {
                        why.get_or_insert(RejectReason::Unsupported(v.to_string()));
                    } else if let Some(r) = self.intent_refusal(intent) {
                        why.get_or_insert(r);
                    }
                }
            }
        }
        if let Some(r) = why {
            for (cid, _) in &legs {
                self.reject(at, *cid, r.clone());
            }
            return;
        }
        for (cid, _) in &legs {
            self.stats.accepted += 1;
            self.report(at, *cid, OrderUpdate::Accepted);
            self.leg_of.insert(*cid, combo);
        }
        self.combos.insert(
            combo,
            ComboWorking {
                legs,
                units,
                net_limit,
                tif,
                arrived: at,
            },
        );
        self.try_combo(at, combo);
        if self.combos.contains_key(&combo) && matches!(tif, TimeInForce::Ioc | TimeInForce::Fok) {
            self.end_combo(at, combo, OrderUpdate::Canceled);
        }
    }

    /// Removes a working combo, reporting `update` for every leg.
    fn end_combo(&mut self, ts: Timestamp, combo: ClientOrderId, update: OrderUpdate) {
        if let Some(c) = self.combos.shift_remove(&combo) {
            for (cid, _) in c.legs {
                match update {
                    OrderUpdate::Expired => self.stats.expired += 1,
                    _ => self.stats.canceled += 1,
                }
                self.report(ts, cid, update.clone());
            }
        }
    }

    /// Fills every leg at its touch (buys at the ask, sells at the bid) if
    /// all legs are quoted and the net is within the limit.
    fn try_combo(&mut self, ts: Timestamp, combo: ClientOrderId) {
        let Some(c) = self.combos.get(&combo) else {
            return;
        };
        let mut pxs = Vec::with_capacity(c.legs.len());
        let mut net = 0.0;
        for (_, leg) in &c.legs {
            let m = self
                .market
                .get(leg.sym.0 as usize)
                .copied()
                .unwrap_or_default();
            let Some(q) = m.two_sided() else { return };
            if self.combo_quotes == ComboQuotes::AfterArrival
                && m.quote_at.is_none_or(|t| t <= c.arrived)
            {
                return;
            }
            let px = match leg.side {
                Side::Buy => q.ask,
                Side::Sell => q.bid,
            };
            let Some(p) = Price::from_f64(px).or_else(|| (px == 0.0).then_some(Price::ZERO)) else {
                return;
            };
            let ratio = leg.qty.to_f64() / c.units.to_f64();
            net += if leg.side == Side::Buy {
                ratio * px
            } else {
                -ratio * px
            };
            pxs.push((p, m.two_sided().map(|q| q.mid())));
        }
        if c.net_limit.is_some_and(|l| net > l.to_f64() + 1e-9) {
            return;
        }
        let c = self.combos.shift_remove(&combo).expect("checked");
        for ((cid, leg), (px, mid)) in c.legs.into_iter().zip(pxs) {
            let inst = self.instruments.get(leg.sym).expect("checked on accept");
            let fee = self.fee.fee(&FeeInput {
                inst,
                side: leg.side,
                qty: leg.qty,
                px,
                maker: false,
                tif: c.tif,
            });
            *self.positions.entry(leg.sym).or_default() += leg.side.sign() * leg.qty.0;
            self.book_fill(leg.sym, leg.side, leg.qty, px, fee);
            self.stats.fills += 1;
            self.fills.push(FillRecord {
                ts,
                cid,
                sym: leg.sym,
                side: leg.side,
                qty: leg.qty,
                px,
                fee,
                maker: false,
                mid,
            });
            self.report(
                ts,
                cid,
                OrderUpdate::Fill {
                    cum_qty: leg.qty,
                    avg_px: px,
                    cum_fee: fee,
                },
            );
        }
    }

    fn account(&mut self, ts: Timestamp, ev: AccountEvent) {
        self.book
            .apply_account(&ev)
            .expect("one multiplier per symbol");
        self.out.push_back(Event::new(ts, EventKind::Account(ev)));
    }

    fn book_fill(&mut self, sym: SymbolId, side: Side, qty: Qty, px: Price, fee: Money) {
        let mult = self.instruments.get(sym).map_or(1, |i| i.multiplier);
        self.book
            .apply(&Fill::at_price(sym, side, qty, px, fee, mult))
            .expect("one multiplier per symbol");
    }

    fn on_corporate(&mut self, ts: Timestamp, ca: &CorporateAction) {
        match *ca {
            CorporateAction::Split { sym, from, to } => {
                // Resting orders on a splitting symbol are cancelled: their
                // prices and sizes are on the old scale.
                let stale: Vec<ClientOrderId> = self
                    .working
                    .iter()
                    .filter(|(_, w)| w.intent.sym == sym)
                    .map(|(c, _)| *c)
                    .collect();
                for cid in stale {
                    self.working.shift_remove(&cid);
                    self.stats.canceled += 1;
                    self.report(ts, cid, OrderUpdate::Canceled);
                }
                if let Some(q) = self.positions.get_mut(&sym)
                    && !q.is_zero()
                    && from > 0
                    && to > 0
                {
                    *q = *q * Decimal::from(to) / Decimal::from(from);
                    self.account(ts, AccountEvent::Split { sym, from, to });
                }
            }
            CorporateAction::CashDividend { sym, per_share } => {
                let q = self.position(sym);
                if !q.is_zero() {
                    let mult = self.instruments.get(sym).map_or(1, |i| i.multiplier);
                    self.account(
                        ts,
                        AccountEvent::Cash {
                            amount: Money(q * per_share * Decimal::from(mult)),
                            reason: CashReason::Dividend(sym),
                        },
                    );
                }
            }
        }
    }

    /// Settles options expiring on or before the close at `ts` (its UTC
    /// date): OCC auto-exercise at $0.01 or more in the money, physical
    /// delivery at the strike; otherwise expired at zero.
    fn expire_options(&mut self, ts: Timestamp) {
        let Ok(t) = ts.to_jiff() else { return };
        let today = jiff::tz::Offset::UTC.to_datetime(t).date();
        let held: Vec<(SymbolId, Decimal)> = self
            .positions
            .iter()
            .filter(|(_, q)| !q.is_zero())
            .map(|(s, q)| (*s, *q))
            .collect();
        for (sym, qty) in held {
            let Some(inst) = self.instruments.get(sym) else {
                continue;
            };
            let InstrumentId::EquityOption {
                underlying,
                expiry,
                right,
                strike,
            } = &inst.id
            else {
                continue;
            };
            if *expiry > today {
                continue;
            }
            let (right, strike, mult) = (*right, *strike, inst.multiplier);
            let und = self.instruments.lookup(&InstrumentId::Equity {
                ticker: underlying.clone(),
            });
            let spot = und
                .and_then(|u| self.market.get(u.0 as usize))
                .and_then(SymMarket::mark);
            let (Some(und), Some(spot)) = (und, spot) else {
                self.stats.unsettled_expiries += 1;
                continue;
            };
            // Orders on a dead contract cannot fill.
            let dead: Vec<ClientOrderId> = self
                .working
                .iter()
                .filter(|(_, w)| w.intent.sym == sym)
                .map(|(c, _)| *c)
                .collect();
            for cid in dead {
                self.working.shift_remove(&cid);
                self.stats.expired += 1;
                self.report(ts, cid, OrderUpdate::Expired);
            }
            let k = strike.to_f64();
            let itm = match right {
                Right::Call => spot - k,
                Right::Put => k - spot,
            };
            let long = qty.is_sign_positive();
            let close_side = if long { Side::Sell } else { Side::Buy };
            let mut fills = vec![Fill::at_price(
                sym,
                close_side,
                Qty(qty.abs()),
                Price::ZERO,
                Money::ZERO,
                mult,
            )];
            let kind = if itm >= 0.01 {
                let deliver = match (right, long) {
                    (Right::Call, true) | (Right::Put, false) => Side::Buy,
                    _ => Side::Sell,
                };
                let shares = qty.abs() * Decimal::from(mult);
                fills.push(Fill::at_price(
                    und,
                    deliver,
                    Qty(shares),
                    strike,
                    Money::ZERO,
                    1,
                ));
                *self.positions.entry(und).or_default() += deliver.sign() * shares;
                if long {
                    ExpiryKind::Exercised
                } else {
                    ExpiryKind::Assigned
                }
            } else {
                ExpiryKind::Expired
            };
            self.positions.insert(sym, Decimal::ZERO);
            self.stats.option_expiries += 1;
            self.account(
                ts,
                AccountEvent::OptionExpiry {
                    option: sym,
                    kind,
                    fills,
                    venue_ref: None,
                },
            );
        }
    }

    fn slot(&mut self, sym: SymbolId) -> &mut SymMarket {
        let i = sym.0 as usize;
        if i >= self.market.len() {
            self.market.resize_with(i + 1, SymMarket::default);
        }
        &mut self.market[i]
    }

    /// Shows the broker a market event. Fill reports it causes are queued at
    /// the event's time; the driver delivers them before the event itself
    /// (order reports sort first), so a strategy learns of its fill before
    /// it sees the print that caused it.
    pub fn on_market(&mut self, ev: &Event) {
        let ts = ev.ts;
        let sym = match &ev.kind {
            EventKind::Quote(q) => {
                let s = self.slot(q.sym);
                s.quote = Some(*q);
                s.quote_at = Some(ts);
                q.sym
            }
            EventKind::Trade(t) => {
                self.slot(t.sym).trade = Some(*t);
                t.sym
            }
            EventKind::Bar(b) => {
                self.slot(b.sym).bar = Some((ts, *b));
                b.sym
            }
            EventKind::Session(s) => {
                self.on_session(ts, s.phase);
                return;
            }
            EventKind::Corporate(ca) => {
                self.on_corporate(ts, ca);
                return;
            }
            _ => return,
        };
        if !self.combos.is_empty() && matches!(ev.kind, EventKind::Quote(_)) {
            let hit: Vec<ClientOrderId> = self
                .combos
                .iter()
                .filter(|(_, c)| c.legs.iter().any(|(_, l)| l.sym == sym))
                .map(|(id, _)| *id)
                .collect();
            for id in hit {
                self.try_combo(ts, id);
            }
        }
        if self.working.is_empty() {
            return;
        }
        let ids: Vec<ClientOrderId> = self
            .working
            .iter()
            .filter(|(_, w)| w.intent.sym == sym)
            .map(|(c, _)| *c)
            .collect();
        for cid in ids {
            let trig = match &ev.kind {
                EventKind::Quote(q) => Trigger::Quote(q),
                EventKind::Trade(t) => Trigger::Trade(t),
                EventKind::Bar(b) => Trigger::Bar(ts, b),
                _ => unreachable!("filtered above"),
            };
            self.try_fill(ts, cid, trig);
        }
    }

    fn on_session(&mut self, ts: Timestamp, phase: SessionPhase) {
        match phase {
            SessionPhase::Open => {
                for w in self.working.values_mut() {
                    w.session_opened = true;
                }
            }
            SessionPhase::Close => {
                // Day orders die at the close; market-on-close orders are
                // about to fill on the closing print, so they stay.
                let expired: Vec<ClientOrderId> = self
                    .working
                    .iter()
                    .filter(|(_, w)| matches!(w.intent.tif, TimeInForce::Day | TimeInForce::Opg))
                    .map(|(c, _)| *c)
                    .collect();
                for cid in expired {
                    self.working.shift_remove(&cid);
                    self.stats.expired += 1;
                    self.report(ts, cid, OrderUpdate::Expired);
                }
                let day: Vec<ClientOrderId> = self
                    .combos
                    .iter()
                    .filter(|(_, c)| c.tif == TimeInForce::Day)
                    .map(|(id, _)| *id)
                    .collect();
                for id in day {
                    self.end_combo(ts, id, OrderUpdate::Expired);
                }
                self.expire_options(ts);
                self.last_close_equity = Some(self.equity());
            }
            SessionPhase::PreOpen => {}
        }
    }

    fn try_fill(&mut self, ts: Timestamp, cid: ClientOrderId, trig: Trigger<'_>) {
        let Some(w) = self.working.get_mut(&cid) else {
            return;
        };
        let m = self
            .market
            .get(w.intent.sym.0 as usize)
            .copied()
            .unwrap_or_default();

        // Auction orders bypass the continuous fill model.
        let decision = match w.intent.tif {
            TimeInForce::Cls => match trig {
                Trigger::Bar(_, b) if b.span_secs >= DAILY_SECS => Some(FillAt {
                    px: b.close,
                    qty: None,
                    maker: false,
                }),
                _ => None,
            },
            TimeInForce::Opg => match trig {
                Trigger::Bar(_, b) if w.session_opened => Some(FillAt {
                    px: b.open,
                    qty: None,
                    maker: false,
                }),
                _ => None,
            },
            _ => {
                if !w.triggered {
                    w.triggered = match w.intent.kind.stop() {
                        None => true,
                        Some(stop) => stop_hit(w.intent.side, stop.to_f64(), trig, &m),
                    };
                }
                if !w.triggered {
                    return;
                }
                let effective = match w.intent.kind {
                    OrderKind::Market | OrderKind::Stop { .. } => Effective::Market,
                    OrderKind::Limit { limit } | OrderKind::StopLimit { limit, .. } => {
                        Effective::Limit(limit.to_f64())
                    }
                };
                let view = OrderView {
                    intent: &w.intent,
                    effective,
                    remaining: w.remaining(),
                    arrived: w.arrived,
                };
                let d = self.fill.fill(&view, trig, &m);
                // Fill-or-kill: the whole quantity or nothing.
                match (w.intent.tif, d) {
                    (TimeInForce::Fok, Some(f)) if f.qty.is_some_and(|q| q < w.remaining()) => None,
                    _ => d,
                }
            }
        };
        let Some(f) = decision else { return };
        let Some(px) = Price::from_f64(f.px) else {
            return;
        };
        let qty = f.qty.unwrap_or(w.remaining()).min(w.remaining());
        if qty.is_zero() {
            return;
        }
        let inst = self
            .instruments
            .get(w.intent.sym)
            .expect("checked on accept");
        let fee = self.fee.fee(&FeeInput {
            inst,
            side: w.intent.side,
            qty,
            px,
            maker: f.maker,
            tif: w.intent.tif,
        });
        *self.positions.entry(w.intent.sym).or_default() += w.intent.side.sign() * qty.0;
        let fill = Fill::at_price(w.intent.sym, w.intent.side, qty, px, fee, inst.multiplier);
        self.book.apply(&fill).expect("one multiplier per symbol");
        w.filled += qty;
        w.value += qty.0 * px.0;
        w.fees += fee;
        let avg = if w.filled.0 == qty.0 {
            px
        } else {
            Price(w.value / w.filled.0)
        };
        let update = OrderUpdate::Fill {
            cum_qty: w.filled,
            avg_px: avg,
            cum_fee: w.fees,
        };
        let rec = FillRecord {
            ts,
            cid,
            sym: w.intent.sym,
            side: w.intent.side,
            qty,
            px,
            fee,
            maker: f.maker,
            mid: m.two_sided().map(|q| q.mid()),
        };
        let done = w.remaining().is_zero();
        if done {
            self.working.shift_remove(&cid);
        }
        self.stats.fills += 1;
        self.fills.push(rec);
        self.report(ts, cid, update);
    }
}

/// Has the market reached a stop? Buy stops trigger at or above the stop,
/// sell stops at or below, on a trade, a bar's range or the quote's touch.
/// A close price as a [`Price`]: zero included, which a mark never is.
pub(crate) fn close_px(x: f64) -> Option<Price> {
    if x == 0.0 {
        Some(Price(Decimal::ZERO))
    } else {
        Price::from_f64(x)
    }
}

fn stop_hit(side: Side, stop: f64, trig: Trigger<'_>, m: &SymMarket) -> bool {
    let (lo, hi) = match trig {
        Trigger::Trade(t) => (t.price, t.price),
        Trigger::Bar(_, Bar { low, high, .. }) => (*low, *high),
        Trigger::Quote(q) if q.is_two_sided() => (q.bid, q.ask),
        Trigger::Arrival => match m.mark() {
            Some(p) => (p, p),
            None => return false,
        },
        Trigger::Quote(_) => return false,
    };
    match side {
        Side::Buy => hi >= stop,
        Side::Sell => lo <= stop,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rust_decimal_macros::dec;
    use stratwright_core::{Instrument, InstrumentId, Quote, SessionEvent, StrategyId};

    use super::*;
    use crate::models::{BpsOfNotional, QuoteTouch};

    fn setup() -> (SimBroker, SymbolId) {
        let mut inst = Instruments::default();
        let sym = inst.intern(Instrument::with_defaults(InstrumentId::Equity {
            ticker: "SPY".into(),
        }));
        let b = SimBroker::new(VenueCapabilities::permissive(), inst, Box::new(QuoteTouch))
            .with_fees(Box::new(BpsOfNotional { bps: dec!(1) }))
            .with_latency(Box::new(FixedLatency(Duration::from_millis(5))));
        (b, sym)
    }

    fn submit(
        cid: u128,
        sym: SymbolId,
        side: Side,
        qty: Decimal,
        kind: OrderKind,
        tif: TimeInForce,
    ) -> Command {
        Command::Submit {
            strategy: StrategyId(0),
            cid: ClientOrderId::from_random_bits(cid),
            intent: OrderIntent {
                sym,
                side,
                qty: Qty(qty),
                kind,
                tif,
                extended_hours: false,
                position_intent: None,
            },
        }
    }

    fn quote(ts: i64, sym: SymbolId, bid: f64, ask: f64) -> Event {
        Event::new(
            Timestamp::from_secs(ts),
            EventKind::Quote(Quote {
                sym,
                bid,
                ask,
                bid_size: 100.0,
                ask_size: 100.0,
            }),
        )
    }

    fn drain(b: &mut SimBroker) -> Vec<(Timestamp, OrderUpdate)> {
        std::iter::from_fn(|| b.pop_report())
            .map(|e| match e.kind {
                EventKind::Order(o) => (e.ts, o.update),
                _ => unreachable!(),
            })
            .collect()
    }

    fn setup_with(model: Box<dyn FillModel>) -> (SimBroker, SymbolId) {
        let mut inst = Instruments::default();
        let sym = inst.intern(Instrument::with_defaults(InstrumentId::Equity {
            ticker: "SPY".into(),
        }));
        let b = SimBroker::new(VenueCapabilities::permissive(), inst, model)
            .with_latency(Box::new(FixedLatency(Duration::from_millis(5))));
        (b, sym)
    }

    fn trade(ts: i64, sym: SymbolId, price: f64, size: f64) -> Event {
        Event::new(
            Timestamp::from_secs(ts),
            EventKind::Trade(stratwright_core::Trade { sym, price, size }),
        )
    }

    fn day_bar(ts: i64, sym: SymbolId, span_secs: u32, open: f64, close: f64) -> Event {
        Event::new(
            Timestamp::from_secs(ts),
            EventKind::Bar(Bar {
                sym,
                span_secs,
                open,
                high: open.max(close) + 1.0,
                low: open.min(close) - 1.0,
                close,
                volume: 1e6,
            }),
        )
    }

    fn fill_of(u: &OrderUpdate) -> Option<(Decimal, Decimal)> {
        match u {
            OrderUpdate::Fill {
                cum_qty, avg_px, ..
            } => Some((cum_qty.0, avg_px.0)),
            _ => None,
        }
    }

    #[test]
    fn partial_fills_on_trades_average_their_prices() {
        let (mut b, sym) = setup_with(Box::new(crate::models::Participation {
            inner: crate::models::LimitTradeThrough,
            max_frac: 0.5,
        }));
        b.send(
            Timestamp::from_secs(1),
            &submit(
                1,
                sym,
                Side::Buy,
                dec!(5),
                OrderKind::Market,
                TimeInForce::Gtc,
            ),
        );
        b.arrive_until(Timestamp::from_secs(2));
        drain(&mut b);
        b.on_market(&trade(3, sym, 10.0, 6.0)); // half of 6: 3
        b.on_market(&trade(4, sym, 9.0, 8.0)); // half of 8 is 4, 2 left
        let fills: Vec<(Decimal, Decimal)> = drain(&mut b)
            .iter()
            .filter_map(|(_, u)| fill_of(u))
            .collect();
        assert_eq!(fills, [(dec!(3), dec!(10)), (dec!(5), dec!(9.6))]);
        assert_eq!(b.open_orders(), 0);
        assert_eq!(b.stats().fills, 2);
        // The venue kept the last trade, for its marks.
        assert_eq!(b.mark(sym), Some(Price(dec!(9))));
    }

    #[test]
    fn auction_orders_wait_for_their_auction() {
        let (mut b, sym) = setup();
        b.send(
            Timestamp::from_secs(1),
            &submit(
                1,
                sym,
                Side::Buy,
                dec!(1),
                OrderKind::Market,
                TimeInForce::Opg,
            ),
        );
        b.send(
            Timestamp::from_secs(1),
            &submit(
                2,
                sym,
                Side::Buy,
                dec!(1),
                OrderKind::Market,
                TimeInForce::Cls,
            ),
        );
        b.arrive_until(Timestamp::from_secs(2));
        drain(&mut b);
        // Before the open, and on a minute bar: neither fills.
        b.on_market(&day_bar(3, sym, 60, 100.0, 101.0));
        assert!(drain(&mut b).is_empty());
        // After the open, the opening order takes the next bar's open; the
        // closing order waits for the daily bar's close.
        b.on_market(&Event::new(
            Timestamp::from_secs(4),
            EventKind::Session(SessionEvent::new(SessionPhase::Open)),
        ));
        b.on_market(&day_bar(5, sym, 60, 102.0, 103.0));
        let r = drain(&mut b);
        assert_eq!(r.len(), 1);
        assert_eq!(fill_of(&r[0].1), Some((dec!(1), dec!(102))));
        b.on_market(&day_bar(6, sym, 86_400, 99.0, 104.5));
        let r = drain(&mut b);
        assert_eq!(fill_of(&r[0].1), Some((dec!(1), dec!(104.5))));
        assert_eq!(b.open_orders(), 0);
    }

    #[test]
    fn fill_or_kill_takes_all_or_nothing_and_stops_trigger_at_the_stop() {
        let (mut b, sym) = setup_with(Box::new(crate::models::Participation {
            inner: QuoteTouch,
            max_frac: 1.0,
        }));
        // 100 shown at the ask: 101 is too many, 100 is all of it.
        b.on_market(&quote(1, sym, 99.0, 100.0));
        b.send(
            Timestamp::from_secs(1),
            &submit(
                1,
                sym,
                Side::Buy,
                dec!(101),
                OrderKind::Market,
                TimeInForce::Fok,
            ),
        );
        b.send(
            Timestamp::from_secs(1),
            &submit(
                2,
                sym,
                Side::Buy,
                dec!(100),
                OrderKind::Market,
                TimeInForce::Fok,
            ),
        );
        b.arrive_until(Timestamp::from_secs(2));
        let r = drain(&mut b);
        let ups: Vec<&OrderUpdate> = r.iter().map(|(_, u)| u).collect();
        assert_eq!(ups.len(), 4, "{ups:?}");
        assert_eq!(*ups[1], OrderUpdate::Canceled, "{ups:?}");
        assert_eq!(fill_of(ups[3]), Some((dec!(100), dec!(100))), "{ups:?}");

        // A buy stop at 101 triggers when the ask reaches it exactly; a
        // one-sided quote triggers nothing.
        let stop = |cid, side, px| {
            submit(
                cid,
                sym,
                side,
                dec!(1),
                OrderKind::Stop { stop: Price(px) },
                TimeInForce::Gtc,
            )
        };
        b.send(Timestamp::from_secs(3), &stop(3, Side::Buy, dec!(101)));
        b.send(Timestamp::from_secs(3), &stop(4, Side::Sell, dec!(98)));
        b.arrive_until(Timestamp::from_secs(4));
        drain(&mut b);
        b.on_market(&quote(5, sym, 0.0, 102.0));
        b.on_market(&quote(5, sym, 97.0, 0.0));
        assert!(drain(&mut b).is_empty(), "one-sided quotes trigger no stop");
        b.on_market(&quote(6, sym, 100.5, 101.0));
        let r = drain(&mut b);
        assert_eq!(r.len(), 1);
        assert_eq!(fill_of(&r[0].1), Some((dec!(1), dec!(101))));
        b.on_market(&quote(7, sym, 98.0, 98.5));
        let r = drain(&mut b);
        assert_eq!(
            fill_of(&r[0].1),
            Some((dec!(1), dec!(98))),
            "a sell stop at its bid"
        );
    }

    #[test]
    fn market_order_waits_out_latency_then_fills_at_the_touch() {
        let (mut b, sym) = setup();
        b.on_market(&quote(10, sym, 99.0, 101.0));
        b.send(
            Timestamp::from_secs(10),
            &submit(
                1,
                sym,
                Side::Buy,
                dec!(2),
                OrderKind::Market,
                TimeInForce::Day,
            ),
        );
        assert!(drain(&mut b).is_empty(), "nothing before the latency");
        let due = b.next_arrival().unwrap();
        assert_eq!(
            due,
            Timestamp::from_secs(10).saturating_add(Duration::from_millis(5))
        );
        b.arrive_until(due);
        let r = drain(&mut b);
        assert_eq!(r[0], (due, OrderUpdate::Accepted));
        // 2 × 101 = 202 notional; 1 bp = 0.0202.
        assert_eq!(
            r[1].1,
            OrderUpdate::Fill {
                cum_qty: Qty(dec!(2)),
                avg_px: Price(dec!(101)),
                cum_fee: Money(dec!(0.0202))
            }
        );
        assert_eq!(b.open_orders(), 0);
        assert_eq!(b.fills()[0].mid, Some(100.0));
        assert_eq!(
            b.stats(),
            BrokerStats {
                accepted: 1,
                fills: 1,
                ..BrokerStats::default()
            }
        );
    }

    #[test]
    fn duplicate_ids_capabilities_cancel_and_day_expiry() {
        let (mut b, sym) = setup();
        let t = Timestamp::from_secs(1);
        let lim = OrderKind::Limit {
            limit: Price(dec!(90)),
        };
        b.send(
            t,
            &submit(7, sym, Side::Buy, dec!(1), lim, TimeInForce::Day),
        );
        b.send(
            t,
            &submit(7, sym, Side::Buy, dec!(1), lim, TimeInForce::Day),
        );
        b.arrive_until(Timestamp::from_secs(2));
        let r = drain(&mut b);
        assert_eq!(r[0].1, OrderUpdate::Accepted);
        assert_eq!(
            r[1].1,
            OrderUpdate::Rejected(RejectReason::DuplicateClientId)
        );

        // Fractional shares on a venue without them.
        b.caps
            .assets
            .iter_mut()
            .for_each(|(_, a)| a.fractional_qty = false);
        b.send(
            t,
            &submit(8, sym, Side::Buy, dec!(0.5), lim, TimeInForce::Day),
        );
        b.arrive_until(Timestamp::from_secs(2));
        assert!(matches!(
            drain(&mut b)[0].1,
            OrderUpdate::Rejected(RejectReason::Unsupported(_))
        ));

        b.send(
            t,
            &Command::Cancel {
                strategy: StrategyId(0),
                cid: ClientOrderId::from_random_bits(99),
            },
        );
        b.arrive_until(Timestamp::from_secs(2));
        assert_eq!(drain(&mut b)[0].1, OrderUpdate::CancelRejected);

        b.on_market(&Event::new(
            Timestamp::from_secs(3),
            EventKind::Session(SessionEvent::new(SessionPhase::Close)),
        ));
        assert_eq!(
            drain(&mut b)[0].1,
            OrderUpdate::Expired,
            "order 7 dies at the close"
        );
        assert_eq!(b.open_orders(), 0);
        assert_eq!(
            b.stats(),
            BrokerStats {
                accepted: 1,
                rejected: 2,
                expired: 1,
                ..BrokerStats::default()
            }
        );
    }

    #[test]
    fn replace_reports_old_then_new_and_ioc_never_rests() {
        let (mut b, sym) = setup();
        let t = Timestamp::from_secs(1);
        let lim = |p| OrderKind::Limit { limit: Price(p) };
        b.send(
            t,
            &submit(1, sym, Side::Buy, dec!(1), lim(dec!(90)), TimeInForce::Gtc),
        );
        b.send(
            t,
            &Command::Replace {
                strategy: StrategyId(0),
                cid: ClientOrderId::from_random_bits(1),
                new_cid: ClientOrderId::from_random_bits(2),
                qty: Qty(dec!(3)),
                kind: lim(dec!(91)),
            },
        );
        b.arrive_until(Timestamp::from_secs(2));
        let r = drain(&mut b);
        assert_eq!(
            r[1].1,
            OrderUpdate::Replaced {
                new_cid: ClientOrderId::from_random_bits(2)
            }
        );
        assert_eq!(r[2].1, OrderUpdate::Accepted);
        // The quote comes down to the new limit: maker fill at 91.
        b.on_market(&quote(3, sym, 90.0, 90.5));
        let r = drain(&mut b);
        assert!(
            matches!(r[0].1, OrderUpdate::Fill { cum_qty, avg_px, .. } if cum_qty == Qty(dec!(3)) && avg_px == Price(dec!(91)))
        );

        b.send(
            t,
            &submit(3, sym, Side::Buy, dec!(1), lim(dec!(80)), TimeInForce::Ioc),
        );
        b.arrive_until(Timestamp::from_secs(4));
        let r = drain(&mut b);
        assert_eq!(r[1].1, OrderUpdate::Canceled);
        assert_eq!(
            b.stats(),
            BrokerStats {
                accepted: 3,
                fills: 1,
                canceled: 1,
                replaced: 1,
                ..BrokerStats::default()
            }
        );
    }

    #[test]
    fn stops_trigger_then_fill_and_market_on_close_takes_the_daily_close() {
        let (mut b, sym) = setup();
        let t = Timestamp::from_secs(1);
        b.on_market(&quote(1, sym, 99.0, 101.0));
        b.send(
            t,
            &submit(
                1,
                sym,
                Side::Sell,
                dec!(1),
                OrderKind::Stop {
                    stop: Price(dec!(95)),
                },
                TimeInForce::Day,
            ),
        );
        b.send(
            t,
            &submit(
                2,
                sym,
                Side::Buy,
                dec!(1),
                OrderKind::Market,
                TimeInForce::Cls,
            ),
        );
        b.arrive_until(Timestamp::from_secs(2));
        assert_eq!(drain(&mut b).len(), 2, "two acks, no fills");
        b.on_market(&quote(5, sym, 94.0, 94.5));
        let r = drain(&mut b);
        assert!(matches!(r[0].1, OrderUpdate::Fill { avg_px, .. } if avg_px == Price(dec!(94))));
        b.on_market(&Event::new(
            Timestamp::from_secs(9),
            EventKind::Bar(Bar {
                sym,
                span_secs: 86_400,
                open: 100.0,
                high: 102.0,
                low: 93.0,
                close: 97.25,
                volume: 1e6,
            }),
        ));
        let r = drain(&mut b);
        assert!(matches!(r[0].1, OrderUpdate::Fill { avg_px, .. } if avg_px == Price(dec!(97.25))));
        assert_eq!(
            b.stats(),
            BrokerStats {
                accepted: 2,
                fills: 2,
                ..BrokerStats::default()
            }
        );
    }

    fn opt(strike: i64, right: Right) -> Instrument {
        Instrument::with_defaults(InstrumentId::EquityOption {
            underlying: "SPY".into(),
            expiry: jiff::civil::date(2026, 12, 18),
            right,
            strike: Price(Decimal::from(strike)),
        })
    }

    fn leg(cid: u128, sym: SymbolId, side: Side, qty: Decimal) -> (ClientOrderId, OrderIntent) {
        (
            ClientOrderId::from_random_bits(cid),
            OrderIntent {
                sym,
                side,
                qty: Qty(qty),
                kind: OrderKind::Market,
                tif: TimeInForce::Day,
                extended_hours: false,
                position_intent: None,
            },
        )
    }

    fn all(b: &mut SimBroker) -> Vec<Event> {
        std::iter::from_fn(|| b.pop_report()).collect()
    }

    #[test]
    fn combos_fill_all_legs_on_fresh_quotes_within_the_net_limit() {
        let (b, _spy) = setup();
        let mut b = b.with_combo_quotes(ComboQuotes::AfterArrival);
        let c1 = SymbolId(1);
        let c2 = SymbolId(2);
        for (sym, k) in [(c1, 700), (c2, 750)] {
            b.send(
                Timestamp::from_secs(1),
                &Command::Register {
                    sym,
                    instrument: opt(k, Right::Call),
                },
            );
        }
        b.on_market(&quote(5, c1, 20.0, 21.0));
        b.on_market(&quote(5, c2, 5.0, 5.5));
        let combo = |cid: u128, limit: Option<Price>| Command::SubmitCombo {
            strategy: StrategyId(0),
            combo: ClientOrderId::from_random_bits(cid),
            legs: vec![
                leg(cid, c1, Side::Buy, dec!(3)),
                leg(cid + 1, c2, Side::Sell, dec!(3)),
            ],
            units: Qty(dec!(3)),
            net_limit: limit,
            tif: TimeInForce::Day,
        };
        // Debit 21 − 5 = 16 per unit: a 15.50 limit waits, a market fills.
        b.send(
            Timestamp::from_secs(10),
            &combo(10, Some(Price(dec!(15.5)))),
        );
        b.send(Timestamp::from_secs(10), &combo(20, None));
        b.arrive_until(Timestamp::from_secs(11));
        assert_eq!(
            all(&mut b).len(),
            4,
            "four Accepted, no fills on stale quotes"
        );
        b.on_market(&quote(20, c1, 20.0, 21.0));
        assert!(all(&mut b).is_empty(), "one fresh leg is not enough");
        b.on_market(&quote(20, c2, 5.0, 5.5));
        let fills: Vec<(ClientOrderId, OrderUpdate)> = all(&mut b)
            .into_iter()
            .map(|e| match e.kind {
                EventKind::Order(o) => (o.cid, o.update),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(fills.len(), 2);
        assert!(
            matches!(fills[0].1, OrderUpdate::Fill { avg_px, .. } if avg_px == Price(dec!(21)))
        );
        assert!(matches!(fills[1].1, OrderUpdate::Fill { avg_px, .. } if avg_px == Price(dec!(5))));
        assert_eq!((b.position(c1), b.position(c2)), (dec!(3), dec!(-3)));
        assert_eq!(
            (b.book().qty(c1), b.book().qty(c2)),
            (Qty(dec!(3)), Qty(dec!(-3)))
        );
        // 3 × (21 − 5) × 100 = 4,800 debit, plus 1 bp on 7,800 traded.
        assert_eq!(b.book().cash(), Money(dec!(-4800.78)));
        // The limit order is still working; the close expires both legs.
        b.on_market(&Event::new(
            Timestamp::from_secs(30),
            EventKind::Session(SessionEvent::new(SessionPhase::Close)),
        ));
        let exp = drain_orders(&mut b);
        assert_eq!(
            exp.iter().filter(|u| **u == OrderUpdate::Expired).count(),
            2
        );
        assert_eq!(
            b.stats(),
            BrokerStats {
                accepted: 4,
                fills: 2,
                expired: 2,
                ..BrokerStats::default()
            }
        );
    }

    #[test]
    fn a_combo_fills_at_exactly_its_net_limit_per_unit() {
        let (mut b, _spy) = setup();
        let (c1, c2) = (SymbolId(1), SymbolId(2));
        for (sym, k) in [(c1, 700), (c2, 750)] {
            b.send(
                Timestamp::from_secs(1),
                &Command::Register {
                    sym,
                    instrument: opt(k, Right::Call),
                },
            );
        }
        b.on_market(&quote(5, c1, 20.0, 21.0));
        b.on_market(&quote(5, c2, 5.0, 5.5));
        // Two units of 2 legs each: per unit, 2 × 21 − 2 × 5 = 32 debit.
        let combo = |cid: u128, limit: Decimal| Command::SubmitCombo {
            strategy: StrategyId(0),
            combo: ClientOrderId::from_random_bits(cid),
            legs: vec![
                leg(cid, c1, Side::Buy, dec!(4)),
                leg(cid + 1, c2, Side::Sell, dec!(4)),
            ],
            units: Qty(dec!(2)),
            net_limit: Some(Price(limit)),
            tif: TimeInForce::Ioc,
        };
        b.send(Timestamp::from_secs(10), &combo(10, dec!(31.99)));
        b.send(Timestamp::from_secs(10), &combo(20, dec!(32)));
        b.arrive_until(Timestamp::from_secs(11));
        let ups = drain_orders(&mut b);
        let fills = ups
            .iter()
            .filter(|u| matches!(u, OrderUpdate::Fill { .. }))
            .count();
        assert_eq!(fills, 2, "{ups:?}");
        assert_eq!((b.position(c1), b.position(c2)), (dec!(4), dec!(-4)));
        assert_eq!(
            b.stats(),
            BrokerStats {
                accepted: 4,
                fills: 2,
                canceled: 2,
                ..BrokerStats::default()
            },
            "the 31.99 limit, IOC, is canceled leg by leg"
        );
    }

    /// The account answer: the venue's own books, marked at its quotes,
    /// with open orders holding buying power and position.
    /// An engine's books: 9,000 cash, 10 SPY at 480, a short put at 4.20
    /// (an instrument this venue has not seen), and a closed position.
    fn engine_books(venue: &Instruments) -> (Ledger, Instruments, SymbolId) {
        let mut inst = venue.clone();
        let put = inst.intern(Instrument::with_defaults(
            InstrumentId::parse_occ("SPY270115P00500000").unwrap(),
        ));
        let gone = inst.intern(Instrument::with_defaults(InstrumentId::equity("QQQ")));
        let mut l = Ledger::new(Money(dec!(9000)));
        let spy = SymbolId(0);
        l.adopt(spy, Qty(dec!(10)), Price(dec!(480)), 1).unwrap();
        l.adopt(put, Qty(dec!(-1)), Price(dec!(4.2)), 100).unwrap();
        for side in [Side::Buy, Side::Sell] {
            l.apply(&stratwright_core::Fill::at_price(
                gone,
                side,
                Qty(dec!(2)),
                Price(dec!(400)),
                Money::ZERO,
                1,
            ))
            .unwrap();
        }
        assert_eq!(l.cash(), Money(dec!(9000)));
        (l, inst, put)
    }

    #[test]
    fn seed_starts_the_books_from_an_engines_and_a_close_realizes_against_its_cost() {
        let (b, spy) = setup();
        let mut b = b.with_cash(Money(dec!(1)));
        let (ledger, inst, put) = engine_books(b.instruments());
        b.seed(&ledger, &inst).unwrap();
        assert_eq!(
            b.instruments().lookup(&inst.get(put).unwrap().id),
            Some(put)
        );
        assert_eq!((b.position(spy), b.position(put)), (dec!(10), dec!(-1)));
        assert_eq!(b.position(SymbolId(2)), Decimal::ZERO);
        let a = b.account_snapshot(Timestamp::from_secs(0));
        assert_eq!(a.cash, Some(Money(dec!(9000))));
        let held: Vec<(Option<SymbolId>, Qty, Option<Price>)> = a
            .positions
            .iter()
            .map(|p| (p.sym, p.qty, p.avg_entry_price))
            .collect();
        assert_eq!(
            held,
            vec![
                (Some(spy), Qty(dec!(10)), Some(Price(dec!(480)))),
                (Some(put), Qty(dec!(-1)), Some(Price(dec!(4.2)))),
            ],
            "the closed position is not carried"
        );
        // Unmarked: at cost, the put's ×100 included.
        assert_eq!(a.equity, Some(Money(dec!(9000) + dec!(4800) - dec!(420))));
        assert_eq!(b.book().position(put).unwrap().multiplier, 100);
        assert!(b.book().position(SymbolId(2)).is_none());

        // Selling the 10 at 500 realizes 20 a share over the seeded cost.
        b.on_market(&quote(10, spy, 500.0, 501.0));
        b.send(
            Timestamp::from_secs(10),
            &submit(
                1,
                spy,
                Side::Sell,
                dec!(10),
                OrderKind::Market,
                TimeInForce::Day,
            ),
        );
        b.arrive_until(Timestamp::from_secs(11));
        drain(&mut b);
        assert_eq!(b.position(spy), Decimal::ZERO);
        assert_eq!(b.book().realized(), Money(dec!(200)));
        // 5,000 in, less 1 bp.
        assert_eq!(b.book().cash(), Money(dec!(9000) + dec!(5000) - dec!(0.5)));
    }

    #[test]
    fn seed_is_refused_after_a_fill_or_for_another_numbering_and_changes_nothing() {
        let (b, spy) = setup();
        let mut b = b.with_cash(Money(dec!(10000)));
        let (ledger, inst, _) = engine_books(b.instruments());

        // Numbered otherwise: QQQ is the engine's first instrument.
        let mut other = Instruments::default();
        other.intern(Instrument::with_defaults(InstrumentId::equity("QQQ")));
        other.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        let err = b.seed(&ledger, &other).unwrap_err();
        assert_eq!(err, "QQQ is 1 here, 0 in the engine");
        assert_eq!(b.instruments().len(), 1, "nothing interned");
        assert_eq!(b.book().cash(), Money(dec!(10000)));
        assert!(b.book().positions().next().is_none());

        b.on_market(&quote(10, spy, 99.0, 101.0));
        b.send(
            Timestamp::from_secs(10),
            &submit(
                1,
                spy,
                Side::Buy,
                dec!(1),
                OrderKind::Market,
                TimeInForce::Day,
            ),
        );
        b.arrive_until(Timestamp::from_secs(11));
        drain(&mut b);
        let (cash, n) = (b.book().cash(), b.instruments().len());
        let err = b.seed(&ledger, &inst).unwrap_err();
        assert!(err.contains("filled"), "{err}");
        assert_eq!((b.book().cash(), b.position(spy)), (cash, dec!(1)));
        assert_eq!(b.instruments().len(), n);
    }

    #[test]
    fn account_snapshots_book_fills_mark_positions_and_count_open_orders() {
        let (b, spy) = setup();
        let mut b = b.with_cash(Money(dec!(10000)));
        let t = Timestamp::from_secs;
        let fresh = b.account_snapshot(t(0));
        let ten_k = Some(Money(dec!(10000)));
        assert_eq!(
            (fresh.as_of, fresh.cash, fresh.equity),
            (Some(t(0)), ten_k, ten_k)
        );
        assert_eq!(fresh.buying_power, Some(Money(dec!(10000))));
        assert!(fresh.positions.is_empty() && fresh.orders.is_empty());
        assert!(fresh.last_equity.is_none());

        b.on_market(&quote(10, spy, 99.0, 101.0));
        b.send(
            t(10),
            &submit(
                1,
                spy,
                Side::Buy,
                dec!(10),
                OrderKind::Market,
                TimeInForce::Day,
            ),
        );
        b.arrive_until(t(11));
        drain(&mut b);
        // 10 × 101 = 1,010 plus 1 bp = 0.101.
        let cash = Money(dec!(10000) - dec!(1010) - dec!(0.101));
        b.on_market(&quote(12, spy, 102.0, 104.0));
        // A resting sell holds 4 of the 10; a resting buy holds 3 × 100.
        let limit = |px: Decimal| OrderKind::Limit { limit: Price(px) };
        b.send(
            t(12),
            &submit(
                2,
                spy,
                Side::Sell,
                dec!(4),
                limit(dec!(110)),
                TimeInForce::Gtc,
            ),
        );
        b.send(
            t(12),
            &submit(
                3,
                spy,
                Side::Buy,
                dec!(3),
                limit(dec!(100)),
                TimeInForce::Gtc,
            ),
        );
        b.arrive_until(t(13));
        drain(&mut b);

        let a = b.account_snapshot(t(13));
        assert_eq!(a.cash, Some(cash));
        assert_eq!(
            a.equity,
            Some(Money(cash.0 + dec!(1030))),
            "marked at the 103 mid"
        );
        assert_eq!(a.buying_power, Some(Money(cash.0 - dec!(300))));
        assert_eq!(a.options_buying_power, a.buying_power, "no short puts");
        assert_eq!(a.maintenance_margin, None);
        let p = &a.positions[..];
        assert_eq!(p.len(), 1);
        assert_eq!(
            (p[0].sym, p[0].qty, p[0].qty_available),
            (Some(spy), Qty(dec!(10)), Some(Qty(dec!(6))))
        );
        assert_eq!(p[0].avg_entry_price, Some(Price(dec!(101))));
        assert_eq!(p[0].current_price, Some(Price(dec!(103))));
        assert_eq!(p[0].market_value, Some(Money(dec!(1030))));
        assert_eq!(p[0].unrealized_pl, Some(Money(dec!(20))));
        assert_eq!(p[0].unrealized_plpc, Some(dec!(20) / dec!(1010)));
        // Both resting orders are listed, working, with their limits.
        let o: Vec<(Side, Option<Qty>, Option<Price>, bool)> = a
            .orders
            .iter()
            .map(|o| (o.side, o.qty, o.limit_price, o.status.is_working()))
            .collect();
        assert_eq!(o.len(), 2);
        let (sell, buy) = (Some(Price(dec!(110))), Some(Price(dec!(100))));
        assert!(o.contains(&(Side::Sell, Some(Qty(dec!(4))), sell, true)));
        assert!(o.contains(&(Side::Buy, Some(Qty(dec!(3))), buy, true)));
        assert!(
            a.orders
                .iter()
                .all(|o| o.cid.is_some() && o.sym == Some(spy))
        );
        assert!(a.orders.iter().all(|o| o.position_intent.is_none()));
        assert_eq!(
            b.book().qty(spy),
            Qty(b.position(spy)),
            "books agree with positions"
        );

        // The close records equity; Gtc orders survive it.
        b.on_market(&Event::new(
            t(20),
            EventKind::Session(SessionEvent::new(SessionPhase::Close)),
        ));
        assert_eq!(b.account_snapshot(t(20)).last_equity, a.equity);
        assert_eq!(b.open_orders(), 2);
    }

    /// Short puts set aside their strike in options buying power; open
    /// option buys and debit combos count at their multiplier.
    #[test]
    fn account_snapshots_reserve_short_put_strikes_and_open_option_debits() {
        let (b, _spy) = setup();
        let mut b = b.with_cash(Money(dec!(100000)));
        let t = Timestamp::from_secs;
        let (put, c1, c2) = (SymbolId(1), SymbolId(2), SymbolId(3));
        for (sym, inst) in [
            (put, opt(690, Right::Put)),
            (c1, opt(700, Right::Call)),
            (c2, opt(750, Right::Call)),
        ] {
            b.send(
                t(1),
                &Command::Register {
                    sym,
                    instrument: inst,
                },
            );
        }
        b.on_market(&quote(2, put, 2.0, 2.2));
        b.on_market(&quote(2, c1, 20.0, 21.0));
        b.on_market(&quote(2, c2, 5.0, 5.5));
        b.send(
            t(2),
            &submit(
                1,
                put,
                Side::Sell,
                dec!(2),
                OrderKind::Market,
                TimeInForce::Day,
            ),
        );
        b.arrive_until(t(3));
        drain(&mut b);
        // Sold 2 × 2.0 × 100 = 400, less 1 bp = 0.04.
        let cash = dec!(100000) + dec!(400) - dec!(0.04);
        // An open option buy: 1 × 1.50 × 100; a debit combo: 2 × 15 × 100.
        let limit = |px: Decimal| OrderKind::Limit { limit: Price(px) };
        b.send(
            t(4),
            &submit(
                2,
                c1,
                Side::Buy,
                dec!(1),
                limit(dec!(1.5)),
                TimeInForce::Gtc,
            ),
        );
        b.send(
            t(4),
            &Command::SubmitCombo {
                strategy: StrategyId(0),
                combo: ClientOrderId::from_random_bits(50),
                legs: vec![
                    leg(50, c1, Side::Buy, dec!(2)),
                    leg(51, c2, Side::Sell, dec!(2)),
                ],
                units: Qty(dec!(2)),
                net_limit: Some(Price(dec!(15))),
                tif: TimeInForce::Day,
            },
        );
        b.arrive_until(t(5));
        drain_orders(&mut b);
        let a = b.account_snapshot(t(5));
        assert_eq!(a.cash, Some(Money(cash)));
        let open_buys = dec!(150) + dec!(3000);
        assert_eq!(a.buying_power, Some(Money(cash - open_buys)));
        assert_eq!(
            a.options_buying_power,
            Some(Money(cash - open_buys - dec!(690) * dec!(100) * dec!(2))),
            "690 strike × 100 × 2 short puts set aside"
        );
        let p = a.positions.iter().find(|p| p.sym == Some(put)).unwrap();
        assert_eq!(
            (p.qty, p.qty_available),
            (Qty(dec!(-2)), Some(Qty(dec!(-2))))
        );
        assert_eq!(
            p.market_value,
            Some(Money(dec!(-420))),
            "short at the 2.10 mid"
        );
        assert_eq!(p.unrealized_pl, Some(Money(dec!(-20))));
        assert_eq!(a.equity, Some(Money(cash - dec!(420))));
        // The option buy and both combo legs are open.
        assert_eq!(a.orders.len(), 3);
        assert!(
            a.orders
                .iter()
                .all(|o| o.status == VenueOrderStatus::Accepted)
        );
    }

    /// Orders in flight read as pending; a position with no mark has no
    /// price, value or P&L rather than a made-up one.
    #[test]
    fn account_snapshots_show_pending_orders_and_leave_unmarked_positions_unpriced() {
        let (b, spy) = setup();
        let mut b = b.with_cash(Money(dec!(10000)));
        let t = Timestamp::from_secs;
        let limit = |px: Decimal| OrderKind::Limit { limit: Price(px) };
        let buy = submit(
            1,
            spy,
            Side::Buy,
            dec!(2),
            limit(dec!(90)),
            TimeInForce::Gtc,
        );
        b.send(t(1), &buy);
        let a = b.account_snapshot(t(1));
        assert_eq!(a.orders.len(), 1);
        assert_eq!(a.orders[0].status, VenueOrderStatus::PendingNew);
        assert!(a.orders[0].status.is_working());
        b.arrive_until(t(2));
        drain(&mut b);
        let st = b.account_snapshot(t(2)).orders[0].status.clone();
        assert_eq!(st, VenueOrderStatus::Accepted);

        b.send(
            t(3),
            &Command::Replace {
                strategy: StrategyId(0),
                cid: ClientOrderId::from_random_bits(1),
                new_cid: ClientOrderId::from_random_bits(2),
                qty: Qty(dec!(2)),
                kind: limit(dec!(91)),
            },
        );
        let st = b.account_snapshot(t(3)).orders[0].status.clone();
        assert_eq!(st, VenueOrderStatus::PendingReplace);
        assert!(!st.is_working(), "on its way to being replaced");
        b.arrive_until(t(4));
        drain(&mut b);
        let cancel = Command::Cancel {
            strategy: StrategyId(0),
            cid: ClientOrderId::from_random_bits(2),
        };
        b.send(t(5), &cancel);
        let st = b.account_snapshot(t(5)).orders[0].status.clone();
        assert_eq!(st, VenueOrderStatus::PendingCancel);
        b.arrive_until(t(6));
        drain(&mut b);
        assert!(b.account_snapshot(t(6)).orders.is_empty());

        // A fill, then the venue loses its market data for the symbol: the
        // position has no mark.
        b.on_market(&quote(7, spy, 99.0, 101.0));
        let mkt = submit(
            3,
            spy,
            Side::Buy,
            dec!(1),
            OrderKind::Market,
            TimeInForce::Day,
        );
        b.send(t(7), &mkt);
        b.arrive_until(t(8));
        drain(&mut b);
        b.market[spy.0 as usize] = SymMarket::default();
        let a = b.account_snapshot(t(9));
        let p = &a.positions[0];
        assert_eq!(p.qty, Qty(dec!(1)));
        assert_eq!(p.avg_entry_price, Some(Price(dec!(101))));
        assert_eq!(
            (
                p.current_price,
                p.market_value,
                p.unrealized_pl,
                p.unrealized_plpc
            ),
            (None, None, None, None)
        );
        let cost = dec!(101);
        assert_eq!(a.equity, Some(Money(a.cash.unwrap().0 + cost)), "at cost");
    }

    /// Like Alpaca's, the venue's open orders carry the position intent
    /// they were sent with: in flight, working, mid-replace and replaced,
    /// and on combo legs. An order sent without one has none.
    #[test]
    fn account_snapshots_carry_each_orders_position_intent() {
        use stratwright_core::PositionIntent::*;
        let (b, spy) = setup();
        let mut b = b.with_cash(Money(dec!(10000)));
        let t = Timestamp::from_secs;
        let limit = |px: Decimal| OrderKind::Limit { limit: Price(px) };
        let mut buy = submit(
            1,
            spy,
            Side::Buy,
            dec!(2),
            limit(dec!(90)),
            TimeInForce::Gtc,
        );
        if let Command::Submit { intent, .. } = &mut buy {
            intent.position_intent = Some(BuyToOpen);
        }
        let plain = submit(
            9,
            spy,
            Side::Buy,
            dec!(1),
            limit(dec!(80)),
            TimeInForce::Gtc,
        );
        b.send(t(1), &buy);
        b.send(t(1), &plain);
        let intents = |b: &SimBroker, at| {
            let mut v: Vec<_> = b
                .account_snapshot(t(at))
                .orders
                .into_iter()
                .map(|o| (o.cid.unwrap(), o.position_intent, o.status))
                .collect();
            v.sort_by_key(|(c, ..)| *c);
            v
        };
        let (c1, c2, c9) = (
            ClientOrderId::from_random_bits(1),
            ClientOrderId::from_random_bits(2),
            ClientOrderId::from_random_bits(9),
        );
        assert_eq!(
            intents(&b, 1),
            vec![
                (c1, Some(BuyToOpen), VenueOrderStatus::PendingNew),
                (c9, None, VenueOrderStatus::PendingNew),
            ]
        );
        b.arrive_until(t(2));
        drain(&mut b);
        assert_eq!(
            intents(&b, 2)[0],
            (c1, Some(BuyToOpen), VenueOrderStatus::Accepted)
        );
        b.send(
            t(3),
            &Command::Replace {
                strategy: StrategyId(0),
                cid: c1,
                new_cid: c2,
                qty: Qty(dec!(2)),
                kind: limit(dec!(91)),
            },
        );
        assert_eq!(
            intents(&b, 3)[0],
            (c1, Some(BuyToOpen), VenueOrderStatus::PendingReplace),
            "the order being replaced keeps its own"
        );
        b.arrive_until(t(4));
        drain(&mut b);
        assert_eq!(
            intents(&b, 4),
            vec![
                (c2, Some(BuyToOpen), VenueOrderStatus::Accepted),
                (c9, None, VenueOrderStatus::Accepted),
            ],
            "the replacement takes it over"
        );
        b.send(
            t(5),
            &Command::Cancel {
                strategy: StrategyId(0),
                cid: c2,
            },
        );
        assert_eq!(
            intents(&b, 5)[0],
            (c2, Some(BuyToOpen), VenueOrderStatus::PendingCancel)
        );
        b.arrive_until(t(6));
        drain(&mut b);

        // Combo legs, in flight and resting.
        let qqq = SymbolId(1);
        b.send(
            t(7),
            &Command::Register {
                sym: qqq,
                instrument: Instrument::with_defaults(InstrumentId::equity("QQQ")),
            },
        );
        let (l1, mut i1) = leg(50, spy, Side::Buy, dec!(1));
        let (l2, mut i2) = leg(51, qqq, Side::Sell, dec!(1));
        i1.position_intent = Some(BuyToOpen);
        i2.position_intent = Some(SellToOpen);
        b.send(
            t(7),
            &Command::SubmitCombo {
                strategy: StrategyId(0),
                combo: l1,
                legs: vec![(l1, i1), (l2, i2)],
                units: Qty(dec!(1)),
                net_limit: Some(Price(dec!(0.01))),
                tif: TimeInForce::Day,
            },
        );
        let legs = |v: Vec<(ClientOrderId, _, VenueOrderStatus)>| {
            v.into_iter()
                .filter(|(c, ..)| *c == l1 || *c == l2)
                .map(|(c, pi, _)| (c, pi))
                .collect::<Vec<_>>()
        };
        // Ids 50 and 51: already in order.
        let want = vec![(l1, Some(BuyToOpen)), (l2, Some(SellToOpen))];
        assert_eq!(legs(intents(&b, 7)), want);
        b.arrive_until(t(8));
        drain(&mut b);
        assert_eq!(legs(intents(&b, 8)), want, "resting");
    }

    /// Like Alpaca, the venue refuses an intent naming the other side, and
    /// a close larger than what its books hold to close, less what working
    /// orders on that side already hold; combo legs too.
    #[test]
    fn the_venue_refuses_closes_it_cannot_cover() {
        use stratwright_core::PositionIntent::{self, *};
        let (b, spy) = setup();
        let mut b = b.with_cash(Money(dec!(10000)));
        let t = Timestamp::from_secs;
        let mut now = 0;
        let mut send = |b: &mut SimBroker, cid: u128, side, qty, pi: Option<PositionIntent>| {
            now += 10;
            let mut c = submit(
                cid,
                spy,
                side,
                qty,
                OrderKind::Limit {
                    limit: Price(dec!(110)),
                },
                TimeInForce::Gtc,
            );
            if let Command::Submit { intent, .. } = &mut c {
                intent.position_intent = pi;
            }
            b.send(t(now), &c);
            b.arrive_until(t(now + 1));
            drain_orders(b)
        };
        let refused = |u: &[OrderUpdate]| match u {
            [OrderUpdate::Rejected(RejectReason::Other(m))] => m.clone(),
            other => panic!("{other:?}"),
        };
        let u = send(&mut b, 1, Side::Sell, dec!(1), Some(SellToClose));
        assert!(refused(&u).contains("exceeds the 0 available"), "{u:?}");

        b.on_market(&quote(30, spy, 99.0, 101.0));
        send(&mut b, 2, Side::Buy, dec!(5), Some(BuyToOpen));
        assert_eq!(b.book().qty(spy), Qty(dec!(5)));
        // A resting sell without an intent holds 3 of the 5.
        let u = send(&mut b, 3, Side::Sell, dec!(3), None);
        assert_eq!(u, [OrderUpdate::Accepted]);
        let u = send(&mut b, 4, Side::Sell, dec!(3), Some(SellToClose));
        assert!(
            refused(&u).contains("close of 3 exceeds the 2 available"),
            "{u:?}"
        );
        let u = send(&mut b, 5, Side::Sell, dec!(2), Some(SellToClose));
        assert_eq!(u, [OrderUpdate::Accepted]);
        let u = send(&mut b, 6, Side::Buy, dec!(1), Some(BuyToClose));
        assert!(
            refused(&u).contains("exceeds the 0 available"),
            "nothing short: {u:?}"
        );
        let u = send(&mut b, 7, Side::Buy, dec!(1), Some(SellToClose));
        assert!(refused(&u).contains("disagrees with side Buy"), "{u:?}");

        // Replacing the close of 2: the old order no longer counts, so 2
        // again passes; 3 is refused and the old order stays working.
        let replace = |b: &mut SimBroker, at: i64, old: u128, new: u128, qty| {
            b.send(
                t(at),
                &Command::Replace {
                    strategy: StrategyId(0),
                    cid: ClientOrderId::from_random_bits(old),
                    new_cid: ClientOrderId::from_random_bits(new),
                    qty: Qty(qty),
                    kind: OrderKind::Limit {
                        limit: Price(dec!(109)),
                    },
                },
            );
            b.arrive_until(t(at + 1));
            drain_orders(b)
        };
        let u = replace(&mut b, 80, 5, 10, dec!(2));
        assert_eq!(
            u,
            [
                OrderUpdate::Replaced {
                    new_cid: ClientOrderId::from_random_bits(10)
                },
                OrderUpdate::Accepted
            ]
        );
        let u = replace(&mut b, 85, 10, 11, dec!(3));
        assert_eq!(u, [OrderUpdate::ReplaceRejected]);
        assert_eq!(b.open_orders(), 2, "the resting sell and the close of 2");
        assert_eq!(
            b.working.get_index_of(&ClientOrderId::from_random_bits(10)),
            Some(1),
            "in place"
        );

        // A combo with an uncovered close leg is refused whole.
        let put = SymbolId(1);
        b.send(
            t(100),
            &Command::Register {
                sym: put,
                instrument: opt(590, Right::Put),
            },
        );
        let (l1, mut i1) = leg(8, put, Side::Buy, dec!(1));
        let (l2, mut i2) = leg(9, spy, Side::Sell, dec!(1));
        i1.position_intent = Some(BuyToOpen);
        i2.position_intent = Some(SellToClose);
        b.send(
            t(100),
            &Command::SubmitCombo {
                strategy: StrategyId(0),
                combo: l1,
                legs: vec![(l1, i1), (l2, i2)],
                units: Qty(dec!(1)),
                net_limit: None,
                tif: TimeInForce::Day,
            },
        );
        b.arrive_until(t(101));
        let u = drain_orders(&mut b);
        assert_eq!(u.len(), 2);
        assert!(u.iter().all(|u| matches!(u, OrderUpdate::Rejected(RejectReason::Other(m)) if m.contains("exceeds the 0 available"))), "{u:?}");
    }

    #[test]
    fn a_close_counts_only_its_own_side_and_symbol() {
        use stratwright_core::PositionIntent::*;
        let (b, spy) = setup();
        let mut b = b.with_cash(Money(dec!(10000)));
        let put = SymbolId(1);
        b.send(
            Timestamp::from_secs(0),
            &Command::Register {
                sym: put,
                instrument: opt(590, Right::Put),
            },
        );
        b.on_market(&quote(1, spy, 99.0, 101.0));
        assert_eq!(
            b.latest_quote(spy).map(|q| (q.bid, q.ask)),
            Some((99.0, 101.0))
        );
        assert_eq!(b.latest_quote(put), None);
        let mut n = 0;
        let mut send = |b: &mut SimBroker, sym, side, qty, pi| {
            n += 1;
            let mut c = submit(
                n,
                sym,
                side,
                qty,
                OrderKind::Limit {
                    limit: Price(dec!(110)),
                },
                TimeInForce::Gtc,
            );
            if let Command::Submit { intent, .. } = &mut c {
                intent.position_intent = pi;
            }
            b.send(Timestamp::from_secs(10 + n as i64), &c);
            b.arrive_until(Timestamp::from_secs(11 + n as i64));
            drain_orders(b)
        };
        send(&mut b, spy, Side::Buy, dec!(5), Some(BuyToOpen));
        // A buy cannot close a long, whatever is working.
        let u = send(&mut b, spy, Side::Buy, dec!(1), Some(BuyToClose));
        assert!(
            matches!(&u[..], [OrderUpdate::Rejected(RejectReason::Other(m))] if m.contains("exceeds the 0 available")),
            "{u:?}"
        );
        // A sell resting on another symbol holds none of SPY, alone or as
        // a combo's leg.
        b.on_market(&quote(30, put, 1.0, 1.2));
        let u = send(&mut b, put, Side::Sell, dec!(1), None);
        assert_eq!(u, [OrderUpdate::Accepted]);
        let (l1, i1) = leg(20, put, Side::Sell, dec!(1));
        let (l2, i2) = leg(21, put, Side::Sell, dec!(1));
        b.send(
            Timestamp::from_secs(40),
            &Command::SubmitCombo {
                strategy: StrategyId(0),
                combo: l1,
                legs: vec![(l1, i1), (l2, i2)],
                units: Qty(dec!(1)),
                net_limit: Some(Price(dec!(-100))),
                tif: TimeInForce::Gtc,
            },
        );
        b.arrive_until(Timestamp::from_secs(41));
        assert_eq!(drain_orders(&mut b).len(), 2, "two legs accepted, working");
        let u = send(&mut b, spy, Side::Sell, dec!(5), Some(SellToClose));
        assert_eq!(u, [OrderUpdate::Accepted], "all five");

        // A replace may not reuse an id the venue has seen.
        b.send(
            Timestamp::from_secs(50),
            &Command::Replace {
                strategy: StrategyId(0),
                cid: ClientOrderId::from_random_bits(4),
                new_cid: ClientOrderId::from_random_bits(1),
                qty: Qty(dec!(4)),
                kind: OrderKind::Limit {
                    limit: Price(dec!(111)),
                },
            },
        );
        b.arrive_until(Timestamp::from_secs(51));
        assert_eq!(drain_orders(&mut b), [OrderUpdate::ReplaceRejected]);
        assert_eq!(b.stats().replaced, 0);
        // A cancel is counted.
        b.send(
            Timestamp::from_secs(60),
            &Command::Cancel {
                strategy: StrategyId(0),
                cid: ClientOrderId::from_random_bits(4),
            },
        );
        b.arrive_until(Timestamp::from_secs(61));
        assert_eq!(drain_orders(&mut b), [OrderUpdate::Canceled]);
        assert_eq!(b.stats().canceled, 1);
    }

    fn drain_orders(b: &mut SimBroker) -> Vec<OrderUpdate> {
        all(b)
            .into_iter()
            .filter_map(|e| match e.kind {
                EventKind::Order(o) => Some(o.update),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn expiry_auto_exercises_a_cent_in_the_money_and_expires_the_rest() {
        let (mut b, spy) = setup();
        let (call, put) = (SymbolId(1), SymbolId(2));
        b.send(
            Timestamp::from_secs(0),
            &Command::Register {
                sym: call,
                instrument: opt(700, Right::Call),
            },
        );
        b.send(
            Timestamp::from_secs(0),
            &Command::Register {
                sym: put,
                instrument: opt(690, Right::Put),
            },
        );
        // A call a cent out of the money, and a put on an underlying the
        // venue has no price for.
        let (otm, blind) = (SymbolId(3), SymbolId(4));
        b.send(
            Timestamp::from_secs(0),
            &Command::Register {
                sym: otm,
                instrument: opt(701, Right::Call),
            },
        );
        b.send(
            Timestamp::from_secs(0),
            &Command::Register {
                sym: blind,
                instrument: Instrument::with_defaults(InstrumentId::EquityOption {
                    underlying: "QQQ".into(),
                    expiry: jiff::civil::date(2026, 12, 18),
                    right: Right::Put,
                    strike: Price(Decimal::from(500)),
                }),
            },
        );
        for sym in [call, put, otm, blind] {
            b.on_market(&quote(1, sym, 1.0, 1.1));
        }
        for (cid, sym) in [(3, otm), (4, blind)] {
            b.send(
                Timestamp::from_secs(1),
                &submit(
                    cid,
                    sym,
                    Side::Buy,
                    dec!(1),
                    OrderKind::Market,
                    TimeInForce::Day,
                ),
            );
        }
        // A bid resting on SPY, which does not expire.
        b.send(
            Timestamp::from_secs(1),
            &submit(
                6,
                spy,
                Side::Buy,
                dec!(1),
                OrderKind::Limit {
                    limit: Price(dec!(1)),
                },
                TimeInForce::Gtc,
            ),
        );
        // A bid resting on the call when it expires.
        b.send(
            Timestamp::from_secs(1),
            &submit(
                5,
                call,
                Side::Buy,
                dec!(1),
                OrderKind::Limit {
                    limit: Price(dec!(0.5)),
                },
                TimeInForce::Gtc,
            ),
        );
        b.send(
            Timestamp::from_secs(1),
            &submit(
                1,
                call,
                Side::Buy,
                dec!(2),
                OrderKind::Market,
                TimeInForce::Day,
            ),
        );
        b.send(
            Timestamp::from_secs(1),
            &submit(
                2,
                put,
                Side::Sell,
                dec!(1),
                OrderKind::Market,
                TimeInForce::Day,
            ),
        );
        b.arrive_until(Timestamp::from_secs(2));
        drain_orders(&mut b);
        // 2026-12-18 21:00 UTC is the 16:00 ET close on expiry day.
        let close = Timestamp::from_secs(1_798_059_600);
        b.on_market(&quote(1_798_059_500, spy, 700.00, 700.04)); // mid 700.02
        b.on_market(&Event::new(
            close,
            EventKind::Session(SessionEvent::new(SessionPhase::Close)),
        ));
        let evs = all(&mut b);
        let expired_orders: Vec<ClientOrderId> = evs
            .iter()
            .filter_map(|e| match &e.kind {
                EventKind::Order(o) if o.update == OrderUpdate::Expired => Some(o.cid),
                _ => None,
            })
            .collect();
        assert_eq!(expired_orders, [ClientOrderId::from_random_bits(5)]);
        let acct: Vec<AccountEvent> = evs
            .into_iter()
            .filter_map(|e| match e.kind {
                EventKind::Account(a) => Some(a),
                _ => None,
            })
            .collect();
        assert_eq!(acct.len(), 3);
        let AccountEvent::OptionExpiry {
            option,
            kind,
            fills,
            ..
        } = &acct[2]
        else {
            panic!()
        };
        assert_eq!(
            (*option, *kind, fills.len()),
            (otm, ExpiryKind::Expired, 1),
            "a cent out"
        );
        assert_eq!(b.position(otm), dec!(0));
        assert_eq!(
            b.position(blind),
            dec!(1),
            "left open: no price to settle at"
        );
        assert_eq!(b.open_orders(), 1, "the SPY bid works on");
        let AccountEvent::OptionExpiry { kind, fills, .. } = &acct[0] else {
            panic!()
        };
        // Call 2 cents in the money: exercised, 200 shares bought at 700.
        assert_eq!(*kind, ExpiryKind::Exercised);
        assert_eq!(
            (fills[1].sym, fills[1].side, fills[1].qty),
            (spy, Side::Buy, Qty(dec!(200)))
        );
        assert_eq!(fills[1].px(), Price(dec!(700)));
        let AccountEvent::OptionExpiry { kind, fills, .. } = &acct[1] else {
            panic!()
        };
        assert_eq!((*kind, fills.len()), (ExpiryKind::Expired, 1));
        assert_eq!((b.position(call), b.position(spy)), (dec!(0), dec!(200)));
        let st = b.stats();
        assert_eq!(
            (st.option_expiries, st.unsettled_expiries, st.expired),
            (3, 1, 1)
        );
    }

    #[test]
    fn splits_scale_positions_cancel_resting_orders_and_dividends_pay_holders() {
        let (mut b, spy) = setup();
        b.on_market(&quote(1, spy, 99.0, 100.0));
        b.send(
            Timestamp::from_secs(1),
            &submit(
                1,
                spy,
                Side::Buy,
                dec!(10),
                OrderKind::Market,
                TimeInForce::Day,
            ),
        );
        b.send(
            Timestamp::from_secs(1),
            &submit(
                2,
                spy,
                Side::Buy,
                dec!(1),
                OrderKind::Limit {
                    limit: Price(dec!(50)),
                },
                TimeInForce::Gtc,
            ),
        );
        b.arrive_until(Timestamp::from_secs(2));
        drain_orders(&mut b);
        b.on_market(&Event::new(
            Timestamp::from_secs(3),
            EventKind::Corporate(CorporateAction::Split {
                sym: spy,
                from: 2,
                to: 3,
            }),
        ));
        // A split with a zero side changes nothing.
        for (from, to) in [(0, 3), (2, 0)] {
            b.on_market(&Event::new(
                Timestamp::from_secs(3),
                EventKind::Corporate(CorporateAction::Split { sym: spy, from, to }),
            ));
        }
        b.on_market(&Event::new(
            Timestamp::from_secs(4),
            EventKind::Corporate(CorporateAction::CashDividend {
                sym: spy,
                per_share: dec!(0.25),
            }),
        ));
        let evs = all(&mut b);
        assert!(matches!(&evs[0].kind, EventKind::Order(o) if o.update == OrderUpdate::Canceled));
        assert!(matches!(
            &evs[1].kind,
            EventKind::Account(AccountEvent::Split { from: 2, to: 3, .. })
        ));
        assert!(
            matches!(&evs[2].kind, EventKind::Account(AccountEvent::Cash { amount, .. }) if *amount == Money(dec!(3.75)))
        );
        assert_eq!(evs.len(), 3);
        assert_eq!(b.position(spy), dec!(15));
        assert_eq!(b.stats().canceled, 1);
        // The venue's books took the split and the dividend too.
        assert_eq!(b.book().qty(spy), Qty(dec!(15)));
        let f = b.fills()[0];
        let cost = stratwright_core::notional(f.qty, f.px, 1);
        let p = b.book().position(spy).unwrap();
        assert_eq!(
            stratwright_core::notional(p.qty, p.avg_cost, 1),
            cost,
            "cost basis kept"
        );
        assert_eq!(
            b.book().cash(),
            Money(dec!(3.75) - cost.0 - f.fee.0),
            "dividend booked"
        );
    }
}
