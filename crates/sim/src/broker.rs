//! SimBroker: a venue in a box. It accepts the engine's commands, applies
//! the venue's capability profile, waits out the latency, then fills against
//! the market data the backtest feeds it, reporting cumulative fills exactly
//! as a live venue does.

use std::collections::{BTreeMap, VecDeque};

use indexmap::IndexMap;
use rust_decimal::Decimal;
use stratwright_core::{
    AccountEvent, Bar, CashReason, ClientOrderId, Command, CorporateAction, Event, EventKind,
    ExpiryKind, Fill, InstrumentId, Instruments, Money, OrderEvent, OrderIntent, OrderKind,
    OrderUpdate, Price, Qty, RejectReason, Right, SessionPhase, Side, SymbolId, TimeInForce,
    Timestamp, VenueCapabilities, capabilities,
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
        }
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
                self.working.shift_remove(&cid);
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
        self.out.push_back(Event::new(ts, EventKind::Account(ev)));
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
        b.on_market(&quote(1, call, 1.0, 1.1));
        b.on_market(&quote(1, put, 1.0, 1.1));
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
        let acct: Vec<AccountEvent> = all(&mut b)
            .into_iter()
            .filter_map(|e| match e.kind {
                EventKind::Account(a) => Some(a),
                _ => None,
            })
            .collect();
        assert_eq!(acct.len(), 2);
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
        assert_eq!(b.stats().option_expiries, 2);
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
                from: 1,
                to: 4,
            }),
        ));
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
            EventKind::Account(AccountEvent::Split { from: 1, to: 4, .. })
        ));
        assert!(
            matches!(&evs[2].kind, EventKind::Account(AccountEvent::Cash { amount, .. }) if *amount == Money(dec!(10)))
        );
        assert_eq!(b.position(spy), dec!(40));
    }
}
