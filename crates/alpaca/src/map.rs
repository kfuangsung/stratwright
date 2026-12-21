//! Pure translations between stratwright and Alpaca's wire types. No IO, so
//! every rule here is unit-tested.

use std::{collections::BTreeMap, str::FromStr};

use alpacars::{
    data::models::{OptionsGreeks, OptionsSnapshot},
    error::AlpacaError,
    trading::{
        enums::PositionSide,
        enums::{OrderSide, OrderStatus, OrderType, TimeInForce, TradeEvent},
        models::{OptionContract, Order, Position as AlpacaPosition, TradeAccount, TradeUpdate},
        requests::{OptionLegRequest, OrderRequest},
    },
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use stratwright_core::{
    AccountEvent, AccountOrder, AccountPosition, AccountSnapshot, ChainGreeks, ChainQuote,
    ChainRequest, ClientOrderId, ExpiryKind, Fill, InstrumentId, Instruments, Money, OrderIntent,
    OrderKind, OrderUpdate, Price, Qty, RejectReason, Side, TimeInForce as Tif, Timestamp,
    UnmodelledEntry, UnmodelledKind,
};
use stratwright_live::{OrderState, VenueError, parse_cid, render_cid};

/// Alpaca's symbol for an instrument: `SPY`, `BTC/USD`, or the OCC symbol.
pub fn symbol(id: &InstrumentId) -> Option<String> {
    match id {
        InstrumentId::Equity { ticker } => Some(ticker.clone()),
        InstrumentId::Crypto { base, quote } => Some(format!("{base}/{quote}")),
        InstrumentId::EquityOption { .. } => id.to_occ(),
    }
}

const CRYPTO_QUOTES: [&str; 4] = ["USDT", "USDC", "USD", "BTC"];

/// The instrument behind an Alpaca position or order symbol. Positions
/// spell crypto without the slash (`BTCUSD`).
pub fn instrument(sym: &str, class: Class) -> Option<InstrumentId> {
    match class {
        Class::Equity => Some(InstrumentId::equity(sym)),
        Class::Option => InstrumentId::parse_occ(sym).ok(),
        Class::Crypto => {
            if let Some((b, q)) = sym.split_once('/') {
                return Some(InstrumentId::crypto(b, q));
            }
            CRYPTO_QUOTES
                .iter()
                .find(|q| sym.len() > q.len() && sym.ends_with(*q))
                .map(|q| InstrumentId::crypto(&sym[..sym.len() - q.len()], *q))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Equity,
    Option,
    Crypto,
}

impl Class {
    pub fn of(a: &alpacars::trading::enums::AssetClass) -> Option<Self> {
        use alpacars::trading::enums::AssetClass as A;
        match a {
            A::UsEquity => Some(Self::Equity),
            A::UsOption => Some(Self::Option),
            A::Crypto => Some(Self::Crypto),
            _ => None,
        }
    }
}

fn dec_str(d: Decimal) -> String {
    d.normalize().to_string()
}

/// The REST order for an intent. `Err` for what Alpaca cannot express.
pub fn order_request(
    cid: ClientOrderId,
    intent: &OrderIntent,
    id: &InstrumentId,
) -> Result<OrderRequest, RejectReason> {
    let sym = symbol(id)
        .ok_or_else(|| RejectReason::Unsupported(format!("no Alpaca symbol for {id}")))?;
    let side = match intent.side {
        Side::Buy => OrderSide::Buy,
        Side::Sell => OrderSide::Sell,
    };
    let mut r = OrderRequest::market(sym, side, dec_str(intent.qty.0));
    r.order_type = match intent.kind {
        OrderKind::Market => OrderType::Market,
        OrderKind::Limit { .. } => OrderType::Limit,
        OrderKind::Stop { .. } => OrderType::Stop,
        OrderKind::StopLimit { .. } => OrderType::StopLimit,
    };
    r.limit_price = intent.kind.limit().map(|p| dec_str(p.0));
    r.stop_price = intent.kind.stop().map(|p| dec_str(p.0));
    r.time_in_force = tif(intent.tif);
    r.extended_hours = intent.extended_hours.then_some(true);
    r.client_order_id = Some(render_cid(cid));
    // Options only: equity orders keep the plain shape Alpaca documents
    // for them.
    if matches!(id, InstrumentId::EquityOption { .. }) {
        r.position_intent = intent.position_intent.map(alpaca_intent);
    }
    Ok(r)
}

fn alpaca_intent(i: stratwright_core::PositionIntent) -> alpacars::trading::enums::PositionIntent {
    use alpacars::trading::enums::PositionIntent as A;
    use stratwright_core::PositionIntent as P;
    match i {
        P::BuyToOpen => A::BuyToOpen,
        P::BuyToClose => A::BuyToClose,
        P::SellToOpen => A::SellToOpen,
        P::SellToClose => A::SellToClose,
    }
}

/// A combo's client id at Alpaca: every leg's id, so a restarted process
/// can tell which leg is which. `swc-` and each id in 26 base32 digits,
/// dot-separated, in the order of the legs' Alpaca symbols: at most 4 legs
/// is 4 + 4×26 + 3 = 111 characters, under Alpaca's 128. It does not parse
/// as a single order's id ([`parse_cid`]), so nothing mistakes it for one.
pub const COMBO_PREFIX: &str = "swc-";

const B32: &[u8; 32] = b"0123456789abcdefghjkmnpqrstvwxyz";

fn b32(v: u128) -> String {
    (0..26)
        .rev()
        .map(|i| B32[((v >> (5 * i)) & 31) as usize] as char)
        .collect()
}

fn un_b32(s: &str) -> Option<u128> {
    if s.len() != 26 {
        return None;
    }
    let mut v: u128 = 0;
    for (i, c) in s.bytes().enumerate() {
        let d = B32.iter().position(|&b| b == c)? as u128;
        // 26 digits carry 130 bits: the first may only use 3.
        if i == 0 && d >= 8 {
            return None;
        }
        v = (v << 5) | d;
    }
    Some(v)
}

/// See [`COMBO_PREFIX`]. `legs` in Alpaca symbol order.
pub fn render_combo(legs: &[ClientOrderId]) -> String {
    let ids: Vec<String> = legs.iter().map(|c| b32(c.as_u128())).collect();
    format!("{COMBO_PREFIX}{}", ids.join("."))
}

/// The leg ids of one of our combos, in Alpaca symbol order.
pub fn parse_combo(s: &str) -> Option<Vec<ClientOrderId>> {
    s.strip_prefix(COMBO_PREFIX)?
        .split('.')
        .map(|p| {
            let v = un_b32(p)?;
            // Only ids stratwright makes: the UUID v4 bits survive.
            let c = ClientOrderId::from_random_bits(v);
            (c.as_u128() == v).then_some(c)
        })
        .collect::<Option<Vec<_>>>()
        .filter(|v| (2..=4).contains(&v.len()))
}

/// The multi-leg (`mleg`) order for a combo, and its leg ids in the order
/// [`render_combo`] put them. Alpaca's rules, refused here rather than at
/// the venue: 2 to 4 legs, distinct contracts, whole leg ratios in lowest
/// terms (GCD 1). `net_limit` keeps its sign: positive is a debit, as at
/// Alpaca.
pub fn combo_request(
    legs: &[(ClientOrderId, OrderIntent, InstrumentId)],
    units: Qty,
    net_limit: Option<Price>,
    t: Tif,
) -> Result<(OrderRequest, Vec<ClientOrderId>), RejectReason> {
    let bad = |m: &str| Err(RejectReason::Unsupported(format!("Alpaca multi-leg: {m}")));
    if !(2..=4).contains(&legs.len()) {
        return bad("2 to 4 legs");
    }
    if units.0 <= Decimal::ZERO || !units.0.fract().is_zero() {
        return bad("whole combo units");
    }
    let mut out = Vec::with_capacity(legs.len());
    for (cid, intent, id) in legs {
        let Some(sym) = symbol(id) else {
            return bad("a leg has no Alpaca symbol");
        };
        let ratio = intent.qty.0 / units.0;
        if ratio <= Decimal::ZERO || !ratio.fract().is_zero() {
            return bad("leg quantities must be whole multiples of the units");
        }
        out.push((
            sym,
            *cid,
            intent.side,
            ratio.normalize(),
            intent.position_intent,
        ));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    if out.windows(2).any(|w| w[0].0 == w[1].0) {
        return bad("legs must be distinct contracts");
    }
    let g = out
        .iter()
        .map(|l| l.3.mantissa().unsigned_abs())
        .fold(0u128, gcd);
    if g != 1 {
        return bad("leg ratios must be in lowest terms");
    }
    let cids: Vec<ClientOrderId> = out.iter().map(|l| l.1).collect();
    let mut r = OrderRequest::mleg(
        dec_str(units.0),
        out.into_iter()
            .map(|(symbol, _, side, ratio, intent)| OptionLegRequest {
                symbol,
                ratio_qty: dec_str(ratio),
                side: Some(match side {
                    Side::Buy => OrderSide::Buy,
                    Side::Sell => OrderSide::Sell,
                }),
                position_intent: intent.map(alpaca_intent),
            })
            .collect(),
    );
    if let Some(l) = net_limit {
        r.order_type = OrderType::Limit;
        r.limit_price = Some(dec_str(l.0));
    }
    r.time_in_force = tif(t);
    r.client_order_id = Some(render_combo(&cids));
    Ok((r, cids))
}

fn gcd(a: u128, b: u128) -> u128 {
    if b == 0 { a } else { gcd(b, a % b) }
}

/// Each leg of one of our combos with its id, matched by symbol. `None`
/// if the order is not ours or its legs are not nested in it.
pub fn combo_legs(o: &Order) -> Option<Vec<(ClientOrderId, &Order)>> {
    let cids = parse_combo(&o.client_order_id)?;
    let mut legs: Vec<&Order> = o.legs.as_ref()?.iter().collect();
    if legs.len() != cids.len() {
        return None;
    }
    legs.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    Some(cids.into_iter().zip(legs).collect())
}

/// Each leg's state, from a multi-leg order with its legs nested: the
/// parent's lifecycle (accepted, canceled, expired, rejected, open) and the
/// leg's own fills. `None` if the order is not one of our combos or its
/// legs are missing.
pub fn combo_states(o: &Order) -> Option<Vec<(ClientOrderId, OrderState)>> {
    let legs = combo_legs(o)?;
    let parent = order_state(o, None);
    Some(
        legs.into_iter()
            .map(|(cid, leg)| {
                let mut updates: Vec<OrderUpdate> = parent
                    .updates
                    .iter()
                    .filter(|u| !matches!(u, OrderUpdate::Fill { .. }))
                    .cloned()
                    .collect();
                if let Some(f) = fill_of(leg) {
                    let at = usize::from(matches!(updates.first(), Some(OrderUpdate::Accepted)));
                    updates.insert(at, f);
                }
                (
                    cid,
                    OrderState {
                        updates,
                        open: parent.open,
                    },
                )
            })
            .collect(),
    )
}

pub fn tif(t: Tif) -> TimeInForce {
    match t {
        Tif::Day => TimeInForce::Day,
        Tif::Gtc => TimeInForce::Gtc,
        Tif::Ioc => TimeInForce::Ioc,
        Tif::Fok => TimeInForce::Fok,
        Tif::Opg => TimeInForce::Opg,
        Tif::Cls => TimeInForce::Cls,
    }
}

/// A failed REST call, as the execution actor needs it: final refusal,
/// retry later, or unknown outcome.
pub fn venue_error(e: &AlpacaError) -> VenueError {
    match e {
        AlpacaError::Api {
            status_code,
            message,
            ..
        } => {
            let m = message.to_ascii_lowercase();
            match *status_code {
                429 => VenueError::RateLimited,
                500.. => VenueError::Transient(message.clone()),
                _ if m.contains("insufficient") => {
                    VenueError::Rejected(RejectReason::InsufficientBuyingPower)
                }
                _ if m.contains("client_order_id")
                    && (m.contains("unique") || m.contains("duplicate")) =>
                {
                    VenueError::Rejected(RejectReason::DuplicateClientId)
                }
                _ if m.contains("market") && m.contains("closed") => {
                    VenueError::Rejected(RejectReason::MarketClosed)
                }
                _ => VenueError::Rejected(RejectReason::Other(format!("{status_code}: {message}"))),
            }
        }
        // The request may have landed: only a resync knows.
        AlpacaError::Http(e) => VenueError::Transient(e.to_string()),
        AlpacaError::Json(e) => VenueError::Transient(format!("unreadable response: {e}")),
        // Credentials are checked at startup; anything else is unexpected.
        other => VenueError::Transient(other.to_string()),
    }
}

/// 404 from a lookup.
pub fn is_not_found(e: &AlpacaError) -> bool {
    matches!(
        e,
        AlpacaError::Api {
            status_code: 404,
            ..
        }
    )
}

fn parse_qty(s: Option<&String>) -> Decimal {
    s.and_then(|s| Decimal::from_str(s).ok())
        .unwrap_or_default()
}

/// The cumulative fill an order carries, if any.
pub fn fill_of(o: &Order) -> Option<OrderUpdate> {
    let cum = parse_qty(o.filled_qty.as_ref());
    if cum <= Decimal::ZERO {
        return None;
    }
    let avg = o
        .filled_avg_price
        .as_ref()
        .and_then(|s| Decimal::from_str(s).ok())
        .filter(|p| *p > Decimal::ZERO)?;
    Some(OrderUpdate::Fill {
        cum_qty: Qty(cum),
        avg_px: Price(avg),
        // Equities are commission-free and Alpaca reports regulatory fees
        // and crypto fees per day, not per fill; the ledger books them from
        // account activities (phase 5).
        cum_fee: Money::ZERO,
    })
}

/// An order's state as reports. `replaced_by`: the client id of the order
/// that replaced it, when it was replaced.
pub fn order_state(o: &Order, replaced_by: Option<ClientOrderId>) -> OrderState {
    use OrderStatus as S;
    let mut updates = vec![];
    let accepted = !matches!(o.status, S::PendingNew | S::Rejected);
    if accepted {
        updates.push(OrderUpdate::Accepted);
    }
    updates.extend(fill_of(o));
    let open = match o.status {
        S::Canceled => {
            updates.push(OrderUpdate::Canceled);
            false
        }
        S::Expired => {
            updates.push(OrderUpdate::Expired);
            false
        }
        S::Replaced => {
            if let Some(n) = replaced_by {
                updates.push(OrderUpdate::Replaced { new_cid: n });
            }
            false
        }
        S::Rejected => {
            updates.push(OrderUpdate::Rejected(RejectReason::Other(
                "rejected by Alpaca".into(),
            )));
            false
        }
        S::Filled => false,
        _ => true,
    };
    OrderState { updates, open }
}

/// What an Alpaca order asked for, for an order this process did not
/// place (after a restart). `None` for what stratwright cannot express.
pub fn intent_of(o: &Order, sym: stratwright_core::SymbolId) -> Option<OrderIntent> {
    let p = |s: &Option<String>| {
        s.as_ref()
            .and_then(|s| Decimal::from_str(s).ok())
            .map(Price)
    };
    let kind = match o.order_type.as_ref()? {
        OrderType::Market => OrderKind::Market,
        OrderType::Limit => OrderKind::Limit {
            limit: p(&o.limit_price)?,
        },
        OrderType::Stop => OrderKind::Stop {
            stop: p(&o.stop_price)?,
        },
        OrderType::StopLimit => OrderKind::StopLimit {
            stop: p(&o.stop_price)?,
            limit: p(&o.limit_price)?,
        },
        _ => return None,
    };
    let tif = match o.time_in_force {
        TimeInForce::Day => Tif::Day,
        TimeInForce::Gtc => Tif::Gtc,
        TimeInForce::Ioc => Tif::Ioc,
        TimeInForce::Fok => Tif::Fok,
        TimeInForce::Opg => Tif::Opg,
        TimeInForce::Cls => Tif::Cls,
        _ => return None,
    };
    Some(OrderIntent {
        sym,
        side: match o.side.as_ref()? {
            OrderSide::Buy => Side::Buy,
            OrderSide::Sell => Side::Sell,
            _ => return None,
        },
        qty: Qty(o.qty.as_ref().and_then(|s| Decimal::from_str(s).ok())?),
        kind,
        tif,
        extended_hours: o.extended_hours,
        position_intent: None,
    })
}

/// One trade update as reports for one of our orders. `None` for orders
/// that are not ours.
pub fn trade_update(
    tu: &TradeUpdate,
    replaced_by: Option<ClientOrderId>,
) -> Option<(ClientOrderId, Vec<OrderUpdate>)> {
    let cid = parse_cid(&tu.order.client_order_id)?;
    use TradeEvent as E;
    let u = match tu.event {
        E::New | E::Accepted => vec![OrderUpdate::Accepted],
        E::Fill | E::PartialFill => fill_of(&tu.order).into_iter().collect(),
        E::Canceled => vec![OrderUpdate::Canceled],
        E::Expired => vec![OrderUpdate::Expired],
        E::Rejected => vec![OrderUpdate::Rejected(RejectReason::Other(
            "rejected by Alpaca".into(),
        ))],
        E::Replaced => replaced_by
            .map(|n| OrderUpdate::Replaced { new_cid: n })
            .into_iter()
            .collect(),
        E::OrderCancelRejected => vec![OrderUpdate::CancelRejected],
        E::OrderReplaceRejected => vec![OrderUpdate::ReplaceRejected],
        _ => vec![],
    };
    Some((cid, u))
}

/// An option-chain answer from Alpaca's chain snapshots: the contracts
/// `req` asks for, sorted (expiry, right, strike), with 0 for a missing
/// quote side. Symbols that do not parse as OCC are left out.
///
/// Each contract also carries the snapshot's quote time, implied volatility
/// and Greeks (see [`chain_greeks`]), and its open interest and
/// tradability from `contracts` (keyed by OCC symbol; see
/// [`contract_info`]).
pub fn chain_quotes<'a>(
    req: &ChainRequest,
    snapshots: impl IntoIterator<Item = &'a OptionsSnapshot>,
    contracts: &BTreeMap<String, ContractInfo>,
) -> Vec<ChainQuote> {
    let mut out: Vec<ChainQuote> = snapshots
        .into_iter()
        .filter_map(|s| {
            let id = InstrumentId::parse_occ(&s.symbol).ok()?;
            req.matches(&id).then(|| {
                let q = s.latest_quote.as_ref();
                let info = contracts.get(&s.symbol).copied().unwrap_or_default();
                ChainQuote {
                    ts: q.and_then(|q| Timestamp::from_jiff(q.timestamp)),
                    iv: s.implied_volatility.filter(|v| v.is_finite() && *v > 0.0),
                    greeks: s.greeks.as_ref().and_then(chain_greeks),
                    open_interest: info.open_interest,
                    tradable: info.tradable,
                    ..ChainQuote::new(
                        id,
                        q.map_or(0.0, |q| q.bid_price),
                        q.map_or(0.0, |q| q.ask_price),
                        q.map_or(0.0, |q| q.bid_size),
                        q.map_or(0.0, |q| q.ask_size),
                    )
                }
            })
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    out
}

/// Alpaca's snapshot Greeks in [`ChainGreeks`] units. Alpaca quotes vega and
/// rho per point (0.01) and theta per calendar day, so they are scaled by
/// 100, 100 and 365. `None` unless all five are present and finite.
pub fn chain_greeks(g: &OptionsGreeks) -> Option<ChainGreeks> {
    let ok = |x: Option<f64>| x.filter(|x| x.is_finite());
    Some(ChainGreeks {
        delta: ok(g.delta)?,
        gamma: ok(g.gamma)?,
        vega: ok(g.vega)? * 100.0,
        theta: ok(g.theta)? * 365.0,
        rho: ok(g.rho)? * 100.0,
    })
}

/// What Alpaca's contract list says of one contract.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ContractInfo {
    /// `None` when there is no count, or one that is not a whole number
    /// (Alpaca sends it as a string).
    pub open_interest: Option<u64>,
    /// `None` when Alpaca leaves the flag out.
    pub tradable: Option<bool>,
}

/// Adds what the contract list says of each contract to `out`, keyed by
/// OCC symbol. A contract it says nothing of is left out.
pub fn contract_info(out: &mut BTreeMap<String, ContractInfo>, contracts: &[OptionContract]) {
    for c in contracts {
        let open_interest = c.open_interest.as_deref().and_then(|s| {
            let s = s.trim();
            s.parse::<u64>().ok().or_else(|| {
                Decimal::from_str(s)
                    .ok()
                    .filter(|d| d.fract().is_zero())?
                    .to_u64()
            })
        });
        let info = ContractInfo {
            open_interest,
            tradable: c.tradable,
        };
        if info != ContractInfo::default() {
            out.insert(c.symbol.clone(), info);
        }
    }
}

/// A decimal as Alpaca writes it (plain, or in scientific notation).
fn decimal(s: &str) -> Option<Decimal> {
    let s = s.trim();
    Decimal::from_str(s)
        .or_else(|_| Decimal::from_scientific(s))
        .ok()
}

/// An Alpaca enum as Alpaca writes it.
macro_rules! raw {
    ($v:expr) => {
        serde_json::to_value($v)
            .ok()
            .and_then(|v| v.as_str().map(str::to_owned))
    };
}

/// How much of `p` an order on `side` can close: its `qty_available`
/// (what working orders do not already hold) when `side` closes it (a sell
/// for a long position, a buy for a short one), else `None`. `None` too
/// when the side or the figure is missing or unreadable.
pub fn close_cover(p: &AlpacaPosition, side: Side) -> Option<Decimal> {
    let long = match p.side {
        PositionSide::Long => true,
        PositionSide::Short => false,
        _ => return None,
    };
    if long != (side == Side::Sell) {
        return None;
    }
    p.qty_available
        .as_deref()
        .and_then(decimal)
        .map(|q| q.abs())
}

/// Alpaca's account, positions and open orders as an [`AccountSnapshot`]
/// stamped `as_of`. A figure Alpaca leaves out, or writes unreadably, is
/// `None`. A position or order stratwright cannot model (an unparseable
/// symbol, an unmodelled asset class, an unreadable quantity or side) is
/// listed in `unmodelled` instead, with Alpaca's symbol unchanged; an asset
/// class the Alpaca client does not know reads `unknown`.
///
/// Position quantities are signed by `side`, whichever sign Alpaca writes
/// them with; `qty_available` is signed like `qty`.
pub fn account_snapshot(
    acct: &TradeAccount,
    positions: &[AlpacaPosition],
    orders: &[Order],
    instruments: &Instruments,
    as_of: Option<Timestamp>,
) -> AccountSnapshot {
    let money = |s: &Option<String>| s.as_deref().and_then(decimal).map(Money);
    let mut out: Vec<AccountPosition> = vec![];
    let mut unmodelled: Vec<UnmodelledEntry> = vec![];
    for p in positions {
        let sign = |q: Decimal| match p.side {
            PositionSide::Short => -q.abs(),
            _ => q,
        };
        let qty = decimal(&p.qty).map(sign);
        let id = Class::of(&p.asset_class)
            .ok_or("unmodelled asset class")
            .and_then(|c| instrument(&p.symbol, c).ok_or("unparseable symbol"));
        let (id, qty) = match (id, qty) {
            (Ok(id), Some(qty)) => (id, qty),
            (id, qty) => {
                unmodelled.push(UnmodelledEntry {
                    kind: UnmodelledKind::Position,
                    symbol: p.symbol.clone(),
                    asset_class: raw!(&p.asset_class),
                    qty,
                    side: match p.side {
                        PositionSide::Long => Some(Side::Buy),
                        PositionSide::Short => Some(Side::Sell),
                        _ => None,
                    },
                    reason: id.err().unwrap_or("unreadable quantity").into(),
                });
                continue;
            }
        };
        out.push(AccountPosition {
            sym: instruments.lookup(&id),
            id,
            qty: Qty(qty),
            qty_available: p
                .qty_available
                .as_deref()
                .and_then(decimal)
                .map(|q| Qty(sign(q.abs()))),
            avg_entry_price: decimal(&p.avg_entry_price).map(Price),
            current_price: p.current_price.as_deref().and_then(decimal).map(Price),
            market_value: money(&p.market_value),
            unrealized_pl: money(&p.unrealized_pl),
            unrealized_plpc: p.unrealized_plpc.as_deref().and_then(decimal),
        });
    }
    out.sort_by(|a, b| a.id.cmp(&b.id));
    let (orders, more) = account_orders(orders, instruments);
    unmodelled.extend(more);
    unmodelled.sort_by(|a, b| (&a.symbol, a.kind).cmp(&(&b.symbol, b.kind)));
    AccountSnapshot {
        as_of,
        cash: money(&acct.cash),
        equity: money(&acct.equity),
        last_equity: money(&acct.last_equity),
        buying_power: money(&acct.buying_power),
        options_buying_power: money(&acct.options_buying_power),
        maintenance_margin: money(&acct.maintenance_margin),
        positions: out,
        orders,
        unmodelled,
    }
}

/// Open orders as an account snapshot lists them: a multi-leg order as its
/// legs, each under our id when the combo is ours, ordered by instrument
/// then venue id; and those it cannot model, ordered by symbol.
pub fn account_orders(
    orders: &[Order],
    instruments: &Instruments,
) -> (Vec<AccountOrder>, Vec<UnmodelledEntry>) {
    let mut out = vec![];
    let mut unmodelled = vec![];
    let mut push = |r: Result<AccountOrder, UnmodelledEntry>| match r {
        Ok(o) => out.push(o),
        Err(u) => unmodelled.push(u),
    };
    for o in orders {
        match o.legs.as_deref() {
            Some(legs) if !legs.is_empty() => {
                let ours: Vec<(ClientOrderId, &Order)> = combo_legs(o).unwrap_or_default();
                for leg in legs {
                    let cid = ours
                        .iter()
                        .find(|(_, l)| std::ptr::eq(*l, leg))
                        .map(|(c, _)| *c);
                    push(account_order(leg, cid, instruments));
                }
            }
            _ => push(account_order(o, None, instruments)),
        }
    }
    out.sort_by(|a, b| (&a.id, &a.venue_id).cmp(&(&b.id, &b.venue_id)));
    unmodelled.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    (out, unmodelled)
}

fn account_order(
    o: &Order,
    cid: Option<ClientOrderId>,
    instruments: &Instruments,
) -> Result<AccountOrder, UnmodelledEntry> {
    use alpacars::trading::enums::PositionIntent as A;
    use stratwright_core::{PositionIntent as P, VenueOrderStatus as S};
    let side = match o.side.as_ref() {
        Some(OrderSide::Buy) => Some(Side::Buy),
        Some(OrderSide::Sell) => Some(Side::Sell),
        _ => None,
    };
    let left_out = |reason: &str| UnmodelledEntry {
        kind: UnmodelledKind::Order,
        symbol: o.symbol.clone().unwrap_or_default(),
        asset_class: o.asset_class.as_ref().and_then(|a| raw!(a)),
        qty: o.qty.as_deref().and_then(decimal),
        side,
        reason: reason.into(),
    };
    let sym = o.symbol.as_deref().ok_or_else(|| left_out("no symbol"))?;
    let class = match o.asset_class.as_ref() {
        Some(a) => Class::of(a).ok_or_else(|| left_out("unmodelled asset class"))?,
        None if InstrumentId::parse_occ(sym).is_ok() => Class::Option,
        None if sym.contains('/') => Class::Crypto,
        None => Class::Equity,
    };
    let id = instrument(sym, class).ok_or_else(|| left_out("unparseable symbol"))?;
    let side = side.ok_or_else(|| left_out("unreadable side"))?;
    let status = match &o.status {
        OrderStatus::PendingNew => S::PendingNew,
        OrderStatus::New => S::New,
        OrderStatus::Accepted => S::Accepted,
        OrderStatus::PartiallyFilled => S::PartiallyFilled,
        OrderStatus::PendingReplace => S::PendingReplace,
        OrderStatus::PendingCancel => S::PendingCancel,
        OrderStatus::Held => S::Held,
        OrderStatus::Filled => S::Filled,
        OrderStatus::Canceled => S::Canceled,
        OrderStatus::Expired => S::Expired,
        OrderStatus::Rejected => S::Rejected,
        OrderStatus::Replaced => S::Replaced,
        OrderStatus::DoneForDay => S::DoneForDay,
        other => S::Other(raw!(other).unwrap_or_else(|| "unknown".into())),
    };
    Ok(AccountOrder {
        venue_id: o.id.to_string(),
        client_id: o.client_order_id.clone(),
        cid: cid.or_else(|| parse_cid(&o.client_order_id)),
        sym: instruments.lookup(&id),
        id,
        side,
        // An intent Alpaca names but this build does not know reads as
        // none given.
        position_intent: match o.position_intent.as_ref() {
            Some(A::BuyToOpen) => Some(P::BuyToOpen),
            Some(A::BuyToClose) => Some(P::BuyToClose),
            Some(A::SellToOpen) => Some(P::SellToOpen),
            Some(A::SellToClose) => Some(P::SellToClose),
            _ => None,
        },
        qty: o.qty.as_deref().and_then(decimal).map(Qty),
        filled_qty: Qty(o
            .filled_qty
            .as_deref()
            .and_then(decimal)
            .unwrap_or_default()),
        limit_price: o.limit_price.as_deref().and_then(decimal).map(Price),
        status,
    })
}

/// Option expiries, assignments and exercises among Alpaca account
/// activities (`OPEXP`, `OPASN`, `OPEXC`), as account events, for the
/// contracts in `instruments` whose underlying is not `blocked`. Anything
/// else on a shared account is someone else's.
///
/// - `qty` is the change to the option position: positive closes a short.
/// - The contract closes at zero. An assignment or exercise also delivers
///   `qty × multiplier` shares at the strike (a put assigned or a call
///   exercised buys them; a call assigned or a put exercised sells them).
///   Alpaca books that delivery as a separate `OPTRD` activity, which is
///   not needed here.
/// - An event whose delivery would land on an unknown underlying is left
///   out (and named in the second list): half an assignment is worse than
///   none, and the reconciler reports the difference.
pub fn option_events(
    acts: &[serde_json::Value],
    instruments: &Instruments,
    blocked: &std::collections::BTreeSet<String>,
) -> (Vec<AccountEvent>, Vec<String>) {
    let (mut out, mut skipped) = (vec![], vec![]);
    for a in acts {
        let s = |k: &str| a.get(k).and_then(|v| v.as_str());
        let kind = match s("activity_type") {
            Some("OPEXP") => ExpiryKind::Expired,
            Some("OPASN") => ExpiryKind::Assigned,
            Some("OPEXC") => ExpiryKind::Exercised,
            _ => continue,
        };
        let (Some(id), Some(sym), Some(qty)) = (
            s("id"),
            s("symbol"),
            s("qty").and_then(|q| Decimal::from_str(q).ok()),
        ) else {
            continue;
        };
        let Ok(contract) = InstrumentId::parse_occ(sym) else {
            continue;
        };
        let InstrumentId::EquityOption {
            underlying,
            right,
            strike,
            ..
        } = &contract
        else {
            continue;
        };
        let Some(option) = instruments.lookup(&contract) else {
            continue;
        };
        if blocked.contains(underlying) || qty.is_zero() {
            continue;
        }
        let mult = instruments.get(option).map_or(100, |i| i.multiplier);
        let close_side = if qty > Decimal::ZERO {
            Side::Buy
        } else {
            Side::Sell
        };
        let mut fills = vec![Fill::at_price(
            option,
            close_side,
            Qty(qty.abs()),
            Price::ZERO,
            Money::ZERO,
            mult,
        )];
        if kind != ExpiryKind::Expired {
            let Some(under) = instruments.lookup(&InstrumentId::equity(underlying.clone())) else {
                skipped.push(format!("{id}: {underlying} is not registered"));
                continue;
            };
            use stratwright_core::Right;
            let buys = matches!(
                (kind, right),
                (ExpiryKind::Assigned, Right::Put) | (ExpiryKind::Exercised, Right::Call)
            );
            fills.push(Fill::at_price(
                under,
                if buys { Side::Buy } else { Side::Sell },
                Qty(qty.abs() * Decimal::from(mult)),
                *strike,
                Money::ZERO,
                1,
            ));
        }
        out.push(AccountEvent::OptionExpiry {
            option,
            kind,
            fills,
            venue_ref: Some(id.to_owned()),
        });
    }
    (out, skipped)
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{SymbolId, TimeInForce as Tif};

    use serde_json::{Value, json};

    use super::*;

    fn leg(
        bits: u128,
        occ: &str,
        side: Side,
        qty: Decimal,
    ) -> (ClientOrderId, OrderIntent, InstrumentId) {
        (
            ClientOrderId::from_random_bits(bits),
            OrderIntent {
                sym: SymbolId(0),
                side,
                qty: Qty(qty),
                kind: OrderKind::Market,
                tif: Tif::Day,
                extended_hours: false,
                position_intent: None,
            },
            InstrumentId::parse_occ(occ).unwrap(),
        )
    }

    #[test]
    fn combo_ids_carry_every_leg_and_fit_alpaca() {
        let ids: Vec<ClientOrderId> = [u128::MAX, 0, 0x1234_5678_9abc_def0_1234_5678_9abc_def0, 7]
            .map(ClientOrderId::from_random_bits)
            .to_vec();
        let s = render_combo(&ids);
        assert!(s.len() <= 128, "{}", s.len());
        assert_eq!(parse_combo(&s), Some(ids.clone()));
        // Never mistaken for a single order of ours, or the reverse.
        assert_eq!(parse_cid(&s), None);
        assert_eq!(parse_combo(&render_cid(ids[0])), None);
        assert_eq!(
            parse_combo(&render_combo(&ids[..1])),
            None,
            "one leg is no combo"
        );
        assert_eq!(
            parse_combo("swc-zzzzzzzzzzzzzzzzzzzzzzzzzz.0000000000000000000000000"),
            None
        );
    }

    #[test]
    fn a_vertical_becomes_one_mleg_order_in_symbol_order() {
        // Sold the lower strike first: the request sorts by symbol, and the
        // ids follow their legs.
        let legs = [
            leg(2, "SPY261218P00600000", Side::Sell, dec!(2)),
            leg(1, "SPY261218P00590000", Side::Buy, dec!(2)),
        ];
        let (r, cids) =
            combo_request(&legs, Qty(dec!(2)), Some(Price(dec!(-0.35))), Tif::Day).unwrap();
        assert_eq!(cids, vec![legs[1].0, legs[0].0]);
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["order_class"], "mleg");
        assert_eq!(v["qty"], "2");
        assert_eq!(v["type"], "limit");
        assert_eq!(v["limit_price"], "-0.35", "a credit stays negative");
        assert_eq!(v["legs"][0]["symbol"], "SPY261218P00590000");
        assert_eq!(v["legs"][0]["side"], "buy");
        assert_eq!(v["legs"][1]["ratio_qty"], "1");
        assert!(v["legs"][0].get("position_intent").is_none(), "none given");
        assert!(v.get("symbol").is_none_or(Value::is_null));
        // Each leg's intent goes with that leg.
        let mut legs = legs;
        legs[0].1 = legs[0]
            .1
            .with_position_intent(stratwright_core::PositionIntent::SellToClose);
        legs[1].1 = legs[1]
            .1
            .with_position_intent(stratwright_core::PositionIntent::BuyToOpen);
        let (r, _) = combo_request(&legs, Qty(dec!(2)), None, Tif::Day).unwrap();
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["legs"][0]["position_intent"], "buy_to_open");
        assert_eq!(v["legs"][1]["position_intent"], "sell_to_close");
        assert_eq!(
            parse_combo(v["client_order_id"].as_str().unwrap()),
            Some(cids)
        );
    }

    #[test]
    fn combos_alpaca_cannot_take_are_refused_here() {
        let a = leg(1, "SPY261218P00590000", Side::Buy, dec!(2));
        let b = leg(2, "SPY261218P00600000", Side::Sell, dec!(4));
        let c = leg(3, "SPY261218P00590000", Side::Sell, dec!(1));
        let unsupported =
            |r: Result<_, RejectReason>| matches!(r, Err(RejectReason::Unsupported(_)));
        assert!(unsupported(combo_request(
            std::slice::from_ref(&a),
            Qty(dec!(1)),
            None,
            Tif::Day
        )));
        assert!(
            unsupported(combo_request(
                &[a.clone(), b.clone()],
                Qty(dec!(1)),
                None,
                Tif::Day
            )),
            "2:4 is not lowest terms"
        );
        assert!(
            combo_request(&[a.clone(), b.clone()], Qty(dec!(2)), None, Tif::Day).is_ok(),
            "1:2 is"
        );
        assert!(
            unsupported(combo_request(
                &[a.clone(), b.clone()],
                Qty(dec!(3)),
                None,
                Tif::Day
            )),
            "fractional ratio"
        );
        let a1 = leg(1, "SPY261218P00590000", Side::Buy, dec!(1));
        assert!(
            unsupported(combo_request(&[a1, c], Qty(dec!(1)), None, Tif::Day)),
            "same contract twice"
        );
    }

    #[test]
    fn each_leg_reports_its_own_fill_and_the_parents_lifecycle() {
        let legs = [
            leg(1, "SPY261218P00590000", Side::Buy, dec!(1)),
            leg(2, "SPY261218P00600000", Side::Sell, dec!(1)),
        ];
        let (r, cids) =
            combo_request(&legs, Qty(dec!(1)), Some(Price(dec!(-0.3))), Tif::Day).unwrap();
        let child = |sym: &str, side: &str, px: &str| {
            json!({
                "id": "00000000-0000-4000-8000-0000000000aa", "client_order_id": "x",
                "created_at": "2026-12-10T15:00:00Z", "symbol": sym, "asset_class": "us_option",
                "qty": "1", "filled_qty": "1", "filled_avg_price": px, "order_class": "mleg",
                "type": "market", "side": side, "time_in_force": "day", "status": "filled",
                "extended_hours": false, "ratio_qty": "1"
            })
        };
        let o: Order = serde_json::from_value(json!({
            "id": "00000000-0000-4000-8000-0000000000ff",
            "client_order_id": r.client_order_id.clone().unwrap(),
            "created_at": "2026-12-10T15:00:00Z", "symbol": "", "asset_class": "",
            "qty": "1", "filled_qty": "1", "filled_avg_price": "-0.3", "order_class": "mleg",
            "type": "limit", "limit_price": "-0.3", "time_in_force": "day", "status": "filled",
            "extended_hours": false,
            // Listed out of symbol order: matched by symbol, not position.
            "legs": [child("SPY261218P00600000", "sell", "1.1"), child("SPY261218P00590000", "buy", "0.8")]
        }))
        .unwrap();
        let s = combo_states(&o).unwrap();
        let fill = |px| OrderUpdate::Fill {
            cum_qty: Qty(dec!(1)),
            avg_px: Price(px),
            cum_fee: Money::ZERO,
        };
        assert_eq!(s[0].0, cids[0]);
        assert_eq!(s[0].1.updates, vec![OrderUpdate::Accepted, fill(dec!(0.8))]);
        assert_eq!(s[1].1.updates, vec![OrderUpdate::Accepted, fill(dec!(1.1))]);
        assert!(!s[0].1.open);
        let mut c = o.clone();
        c.status = OrderStatus::Canceled;
        c.legs
            .as_mut()
            .unwrap()
            .iter_mut()
            .for_each(|l| l.filled_qty = Some("0".into()));
        let s = combo_states(&c).unwrap();
        assert_eq!(
            s[1].1.updates,
            vec![OrderUpdate::Accepted, OrderUpdate::Canceled]
        );
        c.legs.as_mut().unwrap().pop();
        assert!(combo_states(&c).is_none(), "a leg missing: ask again");
    }

    #[test]
    fn symbols_round_trip() {
        for (id, s, c) in [
            (InstrumentId::equity("SPY"), "SPY", Class::Equity),
            (InstrumentId::crypto("BTC", "USD"), "BTC/USD", Class::Crypto),
        ] {
            assert_eq!(symbol(&id).as_deref(), Some(s));
            assert_eq!(instrument(s, c), Some(id));
        }
        assert_eq!(
            instrument("BTCUSD", Class::Crypto),
            Some(InstrumentId::crypto("BTC", "USD"))
        );
        assert_eq!(
            instrument("ETHUSDT", Class::Crypto),
            Some(InstrumentId::crypto("ETH", "USDT"))
        );
        let occ = "SPY261218C00700000";
        let id = instrument(occ, Class::Option).unwrap();
        assert_eq!(symbol(&id).as_deref(), Some(occ));
    }

    #[test]
    fn order_requests_carry_our_id_and_exact_decimals() {
        let cid = ClientOrderId::from_random_bits(9);
        let intent = OrderIntent {
            sym: SymbolId(0),
            side: Side::Sell,
            qty: Qty(dec!(0.000150)),
            kind: OrderKind::Limit {
                limit: Price(dec!(101234.50)),
            },
            tif: Tif::Gtc,
            extended_hours: false,
            position_intent: None,
        };
        let r = order_request(cid, &intent, &InstrumentId::crypto("BTC", "USD")).unwrap();
        let j = serde_json::to_value(&r).unwrap();
        assert_eq!(j["symbol"], "BTC/USD");
        assert_eq!(j["qty"], "0.00015");
        assert_eq!(j["limit_price"], "101234.5");
        assert_eq!(j["type"], "limit");
        assert_eq!(j["side"], "sell");
        assert_eq!(j["time_in_force"], "gtc");
        assert_eq!(j["client_order_id"], format!("sw-{cid}"));
        assert!(j.get("extended_hours").is_none());
        assert!(j.get("position_intent").is_none());
    }

    /// Options carry their open/close intent; equities and crypto never do,
    /// whatever the strategy said.
    #[test]
    fn position_intents_go_out_on_options_only() {
        use stratwright_core::PositionIntent;
        let cid = ClientOrderId::from_random_bits(9);
        let base = OrderIntent {
            sym: SymbolId(0),
            side: Side::Buy,
            qty: Qty(dec!(1)),
            kind: OrderKind::Limit {
                limit: Price(dec!(0.05)),
            },
            tif: Tif::Day,
            extended_hours: false,
            position_intent: None,
        };
        let put = InstrumentId::parse_occ("SPY261218P00590000").unwrap();
        let wire = |pi: PositionIntent, id: &InstrumentId| {
            let r = order_request(cid, &base.with_position_intent(pi), id).unwrap();
            serde_json::to_value(&r).unwrap()
        };
        for (pi, name, side) in [
            (PositionIntent::BuyToOpen, "buy_to_open", "buy"),
            (PositionIntent::BuyToClose, "buy_to_close", "buy"),
            (PositionIntent::SellToOpen, "sell_to_open", "sell"),
            (PositionIntent::SellToClose, "sell_to_close", "sell"),
        ] {
            let j = wire(pi, &put);
            assert_eq!(
                (&j["position_intent"], &j["side"]),
                (&Value::from(name), &Value::from(side))
            );
            for id in [
                InstrumentId::equity("SPY"),
                InstrumentId::crypto("BTC", "USD"),
            ] {
                let j = wire(pi, &id);
                assert!(j.get("position_intent").is_none(), "{id}: {j}");
                assert!(j.get("order_class").is_none(), "{id}: {j}");
            }
        }
    }

    fn api(code: u16, msg: &str) -> AlpacaError {
        AlpacaError::Api {
            status_code: code,
            code: 0,
            message: msg.into(),
        }
    }

    #[test]
    fn errors_split_into_final_retry_and_unknown() {
        assert_eq!(
            venue_error(&api(429, "rate limit exceeded")),
            VenueError::RateLimited
        );
        assert!(matches!(
            venue_error(&api(503, "x")),
            VenueError::Transient(_)
        ));
        assert_eq!(
            venue_error(&api(403, "insufficient buying power")),
            VenueError::Rejected(RejectReason::InsufficientBuyingPower)
        );
        assert_eq!(
            venue_error(&api(422, "client_order_id must be unique")),
            VenueError::Rejected(RejectReason::DuplicateClientId)
        );
        assert!(matches!(
            venue_error(&api(
                422,
                "sub-penny increment does not fulfill minimum pricing criteria"
            )),
            VenueError::Rejected(RejectReason::Other(_))
        ));
    }

    fn order(status: &str, filled: &str, avg: Option<&str>, cid: &str) -> Order {
        serde_json::from_value(serde_json::json!({
            "id": "61e69015-8549-4bfd-b9c3-01e75843f47d",
            "client_order_id": cid,
            "created_at": "2026-12-10T15:00:00Z",
            "updated_at": "2026-12-10T15:00:00Z",
            "submitted_at": "2026-12-10T15:00:00Z",
            "asset_class": "us_equity",
            "symbol": "SPY",
            "qty": "10",
            "filled_qty": filled,
            "filled_avg_price": avg,
            "order_class": "",
            "order_type": "limit",
            "type": "limit",
            "side": "buy",
            "time_in_force": "day",
            "limit_price": "500",
            "status": status,
            "extended_hours": false
        }))
        .unwrap()
    }

    #[test]
    fn order_states_become_reports() {
        let cid = ClientOrderId::from_random_bits(1);
        let ours = render_cid(cid);
        let s = order_state(&order("partially_filled", "4", Some("499.5"), &ours), None);
        assert!(s.open);
        assert_eq!(
            s.updates,
            vec![
                OrderUpdate::Accepted,
                OrderUpdate::Fill {
                    cum_qty: Qty(dec!(4)),
                    avg_px: Price(dec!(499.5)),
                    cum_fee: Money::ZERO
                }
            ]
        );
        let s = order_state(&order("canceled", "4", Some("499.5"), &ours), None);
        assert!(!s.open);
        assert_eq!(s.updates.last(), Some(&OrderUpdate::Canceled));
        let s = order_state(&order("pending_new", "0", None, &ours), None);
        assert!(s.open && s.updates.is_empty());
        let n = ClientOrderId::from_random_bits(2);
        let s = order_state(&order("replaced", "0", None, &ours), Some(n));
        assert_eq!(
            s.updates,
            vec![OrderUpdate::Accepted, OrderUpdate::Replaced { new_cid: n }]
        );
    }

    #[test]
    fn intents_are_rebuilt_from_venue_orders() {
        let o = order("new", "0", None, "sw-x");
        let i = intent_of(&o, SymbolId(3)).unwrap();
        assert_eq!(i.sym, SymbolId(3));
        assert_eq!(i.side, Side::Buy);
        assert_eq!(i.qty, Qty(dec!(10)));
        assert_eq!(
            i.kind,
            OrderKind::Limit {
                limit: Price(dec!(500))
            }
        );
        assert_eq!(i.tif, Tif::Day);
    }

    #[test]
    fn foreign_trade_updates_are_ignored() {
        let tu = |cid: &str| -> TradeUpdate {
            serde_json::from_value(serde_json::json!({
                "event": "fill",
                "order": serde_json::to_value(order("filled", "10", Some("500"), cid)).unwrap(),
            }))
            .unwrap()
        };
        assert!(trade_update(&tu("other-bot-put-123"), None).is_none());
        let cid = ClientOrderId::from_random_bits(3);
        let (got, u) = trade_update(&tu(&render_cid(cid)), None).unwrap();
        assert_eq!(got, cid);
        assert!(matches!(u[..], [OrderUpdate::Fill { .. }]));
    }

    #[test]
    fn chain_snapshots_become_sorted_matching_quotes() {
        let snaps: Vec<OptionsSnapshot> = serde_json::from_str(
            r#"[
              {"symbol": "SPY250221C00600000",
               "latestQuote": {"t": "2025-01-02T15:00:00Z", "bp": 1.0, "ap": 1.2, "bs": 3, "as": 4}},
              {"symbol": "SPY250117P00590000",
               "latestQuote": {"t": "2025-01-02T15:00:00Z", "bp": 2.0, "ap": 2.5, "bs": 1, "as": 2}},
              {"symbol": "SPY250117C00700000"},
              {"symbol": "SPY250117P00400000"},
              {"symbol": "not-an-occ-symbol"}
            ]"#,
        )
        .unwrap();
        let req = ChainRequest {
            underlying: "SPY".into(),
            expiry_from: jiff::civil::date(2025, 1, 1),
            expiry_to: jiff::civil::date(2025, 3, 1),
            right: None,
            strike_min: Some(Price(dec!(500))),
            strike_max: None,
        };
        let got = chain_quotes(&req, &snaps, &BTreeMap::new());
        let names: Vec<String> = got.iter().map(|q| q.id.to_occ().unwrap()).collect();
        assert_eq!(
            names,
            [
                "SPY250117P00590000",
                "SPY250117C00700000",
                "SPY250221C00600000"
            ],
            "sorted by expiry, puts first, strike; the 400 put is below the floor"
        );
        assert_eq!((got[0].bid, got[0].ask, got[0].ask_size), (2.0, 2.5, 2.0));
        assert_eq!((got[1].bid, got[1].ask), (0.0, 0.0), "no quote");
        let calls = ChainRequest {
            right: Some(stratwright_core::Right::Call),
            ..req
        };
        assert_eq!(chain_quotes(&calls, &snaps, &BTreeMap::new()).len(), 2);
        assert!(
            got.iter().all(|q| q.iv.is_none()
                && q.greeks.is_none()
                && q.open_interest.is_none()
                && q.tradable.is_none()),
            "nothing reported, nothing invented"
        );
    }

    /// A real snapshot's shape (a SPY put, Dec 2026): quote time, IV and
    /// Greeks come through, Greeks rescaled from Alpaca's per-point and
    /// per-day units; open interest is joined by symbol.
    #[test]
    fn chain_quotes_carry_time_iv_greeks_and_open_interest() {
        let snaps: Vec<OptionsSnapshot> = serde_json::from_str(
            r#"[
              {"symbol": "SPY270115P00600000",
               "latestQuote": {"t": "2026-12-18T21:14:59.13195474Z", "bp": 0.45, "ap": 0.46,
                               "bs": 256, "as": 164},
               "greeks": {"delta": -0.0176, "gamma": 0.0006, "rho": -0.0098,
                          "theta": -0.0542, "vega": 0.086},
               "impliedVolatility": 0.3495},
              {"symbol": "SPY270115P00605000",
               "latestQuote": {"t": "2026-12-18T21:14:00Z", "bp": 0.5, "ap": 0.52,
                               "bs": 1, "as": 1},
               "greeks": {"delta": -0.02, "gamma": 0.0007, "theta": -0.06, "vega": 0.09},
               "impliedVolatility": 0.0},
              {"symbol": "SPY270115P00610000", "impliedVolatility": 0.31}
            ]"#,
        )
        .unwrap();
        let req = ChainRequest {
            underlying: "SPY".into(),
            expiry_from: jiff::civil::date(2027, 1, 15),
            expiry_to: jiff::civil::date(2027, 1, 15),
            right: None,
            strike_min: None,
            strike_max: None,
        };
        let info = |open_interest, tradable| ContractInfo {
            open_interest,
            tradable,
        };
        let oi = BTreeMap::from([
            (
                "SPY270115P00600000".to_string(),
                info(Some(62_378), Some(true)),
            ),
            ("SPY270115P00610000".to_string(), info(Some(0), Some(false))),
            ("SPY270115C00600000".to_string(), info(Some(5), None)),
        ]);
        let got = chain_quotes(&req, &snaps, &oi);
        assert_eq!(got.len(), 3);

        let q = &got[0];
        let t: jiff::Timestamp = "2026-12-18T21:14:59.13195474Z".parse().unwrap();
        assert_eq!(q.ts, Timestamp::from_jiff(t));
        assert_eq!(q.iv, Some(0.3495));
        assert_eq!((q.open_interest, q.tradable), (Some(62_378), Some(true)));
        let g = q.greeks.expect("all five Greeks");
        let close = |a: f64, b: f64| (a - b).abs() < 1e-12;
        assert!(close(g.delta, -0.0176) && close(g.gamma, 0.0006), "{g:?}");
        assert!(close(g.vega, 8.6), "vega per 1.00 of vol: {g:?}");
        assert!(close(g.theta, -0.0542 * 365.0), "theta per year: {g:?}");
        assert!(close(g.rho, -0.98), "rho per 1.00 of rate: {g:?}");

        // No rho: no Greeks rather than a made-up one. An IV of 0 is no IV.
        // Not on the contract list: no open interest.
        assert_eq!(
            (
                got[1].greeks,
                got[1].iv,
                got[1].open_interest,
                got[1].tradable
            ),
            (None, None, None, None)
        );
        assert!(got[1].ts.is_some());

        // No quote: no time, zero sides, but IV and a zero count survive.
        let q = &got[2];
        assert_eq!((q.ts, q.bid, q.ask), (None, 0.0, 0.0));
        assert_eq!((q.iv, q.open_interest), (Some(0.31), Some(0)));
        assert_eq!(q.tradable, Some(false), "listed, but not taking orders");
    }

    fn alpaca_position(symbol: &str, class: &str, side: &str, qty: &str) -> serde_json::Value {
        serde_json::json!({
            "asset_id": "b28f4066-5c6d-479b-a2af-85dc1a8f16fb",
            "symbol": symbol, "exchange": "", "asset_class": class,
            "avg_entry_price": "1.25", "qty": qty, "side": side,
            "market_value": "-250", "cost_basis": "250", "unrealized_pl": "12.5",
            "unrealized_plpc": "0.05",
            "current_price": "1.125", "qty_available": qty
        })
    }

    #[test]
    fn a_close_is_covered_by_the_positions_available_quantity_on_its_side() {
        let pos = |side: &str, qty: &str, avail: Option<&str>| {
            let mut v = alpaca_position("SPY270115P00600000", "us_option", side, qty);
            v["qty_available"] = avail.map_or(serde_json::Value::Null, Into::into);
            serde_json::from_value::<AlpacaPosition>(v).unwrap()
        };
        // Short 3, 1 held by a working buy: a buy closes up to 2.
        let short = pos("short", "-3", Some("-2"));
        assert_eq!(close_cover(&short, Side::Buy), Some(dec!(2)));
        assert_eq!(
            close_cover(&short, Side::Sell),
            None,
            "a sell adds to a short"
        );
        // Unsigned the other way round: the side decides.
        assert_eq!(
            close_cover(&pos("short", "3", Some("2")), Side::Buy),
            Some(dec!(2))
        );
        let long = pos("long", "100", Some("100"));
        assert_eq!(close_cover(&long, Side::Sell), Some(dec!(100)));
        assert_eq!(close_cover(&long, Side::Buy), None);
        // Doubt is no cover.
        assert_eq!(close_cover(&pos("long", "100", None), Side::Sell), None);
        assert_eq!(
            close_cover(&pos("long", "100", Some("lots")), Side::Sell),
            None
        );
        assert_eq!(
            close_cover(&pos("sideways", "100", Some("100")), Side::Sell),
            None
        );
        assert_eq!(
            close_cover(&pos("sideways", "100", Some("100")), Side::Buy),
            None
        );
    }

    #[test]
    fn account_snapshots_sign_positions_by_side_and_list_the_unmodelled() {
        let acct: TradeAccount = serde_json::from_value(serde_json::json!({
            "id": "11111111-1111-4111-8111-111111111111",
            "account_number": "PA0MOCK", "status": "ACTIVE",
            "cash": "98765.4321", "equity": "100000.5", "last_equity": "99000",
            "buying_power": "197530.86", "options_buying_power": "90000",
            "maintenance_margin": "1e3"
        }))
        .unwrap();
        let positions: Vec<AlpacaPosition> = serde_json::from_value(serde_json::json!([
            alpaca_position("SPY270115P00600000", "us_option", "short", "-2"),
            // Some APIs write a short's quantity unsigned: the side decides.
            alpaca_position("SPY270115P00590000", "us_option", "short", "3"),
            alpaca_position("SPY", "us_equity", "long", "100"),
            alpaca_position("BTC/USD", "crypto", "long", "0.00029925"),
            alpaca_position("NOT AN OCC", "us_option", "long", "1"),
            alpaca_position("ESZ6", "us_future", "long", "1"),
            alpaca_position("QQQ", "us_equity", "short", "lots"),
        ]))
        .unwrap();
        let mut inst = Instruments::new();
        let spy = inst.intern(stratwright_core::Instrument::with_defaults(
            InstrumentId::equity("SPY"),
        ));
        let at = Some(Timestamp::from_secs(1_800_000_000));
        let a = account_snapshot(&acct, &positions, &[], &inst, at);
        assert_eq!(a.as_of, at);
        assert_eq!(a.cash, Some(Money(dec!(98765.4321))));
        assert_eq!(a.equity, Some(Money(dec!(100000.5))));
        assert_eq!(a.last_equity, Some(Money(dec!(99000))));
        assert_eq!(a.buying_power, Some(Money(dec!(197530.86))));
        assert_eq!(a.options_buying_power, Some(Money(dec!(90000))));
        assert_eq!(
            a.maintenance_margin,
            Some(Money(dec!(1000))),
            "scientific notation"
        );

        let got: Vec<(String, Decimal, Option<Decimal>, Option<SymbolId>)> = a
            .positions
            .iter()
            .map(|p| {
                (
                    symbol(&p.id).unwrap(),
                    p.qty.0,
                    p.qty_available.map(|q| q.0),
                    p.sym,
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                ("SPY".to_string(), dec!(100), Some(dec!(100)), Some(spy)),
                (
                    "BTC/USD".to_string(),
                    dec!(0.00029925),
                    Some(dec!(0.00029925)),
                    None
                ),
                (
                    "SPY270115P00590000".to_string(),
                    dec!(-3),
                    Some(dec!(-3)),
                    None
                ),
                (
                    "SPY270115P00600000".to_string(),
                    dec!(-2),
                    Some(dec!(-2)),
                    None
                ),
            ],
            "ordered by instrument (equity, crypto, option); unparsed and unmodelled left out"
        );
        // ... and listed as Alpaca wrote them, by symbol.
        type Row<'a> = (
            &'a str,
            Option<&'a str>,
            Option<Decimal>,
            Option<Side>,
            &'a str,
        );
        let left: Vec<Row> = a
            .unmodelled
            .iter()
            .map(|u| {
                assert_eq!(u.kind, UnmodelledKind::Position);
                (
                    u.symbol.as_str(),
                    u.asset_class.as_deref(),
                    u.qty,
                    u.side,
                    u.reason.as_str(),
                )
            })
            .collect();
        assert_eq!(
            left,
            [
                // A class the Alpaca client does not know reads "unknown".
                (
                    "ESZ6",
                    Some("unknown"),
                    Some(dec!(1)),
                    Some(Side::Buy),
                    "unmodelled asset class"
                ),
                (
                    "NOT AN OCC",
                    Some("us_option"),
                    Some(dec!(1)),
                    Some(Side::Buy),
                    "unparseable symbol"
                ),
                (
                    "QQQ",
                    Some("us_equity"),
                    None,
                    Some(Side::Sell),
                    "unreadable quantity"
                ),
            ]
        );
        let p = &a.positions[0];
        assert_eq!(p.avg_entry_price, Some(Price(dec!(1.25))));
        assert_eq!(p.current_price, Some(Price(dec!(1.125))));
        assert_eq!(p.market_value, Some(Money(dec!(-250))));
        assert_eq!(p.unrealized_pl, Some(Money(dec!(12.5))));
        assert_eq!(p.unrealized_plpc, Some(dec!(0.05)));

        // What Alpaca leaves out, or writes unreadably, is None, never 0.
        let mut gaps = acct;
        gaps.cash = None;
        gaps.equity = Some("n/a".into());
        let mut pos = positions[2].clone();
        pos.current_price = None;
        pos.market_value = None;
        pos.unrealized_pl = None;
        pos.unrealized_plpc = None;
        let a = account_snapshot(&gaps, &[pos], &[], &inst, None);
        assert_eq!((a.cash, a.equity, a.as_of), (None, None, None));
        assert_eq!(a.options_buying_power, Some(Money(dec!(90000))));
        let p = &a.positions[0];
        assert_eq!(
            (
                p.current_price,
                p.market_value,
                p.unrealized_pl,
                p.unrealized_plpc
            ),
            (None, None, None, None)
        );
    }

    fn alpaca_order(
        id: &str,
        cid: &str,
        symbol: &str,
        extra: serde_json::Value,
    ) -> serde_json::Value {
        let mut o = serde_json::json!({
            "id": id, "client_order_id": cid, "symbol": symbol,
            "order_class": "simple", "side": "buy", "time_in_force": "day",
            "status": "new", "extended_hours": false, "qty": "1", "filled_qty": "0"
        });
        o.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        o
    }

    /// Open orders: ours recognized by id, others kept with their own;
    /// statuses and intents carried as Alpaca names them; a combo of ours
    /// listed as its legs under our leg ids.
    #[test]
    fn account_orders_keep_statuses_intents_and_combo_legs() {
        let ours = ClientOrderId::from_random_bits(11);
        let (l1, l2) = (
            ClientOrderId::from_random_bits(21),
            ClientOrderId::from_random_bits(22),
        );
        let low = "SPY261218P00590000";
        let high = "SPY261218P00600000";
        let orders: Vec<Order> = serde_json::from_value(serde_json::json!([
            alpaca_order("00000000-0000-4000-8000-000000000003", "someone-else", "SPY",
                serde_json::json!({"status": "pending_replace", "qty": null, "notional": "500"})),
            alpaca_order("00000000-0000-4000-8000-000000000001", &render_cid(ours), high,
                serde_json::json!({"asset_class": "us_option", "side": "sell", "status": "partially_filled",
                    "qty": "3", "filled_qty": "1", "limit_price": "2.05", "position_intent": "sell_to_open"})),
            alpaca_order("00000000-0000-4000-8000-000000000002", &render_combo(&[l1, l2]), "",
                serde_json::json!({"order_class": "mleg", "symbol": null, "status": "accepted",
                    "limit_price": "0.01", "legs": [
                        alpaca_order("00000000-0000-4000-8000-000000000005", "leg-b", high,
                            serde_json::json!({"side": "sell", "status": "accepted", "position_intent": "sell_to_close"})),
                        alpaca_order("00000000-0000-4000-8000-000000000004", "leg-a", low,
                            serde_json::json!({"status": "accepted", "position_intent": "buy_to_open"})),
                    ]})),
            alpaca_order("00000000-0000-4000-8000-000000000006", "x", "SPY",
                serde_json::json!({"status": "calculated"})),
            alpaca_order("00000000-0000-4000-8000-000000000007", "y", "SPY",
                serde_json::json!({"status": "held", "side": "sideways"})),
        ]))
        .unwrap();
        let mut inst = Instruments::new();
        let hi = inst.intern(stratwright_core::Instrument::with_defaults(
            InstrumentId::parse_occ(high).unwrap(),
        ));
        let (got, unmodelled) = account_orders(&orders, &inst);
        // The order whose side Alpaca could not name is listed as left out.
        assert_eq!(unmodelled.len(), 1);
        let u = &unmodelled[0];
        assert_eq!(
            (u.kind, u.symbol.as_str(), u.side, u.reason.as_str()),
            (UnmodelledKind::Order, "SPY", None, "unreadable side")
        );
        assert_eq!(u.qty, Some(dec!(1)));
        use stratwright_core::{PositionIntent as P, VenueOrderStatus as S};
        type Row = (String, Option<ClientOrderId>, Side, Option<P>, S);
        let view: Vec<Row> = got
            .iter()
            .map(|o| {
                (
                    symbol(&o.id).unwrap(),
                    o.cid,
                    o.side,
                    o.position_intent,
                    o.status.clone(),
                )
            })
            .collect();
        assert_eq!(
            view,
            [
                ("SPY".into(), None, Side::Buy, None, S::PendingReplace),
                (
                    "SPY".into(),
                    None,
                    Side::Buy,
                    None,
                    S::Other("calculated".into())
                ),
                (
                    low.into(),
                    Some(l1),
                    Side::Buy,
                    Some(P::BuyToOpen),
                    S::Accepted
                ),
                (
                    high.into(),
                    Some(ours),
                    Side::Sell,
                    Some(P::SellToOpen),
                    S::PartiallyFilled
                ),
                (
                    high.into(),
                    Some(l2),
                    Side::Sell,
                    Some(P::SellToClose),
                    S::Accepted
                ),
            ],
            "by instrument then venue id; a side Alpaca cannot name is left out"
        );
        let notional = &got[0];
        assert_eq!(
            (notional.qty, notional.client_id.as_str()),
            (None, "someone-else")
        );
        let part = &got[3];
        assert_eq!(part.sym, Some(hi));
        assert_eq!(
            (part.qty, part.filled_qty),
            (Some(Qty(dec!(3))), Qty(dec!(1)))
        );
        assert_eq!(part.limit_price, Some(Price(dec!(2.05))));
        assert_eq!(part.venue_id, "00000000-0000-4000-8000-000000000001");
        assert!(part.status.is_working() && !got[0].status.is_working());
    }

    #[test]
    fn contract_info_parses_whole_counts_only_and_keeps_the_tradable_flag() {
        let contracts: Vec<OptionContract> = serde_json::from_value(serde_json::json!([
            {"id": "acaec088-fd96-4d16-9111-1bd96006378b", "symbol": "A", "open_interest": "62378",
             "tradable": true},
            {"id": "acaec088-fd96-4d16-9111-1bd96006378c", "symbol": "B", "open_interest": " 7 "},
            {"id": "acaec088-fd96-4d16-9111-1bd96006378d", "symbol": "C", "open_interest": "12.0"},
            {"id": "acaec088-fd96-4d16-9111-1bd96006378e", "symbol": "D", "open_interest": "12.5"},
            {"id": "acaec088-fd96-4d16-9111-1bd96006378f", "symbol": "E", "open_interest": "-3"},
            {"id": "acaec088-fd96-4d16-9111-1bd963063790", "symbol": "F", "open_interest": "n/a"},
            {"id": "acaec088-fd96-4d16-9111-1bd963063791", "symbol": "G"},
            {"id": "acaec088-fd96-4d16-9111-1bd963063792", "symbol": "H", "tradable": false}
        ]))
        .unwrap();
        let info = |open_interest, tradable| ContractInfo {
            open_interest,
            tradable,
        };
        let mut out = BTreeMap::from([("Z".to_string(), info(Some(1), None))]);
        contract_info(&mut out, &contracts);
        assert_eq!(
            out,
            BTreeMap::from([
                ("A".to_string(), info(Some(62_378), Some(true))),
                ("B".to_string(), info(Some(7), None)),
                ("C".to_string(), info(Some(12), None)),
                ("H".to_string(), info(None, Some(false))),
                ("Z".to_string(), info(Some(1), None)),
            ]),
            "a contract the list says nothing of is left out"
        );
    }

    #[test]
    fn chain_greeks_need_all_five_and_finite() {
        let g = |v: serde_json::Value| -> OptionsGreeks { serde_json::from_value(v).unwrap() };
        let full = serde_json::json!({"delta": 0.5, "gamma": 0.01, "rho": 0.02, "theta": -0.1, "vega": 0.2});
        let c = chain_greeks(&g(full.clone())).unwrap();
        assert_eq!(c.delta, 0.5);
        assert!((c.vega - 20.0).abs() < 1e-12 && (c.rho - 2.0).abs() < 1e-12);
        assert!((c.theta + 36.5).abs() < 1e-12);
        for k in ["delta", "gamma", "rho", "theta", "vega"] {
            let mut v = full.clone();
            v.as_object_mut().unwrap().remove(k);
            assert_eq!(chain_greeks(&g(v)), None, "missing {k}");
        }
    }

    #[test]
    fn option_activities_become_expiry_events_for_our_contracts_only() {
        use stratwright_core::Instrument;
        let mut inst = Instruments::new();
        let spy = inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        let occ = |s: &str| InstrumentId::parse_occ(s).unwrap();
        let put = inst.intern(Instrument::with_defaults(occ("SPY260116P00450000")));
        let call = inst.intern(Instrument::with_defaults(occ("SPY260116C00500000")));
        let lcall = inst.intern(Instrument::with_defaults(occ("SPY260116C00400000")));
        // Registered, but blocked or without a registered underlying.
        inst.intern(Instrument::with_defaults(occ("QQQ260116P00400000")));
        inst.intern(Instrument::with_defaults(occ("XYZ260116P00010000")));
        let acts: Vec<serde_json::Value> = serde_json::from_str(
            r#"[
              {"id": "a1", "activity_type": "OPASN", "symbol": "SPY260116P00450000", "qty": "1"},
              {"id": "a2", "activity_type": "OPTRD", "symbol": "SPY", "qty": "100", "price": "450"},
              {"id": "a3", "activity_type": "OPEXP", "symbol": "SPY260116C00500000", "qty": "2"},
              {"id": "a4", "activity_type": "OPEXC", "symbol": "SPY260116C00400000", "qty": "-1"},
              {"id": "a5", "activity_type": "OPEXP", "symbol": "SPY260116P00300000", "qty": "1"},
              {"id": "a6", "activity_type": "OPEXP", "symbol": "XYZ260116P00010000", "qty": "1"},
              {"id": "a7", "activity_type": "OPASN", "symbol": "QQQ260116P00400000", "qty": "1"}
            ]"#,
        )
        .unwrap();
        let blocked = ["XYZ".to_string()].into_iter().collect();
        let (ev, skipped) = option_events(&acts, &inst, &blocked);
        assert_eq!(skipped, ["a7: QQQ is not registered"]);
        type Seen = (
            SymbolId,
            ExpiryKind,
            Vec<(SymbolId, Side, Decimal, Decimal)>,
            String,
        );
        let got: Vec<Seen> = ev
            .iter()
            .map(|e| match e {
                AccountEvent::OptionExpiry {
                    option,
                    kind,
                    fills,
                    venue_ref,
                } => (
                    *option,
                    *kind,
                    fills
                        .iter()
                        .map(|f| (f.sym, f.side, f.qty.0, f.value))
                        .collect(),
                    venue_ref.clone().unwrap(),
                ),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(
            got,
            vec![
                (
                    put,
                    ExpiryKind::Assigned,
                    vec![
                        (put, Side::Buy, dec!(1), dec!(0)),
                        (spy, Side::Buy, dec!(100), dec!(45000)),
                    ],
                    "a1".into()
                ),
                (
                    call,
                    ExpiryKind::Expired,
                    vec![(call, Side::Buy, dec!(2), dec!(0))],
                    "a3".into()
                ),
                (
                    lcall,
                    ExpiryKind::Exercised,
                    vec![
                        (lcall, Side::Sell, dec!(1), dec!(0)),
                        (spy, Side::Buy, dec!(100), dec!(40000)),
                    ],
                    "a4".into()
                ),
            ]
        );
    }

    /// `order(..)` with fields changed, as Alpaca would send them.
    fn order_with(extra: Value) -> Order {
        let mut o = serde_json::to_value(order("new", "0", None, "sw-x")).unwrap();
        o.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(o).unwrap()
    }

    #[test]
    fn a_bare_quote_currency_is_no_crypto_pair() {
        assert_eq!(
            instrument("BTCUSD", Class::Crypto),
            Some(InstrumentId::crypto("BTC", "USD"))
        );
        // Nothing left for the base.
        assert_eq!(instrument("USD", Class::Crypto), None);
        assert_eq!(instrument("USDT", Class::Crypto), None);
    }

    #[test]
    fn combo_units_must_be_whole_and_positive() {
        let legs = |qty| {
            [
                leg(1, "SPY261218P00590000", Side::Buy, qty),
                leg(2, "SPY261218P00600000", Side::Sell, qty),
            ]
        };
        let refused = |qty, units| {
            matches!(
                combo_request(&legs(qty), Qty(units), None, Tif::Day),
                Err(RejectReason::Unsupported(_))
            )
        };
        // Legs of 1.5 against 1.5 units are 1:1, so only the units refuse it.
        assert!(refused(dec!(1.5), dec!(1.5)), "fractional units");
        assert!(refused(dec!(1), dec!(0)), "no units");
        assert!(refused(dec!(1), dec!(-1)), "negative units");
        assert!(!refused(dec!(1), dec!(1)));
    }

    #[test]
    fn rejections_are_named_only_when_the_message_says_so() {
        assert_eq!(
            venue_error(&api(403, "market is closed")),
            VenueError::Rejected(RejectReason::MarketClosed)
        );
        // One word of a pair is not enough.
        for m in [
            "market orders are not allowed for this asset",
            "order is closed",
            "client_order_id is too long",
            "duplicate symbol in request",
        ] {
            assert!(
                matches!(
                    venue_error(&api(422, m)),
                    VenueError::Rejected(RejectReason::Other(_))
                ),
                "{m}"
            );
        }
        assert_eq!(
            venue_error(&api(422, "client_order_id duplicate")),
            VenueError::Rejected(RejectReason::DuplicateClientId)
        );
        assert!(is_not_found(&api(404, "position does not exist")));
        assert!(!is_not_found(&api(403, "forbidden")));
        assert!(!is_not_found(&api(500, "internal")));
    }

    #[test]
    fn a_fill_needs_a_positive_average_price() {
        let ours = render_cid(ClientOrderId::from_random_bits(1));
        assert_eq!(fill_of(&order("filled", "10", Some("0"), &ours)), None);
        assert_eq!(fill_of(&order("filled", "10", None, &ours)), None);
        assert_eq!(fill_of(&order("new", "0", Some("500"), &ours)), None);
        assert!(fill_of(&order("filled", "10", Some("0.01"), &ours)).is_some());
    }

    #[test]
    fn expired_and_rejected_orders_close_with_their_own_report() {
        let ours = render_cid(ClientOrderId::from_random_bits(1));
        let s = order_state(&order("expired", "0", None, &ours), None);
        assert!(!s.open);
        assert_eq!(s.updates, vec![OrderUpdate::Accepted, OrderUpdate::Expired]);
        let s = order_state(&order("rejected", "0", None, &ours), None);
        assert!(!s.open);
        assert!(
            matches!(
                s.updates[..],
                [OrderUpdate::Rejected(RejectReason::Other(_))]
            ),
            "never accepted: {:?}",
            s.updates
        );
    }

    #[test]
    fn intents_keep_every_order_type_tif_and_side() {
        let kind = |extra: Value| intent_of(&order_with(extra), SymbolId(0)).map(|i| i.kind);
        assert_eq!(
            kind(json!({"order_type": "market", "type": "market", "limit_price": null})),
            Some(OrderKind::Market)
        );
        assert_eq!(
            kind(
                json!({"order_type": "stop", "type": "stop", "limit_price": null, "stop_price": "480"})
            ),
            Some(OrderKind::Stop {
                stop: Price(dec!(480))
            })
        );
        assert_eq!(
            kind(json!({"order_type": "stop_limit", "type": "stop_limit", "stop_price": "480"})),
            Some(OrderKind::StopLimit {
                stop: Price(dec!(480)),
                limit: Price(dec!(500))
            })
        );
        assert_eq!(
            kind(json!({"order_type": "trailing_stop", "type": "trailing_stop"})),
            None,
            "not expressible"
        );
        for (name, tif) in [
            ("gtc", Tif::Gtc),
            ("ioc", Tif::Ioc),
            ("fok", Tif::Fok),
            ("opg", Tif::Opg),
            ("cls", Tif::Cls),
        ] {
            let i = intent_of(&order_with(json!({"time_in_force": name})), SymbolId(0));
            assert_eq!(i.map(|i| i.tif), Some(tif), "{name}");
        }
        assert_eq!(
            intent_of(&order_with(json!({"time_in_force": "gtd"})), SymbolId(0)),
            None
        );
        let i = intent_of(&order_with(json!({"side": "sell"})), SymbolId(0)).unwrap();
        assert_eq!(i.side, Side::Sell);
    }

    #[test]
    fn each_trade_event_becomes_its_report() {
        let cid = ClientOrderId::from_random_bits(3);
        let n = ClientOrderId::from_random_bits(4);
        let ours = render_cid(cid);
        let tu = |event: &str, status: &str| -> TradeUpdate {
            serde_json::from_value(json!({
                "event": event,
                "order": serde_json::to_value(order(status, "0", None, &ours)).unwrap(),
            }))
            .unwrap()
        };
        let reports = |event: &str, status: &str, by: Option<ClientOrderId>| {
            let (got, u) = trade_update(&tu(event, status), by).unwrap();
            assert_eq!(got, cid);
            u
        };
        assert_eq!(reports("new", "new", None), vec![OrderUpdate::Accepted]);
        assert_eq!(
            reports("accepted", "accepted", None),
            vec![OrderUpdate::Accepted]
        );
        assert_eq!(
            reports("expired", "expired", None),
            vec![OrderUpdate::Expired]
        );
        assert!(matches!(
            reports("rejected", "rejected", None)[..],
            [OrderUpdate::Rejected(RejectReason::Other(_))]
        ));
        assert_eq!(
            reports("replaced", "replaced", Some(n)),
            vec![OrderUpdate::Replaced { new_cid: n }]
        );
        assert_eq!(
            reports("replaced", "replaced", None),
            vec![],
            "no replacement known yet"
        );
        assert_eq!(
            reports("order_cancel_rejected", "new", None),
            vec![OrderUpdate::CancelRejected]
        );
        assert_eq!(
            reports("order_replace_rejected", "new", None),
            vec![OrderUpdate::ReplaceRejected]
        );
        assert_eq!(reports("pending_new", "pending_new", None), vec![]);
    }

    #[test]
    fn account_orders_with_an_empty_leg_list_are_simple_orders() {
        let orders: Vec<Order> = serde_json::from_value(json!([alpaca_order(
            "00000000-0000-4000-8000-000000000001",
            "someone-else",
            "SPY",
            json!({"asset_class": "us_equity", "legs": []})
        )]))
        .unwrap();
        let (got, unmodelled) = account_orders(&orders, &Instruments::new());
        assert!(unmodelled.is_empty());
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].id, InstrumentId::equity("SPY"));
    }

    #[test]
    fn account_orders_without_an_asset_class_read_the_symbol() {
        let orders: Vec<Order> = serde_json::from_value(json!([
            alpaca_order(
                "00000000-0000-4000-8000-000000000001",
                "a",
                "BTC/USD",
                json!({})
            ),
            alpaca_order(
                "00000000-0000-4000-8000-000000000002",
                "b",
                "SPY261218P00590000",
                json!({})
            ),
            alpaca_order(
                "00000000-0000-4000-8000-000000000003",
                "c",
                "SPY",
                json!({})
            ),
        ]))
        .unwrap();
        let (got, unmodelled) = account_orders(&orders, &Instruments::new());
        assert!(unmodelled.is_empty());
        let mut ids: Vec<InstrumentId> = got.into_iter().map(|o| o.id).collect();
        ids.sort();
        let mut want = vec![
            InstrumentId::crypto("BTC", "USD"),
            InstrumentId::parse_occ("SPY261218P00590000").unwrap(),
            InstrumentId::equity("SPY"),
        ];
        want.sort();
        assert_eq!(ids, want);
    }
}
