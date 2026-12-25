//! Events: the only thing a strategy ever sees. Every input arrives as one,
//! stamped with its time, so a run is a pure function of its event sequence.

use std::{any::Any, fmt, sync::Arc};

use crate::{
    Bar, ClientOrderId, OrderUpdate, Quote, RequestId, StrategyId, Timer, Timestamp, Trade,
};

#[derive(Debug, Clone)]
pub struct Event {
    pub ts: crate::Timestamp,
    pub kind: EventKind,
}

#[derive(Debug, Clone)]
pub enum EventKind {
    Session(SessionEvent),
    /// A split or dividend, from a data feed. Informational: the ledger
    /// changes only on the venue's [`EventKind::Account`] booking of it.
    Corporate(crate::CorporateAction),
    /// The venue booked something on the account that is not an order fill.
    Account(crate::AccountEvent),
    Order(OrderEvent),
    Quote(Quote),
    Trade(Trade),
    Bar(Bar),
    Timer(TimerEvent),
    /// The reply to a `Ctx::request`.
    Data(DataEvent),
    /// Published by a strategy on the engine's internal bus.
    Custom(CustomEvent),
    /// New settings while running (a config hot reload). Journaled like any
    /// input, so a replay sees the same change at the same time.
    Config(ConfigChange),
}

/// A settings change, as `key=value` lines. `target: Some` goes to that
/// strategy only, which parses it (and should log what it took and what it
/// refused); `None` is for the engine (risk limits).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ConfigChange {
    pub target: Option<StrategyId>,
    pub text: String,
}

impl ConfigChange {
    /// The `key=value` lines, trimmed; blank lines and `#` comments skipped.
    /// A line without `=` is an error naming it.
    pub fn pairs(&self) -> Result<Vec<(&str, &str)>, String> {
        let mut out = Vec::new();
        for line in self.text.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (k, v) = line
                .split_once('=')
                .ok_or_else(|| format!("not key=value: {line}"))?;
            out.push((k.trim(), v.trim()));
        }
        Ok(out)
    }
}

impl Event {
    pub fn new(ts: crate::Timestamp, kind: EventKind) -> Self {
        Self { ts, kind }
    }

    /// Tie-break among events with the same timestamp, lowest first:
    /// `Session = Config < Corporate = Account < Order = Data < Quote < Trade < Bar < Timer < Custom`.
    /// Order reports precede market data so a strategy sees its fill before
    /// the print that caused it; timers fire after everything at their
    /// instant. Corporate actions take effect before anything trades at
    /// their instant.
    pub fn priority(&self) -> u8 {
        match self.kind {
            EventKind::Session(_) | EventKind::Config(_) => 0,
            EventKind::Corporate(_) | EventKind::Account(_) => 1,
            EventKind::Order(_) | EventKind::Data(_) => 2,
            EventKind::Quote(_) => 3,
            EventKind::Trade(_) => 4,
            EventKind::Bar(_) => 5,
            EventKind::Timer(_) => 6,
            EventKind::Custom(_) => 7,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SessionPhase {
    PreOpen,
    Open,
    Close,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SessionEvent {
    pub phase: SessionPhase,
    /// When this session is scheduled to close, from the exchange calendar
    /// (16:00 ET, or 13:00 on half-days). Set on `Open`; `None` for venues
    /// that never close.
    pub closes_at: Option<Timestamp>,
    /// When this session was scheduled to open, from the exchange
    /// calendar: also on an `Open` announced late, by a process started
    /// mid-session, whose event time is then the start. Set on `Open`
    /// when known.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub opens_at: Option<Timestamp>,
}

impl SessionEvent {
    pub fn new(phase: SessionPhase) -> Self {
        Self {
            phase,
            closes_at: None,
            opens_at: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OrderEvent {
    pub cid: ClientOrderId,
    pub update: OrderUpdate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimerEvent {
    pub timer: Timer,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DataEvent {
    pub req: RequestId,
    pub payload: Arc<DataPayload>,
}

/// Replies to data requests.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum DataPayload {
    /// Bars with their completion times, oldest first.
    Bars(Vec<(crate::Timestamp, Bar)>),
    /// Quotes as of the request time, in request order; a symbol without a
    /// quote is left out.
    Quotes(Vec<QuoteAt>),
    /// An option chain, ordered by expiry, right (puts first) and strike.
    /// The contracts are not registered: register the ones you trade.
    OptionChain(Vec<ChainQuote>),
    /// The account as the venue books it.
    Account(AccountSnapshot),
    Error(String),
}

/// The account as the venue books it, in answer to `DataRequest::Account`.
///
/// On a shared account this is the whole account: other programs' cash,
/// positions and orders included. A figure the venue does not report is
/// `None`, never zero.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AccountSnapshot {
    /// When the answer was taken. Venues that put no time on it are stamped
    /// by the adapter when the answer arrived (this machine's clock).
    pub as_of: Option<Timestamp>,
    pub cash: Option<crate::Money>,
    /// Cash plus the market value of every position.
    pub equity: Option<crate::Money>,
    /// Equity at the previous session's close.
    pub last_equity: Option<crate::Money>,
    pub buying_power: Option<crate::Money>,
    pub options_buying_power: Option<crate::Money>,
    pub maintenance_margin: Option<crate::Money>,
    /// Ordered by instrument.
    #[cfg_attr(feature = "serde", serde(default))]
    pub positions: Vec<AccountPosition>,
    /// Every open order: a combo is listed as its legs. Ordered by
    /// instrument, then venue id.
    #[cfg_attr(feature = "serde", serde(default))]
    pub orders: Vec<AccountOrder>,
    /// Positions and orders the venue reported that are not in `positions`
    /// or `orders` because they could not be read as instruments this
    /// engine models: an unparseable symbol, an unmodelled asset class, an
    /// unreadable quantity or side. A strategy that must see every holding
    /// fails closed on these. Ordered by symbol.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub unmodelled: Vec<UnmodelledEntry>,
}

/// A position or open order an [`AccountSnapshot`] could not model, as the
/// venue wrote it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct UnmodelledEntry {
    pub kind: UnmodelledKind,
    /// The venue's symbol, unchanged.
    pub symbol: String,
    /// The venue's asset class, if it gave one, as the venue's client
    /// library names it (Alpaca: `unknown` for a class it does not know).
    pub asset_class: Option<String>,
    /// A position: signed like [`AccountPosition::qty`]. An order: its
    /// quantity. `None` when unreadable or not given.
    pub qty: Option<rust_decimal::Decimal>,
    /// A position: `Buy` for long, `Sell` for short. An order: its side.
    pub side: Option<crate::Side>,
    /// Why it was left out.
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum UnmodelledKind {
    Position,
    Order,
}

/// One position in an [`AccountSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AccountPosition {
    pub id: crate::InstrumentId,
    /// The instrument's symbol, if this engine has it registered.
    pub sym: Option<crate::SymbolId>,
    /// Signed: negative is short.
    pub qty: crate::Qty,
    /// The part not held by open orders that would close it; signed like
    /// `qty`.
    pub qty_available: Option<crate::Qty>,
    pub avg_entry_price: Option<crate::Price>,
    /// The venue's mark; `None` when it has none.
    pub current_price: Option<crate::Price>,
    /// `qty × current_price × multiplier`: negative for a short.
    pub market_value: Option<crate::Money>,
    pub unrealized_pl: Option<crate::Money>,
    /// `unrealized_pl` over the cost basis, as a fraction (0.05 = 5 %).
    pub unrealized_plpc: Option<rust_decimal::Decimal>,
}

/// One open order in an [`AccountSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AccountOrder {
    /// The venue's own id for the order.
    pub venue_id: String,
    /// The client id the venue holds, whoever placed it.
    pub client_id: String,
    /// The client id, when it is one of this program's.
    pub cid: Option<ClientOrderId>,
    pub id: crate::InstrumentId,
    pub sym: Option<crate::SymbolId>,
    pub side: crate::Side,
    /// Open or close, when the order says.
    pub position_intent: Option<crate::PositionIntent>,
    /// `None` for an order sized by notional.
    pub qty: Option<crate::Qty>,
    pub filled_qty: crate::Qty,
    pub limit_price: Option<crate::Price>,
    pub status: VenueOrderStatus,
}

/// An order's state as the venue names it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum VenueOrderStatus {
    PendingNew,
    New,
    Accepted,
    PartiallyFilled,
    PendingReplace,
    PendingCancel,
    Held,
    Filled,
    Canceled,
    Expired,
    Rejected,
    Replaced,
    DoneForDay,
    /// Any other state, by the venue's name for it.
    Other(String),
}

impl VenueOrderStatus {
    /// Working at the venue, and not on its way to being replaced or
    /// cancelled: pending new, new, accepted or partially filled.
    pub fn is_working(&self) -> bool {
        matches!(
            self,
            Self::PendingNew | Self::New | Self::Accepted | Self::PartiallyFilled
        )
    }
}

/// A quote in a `Quotes` reply, with the time the venue took it.
///
/// Journaled flat (the quote's fields, then `ts`), so a reply journaled
/// before `ts` existed reads back with `ts: None`.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct QuoteAt {
    #[cfg_attr(feature = "serde", serde(flatten))]
    pub quote: Quote,
    /// When the venue took the quote; `None` when it does not say.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub ts: Option<Timestamp>,
}

impl QuoteAt {
    pub fn new(quote: Quote, ts: Option<Timestamp>) -> Self {
        Self { quote, ts }
    }

    /// Seconds from `ts` to `now`; `None` without a `ts`. Negative when the
    /// venue's clock is ahead of `now`.
    pub fn age_secs(&self, now: Timestamp) -> Option<f64> {
        self.ts
            .map(|t| (now.as_nanos() - t.as_nanos()) as f64 / 1e9)
    }
}

/// One contract of an option chain with its latest quote. A side with no
/// quote is 0.
///
/// `ts`, `iv`, `greeks`, `open_interest` and `tradable` are what the
/// source reports (`None` when it reports nothing). They are journaled
/// only when present, so a chain journaled before they existed reads back
/// with them all `None`.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ChainQuote {
    pub id: crate::InstrumentId,
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
    /// When the venue took the quote.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub ts: Option<Timestamp>,
    /// Implied volatility, annualized (0.25 = 25 %).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub iv: Option<f64>,
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub greeks: Option<ChainGreeks>,
    /// Open contracts at the source's latest count (for listed US options,
    /// the previous session's).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub open_interest: Option<u64>,
    /// Whether the venue takes orders in the contract now.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub tradable: Option<bool>,
}

impl ChainQuote {
    /// A contract with only its quote: no time, IV, Greeks, open interest
    /// or tradability.
    pub fn new(id: crate::InstrumentId, bid: f64, ask: f64, bid_size: f64, ask_size: f64) -> Self {
        Self {
            id,
            bid,
            ask,
            bid_size,
            ask_size,
            ts: None,
            iv: None,
            greeks: None,
            open_interest: None,
            tradable: None,
        }
    }

    /// The midpoint, if both sides are quoted and not crossed.
    pub fn mid(&self) -> Option<f64> {
        (self.bid > 0.0 && self.ask >= self.bid).then_some((self.bid + self.ask) / 2.0)
    }
}

/// A contract's Greeks, in the units of `stratwright_options::bsm::Greeks`:
/// per share, vega per 1.00 of volatility, theta per calendar year, rho per
/// 1.00 of the interest rate. (Many feeds quote vega and rho per point and
/// theta per day: 100, 100 and 365 times smaller.)
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ChainGreeks {
    pub delta: f64,
    pub gamma: f64,
    pub vega: f64,
    pub theta: f64,
    pub rho: f64,
}

/// A message on the internal bus between strategies. In-process
/// only: custom events are regenerated on replay, never journaled.
#[derive(Clone)]
pub struct CustomEvent {
    pub from: StrategyId,
    pub topic: u32,
    pub payload: Arc<dyn Any + Send + Sync>,
}

impl fmt::Debug for CustomEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CustomEvent")
            .field("from", &self.from)
            .field("topic", &self.topic)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SymbolId, TimerId, Timestamp};

    #[test]
    fn quote_age_is_from_the_venue_time() {
        let q = Quote {
            sym: SymbolId(0),
            bid: 1.0,
            ask: 1.1,
            bid_size: 1.0,
            ask_size: 1.0,
        };
        let t = Timestamp::from_secs(1_000);
        let at = QuoteAt::new(q, Some(t));
        assert_eq!(
            at.age_secs(Timestamp::from_nanos(1_300_500_000_000)),
            Some(300.5)
        );
        assert_eq!(
            at.age_secs(Timestamp::from_secs(999)),
            Some(-1.0),
            "venue clock ahead"
        );
        assert_eq!(QuoteAt::new(q, None).age_secs(t), None);
    }

    #[test]
    fn chain_quote_mid_needs_both_sides_uncrossed() {
        let id = crate::InstrumentId::equity("X");
        let q = |bid, ask| ChainQuote::new(id.clone(), bid, ask, 1.0, 1.0);
        assert_eq!(q(1.0, 1.2).mid(), Some(1.1));
        assert_eq!(q(1.0, 1.0).mid(), Some(1.0));
        assert_eq!(q(0.0, 0.05).mid(), None, "no bid");
        assert_eq!(q(1.2, 1.0).mid(), None, "crossed");
        let n = q(1.0, 1.2);
        assert_eq!(
            (n.ts, n.iv, n.greeks, n.open_interest),
            (None, None, None, None)
        );
    }

    #[test]
    fn priorities_follow_the_design_order() {
        let t = Timestamp::EPOCH;
        let q = Quote {
            sym: SymbolId(0),
            bid: 1.0,
            ask: 1.0,
            bid_size: 1.0,
            ask_size: 1.0,
        };
        let kinds = [
            EventKind::Session(SessionEvent::new(SessionPhase::Open)),
            EventKind::Order(OrderEvent {
                cid: ClientOrderId::from_random_bits(0),
                update: OrderUpdate::Accepted,
            }),
            EventKind::Quote(q),
            EventKind::Trade(Trade {
                sym: SymbolId(0),
                price: 1.0,
                size: 1.0,
            }),
            EventKind::Bar(Bar {
                span_secs: 60,
                sym: SymbolId(0),
                open: 1.0,
                high: 1.0,
                low: 1.0,
                close: 1.0,
                volume: 1.0,
            }),
            EventKind::Timer(TimerEvent {
                timer: Timer {
                    id: TimerId(0),
                    strategy: StrategyId(0),
                    tag: 0,
                },
            }),
        ];
        let p: Vec<u8> = kinds
            .into_iter()
            .map(|k| Event::new(t, k).priority())
            .collect();
        assert!(p.windows(2).all(|w| w[0] < w[1]), "{p:?}");
    }
}
