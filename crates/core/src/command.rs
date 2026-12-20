//! Commands: everything the engine asks the outside world to do. The driver
//! (backtest or live) carries them out and reports back as events.

use crate::{
    ClientOrderId, Instrument, InstrumentId, OrderIntent, OrderKind, Price, Qty, RequestId, Right,
    Side, StrategyId, SymbolId, TimeInForce, TimerId, Timestamp,
};

#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Command {
    Submit {
        strategy: StrategyId,
        cid: ClientOrderId,
        intent: OrderIntent,
    },
    Cancel {
        strategy: StrategyId,
        cid: ClientOrderId,
    },
    /// Replace `cid` with a fresh `new_cid` (never reuse an id on replace).
    Replace {
        strategy: StrategyId,
        cid: ClientOrderId,
        new_cid: ClientOrderId,
        qty: Qty,
        kind: OrderKind,
    },
    /// All legs at once or none: the venue fills every leg in the same
    /// instant, for a net price per combo unit within `net_limit`. Each leg
    /// is an ordinary order with its own id and reports; `combo` is the
    /// first leg's id and names the group.
    SubmitCombo {
        strategy: StrategyId,
        combo: ClientOrderId,
        legs: Vec<(ClientOrderId, OrderIntent)>,
        /// Combo units; each leg's qty is units × its ratio.
        units: Qty,
        /// Per combo unit, positive = debit (paid). `None` = market.
        net_limit: Option<Price>,
        tif: TimeInForce,
    },
    /// An instrument the engine learned after start (an option contract
    /// picked from a chain). Venues and data drivers register it under the
    /// same id.
    Register {
        sym: SymbolId,
        instrument: Instrument,
    },
    /// Start delivering market data for `sym`. Emitted once per symbol.
    Subscribe { sym: SymbolId },
    Request {
        strategy: StrategyId,
        req: RequestId,
        request: DataRequest,
    },
    Log {
        strategy: Option<StrategyId>,
        level: LogLevel,
        msg: String,
    },
    /// A strategy's record of a decision. Journaled with every other
    /// command, never sent to a venue.
    Decision {
        strategy: StrategyId,
        decision: Decision,
    },
}

/// What a strategy decided (`outcome`) about what (`key`), and the inputs
/// that decided it. Free-form, for audit and for diffing two runs: for
/// example `key = "entry/SPY"`, `outcome = "blocked:vol"`,
/// `fields = [("iv", 0.31), ("rv", 0.35)]`.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Decision {
    pub key: String,
    pub outcome: String,
    pub fields: Vec<(String, Field)>,
}

/// A decision input.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Field {
    /// Always finite: [`Field::num`] turns NaN and infinities into text, so
    /// a journal round-trips.
    Num(f64),
    Text(String),
    Flag(bool),
}

impl Field {
    pub fn num(x: f64) -> Self {
        if x.is_finite() {
            Self::Num(x)
        } else {
            Self::Text(x.to_string())
        }
    }
}

impl From<f64> for Field {
    fn from(x: f64) -> Self {
        Self::num(x)
    }
}

impl From<bool> for Field {
    fn from(x: bool) -> Self {
        Self::Flag(x)
    }
}

impl From<&str> for Field {
    fn from(x: &str) -> Self {
        Self::Text(x.into())
    }
}

impl From<String> for Field {
    fn from(x: String) -> Self {
        Self::Text(x)
    }
}

#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum DataRequest {
    /// Completed bars of `timeframe_secs` for `[start, end)`, adjusted
    /// for corporate actions as `adjustment` says, or as the venue is
    /// configured to when `None`. (Crypto has no corporate actions: its
    /// bars are as traded, whatever is asked.)
    Bars {
        sym: SymbolId,
        timeframe_secs: u32,
        start: Timestamp,
        end: Timestamp,
        #[cfg_attr(
            feature = "serde",
            serde(default, skip_serializing_if = "Option::is_none")
        )]
        adjustment: Option<crate::Adjustment>,
    },
    /// The latest quotes for these symbols, without subscribing.
    Quotes { syms: Vec<SymbolId> },
    /// The listed option contracts on an underlying, with their latest
    /// quotes. Answered with `DataPayload::OptionChain`.
    OptionChain(ChainRequest),
    /// The venue's view of the account: balances and every position it
    /// holds, registered or not. Answered with `DataPayload::Account`.
    Account,
}

/// Which contracts of an option chain to return. Bounds are inclusive.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ChainRequest {
    /// The underlying's ticker.
    pub underlying: String,
    pub expiry_from: jiff::civil::Date,
    pub expiry_to: jiff::civil::Date,
    /// `None`: puts and calls.
    pub right: Option<Right>,
    pub strike_min: Option<Price>,
    pub strike_max: Option<Price>,
}

impl ChainRequest {
    /// Whether `id` is a contract this request asks for.
    pub fn matches(&self, id: &InstrumentId) -> bool {
        let InstrumentId::EquityOption {
            underlying,
            expiry,
            right,
            strike,
        } = id
        else {
            return false;
        };
        *underlying == self.underlying
            && (self.expiry_from..=self.expiry_to).contains(expiry)
            && self.right.is_none_or(|r| r == *right)
            && self.strike_min.is_none_or(|k| *strike >= k)
            && self.strike_max.is_none_or(|k| *strike <= k)
    }
}

/// One leg of a combo: `ratio` contracts per combo unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ComboLeg {
    pub sym: SymbolId,
    pub side: Side,
    pub ratio: u32,
    /// As [`OrderIntent::position_intent`](crate::OrderIntent), for this leg.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub position_intent: Option<crate::PositionIntent>,
}

/// A multi-leg order: `qty` combo units of `legs`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ComboIntent {
    pub legs: Vec<ComboLeg>,
    pub qty: Qty,
    /// Per combo unit, positive = debit (paid). `None` = market.
    pub net_limit: Option<Price>,
    pub tif: TimeInForce,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

/// A timer the engine fires as an `Event::Timer` once its time has passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Timer {
    pub id: TimerId,
    pub strategy: StrategyId,
    /// The strategy's own label, e.g. "escalate price step 2".
    pub tag: u64,
}
