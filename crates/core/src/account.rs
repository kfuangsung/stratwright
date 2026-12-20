//! Corporate actions (market data) and account events (the venue's booking
//! of them, and of option expiries).
//!
//! The split: a [`CorporateAction`] is public information that arrives on a
//! data feed and says what happened to a security. An [`AccountEvent`] is the
//! venue telling *this account* what that did to its holdings: shares after
//! a split, dividend cash, an option exercised or expired. Only account
//! events touch the ledger, so live and backtest book the same way: live,
//! they come from the broker's account activity; in a backtest SimBroker
//! derives them from the feed and its own positions.

use rust_decimal::Decimal;

use crate::{Fill, Money, SymbolId};

#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CorporateAction {
    /// `to` new shares for every `from` old ones (2-for-1: from 1, to 2;
    /// a 1-for-10 reverse split: from 10, to 1). Effective at this event.
    Split { sym: SymbolId, from: u32, to: u32 },
    /// Cash per share to holders as of this event (the ex-date).
    CashDividend { sym: SymbolId, per_share: Decimal },
}

impl CorporateAction {
    pub fn sym(&self) -> SymbolId {
        match *self {
            CorporateAction::Split { sym, .. } | CorporateAction::CashDividend { sym, .. } => sym,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ExpiryKind {
    /// Out of the money (or under the threshold): closed at zero.
    Expired,
    /// A long contract exercised, by the holder or automatically.
    Exercised,
    /// A short contract assigned.
    Assigned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CashReason {
    Dividend(SymbolId),
    Interest,
    Other,
}

#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum AccountEvent {
    /// An option position closed by its expiry. `fills` are booked in
    /// order: the contract closed (at zero for physical delivery, at the
    /// intrinsic value for cash settlement), then any delivery of the
    /// underlying at the strike.
    OptionExpiry {
        option: SymbolId,
        kind: ExpiryKind,
        fills: Vec<Fill>,
        /// The venue's id for the event, when it has one (Alpaca's activity
        /// id). The engine applies an id once, so a venue may report an
        /// event again after a restart.
        venue_ref: Option<String>,
    },
    /// Position quantity × `to/from`, average cost × `from/to`.
    Split { sym: SymbolId, from: u32, to: u32 },
    /// Cash in (positive) or out.
    Cash { amount: Money, reason: CashReason },
    /// The venue kept `qty` of the instrument as a fee (Alpaca crypto: a
    /// buy delivers its quantity less the fee). The position shrinks; the
    /// fee is valued at the average cost.
    AssetFee { sym: SymbolId, qty: crate::Qty },
}

/// A position the venue held before this engine's journal began, taken into
/// the books for one strategy. A transfer, not a trade: cash does not move.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Adoption {
    /// The strategy that holds it from now on, by its name.
    pub strategy: String,
    pub instrument: crate::Instrument,
    /// Signed: negative is short.
    pub qty: crate::Qty,
    /// The venue's average entry price, per unit.
    pub avg_cost: crate::Price,
}
