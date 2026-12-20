//! Orders and the order state machine.
//!
//! One order truth, two sources: live, the WebSocket and the REST poll both
//! report on the same order, in any order and with duplicates. The machine is
//! built so that merging them is safe:
//!
//! - fills arrive **cumulative** (`cum_qty`, `avg_px`, `cum_fee`), never as
//!   deltas, and the filled quantity only rises; a stale or repeated report
//!   is a [`UpdateOutcome::Duplicate`];
//! - terminal statuses are **absorbing**: once `Filled`, `Canceled`,
//!   `Rejected`, `Expired` or `Replaced`, the status never changes again. A
//!   fill reported after a terminal status (a cancel that raced a fill) still
//!   moves the filled quantity, because the broker is the truth for what
//!   traded; it comes back as [`UpdateOutcome::LateFill`];
//! - the filled quantity never exceeds the order quantity; a report that
//!   says otherwise is refused as [`UpdateOutcome::Invalid`].

use std::fmt;

use rust_decimal::Decimal;

use crate::{AccountId, ClientOrderId, Money, Price, Qty, StrategyId, SymbolId, Timestamp};

/// Whether an option order opens or closes a position, as venues that
/// take it (Alpaca's `position_intent`) name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PositionIntent {
    BuyToOpen,
    BuyToClose,
    SellToOpen,
    SellToClose,
}

impl PositionIntent {
    pub fn side(self) -> Side {
        match self {
            Self::BuyToOpen | Self::BuyToClose => Side::Buy,
            Self::SellToOpen | Self::SellToClose => Side::Sell,
        }
    }

    pub fn is_close(self) -> bool {
        matches!(self, Self::BuyToClose | Self::SellToClose)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    /// `+1` for a buy, `-1` for a sell: the sign of the position change.
    pub fn sign(self) -> Decimal {
        match self {
            Self::Buy => Decimal::ONE,
            Self::Sell => Decimal::NEGATIVE_ONE,
        }
    }

    pub fn opposite(self) -> Self {
        match self {
            Self::Buy => Self::Sell,
            Self::Sell => Self::Buy,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum OrderType {
    Market,
    Limit,
    Stop,
    StopLimit,
}

/// Order type with its prices, so a limit order cannot lack a limit price.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum OrderKind {
    Market,
    Limit { limit: Price },
    Stop { stop: Price },
    StopLimit { stop: Price, limit: Price },
}

impl OrderKind {
    pub fn order_type(self) -> OrderType {
        match self {
            Self::Market => OrderType::Market,
            Self::Limit { .. } => OrderType::Limit,
            Self::Stop { .. } => OrderType::Stop,
            Self::StopLimit { .. } => OrderType::StopLimit,
        }
    }

    pub fn limit(self) -> Option<Price> {
        match self {
            Self::Limit { limit } | Self::StopLimit { limit, .. } => Some(limit),
            Self::Market | Self::Stop { .. } => None,
        }
    }

    pub fn stop(self) -> Option<Price> {
        match self {
            Self::Stop { stop } | Self::StopLimit { stop, .. } => Some(stop),
            Self::Market | Self::Limit { .. } => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TimeInForce {
    Day,
    Gtc,
    Ioc,
    Fok,
    /// At the opening auction.
    Opg,
    /// At the closing auction.
    Cls,
}

/// What a strategy asks for. Normalised across venues; venue-only fields get
/// a typed extension when the first adapter needs one (ADR-0002).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OrderIntent {
    pub sym: SymbolId,
    pub side: Side,
    /// Always positive.
    pub qty: Qty,
    pub kind: OrderKind,
    pub tif: TimeInForce,
    pub extended_hours: bool,
    /// Whether the order opens or closes, when the strategy says. It must
    /// agree with `side`. The engine refuses a close larger than the
    /// account's position; venues that take an intent (Alpaca, for options)
    /// get it with the order.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub position_intent: Option<PositionIntent>,
}

impl OrderIntent {
    /// `self` marked as opening or closing; the side follows the intent.
    pub fn with_position_intent(self, intent: PositionIntent) -> Self {
        Self {
            side: intent.side(),
            position_intent: Some(intent),
            ..self
        }
    }

    /// A close: it may only reduce a position.
    pub fn is_close(&self) -> bool {
        self.position_intent.is_some_and(PositionIntent::is_close)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RejectReason {
    /// Refused by the engine's risk gate before it reached the venue.
    Risk(String),
    InsufficientBuyingPower,
    MarketClosed,
    RateLimited,
    DuplicateClientId,
    Unsupported(String),
    Other(String),
}

impl fmt::Display for RejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Risk(s) => write!(f, "risk: {s}"),
            Self::InsufficientBuyingPower => f.write_str("insufficient buying power"),
            Self::MarketClosed => f.write_str("market closed"),
            Self::RateLimited => f.write_str("rate limited"),
            Self::DuplicateClientId => f.write_str("duplicate client order id"),
            Self::Unsupported(s) => write!(f, "unsupported: {s}"),
            Self::Other(s) => f.write_str(s),
        }
    }
}

/// A report about an order, from the venue (or SimBroker).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum OrderUpdate {
    Accepted,
    /// Cumulative: total filled so far, its average price, total fees so far.
    Fill {
        cum_qty: Qty,
        avg_px: Price,
        cum_fee: Money,
    },
    Canceled,
    Rejected(RejectReason),
    Expired,
    Replaced {
        new_cid: ClientOrderId,
    },
    /// The venue refused our cancel; the order keeps working.
    CancelRejected,
    /// The venue refused our replace; the order keeps working unchanged.
    ReplaceRejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum OrderStatus {
    /// Sent (or about to be); no acknowledgement yet.
    PendingNew,
    Accepted,
    PartiallyFilled,
    /// We asked to cancel; the venue has not answered.
    PendingCancel,
    /// We asked to replace; the venue has not answered.
    PendingReplace,
    Filled,
    Canceled,
    Rejected,
    Expired,
    /// Superseded by the order named in `replaced_by`.
    Replaced,
}

impl OrderStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Canceled | Self::Rejected | Self::Expired | Self::Replaced
        )
    }

    /// Still able to trade: every non-terminal status.
    pub fn is_open(self) -> bool {
        !self.is_terminal()
    }
}

/// The part of a cumulative fill report that is new.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FillDelta {
    /// Positive.
    pub qty: Qty,
    /// `qty × price` of the new quantity, before the multiplier, exactly:
    /// `cum × avg − prev_cum × prev_avg`. Kept as a product rather than a
    /// per-unit price because the implied price (`value / qty`) is usually
    /// not representable, and booking it would let cash drift.
    pub value: Decimal,
    pub fee: Money,
}

impl FillDelta {
    /// The implied per-unit price, rounded. For display and price checks;
    /// the ledger books [`FillDelta::value`].
    pub fn px(&self) -> Price {
        Price(self.value / self.qty.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateOutcome {
    Applied {
        from: OrderStatus,
        to: OrderStatus,
        fill: Option<FillDelta>,
    },
    /// Nothing new: a repeated or stale report.
    Duplicate,
    /// The status was already terminal, but the cumulative fill rose.
    LateFill(FillDelta),
    /// The report contradicts the order (e.g. overfill, reject after accept);
    /// nothing changed.
    Invalid(&'static str),
}

/// A local request (cancel or replace) the current status does not allow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransitionError {
    pub status: OrderStatus,
    pub action: &'static str,
}

impl fmt::Display for TransitionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cannot {} an order that is {:?}",
            self.action, self.status
        )
    }
}

impl std::error::Error for TransitionError {}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Order {
    pub cid: ClientOrderId,
    pub strategy: StrategyId,
    pub account: AccountId,
    pub intent: OrderIntent,
    pub created: Timestamp,
    /// The order this one replaced, if any.
    pub replaces: Option<ClientOrderId>,
    /// The combo this order is a leg of (named by its first leg's id).
    pub combo: Option<ClientOrderId>,
    status: OrderStatus,
    filled: Qty,
    avg_px: Price,
    fees: Money,
    updated: Timestamp,
    replaced_by: Option<ClientOrderId>,
    late_fill: bool,
}

impl Order {
    pub fn new(
        cid: ClientOrderId,
        strategy: StrategyId,
        account: AccountId,
        intent: OrderIntent,
        ts: Timestamp,
    ) -> Self {
        Self {
            cid,
            strategy,
            account,
            intent,
            created: ts,
            replaces: None,
            combo: None,
            status: OrderStatus::PendingNew,
            filled: Qty::ZERO,
            avg_px: Price::ZERO,
            fees: Money::ZERO,
            updated: ts,
            replaced_by: None,
            late_fill: false,
        }
    }

    pub fn status(&self) -> OrderStatus {
        self.status
    }

    pub fn filled(&self) -> Qty {
        self.filled
    }

    pub fn remaining(&self) -> Qty {
        self.intent.qty - self.filled
    }

    pub fn avg_px(&self) -> Price {
        self.avg_px
    }

    pub fn fees(&self) -> Money {
        self.fees
    }

    pub fn updated(&self) -> Timestamp {
        self.updated
    }

    pub fn replaced_by(&self) -> Option<ClientOrderId> {
        self.replaced_by
    }

    /// A fill arrived after the status was already terminal.
    pub fn had_late_fill(&self) -> bool {
        self.late_fill
    }

    fn working_status(&self) -> OrderStatus {
        if self.filled.is_zero() {
            OrderStatus::Accepted
        } else {
            OrderStatus::PartiallyFilled
        }
    }

    /// We are about to ask the venue to cancel.
    pub fn request_cancel(&mut self, ts: Timestamp) -> Result<(), TransitionError> {
        match self.status {
            OrderStatus::PendingNew | OrderStatus::Accepted | OrderStatus::PartiallyFilled => {
                self.status = OrderStatus::PendingCancel;
                self.updated = ts;
                Ok(())
            }
            status => Err(TransitionError {
                status,
                action: "cancel",
            }),
        }
    }

    /// We are about to ask the venue to replace. Only an acknowledged order
    /// can be replaced; a pending one has nothing to replace yet.
    pub fn request_replace(&mut self, ts: Timestamp) -> Result<(), TransitionError> {
        match self.status {
            OrderStatus::Accepted | OrderStatus::PartiallyFilled => {
                self.status = OrderStatus::PendingReplace;
                self.updated = ts;
                Ok(())
            }
            status => Err(TransitionError {
                status,
                action: "replace",
            }),
        }
    }

    /// Applies a venue report. See the module docs for the rules.
    pub fn apply(&mut self, update: &OrderUpdate, ts: Timestamp) -> UpdateOutcome {
        use OrderStatus as S;
        let from = self.status;

        if let OrderUpdate::Fill {
            cum_qty,
            avg_px,
            cum_fee,
        } = update
        {
            return self.apply_fill(*cum_qty, *avg_px, *cum_fee, ts);
        }

        if from.is_terminal() {
            // Absorbing. A matching echo is a duplicate; so is a cancel or
            // replace refusal, which is how a venue answers a request that
            // raced the order to its end.
            let echo = matches!(
                (from, update),
                (S::Canceled, OrderUpdate::Canceled)
                    | (S::Rejected, OrderUpdate::Rejected(_))
                    | (S::Expired, OrderUpdate::Expired)
                    | (
                        _,
                        OrderUpdate::CancelRejected | OrderUpdate::ReplaceRejected
                    )
            ) || matches!((from, update), (S::Replaced, OrderUpdate::Replaced { new_cid }) if Some(*new_cid) == self.replaced_by);
            return if echo {
                UpdateOutcome::Duplicate
            } else {
                UpdateOutcome::Invalid("order is already terminal")
            };
        }

        let to = match update {
            OrderUpdate::Accepted => match from {
                S::PendingNew => S::Accepted,
                _ => return UpdateOutcome::Duplicate,
            },
            OrderUpdate::Canceled => S::Canceled,
            OrderUpdate::Expired => S::Expired,
            OrderUpdate::Rejected(_) => match from {
                S::PendingNew => S::Rejected,
                _ => return UpdateOutcome::Invalid("rejected after it was accepted"),
            },
            OrderUpdate::Replaced { new_cid } => match from {
                S::PendingReplace => {
                    self.replaced_by = Some(*new_cid);
                    S::Replaced
                }
                _ => return UpdateOutcome::Invalid("replaced without a pending replace"),
            },
            OrderUpdate::CancelRejected => match from {
                S::PendingCancel => self.working_status(),
                _ => return UpdateOutcome::Invalid("cancel refused without a pending cancel"),
            },
            OrderUpdate::ReplaceRejected => match from {
                S::PendingReplace => self.working_status(),
                _ => return UpdateOutcome::Invalid("replace refused without a pending replace"),
            },
            OrderUpdate::Fill { .. } => unreachable!("handled above"),
        };
        self.status = to;
        self.updated = ts;
        UpdateOutcome::Applied {
            from,
            to,
            fill: None,
        }
    }

    fn apply_fill(
        &mut self,
        cum_qty: Qty,
        avg_px: Price,
        cum_fee: Money,
        ts: Timestamp,
    ) -> UpdateOutcome {
        use OrderStatus as S;
        if cum_qty > self.intent.qty {
            return UpdateOutcome::Invalid("cumulative fill exceeds the order quantity");
        }
        if cum_qty <= self.filled {
            return UpdateOutcome::Duplicate;
        }
        let dq = cum_qty - self.filled;
        let dn = cum_qty.0 * avg_px.0 - self.filled.0 * self.avg_px.0;
        if dn <= Decimal::ZERO {
            return UpdateOutcome::Invalid("implied fill price is not positive");
        }
        let fee = if cum_fee > self.fees {
            cum_fee - self.fees
        } else {
            Money::ZERO
        };
        let delta = FillDelta {
            qty: dq,
            value: dn,
            fee,
        };

        self.filled = cum_qty;
        self.avg_px = avg_px;
        self.fees += fee;
        self.updated = ts;

        let from = self.status;
        if from.is_terminal() {
            self.late_fill = true;
            return UpdateOutcome::LateFill(delta);
        }
        let to = if cum_qty == self.intent.qty {
            S::Filled
        } else {
            match from {
                S::PendingCancel | S::PendingReplace => from,
                _ => S::PartiallyFilled,
            }
        };
        self.status = to;
        UpdateOutcome::Applied {
            from,
            to,
            fill: Some(delta),
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use rust_decimal_macros::dec;

    use super::*;

    const T0: Timestamp = Timestamp::from_secs(1);

    fn cid(n: u128) -> ClientOrderId {
        ClientOrderId::from_random_bits(n)
    }

    fn order(qty: Decimal) -> Order {
        let intent = OrderIntent {
            sym: SymbolId(0),
            side: Side::Buy,
            qty: Qty(qty),
            kind: OrderKind::Limit {
                limit: Price(dec!(10)),
            },
            tif: TimeInForce::Day,
            extended_hours: false,
            position_intent: None,
        };
        Order::new(cid(1), StrategyId(0), AccountId(0), intent, T0)
    }

    fn fill(cum: Decimal, avg: Decimal) -> OrderUpdate {
        OrderUpdate::Fill {
            cum_qty: Qty(cum),
            avg_px: Price(avg),
            cum_fee: Money::ZERO,
        }
    }

    /// Drives a fresh 10-lot order into `s` (with 4 filled where `s` implies a fill).
    fn in_status(s: OrderStatus) -> Order {
        use OrderStatus as S;
        let mut o = order(dec!(10));
        fn go(o: &mut Order, u: OrderUpdate) {
            assert!(
                matches!(o.apply(&u, T0), UpdateOutcome::Applied { .. }),
                "setup {u:?}"
            );
        }
        match s {
            S::PendingNew => {}
            S::Accepted => go(&mut o, OrderUpdate::Accepted),
            S::PartiallyFilled => go(&mut o, fill(dec!(4), dec!(10))),
            S::PendingCancel => {
                go(&mut o, OrderUpdate::Accepted);
                o.request_cancel(T0).unwrap();
            }
            S::PendingReplace => {
                go(&mut o, OrderUpdate::Accepted);
                o.request_replace(T0).unwrap();
            }
            S::Filled => go(&mut o, fill(dec!(10), dec!(10))),
            S::Canceled => go(&mut o, OrderUpdate::Canceled),
            S::Rejected => go(&mut o, OrderUpdate::Rejected(RejectReason::MarketClosed)),
            S::Expired => go(&mut o, OrderUpdate::Expired),
            S::Replaced => {
                go(&mut o, OrderUpdate::Accepted);
                o.request_replace(T0).unwrap();
                go(&mut o, OrderUpdate::Replaced { new_cid: cid(2) });
            }
        }
        assert_eq!(o.status(), s);
        o
    }

    /// Expected result of one update on one status.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum X {
        To(OrderStatus),
        Dup,
        Late,
        Inv,
    }

    /// Every (status, update) pair, written out by hand: the design's
    /// "every state transition covered".
    #[test]
    fn transition_table() {
        use OrderStatus::*;
        use X::*;
        let updates: [(&str, OrderUpdate); 9] = [
            ("accepted", OrderUpdate::Accepted),
            ("partial fill to 6", fill(dec!(6), dec!(10))),
            ("full fill", fill(dec!(10), dec!(10))),
            ("canceled", OrderUpdate::Canceled),
            (
                "rejected",
                OrderUpdate::Rejected(RejectReason::MarketClosed),
            ),
            ("expired", OrderUpdate::Expired),
            ("replaced", OrderUpdate::Replaced { new_cid: cid(2) }),
            ("cancel rejected", OrderUpdate::CancelRejected),
            ("replace rejected", OrderUpdate::ReplaceRejected),
        ];
        #[rustfmt::skip]
        let table: [(OrderStatus, [X; 9]); 10] = [
            //                 accepted       partial→6            full             canceled       rejected       expired       replaced       cancel-rej           replace-rej
            (PendingNew,     [To(Accepted),  To(PartiallyFilled), To(Filled), To(Canceled), To(Rejected), To(Expired), Inv,           Inv,                 Inv]),
            (Accepted,       [Dup,           To(PartiallyFilled), To(Filled), To(Canceled), Inv,          To(Expired), Inv,           Inv,                 Inv]),
            (PartiallyFilled,[Dup,           To(PartiallyFilled), To(Filled), To(Canceled), Inv,          To(Expired), Inv,           Inv,                 Inv]),
            (PendingCancel,  [Dup,           To(PendingCancel),   To(Filled), To(Canceled), Inv,          To(Expired), Inv,           To(Accepted),        Inv]),
            (PendingReplace, [Dup,           To(PendingReplace),  To(Filled), To(Canceled), Inv,          To(Expired), To(Replaced),  Inv,                 To(Accepted)]),
            (Filled,         [Inv,           Dup,                 Dup,        Inv,          Inv,          Inv,         Inv,           Dup,                 Dup]),
            (Canceled,       [Inv,           Late,                Late,       Dup,          Inv,          Inv,         Inv,           Dup,                 Dup]),
            (Rejected,       [Inv,           Late,                Late,       Inv,          Dup,          Inv,         Inv,           Dup,                 Dup]),
            (Expired,        [Inv,           Late,                Late,       Inv,          Inv,          Dup,         Inv,           Dup,                 Dup]),
            (Replaced,       [Inv,           Late,                Late,       Inv,          Inv,          Inv,         Dup,           Dup,                 Dup]),
        ];
        for (status, row) in table {
            for ((name, u), want) in updates.iter().zip(row) {
                let mut o = in_status(status);
                let got = match o.apply(u, T0) {
                    UpdateOutcome::Applied { to, .. } => To(to),
                    UpdateOutcome::Duplicate => Dup,
                    UpdateOutcome::LateFill(_) => Late,
                    UpdateOutcome::Invalid(_) => Inv,
                };
                assert_eq!(got, want, "{status:?} + {name}");
                if status.is_terminal() {
                    assert_eq!(
                        o.status(),
                        status,
                        "{status:?} + {name}: terminal must absorb"
                    );
                }
            }
        }
    }

    #[test]
    fn partially_filled_cancel_refusal_returns_to_partially_filled() {
        let mut o = in_status(OrderStatus::PartiallyFilled);
        o.request_cancel(T0).unwrap();
        o.apply(&OrderUpdate::CancelRejected, T0);
        assert_eq!(o.status(), OrderStatus::PartiallyFilled);
    }

    #[test]
    fn local_requests_follow_the_status() {
        use OrderStatus::*;
        for s in [PendingNew, Accepted, PartiallyFilled] {
            assert!(in_status(s).request_cancel(T0).is_ok(), "cancel from {s:?}");
        }
        for s in [
            PendingCancel,
            PendingReplace,
            Filled,
            Canceled,
            Rejected,
            Expired,
            Replaced,
        ] {
            assert!(
                in_status(s).request_cancel(T0).is_err(),
                "cancel from {s:?}"
            );
        }
        for s in [Accepted, PartiallyFilled] {
            assert!(
                in_status(s).request_replace(T0).is_ok(),
                "replace from {s:?}"
            );
        }
        for s in [
            PendingNew,
            PendingCancel,
            PendingReplace,
            Filled,
            Canceled,
            Rejected,
            Expired,
            Replaced,
        ] {
            assert!(
                in_status(s).request_replace(T0).is_err(),
                "replace from {s:?}"
            );
        }
    }

    #[test]
    fn fill_delta_is_implied_from_cumulative_averages() {
        let mut o = order(dec!(10));
        o.apply(&fill(dec!(4), dec!(10)), T0);
        // 4 @ 10 then 6 more for an average of 11 → the 6 cost (110 − 40) / 6.
        let UpdateOutcome::Applied { fill: Some(d), .. } = o.apply(&fill(dec!(10), dec!(11)), T0)
        else {
            panic!()
        };
        assert_eq!(d.qty, Qty(dec!(6)));
        assert_eq!(d.value, dec!(70));
        assert_eq!(o.status(), OrderStatus::Filled);
    }

    #[test]
    fn overfill_and_nonsense_prices_change_nothing() {
        let mut o = order(dec!(10));
        assert!(matches!(
            o.apply(&fill(dec!(11), dec!(10)), T0),
            UpdateOutcome::Invalid(_)
        ));
        o.apply(&fill(dec!(5), dec!(10)), T0);
        // An average that implies the new 5 traded at a negative price.
        assert!(matches!(
            o.apply(&fill(dec!(10), dec!(4)), T0),
            UpdateOutcome::Invalid(_)
        ));
        assert_eq!(o.filled(), Qty(dec!(5)));
        assert_eq!(o.status(), OrderStatus::PartiallyFilled);
    }

    #[test]
    fn fees_are_cumulative_too() {
        let mut o = order(dec!(10));
        let f = |cum, fee| OrderUpdate::Fill {
            cum_qty: Qty(cum),
            avg_px: Price(dec!(10)),
            cum_fee: Money(fee),
        };
        let UpdateOutcome::Applied { fill: Some(a), .. } = o.apply(&f(dec!(4), dec!(0.40)), T0)
        else {
            panic!()
        };
        let UpdateOutcome::Applied { fill: Some(b), .. } = o.apply(&f(dec!(10), dec!(1.00)), T0)
        else {
            panic!()
        };
        assert_eq!((a.fee, b.fee), (Money(dec!(0.40)), Money(dec!(0.60))));
        assert_eq!(o.fees(), Money(dec!(1.00)));
    }

    #[derive(Debug, Clone)]
    enum Step {
        Venue(OrderUpdate),
        Cancel,
        Replace,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            Just(Step::Venue(OrderUpdate::Accepted)),
            (0u32..=14, 1u32..=30, 0u32..=50).prop_map(|(q, p, fee)| Step::Venue(
                OrderUpdate::Fill {
                    cum_qty: Qty(Decimal::from(q)),
                    avg_px: Price(Decimal::from(p)),
                    cum_fee: Money(Decimal::new(fee.into(), 2)),
                }
            )),
            Just(Step::Venue(OrderUpdate::Canceled)),
            Just(Step::Venue(OrderUpdate::Rejected(
                RejectReason::MarketClosed
            ))),
            Just(Step::Venue(OrderUpdate::Expired)),
            Just(Step::Venue(OrderUpdate::Replaced {
                new_cid: ClientOrderId::from_random_bits(9)
            })),
            Just(Step::Venue(OrderUpdate::CancelRejected)),
            Just(Step::Venue(OrderUpdate::ReplaceRejected)),
            Just(Step::Cancel),
            Just(Step::Replace),
        ]
    }

    proptest! {
        /// Any interleaving of venue reports (duplicated, stale, out of order,
        /// contradictory) and local requests keeps the design's invariants.
        #[test]
        fn invariants_hold_for_any_report_sequence(steps in prop::collection::vec(step(), 0..40)) {
            let mut o = order(dec!(10));
            let mut terminal: Option<OrderStatus> = None;
            let mut sum_qty = Decimal::ZERO;
            let mut sum_notional = Decimal::ZERO;
            for s in &steps {
                let before = o.filled();
                match s {
                    Step::Cancel => { let _ = o.request_cancel(T0); }
                    Step::Replace => { let _ = o.request_replace(T0); }
                    Step::Venue(u) => match o.apply(u, T0) {
                        UpdateOutcome::Applied { fill: Some(d), .. } | UpdateOutcome::LateFill(d) => {
                            prop_assert!(d.qty.0 > Decimal::ZERO);
                            sum_qty += d.qty.0;
                            sum_notional += d.value;
                        }
                        _ => {}
                    },
                }
                // fills ≤ qty, and never fall
                prop_assert!(o.filled() <= o.intent.qty);
                prop_assert!(o.filled() >= before);
                // terminal statuses absorb
                if let Some(t) = terminal { prop_assert_eq!(o.status(), t); }
                if o.status().is_terminal() { terminal = Some(o.status()); }
            }
            // the deltas add up to the cumulative totals
            prop_assert_eq!(sum_qty, o.filled().0);
            // exactly: values telescope, nothing is divided
            prop_assert_eq!(sum_notional, o.filled().0 * o.avg_px().0);
        }
    }
}
