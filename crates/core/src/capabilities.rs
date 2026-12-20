//! What a venue accepts, and the check that keeps every intent inside it
//! (ADR-0002). The risk gate runs [`check`] on every intent, and SimBroker
//! will load the same profile, so a backtest cannot use an order the live
//! broker would refuse.

use std::{collections::BTreeSet, fmt};

use rust_decimal::Decimal;

use crate::{AssetClass, Instrument, OrderIntent, OrderType, TimeInForce};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountModel {
    /// One net position per instrument (Alpaca, IBKR): per-strategy books
    /// are virtual sub-ledgers (phase 5).
    Netting,
    /// Separate long and short positions per instrument.
    Hedging,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hours {
    /// Exchange calendar; `extended` says whether pre/post sessions are tradable.
    Exchange {
        extended: bool,
    },
    AlwaysOpen,
}

/// Capabilities per asset class: the same broker often differs by class
/// (Alpaca crypto takes GTC/IOC only; Alpaca options take DAY/GTC only).
/// Tick and lot are per instrument and live on [`Instrument`].
#[derive(Debug, Clone, PartialEq)]
pub struct AssetCaps {
    pub order_types: BTreeSet<OrderType>,
    pub tifs: BTreeSet<TimeInForce>,
    pub fractional_qty: bool,
    pub shorting: bool,
    pub hours: Hours,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VenueCapabilities {
    pub name: String,
    pub assets: Vec<(AssetClass, AssetCaps)>,
    pub account_model: AccountModel,
    pub replace_supported: bool,
}

impl VenueCapabilities {
    pub fn asset(&self, class: AssetClass) -> Option<&AssetCaps> {
        self.assets
            .iter()
            .find(|(c, _)| *c == class)
            .map(|(_, a)| a)
    }

    /// Accepts every order type and TIF on every class. For unit tests and
    /// research only: a real run loads the venue's own profile.
    pub fn permissive() -> Self {
        let caps = AssetCaps {
            order_types: [
                OrderType::Market,
                OrderType::Limit,
                OrderType::Stop,
                OrderType::StopLimit,
            ]
            .into(),
            tifs: [
                TimeInForce::Day,
                TimeInForce::Gtc,
                TimeInForce::Ioc,
                TimeInForce::Fok,
                TimeInForce::Opg,
                TimeInForce::Cls,
            ]
            .into(),
            fractional_qty: true,
            shorting: true,
            hours: Hours::Exchange { extended: true },
        };
        Self {
            name: "permissive".into(),
            assets: [
                AssetClass::Equity,
                AssetClass::Crypto,
                AssetClass::EquityOption,
            ]
            .into_iter()
            .map(|c| (c, caps.clone()))
            .collect(),
            account_model: AccountModel::Netting,
            replace_supported: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Violation {
    AssetClassNotTraded(AssetClass),
    OrderType(OrderType),
    TimeInForce(TimeInForce),
    NonPositiveQty,
    FractionalQty,
    NotOnLot { lot: Decimal },
    NotOnTick { tick: Decimal },
    NonPositivePrice,
    ExtendedHours,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AssetClassNotTraded(c) => write!(f, "venue does not trade {c:?}"),
            Self::OrderType(t) => {
                write!(f, "venue does not accept {t:?} orders for this asset class")
            }
            Self::TimeInForce(t) => write!(
                f,
                "venue does not accept time in force {t:?} for this asset class"
            ),
            Self::NonPositiveQty => f.write_str("quantity must be positive"),
            Self::FractionalQty => f.write_str("fractional quantity not allowed"),
            Self::NotOnLot { lot } => write!(f, "quantity is not a multiple of the lot size {lot}"),
            Self::NotOnTick { tick } => {
                write!(f, "price is not a multiple of the tick size {tick}")
            }
            Self::NonPositivePrice => f.write_str("order prices must be positive"),
            Self::ExtendedHours => f.write_str("extended hours not available for this asset class"),
        }
    }
}

impl std::error::Error for Violation {}

/// Checks one intent against the venue and the instrument's own rules.
pub fn check(
    caps: &VenueCapabilities,
    inst: &Instrument,
    o: &OrderIntent,
) -> Result<(), Violation> {
    let class = inst.id.asset_class();
    let a = caps
        .asset(class)
        .ok_or(Violation::AssetClassNotTraded(class))?;
    let ty = o.kind.order_type();
    if !a.order_types.contains(&ty) {
        return Err(Violation::OrderType(ty));
    }
    if !a.tifs.contains(&o.tif) {
        return Err(Violation::TimeInForce(o.tif));
    }
    if o.qty.0 <= Decimal::ZERO {
        return Err(Violation::NonPositiveQty);
    }
    if !a.fractional_qty && !o.qty.0.fract().is_zero() {
        return Err(Violation::FractionalQty);
    }
    if !inst.lot.is_zero() && !(o.qty.0 % inst.lot.0).is_zero() {
        return Err(Violation::NotOnLot { lot: inst.lot.0 });
    }
    for px in [o.kind.limit(), o.kind.stop()].into_iter().flatten() {
        if px.0 <= Decimal::ZERO {
            return Err(Violation::NonPositivePrice);
        }
        if !inst.tick.is_zero() && !(px.0 % inst.tick.0).is_zero() {
            return Err(Violation::NotOnTick { tick: inst.tick.0 });
        }
    }
    if o.extended_hours && !matches!(a.hours, Hours::Exchange { extended: true }) {
        return Err(Violation::ExtendedHours);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;
    use crate::{InstrumentId, OrderKind, Price, Qty, Side, SymbolId};

    fn intent(qty: Decimal, kind: OrderKind, tif: TimeInForce) -> OrderIntent {
        OrderIntent {
            sym: SymbolId(0),
            side: Side::Buy,
            qty: Qty(qty),
            kind,
            tif,
            extended_hours: false,
            position_intent: None,
        }
    }

    /// Alpaca's documented per-class rules (docs/phase0/venue-capabilities.md),
    /// enough of them to exercise every branch.
    fn alpaca_like() -> VenueCapabilities {
        let mut v = VenueCapabilities::permissive();
        v.name = "alpaca-like".into();
        for (class, a) in &mut v.assets {
            match class {
                AssetClass::Crypto => {
                    a.order_types =
                        [OrderType::Market, OrderType::Limit, OrderType::StopLimit].into();
                    a.tifs = [TimeInForce::Gtc, TimeInForce::Ioc].into();
                    a.shorting = false;
                    a.hours = Hours::AlwaysOpen;
                }
                AssetClass::EquityOption => {
                    a.tifs = [TimeInForce::Day, TimeInForce::Gtc].into();
                    a.fractional_qty = false;
                    a.hours = Hours::Exchange { extended: false };
                }
                AssetClass::Equity => {}
            }
        }
        v
    }

    #[test]
    fn per_class_rules_apply() {
        let v = alpaca_like();
        let btc = Instrument::with_defaults(InstrumentId::crypto("BTC", "USD"));
        let lim = OrderKind::Limit {
            limit: Price(dec!(90000)),
        };
        assert_eq!(
            check(&v, &btc, &intent(dec!(0.01), lim, TimeInForce::Day)),
            Err(Violation::TimeInForce(TimeInForce::Day))
        );
        assert_eq!(
            check(&v, &btc, &intent(dec!(0.01), lim, TimeInForce::Gtc)),
            Ok(())
        );
        assert_eq!(
            check(
                &v,
                &btc,
                &intent(
                    dec!(0.01),
                    OrderKind::Stop {
                        stop: Price(dec!(1))
                    },
                    TimeInForce::Gtc
                )
            ),
            Err(Violation::OrderType(OrderType::Stop))
        );
    }

    #[test]
    fn instrument_rules_apply() {
        let v = alpaca_like();
        let mut put =
            Instrument::with_defaults(InstrumentId::parse_occ("IWM260116P00052000").unwrap());
        put.tick = Price(dec!(0.01));
        let lim = |p| OrderKind::Limit { limit: Price(p) };
        assert_eq!(
            check(
                &v,
                &put,
                &intent(dec!(1), lim(dec!(1.25)), TimeInForce::Day)
            ),
            Ok(())
        );
        assert_eq!(
            check(
                &v,
                &put,
                &intent(dec!(0.5), lim(dec!(1.25)), TimeInForce::Day)
            ),
            Err(Violation::FractionalQty)
        );
        assert!(matches!(
            check(
                &v,
                &put,
                &intent(dec!(1), lim(dec!(1.255)), TimeInForce::Day)
            ),
            Err(Violation::NotOnTick { .. })
        ));
        assert_eq!(
            check(&v, &put, &intent(dec!(1), lim(dec!(0)), TimeInForce::Day)),
            Err(Violation::NonPositivePrice)
        );
        assert_eq!(
            check(&v, &put, &intent(dec!(0), lim(dec!(1)), TimeInForce::Day)),
            Err(Violation::NonPositiveQty)
        );
        let ext = OrderIntent {
            extended_hours: true,
            ..intent(dec!(1), lim(dec!(1.25)), TimeInForce::Day)
        };
        assert_eq!(check(&v, &put, &ext), Err(Violation::ExtendedHours));
    }

    #[test]
    fn untraded_class_is_refused() {
        let mut v = alpaca_like();
        v.assets.retain(|(c, _)| *c == AssetClass::Crypto);
        let spy = Instrument::with_defaults(InstrumentId::equity("SPY"));
        assert_eq!(
            check(
                &v,
                &spy,
                &intent(dec!(1), OrderKind::Market, TimeInForce::Day)
            ),
            Err(Violation::AssetClassNotTraded(AssetClass::Equity))
        );
    }
}
