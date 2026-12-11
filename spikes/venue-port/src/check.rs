//! The risk gate's capability check: an intent the venue would refuse never
//! leaves the engine, and SimBroker runs the same check, so a backtest cannot
//! use an order the live broker would reject.

use rust_decimal::Decimal;

use crate::{ClientIdRules, OrderIntent, OrderType, VenueCapabilities, VenueExt};

#[derive(Debug, Clone, PartialEq)]
pub enum Violation {
    AssetClassNotTraded,
    OrderType(OrderType),
    TimeInForce(crate::TimeInForce),
    FractionalQty,
    ExtendedHours,
    MultiLegUnsupported,
    TooManyLegs { max: u8, got: usize },
    NotOnTick { tick: Decimal },
    NotOnLot { lot: Decimal },
    ClientIdTooLong { max: usize },
    ForeignVenueExt,
}

pub fn check(caps: &VenueCapabilities, o: &OrderIntent) -> Result<(), Violation> {
    let a = caps
        .asset(o.instrument.asset_class())
        .ok_or(Violation::AssetClassNotTraded)?;
    if !a.order_types.contains(&o.order_type) {
        return Err(Violation::OrderType(o.order_type));
    }
    if !a.tifs.contains(&o.tif) {
        return Err(Violation::TimeInForce(o.tif));
    }
    if !a.fractional_qty && o.qty.fract() != Decimal::ZERO {
        return Err(Violation::FractionalQty);
    }
    if !a.lot.is_zero() && (o.qty % a.lot) != Decimal::ZERO {
        return Err(Violation::NotOnLot { lot: a.lot });
    }
    if o.extended_hours && !matches!(a.hours, crate::Hours::Exchange { extended: true }) {
        return Err(Violation::ExtendedHours);
    }
    if !o.legs.is_empty() {
        match a.max_legs {
            None => return Err(Violation::MultiLegUnsupported),
            Some(max) if o.legs.len() > max as usize => {
                return Err(Violation::TooManyLegs {
                    max,
                    got: o.legs.len(),
                })
            }
            Some(_) => {}
        }
    }
    for px in [o.limit, o.stop].into_iter().flatten() {
        if !a.tick.is_zero() && (px % a.tick) != Decimal::ZERO {
            return Err(Violation::NotOnTick { tick: a.tick });
        }
    }
    let max = match caps.client_ids {
        ClientIdRules::FreeText { max_len, .. } => max_len,
        ClientIdRules::VenueIntegerWithRef { ref_max_len } => ref_max_len,
    };
    if o.cid.0.len() > max {
        return Err(Violation::ClientIdTooLong { max });
    }
    let ext_ok = matches!(
        (&o.ext, caps.name),
        (VenueExt::None, _)
            | (VenueExt::Alpaca { .. }, "alpaca")
            | (VenueExt::Ibkr { .. }, "ibkr")
            | (VenueExt::Kraken { .. }, "kraken")
    );
    if !ext_ok {
        return Err(Violation::ForeignVenueExt);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use rust_decimal_macros::dec;

    use super::*;
    use crate::{profiles, AccountId, ClientOrderId, InstrumentId, Leg, Right, Side, TimeInForce};

    pub(crate) fn intent() -> OrderIntent {
        OrderIntent {
            cid: ClientOrderId("other-bot-1".into()),
            account: AccountId("paper".into()),
            instrument: InstrumentId::Equity {
                symbol: "IWM".into(),
            },
            side: Side::Buy,
            qty: dec!(10),
            order_type: OrderType::Limit,
            limit: Some(dec!(76.25)),
            stop: None,
            tif: TimeInForce::Day,
            extended_hours: false,
            legs: vec![],
            ext: VenueExt::None,
        }
    }

    fn put(strike: Decimal) -> InstrumentId {
        InstrumentId::EquityOption {
            underlying: "IWM".into(),
            expiry: (2026, 1, 16),
            right: Right::Put,
            strike,
            multiplier: 100,
        }
    }

    #[test]
    fn plain_equity_limit_passes_everywhere_it_trades() {
        assert_eq!(check(&profiles::alpaca(), &intent()), Ok(()));
        assert_eq!(check(&profiles::ibkr(), &intent()), Ok(()));
        assert_eq!(
            check(&profiles::kraken(), &intent()),
            Err(Violation::AssetClassNotTraded)
        );
    }

    #[test]
    fn rejects_an_order_type_the_profile_lacks() {
        // Alpaca options take market and limit only.
        let o = OrderIntent {
            instrument: put(dec!(52)),
            qty: dec!(1),
            order_type: OrderType::TrailingStop,
            limit: None,
            ..intent()
        };
        assert_eq!(
            check(&profiles::alpaca(), &o),
            Err(Violation::OrderType(OrderType::TrailingStop))
        );
    }

    #[test]
    fn same_venue_different_class_different_tif() {
        let crypto = InstrumentId::CryptoPair {
            base: "BTC".into(),
            quote: "USD".into(),
        };
        let o = OrderIntent {
            instrument: crypto,
            qty: dec!(0.01),
            limit: Some(dec!(90000)),
            ..intent()
        };
        assert_eq!(
            check(&profiles::alpaca(), &o),
            Err(Violation::TimeInForce(TimeInForce::Day))
        );
        let o = OrderIntent {
            tif: TimeInForce::Gtc,
            ..o
        };
        assert_eq!(check(&profiles::alpaca(), &o), Ok(()));
    }

    #[test]
    fn fractional_options_and_off_tick_prices_are_refused() {
        let o = OrderIntent {
            instrument: put(dec!(52)),
            qty: dec!(0.5),
            limit: Some(dec!(1.25)),
            ..intent()
        };
        assert_eq!(
            check(&profiles::alpaca(), &o),
            Err(Violation::FractionalQty)
        );
        let o = OrderIntent {
            qty: dec!(1),
            limit: Some(dec!(1.255)),
            ..o
        };
        assert!(matches!(
            check(&profiles::alpaca(), &o),
            Err(Violation::NotOnTick { .. })
        ));
    }

    #[test]
    fn multi_leg_limits() {
        let leg = |s| Leg {
            instrument: put(s),
            side: Side::Sell,
            ratio: 1,
        };
        let o = OrderIntent {
            instrument: put(dec!(52)),
            qty: dec!(1),
            limit: Some(dec!(0.40)),
            legs: vec![leg(dec!(52)), leg(dec!(50))],
            ..intent()
        };
        assert_eq!(check(&profiles::alpaca(), &o), Ok(()));
        let o = OrderIntent {
            legs: (0..5).map(|i| leg(Decimal::from(50 + i))).collect(),
            ..o
        };
        assert_eq!(
            check(&profiles::alpaca(), &o),
            Err(Violation::TooManyLegs { max: 4, got: 5 })
        );
    }

    #[test]
    fn venue_ext_is_bound_to_its_venue() {
        let o = OrderIntent {
            ext: VenueExt::Alpaca {
                position_intent: None,
            },
            ..intent()
        };
        assert_eq!(check(&profiles::alpaca(), &o), Ok(()));
        assert_eq!(
            check(&profiles::ibkr(), &o),
            Err(Violation::ForeignVenueExt)
        );
    }

    #[test]
    fn client_id_length_follows_the_venue_rule() {
        let o = OrderIntent {
            cid: ClientOrderId(format!("other-bot-{}", "x".repeat(200))),
            ..intent()
        };
        assert!(matches!(
            check(&profiles::alpaca(), &o),
            Err(Violation::ClientIdTooLong { max: 128 })
        ));
    }
}
