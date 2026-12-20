//! Alpaca's capability profile, from `docs/phase0/venue-capabilities.md`
//! (checked against Alpaca's docs on 2026-12-10).

use stratwright_core::{
    AccountModel, AssetCaps, AssetClass, Hours, OrderType as O, TimeInForce as T, VenueCapabilities,
};

fn caps(
    order_types: &[O],
    tifs: &[T],
    fractional_qty: bool,
    shorting: bool,
    hours: Hours,
) -> AssetCaps {
    AssetCaps {
        order_types: order_types.iter().copied().collect(),
        tifs: tifs.iter().copied().collect(),
        fractional_qty,
        shorting,
        hours,
    }
}

/// What Alpaca accepts, per asset class. Finer rules (fractional orders are
/// DAY only; options stop orders are single-leg only) are enforced by the
/// adapter, not this profile.
pub fn capabilities() -> VenueCapabilities {
    VenueCapabilities {
        name: "alpaca".into(),
        assets: vec![
            (
                AssetClass::Equity,
                caps(
                    &[O::Market, O::Limit, O::Stop, O::StopLimit],
                    &[T::Day, T::Gtc, T::Opg, T::Cls, T::Ioc, T::Fok],
                    true,
                    true,
                    Hours::Exchange { extended: true },
                ),
            ),
            (
                AssetClass::Crypto,
                caps(
                    &[O::Market, O::Limit, O::StopLimit],
                    &[T::Gtc, T::Ioc],
                    true,
                    false,
                    Hours::AlwaysOpen,
                ),
            ),
            (
                AssetClass::EquityOption,
                caps(
                    &[O::Market, O::Limit, O::Stop, O::StopLimit],
                    &[T::Day, T::Gtc],
                    false,
                    true,
                    Hours::Exchange { extended: false },
                ),
            ),
        ],
        account_model: AccountModel::Netting,
        replace_supported: true,
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{
        Instrument, InstrumentId, OrderIntent, OrderKind, Qty, Side, SymbolId, Violation,
        capabilities::check,
    };

    use super::*;

    #[test]
    fn crypto_rejects_day_orders_and_shorts_are_equity_only() {
        let c = capabilities();
        let btc = Instrument::with_defaults(InstrumentId::Crypto {
            base: "BTC".into(),
            quote: "USD".into(),
        });
        let mut o = OrderIntent {
            sym: SymbolId(0),
            side: Side::Buy,
            qty: Qty(dec!(0.001)),
            kind: OrderKind::Market,
            tif: T::Day,
            extended_hours: false,
            position_intent: None,
        };
        assert_eq!(check(&c, &btc, &o), Err(Violation::TimeInForce(T::Day)));
        o.tif = T::Gtc;
        assert_eq!(check(&c, &btc, &o), Ok(()));
        assert!(!c.asset(AssetClass::Crypto).unwrap().shorting);
        assert!(c.asset(AssetClass::Equity).unwrap().shorting);
    }
}
