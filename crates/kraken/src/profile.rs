//! What Kraken spot accepts, and what it charges.

use rust_decimal::Decimal;
use stratwright_core::{
    AccountModel, AssetCaps, AssetClass, Hours, OrderType as O, TimeInForce as T, VenueCapabilities,
};
use stratwright_sim::models::MakerTaker;

/// Spot only: no margin, so no shorting. Stops are `stop-loss` and
/// `stop-loss-limit`. GTD exists but has no neutral TIF yet.
///
/// Replace is emulated by the adapter (cancel, then submit the new id once
/// the cancel lands): Kraken's `AmendOrder` keeps the order's id, and the
/// engine's replace gives the new order a fresh one.
pub fn capabilities() -> VenueCapabilities {
    VenueCapabilities {
        name: "kraken".into(),
        assets: vec![(
            AssetClass::Crypto,
            AssetCaps {
                order_types: [O::Market, O::Limit, O::Stop, O::StopLimit].into(),
                tifs: [T::Gtc, T::Ioc].into(),
                fractional_qty: true,
                shorting: false,
                hours: Hours::AlwaysOpen,
            },
        )],
        account_model: AccountModel::Netting,
        replace_supported: true,
    }
}

/// Kraken Pro's lowest-volume tier: 0.25 % maker, 0.40 % taker, charged in
/// the quote currency. Higher tiers are cheaper; pass your own rates when
/// your 30-day volume earns them.
pub fn fees() -> MakerTaker {
    MakerTaker {
        maker_bps: Decimal::new(25, 0),
        taker_bps: Decimal::new(40, 0),
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{
        Instrument, InstrumentId, Instruments, OrderIntent, OrderKind, Price, Qty, Side, Violation,
        capabilities::check,
    };

    use super::*;

    #[test]
    fn spot_crypto_only_gtc_or_ioc_no_shorts() {
        let c = capabilities();
        assert!(c.asset(AssetClass::Equity).is_none());
        let mut inst = Instruments::new();
        let sym = inst.intern(Instrument::with_defaults(InstrumentId::crypto(
            "BTC", "USD",
        )));
        let i = inst.get(sym).unwrap();
        let mut o = OrderIntent {
            sym,
            side: Side::Buy,
            qty: Qty(dec!(0.001)),
            kind: OrderKind::Limit {
                limit: Price(dec!(45000)),
            },
            tif: T::Gtc,
            extended_hours: false,
            position_intent: None,
        };
        assert_eq!(check(&c, i, &o), Ok(()));
        o.tif = T::Day;
        assert!(matches!(
            check(&c, i, &o),
            Err(Violation::TimeInForce(T::Day))
        ));
        let spy = inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        o.sym = spy;
        o.tif = T::Gtc;
        assert!(check(&c, inst.get(spy).unwrap(), &o).is_err());
    }
}
