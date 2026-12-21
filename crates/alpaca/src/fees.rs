use rust_decimal::Decimal;
use stratwright_core::{AssetClass, Money};
use stratwright_sim::models::{EquityRegulatory, FeeInput, FeeModel, MakerTaker};

/// Alpaca's costs: no commission on equities (SEC and FINRA TAF passed
/// through on sells) and maker/taker on crypto (tier 1: 15 / 25 bp).
/// Options regulatory fees arrive with the options sim (phase 3); until
/// then they are zero.
#[derive(Debug, Clone, Copy)]
pub struct AlpacaFees {
    pub equity: EquityRegulatory,
    pub crypto: MakerTaker,
}

impl Default for AlpacaFees {
    fn default() -> Self {
        Self {
            equity: EquityRegulatory::us_2025(),
            crypto: MakerTaker {
                maker_bps: Decimal::from(15),
                taker_bps: Decimal::from(25),
            },
        }
    }
}

impl FeeModel for AlpacaFees {
    fn fee(&self, f: &FeeInput<'_>) -> Money {
        match f.inst.id.asset_class() {
            AssetClass::Equity => self.equity.fee(f),
            AssetClass::Crypto => self.crypto.fee(f),
            AssetClass::EquityOption => Money::ZERO,
        }
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;
    use stratwright_core::{Instrument, InstrumentId, Price, Qty, Side, TimeInForce};

    use super::*;

    fn fee(id: InstrumentId, side: Side, qty: Decimal, px: Decimal, maker: bool) -> Money {
        let inst = Instrument::with_defaults(id);
        AlpacaFees::default().fee(&FeeInput {
            inst: &inst,
            side,
            qty: Qty(qty),
            px: Price(px),
            maker,
            tif: TimeInForce::Gtc,
        })
    }

    #[test]
    fn each_asset_class_pays_its_own_fees() {
        let btc = || InstrumentId::crypto("BTC", "USD");
        // 25 bps taker and 15 maker on a 100 000 notional.
        assert_eq!(
            fee(btc(), Side::Buy, dec!(2), dec!(50000), false),
            Money(dec!(250))
        );
        assert_eq!(
            fee(btc(), Side::Buy, dec!(2), dec!(50000), true),
            Money(dec!(150))
        );
        // Equities pay the regulatory fees on sells only.
        let spy = || InstrumentId::equity("SPY");
        assert!(fee(spy(), Side::Sell, dec!(100), dec!(500), false) > Money::ZERO);
        assert_eq!(
            fee(spy(), Side::Buy, dec!(100), dec!(500), false),
            Money::ZERO
        );
        let put = InstrumentId::parse_occ("SPY261218P00590000").unwrap();
        assert_eq!(fee(put, Side::Sell, dec!(1), dec!(2), false), Money::ZERO);
    }
}
