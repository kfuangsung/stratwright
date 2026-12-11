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
