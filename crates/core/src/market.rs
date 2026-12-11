//! Market data. `f64` on purpose: it feeds signals and analytics, never the
//! cash ledger. Records are small and `Copy`; their time is the enclosing
//! [`crate::Event`]'s timestamp.

use crate::SymbolId;

/// An OHLCV bar. Its event time is when the bar became *complete* (its
/// close), never its opening label: stamping a bar at its open would hand a
/// strategy prices from the future.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Bar {
    pub sym: SymbolId,
    /// The bar's length in seconds: 60 for a minute bar, 86_400 for a daily
    /// bar. 0 when the source does not say.
    pub span_secs: u32,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Quote {
    pub sym: SymbolId,
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
}

impl Quote {
    pub fn mid(&self) -> f64 {
        (self.bid + self.ask) / 2.0
    }

    /// Both sides present and not crossed.
    pub fn is_two_sided(&self) -> bool {
        self.bid > 0.0 && self.ask > 0.0 && self.bid <= self.ask
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Trade {
    pub sym: SymbolId,
    pub price: f64,
    pub size: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_mid_and_sidedness() {
        let q = Quote {
            sym: SymbolId(0),
            bid: 9.0,
            ask: 11.0,
            bid_size: 1.0,
            ask_size: 1.0,
        };
        assert_eq!(q.mid(), 10.0);
        assert!(q.is_two_sided());
        assert!(!Quote { bid: 0.0, ..q }.is_two_sided());
        assert!(!Quote { bid: 12.0, ..q }.is_two_sided(), "crossed");
    }
}
