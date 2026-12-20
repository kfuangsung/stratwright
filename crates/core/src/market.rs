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

/// How bar prices are adjusted for corporate actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "lowercase")
)]
pub enum Adjustment {
    /// As traded.
    Raw,
    /// Splits applied back in time.
    Split,
    /// Splits and dividends applied back in time.
    All,
}

impl Adjustment {
    pub fn as_str(self) -> &'static str {
        match self {
            Adjustment::Raw => "raw",
            Adjustment::Split => "split",
            Adjustment::All => "all",
        }
    }
}

impl std::str::FromStr for Adjustment {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "raw" => Ok(Adjustment::Raw),
            "split" => Ok(Adjustment::Split),
            "all" => Ok(Adjustment::All),
            _ => Err(format!("adjustment {s:?}: expected raw, split or all")),
        }
    }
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

    /// The price a position could be closed at against this quote: a long
    /// sells at the bid, or for nothing (0) when there is no bid but an
    /// ask; a short buys at the ask. `None` with no side to close against.
    pub fn close_price(&self, long: bool) -> Option<f64> {
        if long {
            if self.bid > 0.0 {
                Some(self.bid)
            } else {
                (self.ask > 0.0).then_some(0.0)
            }
        } else {
            (self.ask > 0.0).then_some(self.ask)
        }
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
    fn a_position_closes_at_the_bid_long_and_the_ask_short_or_not_at_all() {
        let q = |bid, ask| Quote {
            sym: SymbolId(0),
            bid,
            ask,
            bid_size: 1.0,
            ask_size: 1.0,
        };
        let both = |bid, ask| {
            (
                q(bid, ask).close_price(true),
                q(bid, ask).close_price(false),
            )
        };
        assert_eq!(both(1.0, 1.2), (Some(1.0), Some(1.2)));
        // No bid: a long is worth nothing, a short still buys back at the ask.
        assert_eq!(both(0.0, 0.05), (Some(0.0), Some(0.05)));
        // No ask: a long sells at the bid, a short cannot close.
        assert_eq!(both(0.02, 0.0), (Some(0.02), None));
        assert_eq!(both(0.0, 0.0), (None, None));
        assert_eq!(both(f64::NAN, f64::NAN), (None, None));
        // Crossed: each side still closes against its own.
        assert_eq!(both(1.3, 1.2), (Some(1.3), Some(1.2)));
    }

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
