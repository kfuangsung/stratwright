//! Venue-neutral instruments and their registry.
//!
//! [`InstrumentId`] says *what* an instrument is; [`SymbolId`] is the interned
//! handle the hot path carries. Each venue adapter maps `InstrumentId` to the
//! venue's own symbols. OCC is the canonical option form (typed, with the
//! strike kept exact).

use std::{collections::BTreeMap, fmt};

use jiff::civil::Date;
use rust_decimal::Decimal;

use crate::{Price, Qty, SymbolId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum AssetClass {
    Equity,
    Crypto,
    EquityOption,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Right {
    Put,
    Call,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum InstrumentId {
    Equity {
        ticker: String,
    },
    Crypto {
        base: String,
        quote: String,
    },
    EquityOption {
        underlying: String,
        expiry: Date,
        right: Right,
        strike: Price,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OccError {
    TooShort,
    NotAscii,
    EmptyUnderlying,
    BadDate,
    BadRight,
    BadStrike,
}

impl fmt::Display for OccError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::TooShort => "shorter than an OCC symbol",
            Self::NotAscii => "not ASCII",
            Self::EmptyUnderlying => "no underlying",
            Self::BadDate => "invalid expiry date",
            Self::BadRight => "right is not P or C",
            Self::BadStrike => "strike is not 8 digits",
        };
        f.write_str(s)
    }
}

impl std::error::Error for OccError {}

impl InstrumentId {
    pub fn equity(ticker: impl Into<String>) -> Self {
        Self::Equity {
            ticker: ticker.into(),
        }
    }

    pub fn crypto(base: impl Into<String>, quote: impl Into<String>) -> Self {
        Self::Crypto {
            base: base.into(),
            quote: quote.into(),
        }
    }

    pub fn asset_class(&self) -> AssetClass {
        match self {
            Self::Equity { .. } => AssetClass::Equity,
            Self::Crypto { .. } => AssetClass::Crypto,
            Self::EquityOption { .. } => AssetClass::EquityOption,
        }
    }

    /// Parses `{underlying}{YYMMDD}{P|C}{strike × 1000 as 8 digits}`, e.g.
    /// `IWM260501P00052000`. The padded 21-character OSI form
    /// (`IWM  260501P00052000`) is accepted too.
    pub fn parse_occ(sym: &str) -> Result<Self, OccError> {
        if !sym.is_ascii() {
            return Err(OccError::NotAscii);
        }
        if sym.len() < 16 {
            return Err(OccError::TooShort);
        }
        let (und, tail) = sym.split_at(sym.len() - 15);
        let und = und.trim_end();
        if und.is_empty() {
            return Err(OccError::EmptyUnderlying);
        }
        let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        if !digits(&tail[0..6]) {
            return Err(OccError::BadDate);
        }
        let n = |r: std::ops::Range<usize>| tail[r].parse::<i16>().map_err(|_| OccError::BadDate);
        let expiry = Date::new(2000 + n(0..2)?, n(2..4)? as i8, n(4..6)? as i8)
            .map_err(|_| OccError::BadDate)?;
        let right = match &tail[6..7] {
            "P" => Right::Put,
            "C" => Right::Call,
            _ => return Err(OccError::BadRight),
        };
        if !digits(&tail[7..15]) {
            return Err(OccError::BadStrike);
        }
        let milli: i64 = tail[7..15].parse().map_err(|_| OccError::BadStrike)?;
        let strike = Price(Decimal::new(milli, 3).normalize());
        Ok(Self::EquityOption {
            underlying: und.to_string(),
            expiry,
            right,
            strike,
        })
    }

    /// The unpadded OCC form, or `None` for non-options and for strikes OCC
    /// cannot encode (negative, finer than 0.001, or ≥ 100,000).
    pub fn to_occ(&self) -> Option<String> {
        let Self::EquityOption {
            underlying,
            expiry,
            right,
            strike,
        } = self
        else {
            return None;
        };
        let milli = strike.0 * Decimal::from(1000);
        if milli.fract() != Decimal::ZERO
            || milli.is_sign_negative()
            || milli >= Decimal::from(100_000_000)
        {
            return None;
        }
        let yy = expiry
            .year()
            .checked_sub(2000)
            .filter(|y| (0..100).contains(y))?;
        let r = match right {
            Right::Put => 'P',
            Right::Call => 'C',
        };
        Some(format!(
            "{underlying}{yy:02}{:02}{:02}{r}{:08}",
            expiry.month(),
            expiry.day(),
            milli.trunc()
        ))
    }
}

impl fmt::Display for InstrumentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Equity { ticker } => f.write_str(ticker),
            Self::Crypto { base, quote } => write!(f, "{base}/{quote}"),
            Self::EquityOption { .. } => match self.to_occ() {
                Some(s) => f.write_str(&s),
                None => write!(f, "{self:?}"),
            },
        }
    }
}

/// An instrument with the facts the ledger and the risk gate need.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Instrument {
    pub id: InstrumentId,
    /// Units per contract: 100 for US equity options, 1 otherwise.
    pub multiplier: u32,
    /// Price increment for orders; zero means "no rule".
    pub tick: Price,
    /// Quantity increment for orders; zero means "no rule".
    pub lot: Qty,
}

impl Instrument {
    /// An instrument with the usual US defaults for its class: multiplier 100
    /// for options, 1 otherwise; whole-share lots for options; no tick rule.
    pub fn with_defaults(id: InstrumentId) -> Self {
        let option = id.asset_class() == AssetClass::EquityOption;
        Self {
            id,
            multiplier: if option { 100 } else { 1 },
            tick: Price::ZERO,
            lot: if option { Qty(Decimal::ONE) } else { Qty::ZERO },
        }
    }
}

/// The instrument registry: interns [`InstrumentId`]s to [`SymbolId`]s.
/// Ids are dense and assigned in insertion order, so a replay that registers
/// the same instruments in the same order gets the same ids.
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(from = "Vec<Instrument>", into = "Vec<Instrument>")
)]
pub struct Instruments {
    list: Vec<Instrument>,
    index: BTreeMap<InstrumentId, SymbolId>,
}

/// In id order; the index is rebuilt. A repeated id keeps its first entry,
/// as [`Instruments::intern`] does.
impl From<Vec<Instrument>> for Instruments {
    fn from(list: Vec<Instrument>) -> Self {
        let mut out = Self::default();
        for i in list {
            out.intern(i);
        }
        out
    }
}

impl From<Instruments> for Vec<Instrument> {
    fn from(i: Instruments) -> Self {
        i.list
    }
}

impl Instruments {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an instrument, or returns the existing id if its
    /// `InstrumentId` is already known (the first registration's facts win).
    pub fn intern(&mut self, inst: Instrument) -> SymbolId {
        if let Some(&id) = self.index.get(&inst.id) {
            return id;
        }
        let id = SymbolId(u32::try_from(self.list.len()).expect("fewer than 2^32 instruments"));
        self.index.insert(inst.id.clone(), id);
        self.list.push(inst);
        id
    }

    pub fn get(&self, id: SymbolId) -> Option<&Instrument> {
        self.list.get(id.0 as usize)
    }

    pub fn lookup(&self, id: &InstrumentId) -> Option<SymbolId> {
        self.index.get(id).copied()
    }

    pub fn len(&self) -> usize {
        self.list.len()
    }

    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (SymbolId, &Instrument)> {
        self.list
            .iter()
            .enumerate()
            .map(|(i, x)| (SymbolId(i as u32), x))
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn parses_an_occ_put() {
        let id = InstrumentId::parse_occ("IWM260501P00052000").unwrap();
        let InstrumentId::EquityOption {
            underlying,
            expiry,
            right,
            strike,
        } = &id
        else {
            panic!()
        };
        assert_eq!(underlying, "IWM");
        assert_eq!(*expiry, Date::new(2026, 5, 1).unwrap());
        assert_eq!(*right, Right::Put);
        assert_eq!(*strike, Price(dec!(52)));
        assert_eq!(id.to_occ().as_deref(), Some("IWM260501P00052000"));
    }

    #[test]
    fn accepts_padded_osi_and_fractional_strikes() {
        let id = InstrumentId::parse_occ("SPY   250620C00582500").unwrap();
        assert_eq!(id.to_occ().as_deref(), Some("SPY250620C00582500"));
        let InstrumentId::EquityOption { strike, .. } = id else {
            panic!()
        };
        assert_eq!(strike, Price(dec!(582.5)));
    }

    #[test]
    fn rejects_malformed_symbols() {
        use OccError::*;
        for (s, e) in [
            ("IWM", TooShort),
            ("      260501P00052000", EmptyUnderlying),
            ("IWM261301P00052000", BadDate),
            ("IWM26050+P00052000", BadDate),
            ("IWM260501X00052000", BadRight),
            ("IWM260501P0005200a", BadStrike),
            ("IWM260501P+0052000", BadStrike),
            ("IWM260501P00052000é", NotAscii),
        ] {
            assert_eq!(InstrumentId::parse_occ(s), Err(e), "{s}");
        }
    }

    #[test]
    fn non_options_have_no_occ_form() {
        assert_eq!(InstrumentId::equity("SPY").to_occ(), None);
        assert_eq!(InstrumentId::crypto("BTC", "USD").to_string(), "BTC/USD");
    }

    #[test]
    fn registry_interns_once_in_insertion_order() {
        let mut r = Instruments::new();
        let a = r.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        let b = r.intern(Instrument::with_defaults(
            InstrumentId::parse_occ("SPY250620C00582500").unwrap(),
        ));
        let a2 = r.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        assert_eq!((a, b, a2), (SymbolId(0), SymbolId(1), SymbolId(0)));
        assert_eq!(r.get(b).unwrap().multiplier, 100);
        assert_eq!(r.lookup(&InstrumentId::equity("SPY")), Some(a));
        assert_eq!(r.len(), 2);
    }

    proptest! {
        #[test]
        fn occ_round_trips(
            und in "[A-Z]{1,6}",
            y in 0i16..100, m in 1i8..=12, d in 1i8..=28,
            put in any::<bool>(),
            milli in 0i64..100_000_000,
        ) {
            let id = InstrumentId::EquityOption {
                underlying: und,
                expiry: Date::new(2000 + y, m, d).unwrap(),
                right: if put { Right::Put } else { Right::Call },
                strike: Price(Decimal::new(milli, 3).normalize()),
            };
            let s = id.to_occ().unwrap();
            prop_assert_eq!(InstrumentId::parse_occ(&s).unwrap(), id);
        }
    }
}
