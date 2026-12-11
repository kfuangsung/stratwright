//! OCC option symbols, typed. A first cut of what `stratwright-core`'s
//! `InstrumentId` will need; ported from an earlier OCC parser, minus
//! the strategy inference and the stringly fallback.

use jiff::civil::Date;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Right {
    Put,
    Call,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Occ {
    pub underlying: String,
    pub expiry: Date,
    pub right: Right,
    /// Strike in thousandths of a dollar, exactly as encoded (no float).
    pub strike_milli: u64,
}

/// `{underlying}{YYMMDD}{P|C}{strike × 1000, 8 digits}`, e.g. `IWM260501P00052000`.
pub fn parse(sym: &str) -> Option<Occ> {
    if sym.len() < 16 || !sym.is_ascii() {
        return None;
    }
    let split = sym.len() - 15;
    let (und, tail) = sym.split_at(split);
    let num = |s: &str| -> Option<u64> {
        s.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| s.parse().ok())?
    };
    let yy = num(&tail[0..2])? as i16;
    let mm = num(&tail[2..4])? as i8;
    let dd = num(&tail[4..6])? as i8;
    let right = match &tail[6..7] {
        "P" => Right::Put,
        "C" => Right::Call,
        _ => return None,
    };
    let strike_milli = num(&tail[7..15])?;
    Some(Occ {
        underlying: und.to_string(),
        expiry: Date::new(2000 + yy, mm, dd).ok()?,
        right,
        strike_milli,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_put() {
        let o = parse("IWM260501P00052000").unwrap();
        assert_eq!(o.underlying, "IWM");
        assert_eq!(o.expiry, Date::new(2026, 5, 1).unwrap());
        assert_eq!(o.right, Right::Put);
        assert_eq!(o.strike_milli, 52_000);
    }

    #[test]
    fn parses_call_with_fractional_strike() {
        let o = parse("SPY250620C00582500").unwrap();
        assert_eq!(o.right, Right::Call);
        assert_eq!(o.strike_milli, 582_500);
    }

    #[test]
    fn rejects_garbage() {
        assert!(parse("IWM").is_none());
        assert!(parse("IWM261301P00052000").is_none(), "month 13");
        assert!(parse("IWM260501X00052000").is_none(), "bad right");
        assert!(parse("IWM260501P0005200a").is_none(), "non-digit strike");
        assert!(parse("IWM26050+P00052000").is_none(), "sign in date");
        assert!(parse("260501P00052000").is_none(), "empty underlying");
    }
}
