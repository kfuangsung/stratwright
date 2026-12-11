//! Kraken's names for a pair, and the pair's trading rules.
//!
//! - WebSocket v2 and our own config use `BTC/USD`.
//! - REST takes the pair's `altname`, which keeps Kraken's legacy asset
//!   codes: `XBTUSD`, `XDGUSD`, `ETHUSD`.

use rust_decimal::Decimal;
use serde_json::Value;
use stratwright_core::{Instrument, InstrumentId, Price, Qty};

fn legacy(asset: &str) -> &str {
    match asset {
        "BTC" => "XBT",
        "DOGE" => "XDG",
        a => a,
    }
}

fn modern(asset: &str) -> &str {
    match asset {
        "XBT" => "BTC",
        "XDG" => "DOGE",
        a => a,
    }
}

/// `BTC/USD` for WebSocket v2. Kraken spot is crypto only.
pub fn ws_symbol(id: &InstrumentId) -> Option<String> {
    match id {
        InstrumentId::Crypto { base, quote } => Some(format!("{base}/{quote}")),
        _ => None,
    }
}

/// `XBTUSD` for REST.
pub fn rest_pair(id: &InstrumentId) -> Option<String> {
    match id {
        InstrumentId::Crypto { base, quote } => Some(format!("{}{}", legacy(base), legacy(quote))),
        _ => None,
    }
}

/// From a WebSocket v2 symbol (`BTC/USD`) or a v1 wsname (`XBT/USD`).
pub fn instrument(ws: &str) -> Option<InstrumentId> {
    let (b, q) = ws.split_once('/')?;
    Some(InstrumentId::crypto(modern(b), modern(q)))
}

/// One pair's rules from `/0/public/AssetPairs`.
#[derive(Debug, Clone, PartialEq)]
pub struct PairInfo {
    pub id: InstrumentId,
    pub altname: String,
    pub tick: Decimal,
    /// Smallest quantity step: 10^-lot_decimals.
    pub lot: Decimal,
    /// Smallest order quantity.
    pub ordermin: Decimal,
    /// Smallest order value, in the quote currency.
    pub costmin: Decimal,
    pub online: bool,
}

impl PairInfo {
    /// The instrument with Kraken's tick and lot.
    pub fn instrument(&self) -> Instrument {
        Instrument {
            tick: Price(self.tick),
            lot: Qty(self.lot),
            ..Instrument::with_defaults(self.id.clone())
        }
    }
}

fn dec(v: &Value, k: &str) -> Result<Decimal, String> {
    match &v[k] {
        Value::String(s) => s.parse().map_err(|_| format!("{k}: {s:?}")),
        Value::Number(n) => n.to_string().parse().map_err(|_| format!("{k}: {n}")),
        _ => Err(format!("{k} missing")),
    }
}

/// Parses an AssetPairs response.
pub fn parse_asset_pairs(body: &Value) -> Result<Vec<PairInfo>, String> {
    crate::rest::check_errors(body)?;
    let Some(r) = body["result"].as_object() else {
        return Err("AssetPairs: no result".into());
    };
    let mut out = vec![];
    for v in r.values() {
        let (Some(ws), Some(alt)) = (v["wsname"].as_str(), v["altname"].as_str()) else {
            continue;
        };
        let Some(id) = instrument(ws) else { continue };
        let lot_decimals = v["lot_decimals"].as_u64().ok_or("lot_decimals missing")?;
        out.push(PairInfo {
            id,
            altname: alt.to_string(),
            tick: dec(v, "tick_size")?,
            lot: Decimal::new(1, u32::try_from(lot_decimals).map_err(|e| e.to_string())?),
            ordermin: dec(v, "ordermin")?,
            costmin: dec(v, "costmin").unwrap_or_default(),
            online: v["status"].as_str() == Some("online"),
        });
    }
    out.sort_by(|a, b| a.altname.cmp(&b.altname));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn names_round_trip() {
        let btc = InstrumentId::crypto("BTC", "USD");
        assert_eq!(ws_symbol(&btc).as_deref(), Some("BTC/USD"));
        assert_eq!(rest_pair(&btc).as_deref(), Some("XBTUSD"));
        assert_eq!(instrument("BTC/USD"), Some(btc.clone()));
        assert_eq!(instrument("XBT/USD"), Some(btc));
        assert_eq!(
            rest_pair(&InstrumentId::crypto("DOGE", "USD")).as_deref(),
            Some("XDGUSD")
        );
        assert_eq!(ws_symbol(&InstrumentId::equity("SPY")), None);
    }

    /// A real AssetPairs response (public endpoint, December 2026).
    #[test]
    fn asset_pairs_give_tick_and_lot() {
        let body: Value = serde_json::from_str(include_str!("../tests/asset_pairs.json")).unwrap();
        let p = parse_asset_pairs(&body).unwrap();
        assert_eq!(p.len(), 2);
        let btc = p.iter().find(|p| p.altname == "XBTUSD").unwrap();
        assert_eq!(btc.id, InstrumentId::crypto("BTC", "USD"));
        assert_eq!(btc.tick, dec!(0.1));
        assert_eq!(btc.lot, dec!(0.00000001));
        assert_eq!(btc.ordermin, dec!(0.00006));
        assert!(btc.online);
        let i = btc.instrument();
        assert_eq!(i.tick, Price(dec!(0.1)));
        let eth = p.iter().find(|p| p.altname == "ETHUSD").unwrap();
        assert_eq!(eth.tick, dec!(0.01));
    }
}
