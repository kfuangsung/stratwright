//! Strategy kinds for paper and live configs: `[[strategy]]` tables are
//! built by the factory their `kind` names.
//!
//! The built-in kinds are reference strategies. A program of your own adds
//! its kinds and runs the whole command line with them, so your strategy
//! code never has to live in this repository:
//!
//! ```no_run
//! # use stratwright_cli::{Built, Registry};
//! fn my_kind(t: &toml::Table) -> Result<Built, String> {
//!     # let _ = t;
//!     # unimplemented!()
//!     // read parameters from `t`; return the instruments it trades and
//!     // the strategy
//! }
//! let mut r = Registry::builtin();
//! r.add("my_kind", my_kind);
//! stratwright_cli::main_with(r);
//! ```
//!
//! Replay, shadow and decision export rebuild strategies from the config,
//! so they must be run by the same program.

use std::{collections::BTreeMap, sync::OnceLock};

use rust_decimal::Decimal;
use stratwright_core::InstrumentId;
use stratwright_engine::Strategy;

/// What a factory makes: the strategy and the instruments it trades (they
/// are registered before it starts, so it can `lookup` them).
pub struct Built {
    pub instruments: Vec<InstrumentId>,
    pub strategy: Box<dyn Strategy>,
}

impl std::fmt::Debug for Built {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Built")
            .field("instruments", &self.instruments)
            .field("strategy", &self.strategy.name())
            .finish()
    }
}

/// Builds a strategy from its `[[strategy]]` table (`kind` included).
pub type Factory = fn(&toml::Table) -> Result<Built, String>;

#[derive(Debug, Clone, Default)]
pub struct Registry {
    kinds: BTreeMap<String, Factory>,
}

impl Registry {
    pub fn empty() -> Self {
        Self::default()
    }

    /// The reference kinds: `sma_cross`.
    pub fn builtin() -> Self {
        let mut r = Self::empty();
        r.add("sma_cross", sma_cross);
        r
    }

    /// Adds (or replaces) a kind.
    pub fn add(&mut self, kind: impl Into<String>, f: Factory) -> &mut Self {
        self.kinds.insert(kind.into(), f);
        self
    }

    pub fn kinds(&self) -> impl Iterator<Item = &str> {
        self.kinds.keys().map(String::as_str)
    }

    pub fn build(&self, t: &toml::Table) -> Result<Built, String> {
        let kind = t
            .get("kind")
            .and_then(|k| k.as_str())
            .ok_or("a [[strategy]] needs kind = \"...\"")?;
        let f = self.kinds.get(kind).ok_or_else(|| {
            let known: Vec<&str> = self.kinds().collect();
            format!(
                "unknown strategy kind {kind:?}; known: {}",
                known.join(", ")
            )
        })?;
        f(t).map_err(|e| format!("[[strategy]] {kind}: {e}"))
    }
}

static REGISTRY: OnceLock<Registry> = OnceLock::new();

/// The registry this process runs with (the built-in kinds unless
/// [`crate::main_with`] set another).
pub fn registry() -> &'static Registry {
    REGISTRY.get_or_init(Registry::builtin)
}

pub(crate) fn install(r: Registry) {
    let _ = REGISTRY.set(r);
}

/// `SPY` or `BTC/USD`.
pub fn instrument_of(symbol: &str) -> InstrumentId {
    match symbol.split_once('/') {
        Some((b, q)) => InstrumentId::crypto(b, q),
        None => InstrumentId::equity(symbol),
    }
}

/// Reads a parameter, with a message naming it.
pub fn param<'de, T: serde::Deserialize<'de>>(t: &toml::Table, key: &str) -> Result<T, String> {
    t.get(key)
        .ok_or_else(|| format!("missing {key}"))?
        .clone()
        .try_into()
        .map_err(|e| format!("{key}: {e}"))
}

fn sma_cross(t: &toml::Table) -> Result<Built, String> {
    for k in t.keys() {
        if !["kind", "symbol", "fast", "slow", "weight"].contains(&k.as_str()) {
            return Err(format!("unknown key {k}"));
        }
    }
    let symbol: String = param(t, "symbol")?;
    let (fast, slow): (usize, usize) = (param(t, "fast")?, param(t, "slow")?);
    if !(fast > 0 && fast < slow) {
        return Err("need 0 < fast < slow".into());
    }
    // Weights are written as decimals in the file; read them as text.
    let weight: Decimal = match t.get("weight") {
        Some(toml::Value::Float(_) | toml::Value::Integer(_)) => t["weight"]
            .to_string()
            .parse()
            .map_err(|e| format!("weight: {e}"))?,
        _ => return Err("weight: a number".into()),
    };
    if !(weight > Decimal::ZERO && weight <= Decimal::ONE) {
        return Err("weight: in (0, 1]".into());
    }
    let id = instrument_of(&symbol);
    Ok(Built {
        instruments: vec![id.clone()],
        strategy: Box::new(stratwright_strategies::SmaCross::new(
            id, fast, slow, weight,
        )),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(s: &str) -> toml::Table {
        s.parse().unwrap()
    }

    #[test]
    fn builds_known_kinds_and_names_the_problem_otherwise() {
        let r = Registry::builtin();
        let b = r
            .build(&table(
                "kind = \"sma_cross\"\nsymbol = \"BTC/USD\"\nfast = 5\nslow = 20\nweight = 0.1",
            ))
            .unwrap();
        assert_eq!(b.instruments, vec![InstrumentId::crypto("BTC", "USD")]);
        let e = r.build(&table("kind = \"nope\"")).unwrap_err();
        assert!(
            e.contains("unknown strategy kind \"nope\"; known: sma_cross"),
            "{e}"
        );
        let e = r
            .build(&table(
                "kind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = 5\nslow = 2\nweight = 0.1",
            ))
            .unwrap_err();
        assert!(e.contains("0 < fast < slow"), "{e}");
        let e = r
            .build(&table(
                "kind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = 5\nslow = 9\nweight = 0.1\nx = 1",
            ))
            .unwrap_err();
        assert!(e.contains("unknown key x"), "{e}");
        assert!(
            r.build(&table("symbol = \"SPY\""))
                .unwrap_err()
                .contains("needs kind")
        );
        let mut mine = Registry::empty();
        mine.add("mine", |_| Err("custom".into()));
        assert!(
            mine.build(&table("kind = \"mine\""))
                .unwrap_err()
                .ends_with("custom")
        );
    }
}
