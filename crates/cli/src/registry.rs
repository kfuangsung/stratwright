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
//!
//! A journal's strategies are built from the config it began with. After
//! that, each `[[strategy]]` table reaches its strategy as a config event
//! (`EventKind::Config`, targeted at it): the whole table as TOML, keys
//! sorted, values as typed, `kind` included. It is sent at every start on
//! an existing journal (unchanged tables give identical text), and on a
//! reload for each table that changed. The strategy applies it or refuses
//! it, and saves what it runs on in its state. Changing the number of
//! tables, or a table's `kind`, still needs a new journal.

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

/// Checks a whole paper config's text: see [`Registry::with_check`].
pub type Check = fn(&str) -> Result<(), String>;

#[derive(Debug, Clone, Default)]
pub struct Registry {
    kinds: BTreeMap<String, Factory>,
    check: Option<Check>,
    unattended: BTreeMap<String, Vec<String>>,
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

    /// Sets (or replaces) a check on the whole config text, run when a
    /// paper, dry-run or live session starts and before a reload is sent:
    /// an error refuses the start or the reload. For rules across tables
    /// (two strategies that must agree on a shared key) that no one
    /// table's factory can see.
    pub fn with_check(&mut self, f: Check) -> &mut Self {
        self.check = Some(f);
        self
    }

    /// Sets (or replaces) the keys of a `kind`'s table that may differ from
    /// the config a journal runs at an unattended live start (`live
    /// --unattended`, ADR-0012): data another program refreshes in the file,
    /// such as a rate or a calendar, that a reload would take while the
    /// session runs. The start sends them as a reload would, after the
    /// [`check`](Self::check). Any other difference refuses the start.
    pub fn with_unattended_keys(&mut self, kind: impl Into<String>, keys: &[&str]) -> &mut Self {
        self.unattended
            .insert(kind.into(), keys.iter().map(|k| (*k).to_owned()).collect());
        self
    }

    /// The keys [`with_unattended_keys`](Self::with_unattended_keys) set for
    /// `kind`; none by default.
    pub fn unattended_keys(&self, kind: &str) -> &[String] {
        self.unattended.get(kind).map_or(&[], Vec::as_slice)
    }

    /// The check [`with_check`](Self::with_check) set on `text`; `Ok` with
    /// none.
    pub fn check(&self, text: &str) -> Result<(), String> {
        self.check.map_or(Ok(()), |f| f(text))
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
        // Bounds: 0 < fast < slow, and a weight in (0, 1].
        let sma = |fast: i64, slow: i64, weight: &str| {
            r.build(&table(&format!(
                "kind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = {fast}\nslow = {slow}\nweight = {weight}"
            )))
        };
        assert!(sma(1, 2, "1").is_ok() && sma(1, 2, "0.001").is_ok());
        for (fast, slow) in [(0, 2), (2, 2)] {
            let e = sma(fast, slow, "0.5").unwrap_err();
            assert!(e.contains("need 0 < fast < slow"), "{fast} {slow}: {e}");
        }
        for w in ["0", "-0.5", "1.01"] {
            let e = sma(1, 2, w).unwrap_err();
            assert!(e.ends_with("weight: in (0, 1]"), "{w}: {e}");
        }
        assert!(
            sma(1, 2, "\"0.5\"")
                .unwrap_err()
                .ends_with("weight: a number")
        );
        let b = sma(1, 2, "0.5").unwrap();
        assert_eq!(
            format!("{b:?}"),
            format!(
                "Built {{ instruments: [{:?}], strategy: {:?} }}",
                InstrumentId::equity("SPY"),
                b.strategy.name()
            )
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
