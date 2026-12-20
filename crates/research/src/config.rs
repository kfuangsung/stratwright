//! The backtest config file (TOML). `examples/*.toml` shows every field.

use std::path::PathBuf;

use jiff::civil::Date;
use serde::Deserialize;
use stratwright_data::Adjustment;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub title: Option<String>,
    /// Data venue directory under the store, and the capability/fee profile.
    #[serde(default = "alpaca")]
    pub venue: String,
    /// The store root. Default: `$STRATWRIGHT_DATA`, else `./data`.
    pub data_dir: Option<PathBuf>,
    /// `[start, end)`, UTC dates.
    pub start: Date,
    pub end: Date,
    pub initial_cash: f64,
    #[serde(default)]
    pub seed: u64,
    pub bars: Option<BarsSpec>,
    /// Replay cached quotes (needed by `quote_touch` and slippage reports).
    #[serde(default)]
    pub quotes: bool,
    #[serde(default)]
    pub trades: bool,
    /// Emit exchange sessions from the cached calendar (equities). Off for
    /// crypto-only runs.
    #[serde(default)]
    pub sessions: bool,
    #[serde(default)]
    pub fill: FillSpec,
    #[serde(default)]
    pub fees: FeeSpec,
    /// One-way order latency in milliseconds.
    #[serde(default)]
    pub latency_ms: u64,
    #[serde(rename = "strategy", default)]
    pub strategies: Vec<StrategySpec>,
}

fn alpaca() -> String {
    "alpaca".into()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BarsSpec {
    #[serde(default = "minute")]
    pub span_secs: u32,
    /// No default: raw and split-adjusted are different data.
    pub adjustment: AdjustmentSpec,
}

fn minute() -> u32 {
    60
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AdjustmentSpec {
    Raw,
    Split,
    All,
}

impl From<AdjustmentSpec> for Adjustment {
    fn from(a: AdjustmentSpec) -> Self {
        match a {
            AdjustmentSpec::Raw => Adjustment::Raw,
            AdjustmentSpec::Split => Adjustment::Split,
            AdjustmentSpec::All => Adjustment::All,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case", tag = "model", deny_unknown_fields)]
pub enum FillSpec {
    #[default]
    NextBarOpen,
    QuoteTouch,
    MidPlusSlippage {
        bps: f64,
    },
    LimitTradeThrough,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case", tag = "model", deny_unknown_fields)]
pub enum FeeSpec {
    /// The venue's own fee model.
    #[default]
    Venue,
    None,
    Bps {
        bps: f64,
    },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", deny_unknown_fields)]
pub enum StrategySpec {
    SmaCross {
        symbol: String,
        fast: usize,
        slow: usize,
        /// Fraction of equity held while long.
        weight: f64,
    },
}

impl StrategySpec {
    pub fn symbol(&self) -> &str {
        match self {
            StrategySpec::SmaCross { symbol, .. } => symbol,
        }
    }
}

impl Config {
    pub fn parse(text: &str) -> Result<Self, String> {
        let c: Config = toml::from_str(text).map_err(|e| e.to_string())?;
        if c.end <= c.start {
            return Err(format!("end {} is not after start {}", c.end, c.start));
        }
        if c.strategies.is_empty() {
            return Err("no [[strategy]] tables".into());
        }
        if c.bars.is_none() && !c.quotes && !c.trades {
            return Err("no market data: set bars, quotes or trades".into());
        }
        if !(c.initial_cash.is_finite() && c.initial_cash > 0.0) {
            return Err("initial_cash must be positive".into());
        }
        Ok(c)
    }

    /// Distinct symbols, in first-mention order.
    pub fn symbols(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for s in &self.strategies {
            if !out.iter().any(|x| x == s.symbol()) {
                out.push(s.symbol().to_owned());
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_configs_parse() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples");
        let mut n = 0;
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.extension().is_some_and(|x| x == "toml") {
                Config::parse(&std::fs::read_to_string(&p).unwrap())
                    .unwrap_or_else(|e| panic!("{}: {e}", p.display()));
                n += 1;
            }
        }
        assert!(n >= 2);
    }

    #[test]
    fn adjustment_is_required_and_typos_are_rejected() {
        let base = "start = \"2024-01-01\"\nend = \"2024-02-01\"\ninitial_cash = 1000\n\
                    [[strategy]]\nkind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = 5\nslow = 10\nweight = 0.5\n";
        assert!(Config::parse(&format!("{base}[bars]\nspan_secs = 60\n")).is_err());
        assert!(Config::parse(&format!("{base}[bars]\nadjustment = \"split\"\n")).is_ok());
        assert!(
            Config::parse(&format!(
                "intial_cash = 5\n{base}[bars]\nadjustment = \"raw\"\n"
            ))
            .is_err()
        );
    }

    const HEAD: &str = "start = \"2024-01-01\"\nend = \"2024-02-01\"\n";
    const ONE: &str =
        "[[strategy]]\nkind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = 5\nslow = 10\nweight = 0.5\n";

    #[test]
    fn bars_default_to_minutes_and_quotes_or_trades_alone_are_data() {
        let c = Config::parse(&format!(
            "{HEAD}initial_cash = 1\n{ONE}[bars]\nadjustment = \"raw\"\n"
        ))
        .unwrap();
        assert_eq!(c.bars.unwrap().span_secs, 60);
        for data in ["quotes = true", "trades = true"] {
            assert!(
                Config::parse(&format!("{HEAD}initial_cash = 1\n{data}\n{ONE}")).is_ok(),
                "{data}"
            );
        }
        let none = Config::parse(&format!("{HEAD}initial_cash = 1\n{ONE}")).unwrap_err();
        assert!(none.contains("no market data"), "{none}");
    }

    #[test]
    fn initial_cash_must_be_positive_and_finite() {
        for cash in ["0", "-5", "inf", "nan"] {
            let e = Config::parse(&format!(
                "{HEAD}initial_cash = {cash}\nquotes = true\n{ONE}"
            ))
            .unwrap_err();
            assert!(e.contains("initial_cash must be positive"), "{cash}: {e}");
        }
    }

    #[test]
    fn symbols_are_distinct_in_first_mention_order() {
        let strat = |sym: &str| ONE.replace("SPY", sym);
        let c = Config::parse(&format!(
            "{HEAD}initial_cash = 1\nquotes = true\n{}{}{}",
            strat("QQQ"),
            strat("SPY"),
            strat("QQQ")
        ))
        .unwrap();
        assert_eq!(c.symbols(), ["QQQ", "SPY"]);
    }
}
