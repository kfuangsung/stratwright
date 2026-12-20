//! Taking in what the venue already holds when a journal begins: positions
//! another program opened, handed to this one's strategies by rule.
//!
//! A rule names a root (an equity's ticker, an option's underlying), an
//! asset, a direction and, for options, optionally a right, and the strategy
//! that takes what it matches. Rules put their roots in scope:
//!
//! - every position on an in-scope root must match exactly one rule;
//! - no order may be open on one (cancel the old program's first);
//! - the venue must have reported everything on one in a form this engine
//!   reads.
//!
//! Anything else refuses the start, naming every problem at once.
//! Positions on other roots are left alone: another program's.
//!
//! [`plan`] reads the venue's account and decides. The runtime asks it only
//! for a journal with no records yet, and journals the result in that
//! journal's first [`Start`](crate::journal::Record::Start), so a replay
//! needs no venue and nothing is ever adopted twice.

use rust_decimal::Decimal;
use serde::Deserialize;
use stratwright_core::{
    AccountPosition, AccountSnapshot, Adoption, Instrument, InstrumentId, Instruments, Right,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdoptAsset {
    Equity,
    Option,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Long,
    Short,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptionRight {
    Call,
    Put,
}

/// One `[[adopt]]` rule.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdoptRule {
    /// An equity's ticker or an option's underlying.
    pub root: String,
    pub asset: AdoptAsset,
    pub direction: Direction,
    /// Options only; any right when left out.
    #[serde(default)]
    pub right: Option<OptionRight>,
    /// The strategy that takes what the rule matches, by name.
    pub strategy: String,
}

impl AdoptRule {
    fn matches(&self, p: &AccountPosition) -> bool {
        let long = p.qty.0.is_sign_positive();
        let direction = if long {
            Direction::Long
        } else {
            Direction::Short
        };
        if direction != self.direction {
            return false;
        }
        match (&p.id, self.asset) {
            // An equity rule naming a right is refused before matching.
            (InstrumentId::Equity { ticker }, AdoptAsset::Equity) => *ticker == self.root,
            (
                InstrumentId::EquityOption {
                    underlying, right, ..
                },
                AdoptAsset::Option,
            ) => {
                let want = |r: OptionRight| match r {
                    OptionRight::Call => Right::Call,
                    OptionRight::Put => Right::Put,
                };
                *underlying == self.root && self.right.is_none_or(|r| want(r) == *right)
            }
            _ => false,
        }
    }
}

/// The root an instrument belongs to, for scope: its ticker or underlying.
fn root(id: &InstrumentId) -> Option<&str> {
    match id {
        InstrumentId::Equity { ticker } => Some(ticker),
        InstrumentId::EquityOption { underlying, .. } => Some(underlying),
        InstrumentId::Crypto { .. } => None,
    }
}

/// Whether a venue symbol this engine could not read belongs to `root`:
/// the equity itself, or an option on it (the root, then the expiry).
fn under(symbol: &str, root: &str) -> bool {
    symbol == root
        || symbol
            .strip_prefix(root)
            .is_some_and(|rest| rest.starts_with(|c: char| c.is_ascii_digit()))
}

/// The positions to adopt from `account` under `rules`, or every reason not
/// to. `strategies` are the engine's strategy names, in order;
/// `instruments` supply an instrument the engine already knows (its tick,
/// its lot), else the defaults (an option: 100 a contract).
pub fn plan(
    rules: &[AdoptRule],
    account: &AccountSnapshot,
    instruments: &Instruments,
    strategies: &[String],
) -> Result<Vec<Adoption>, Vec<String>> {
    let mut problems = vec![];
    for (n, r) in rules.iter().enumerate() {
        let n = n + 1;
        if r.asset == AdoptAsset::Equity && r.right.is_some() {
            problems.push(format!("rule {n}: an equity rule cannot name a right"));
        }
        match strategies.iter().filter(|s| **s == r.strategy).count() {
            1 => {}
            0 => problems.push(format!("rule {n}: no strategy is named {:?}", r.strategy)),
            k => problems.push(format!(
                "rule {n}: {k} strategies are named {:?}",
                r.strategy
            )),
        }
    }
    let in_scope = |root: &str| rules.iter().any(|r| r.root == root);

    let mut out = vec![];
    for p in &account.positions {
        if p.qty.is_zero() || !root(&p.id).is_some_and(in_scope) {
            continue;
        }
        let side = if p.qty.0.is_sign_positive() {
            "long"
        } else {
            "short"
        };
        let what = format!("{} {side} {}", p.id, p.qty.0.abs());
        let hits: Vec<usize> = rules
            .iter()
            .enumerate()
            .filter(|(_, r)| r.matches(p))
            .map(|(i, _)| i + 1)
            .collect();
        let rule = match hits[..] {
            [i] => &rules[i - 1],
            [] => {
                problems.push(format!("{what}: no rule matches"));
                continue;
            }
            _ => {
                let list: Vec<String> = hits.iter().map(ToString::to_string).collect();
                problems.push(format!("{what}: rules {} all match", list.join(", ")));
                continue;
            }
        };
        let Some(avg) = p.avg_entry_price else {
            problems.push(format!("{what}: the venue gives no average entry price"));
            continue;
        };
        let instrument = instruments
            .lookup(&p.id)
            .and_then(|s| instruments.get(s))
            .cloned()
            .unwrap_or_else(|| Instrument::with_defaults(p.id.clone()));
        // The venue's value says how many units a contract is.
        if let (Some(mv), Some(px)) = (p.market_value, p.current_price)
            && !px.0.is_zero()
        {
            let implied = mv.0 / (p.qty.0 * px.0);
            let m = Decimal::from(instrument.multiplier);
            if (implied - m).abs() > Decimal::new(5, 1) {
                problems.push(format!(
                    "{what}: the venue's value implies {} a contract, not {m}; adopt it by hand",
                    implied.round_dp(2)
                ));
                continue;
            }
        }
        out.push(Adoption {
            strategy: rule.strategy.clone(),
            instrument,
            qty: p.qty,
            avg_cost: avg,
        });
    }
    for o in &account.orders {
        if !root(&o.id).is_some_and(in_scope) {
            continue;
        }
        let qty = o
            .qty
            .map_or_else(|| "notional".to_owned(), |q| q.0.to_string());
        let limit = o
            .limit_price
            .map_or_else(|| "none".to_owned(), |p| p.0.to_string());
        problems.push(format!(
            "open order {} ({}): {} {:?} {qty}, filled {}, limit {limit}; cancel it first",
            o.venue_id, o.client_id, o.id, o.side, o.filled_qty.0
        ));
    }
    for u in &account.unmodelled {
        if let Some(r) = rules.iter().find(|r| under(&u.symbol, &r.root)) {
            problems.push(format!(
                "{:?} {} on {} not read ({}): no rule can be checked against it",
                u.kind, u.symbol, r.root, u.reason
            ));
        }
    }
    if problems.is_empty() {
        Ok(out)
    } else {
        Err(problems)
    }
}
