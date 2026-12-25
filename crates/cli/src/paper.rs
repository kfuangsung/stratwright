//! `stratwright paper CONFIG.toml`: the live runtime on the Alpaca paper
//! account, and `stratwright replay CONFIG.toml`: check its journal.
//!
//! Paper only, by construction:
//! - it refuses to start unless run under `scripts/paper-env.sh` (paper
//!   keys only, `STRATWRIGHT_MODE=paper`), and the adapter refuses live
//!   keys and non-`PA` accounts;
//! - the limits below are hard caps: a config may tighten them, never
//!   loosen them;
//! - symbols in `SW_BLOCKED_SYMBOLS` (another bot's, on a shared account)
//!   are refused.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
    sync::atomic::Ordering::Relaxed,
    time::Duration,
};

use rust_decimal::Decimal;
use serde::Deserialize;
use stratwright_alpaca::{AdapterConfig, AlpacaVenue, Credentials, PaperGuard};
use stratwright_core::{
    EventKind, Instrument, InstrumentId, Instruments, LogLevel, Money, Price, StrategyId, Timestamp,
};
use stratwright_engine::{Engine, EngineConfig};
use stratwright_live::{
    Clock, DataTimeouts, LiveConfig, Seeded, channels, journal, run, spawn_watchdog,
};
use stratwright_strategies::{Exerciser, ExerciserConfig};

/// Hard caps on paper (the plan's ground rules).
pub const MAX_ORDER_USD: i64 = 50;
pub const MAX_POSITION_USD: i64 = 250;
pub const MAX_OPEN_ORDERS: usize = 5;
pub const MAX_DAILY_LOSS_USD: i64 = 100;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaperConfig {
    pub journal: PathBuf,
    /// Mixed with the start time into a new journal's id seed. Order ids
    /// must never repeat on an account, so two journals never share a
    /// seed; a resume or replay takes the seed from the journal.
    pub seed: u64,
    /// The engine's own cash: what its risk gate lets strategies spend.
    pub budget_usd: Decimal,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub exerciser: Vec<ExCfg>,
    /// Strategies built by kind (see [`crate::registry`]).
    #[serde(default)]
    pub strategy: Vec<toml::Table>,
    /// Price adjustment for strategies' equity bar requests (warm-up
    /// history) that name none themselves. No default: without it, such
    /// requests are refused.
    #[serde(default)]
    pub bar_adjustment: Option<BarAdjustment>,
    /// `[[adopt]]` rules: on a journal's first start, the positions the
    /// account holds that they cover go to the strategies they name, or the
    /// start is refused (see `stratwright_live::adopt`). Read only then, so
    /// a reload may change them freely. A dry run adopts from the account
    /// too, into its in-process venue.
    #[serde(default)]
    pub adopt: Vec<stratwright_live::adopt::AdoptRule>,
    /// `[data_timeouts]`: how long each kind of data request may wait for
    /// the venue's answer. Fixed for the run.
    #[serde(default)]
    pub data_timeouts: DataTimeoutsCfg,
    /// The ceilings `limits` can only tighten below. Never read from the
    /// file: the session sets them (see [`session_caps`]).
    #[serde(skip)]
    pub hard_caps: HardCaps,
}

impl PaperConfig {
    /// The limits in force: the config's, never above the hard caps.
    pub fn effective(&self) -> Effective {
        self.limits.effective_under(&self.hard_caps)
    }
}

/// The ceilings a session's `[limits]` can only tighten below: by default
/// the `MAX_*` constants. An operator can raise them for one paper (or dry
/// run) journal with `SW_PAPER_CAPS`, e.g.
/// `order=2000,position=60000,open_orders=20,daily_loss=1000`; keys left
/// out keep the default. `live` never reads it: a live journal's are
/// raised only by `SW_LIVE_CAPS`, at its first start, where the person
/// confirming types them (ADR-0013).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HardCaps {
    /// Notional per order, USD.
    pub order: Decimal,
    /// Notional per symbol's position, USD.
    pub position: Decimal,
    /// Open orders, per strategy and in all.
    pub open_orders: usize,
    /// Loss in a day before trading halts (automatically), USD.
    pub daily_loss: Decimal,
}

impl Default for HardCaps {
    fn default() -> Self {
        Self {
            order: Decimal::from(MAX_ORDER_USD),
            position: Decimal::from(MAX_POSITION_USD),
            open_orders: MAX_OPEN_ORDERS,
            daily_loss: Decimal::from(MAX_DAILY_LOSS_USD),
        }
    }
}

impl HardCaps {
    /// `key=value` pairs separated by commas or blanks; every value
    /// positive; an unknown key or bad value refuses the whole thing.
    pub fn parse(s: &str) -> Result<Self, String> {
        Self::parse_as(s, "SW_PAPER_CAPS")
    }

    /// [`HardCaps::parse`], its errors naming `what`.
    pub fn parse_as(s: &str, what: &str) -> Result<Self, String> {
        let mut c = Self::default();
        for pair in s.split(|ch: char| ch == ',' || ch.is_whitespace()) {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = pair
                .split_once('=')
                .ok_or_else(|| format!("{what}: {pair:?} is not key=value"))?;
            let bad = || format!("{what}: {k}={v} is not a positive number");
            let usd = || {
                v.parse::<Decimal>()
                    .ok()
                    .filter(|d| *d > Decimal::ZERO)
                    .ok_or_else(bad)
            };
            match k {
                "order" => c.order = usd()?,
                "position" => c.position = usd()?,
                "daily_loss" => c.daily_loss = usd()?,
                "open_orders" => {
                    c.open_orders = v.parse().ok().filter(|n| *n > 0).ok_or_else(bad)?;
                }
                _ => {
                    return Err(format!(
                        "{what}: unknown key {k:?} (order, position, open_orders, daily_loss)"
                    ));
                }
            }
        }
        Ok(c)
    }

    /// The form [`HardCaps::parse`] reads back.
    pub fn render(&self) -> String {
        format!(
            "order={},position={},open_orders={},daily_loss={}",
            self.order, self.position, self.open_orders, self.daily_loss
        )
    }
}

/// What a journal's `.caps` file holds: the caps it began with, marked
/// `live:` when a live session began it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavedCaps {
    pub caps: HardCaps,
    pub live: bool,
}

impl SavedCaps {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().strip_prefix("live:") {
            Some(rest) => Ok(Self {
                caps: HardCaps::parse_as(rest, "the journal's live caps")?,
                live: true,
            }),
            None => Ok(Self {
                caps: HardCaps::parse(s)?,
                live: false,
            }),
        }
    }

    /// The form [`SavedCaps::parse`] reads back.
    pub fn render(&self) -> String {
        let caps = self.caps.render();
        if self.live {
            format!("live:{caps}")
        } else {
            caps
        }
    }
}

/// The hard caps a session runs under. A journal keeps the caps it began
/// with (`saved`, its `.caps` file); `env` sets them for a new journal and
/// must agree with an existing one's. A journal from before caps were
/// saved ran under the defaults.
///
/// - `live`: `env` is `SW_LIVE_CAPS`. A journal that ran under raised
///   paper caps is refused.
/// - paper and dry runs: `env` is `SW_PAPER_CAPS`. A journal a live session
///   began is refused.
pub fn session_caps(
    live: bool,
    env: Option<&str>,
    saved: Option<&str>,
    existed: bool,
) -> Result<HardCaps, String> {
    let var = if live {
        "SW_LIVE_CAPS"
    } else {
        "SW_PAPER_CAPS"
    };
    let saved = saved.map(SavedCaps::parse).transpose()?;
    match saved {
        Some(s) if live && !s.live && s.caps != HardCaps::default() => {
            return Err(format!(
                "refusing: this journal ran under raised paper caps ({}); a live journal begins \
                 under the defaults or SW_LIVE_CAPS",
                s.caps.render()
            ));
        }
        Some(s) if !live && s.live => {
            return Err(
                "refusing: a live session began this journal; paper and dry runs need their own"
                    .into(),
            );
        }
        _ => {}
    }
    let want = env.map(|e| HardCaps::parse_as(e, var)).transpose()?;
    let have = match (saved, existed) {
        (Some(s), _) => s.caps,
        (None, true) => HardCaps::default(),
        (None, false) => return Ok(want.unwrap_or_default()),
    };
    match want {
        Some(w) if w != have => Err(format!(
            "refusing: {var} ({}) differs from the caps this journal began with ({}); start a new journal",
            w.render(),
            have.render()
        )),
        _ => Ok(have),
    }
}

fn caps_path(journal: &Path) -> PathBuf {
    journal.with_extension("caps")
}

/// The hard caps a session in `mode` on `journal` runs under (see
/// [`session_caps`]), and whether the journal's `.caps` file is still to
/// be written. `env` reads a variable: `SW_LIVE_CAPS` for `live`,
/// `SW_PAPER_CAPS` for the others.
fn caps_for(
    mode: Mode,
    journal: &Path,
    existed: bool,
    env: impl FnOnce(&str) -> Option<String>,
) -> Result<(HardCaps, bool), String> {
    let saved = match std::fs::read_to_string(caps_path(journal)) {
        Ok(t) => Some(t),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(format!("{}: {e}", caps_path(journal).display())),
    };
    let live = mode == Mode::Live;
    let env = env(if live {
        "SW_LIVE_CAPS"
    } else {
        "SW_PAPER_CAPS"
    });
    let caps = session_caps(live, env.as_deref(), saved.as_deref(), existed)?;
    Ok((caps, saved.is_none()))
}

/// How a session in `mode` saves `caps` in a journal's `.caps` file.
fn caps_text(mode: Mode, caps: HardCaps) -> String {
    SavedCaps {
        caps,
        live: mode == Mode::Live,
    }
    .render()
}

/// What raised `caps` above the defaults, for a session in `mode`; empty
/// when nothing did.
fn raised_by(mode: Mode, caps: &HardCaps) -> &'static str {
    match (*caps == HardCaps::default(), mode) {
        (true, _) => "",
        (false, Mode::Live) => " (raised by SW_LIVE_CAPS)",
        (false, Mode::Paper | Mode::DryRun) => " (raised by SW_PAPER_CAPS)",
    }
}

/// The caps a journal began with, from its `.caps` file; the defaults for
/// one from before they were saved.
pub fn journal_caps(journal: &Path) -> Result<HardCaps, String> {
    match std::fs::read_to_string(caps_path(journal)) {
        Ok(t) => SavedCaps::parse(&t).map(|s| s.caps),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(HardCaps::default()),
        Err(e) => Err(format!("{}: {e}", caps_path(journal).display())),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BarAdjustment {
    Raw,
    Split,
    All,
}

impl From<BarAdjustment> for stratwright_data::Adjustment {
    fn from(a: BarAdjustment) -> Self {
        match a {
            BarAdjustment::Raw => Self::Raw,
            BarAdjustment::Split => Self::Split,
            BarAdjustment::All => Self::All,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub max_order_usd: Option<Decimal>,
    pub max_position_usd: Option<Decimal>,
    pub max_open_orders: Option<usize>,
    pub max_daily_loss_usd: Option<Decimal>,
    /// The risk gate's price band: a fraction (`0.25` = 25 %) or `"none"`.
    /// Not a paper cap, so any positive value is taken. Absent: the
    /// engine's default.
    pub price_band: Option<Band>,
    /// How old, in seconds, a quote, trade or bar may be for the price band
    /// to measure from it, or `"none"` for any age. Absent: the engine's
    /// default.
    pub band_max_age_seconds: Option<Band>,
}

/// `[data_timeouts]`: how long, in seconds, a strategy's data request of
/// each kind may wait for the venue's answer before it is answered with a
/// timeout instead. Each absent key keeps the runtime's default (15; 60 for
/// an option chain).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataTimeoutsCfg {
    pub bars_seconds: Option<f64>,
    pub quotes_seconds: Option<f64>,
    pub option_chain_seconds: Option<f64>,
    /// Also the account read that adopts positions at a journal's first
    /// start.
    pub account_seconds: Option<f64>,
}

impl DataTimeoutsCfg {
    /// The limits the runtime takes: each given one, read as its shortest
    /// decimal form in whole nanoseconds, else its default.
    pub fn resolve(&self) -> Result<DataTimeouts, String> {
        let d = DataTimeouts::default();
        let pick = |key: &str, v: Option<f64>, default: Duration| {
            let Some(v) = v else { return Ok(default) };
            let bad = || {
                format!(
                    "[data_timeouts] {key} = {v}: must be more than zero seconds, under 2^64 ns"
                )
            };
            let secs: Decimal = v.to_string().parse().map_err(|_| bad())?;
            let ns = secs
                .checked_mul(Decimal::from(1_000_000_000u64))
                .ok_or_else(bad)?;
            // Whole nanoseconds: the conversion drops any fraction.
            u64::try_from(ns)
                .ok()
                .filter(|n| *n > 0)
                .map(Duration::from_nanos)
                .ok_or_else(bad)
        };
        Ok(DataTimeouts {
            bars: pick("bars_seconds", self.bars_seconds, d.bars)?,
            quotes: pick("quotes_seconds", self.quotes_seconds, d.quotes)?,
            option_chain: pick(
                "option_chain_seconds",
                self.option_chain_seconds,
                d.option_chain,
            )?,
            account: pick("account_seconds", self.account_seconds, d.account)?,
        })
    }
}

/// `price_band` or `band_max_age_seconds`: a number, or `"none"`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum Band {
    Number(f64),
    Text(String),
}

impl Band {
    /// The band the engine takes: `None` for no band.
    fn value(&self) -> Result<Option<Decimal>, String> {
        self.number("price_band", |f| f > Decimal::ZERO, "positive")
    }

    /// The band's age limit the engine takes: `None` for any age.
    fn age(&self) -> Result<Option<Duration>, String> {
        let ns = Decimal::from(1_000_000_000u64);
        let secs = self.number(
            "band_max_age_seconds",
            |f| f.checked_mul(ns).is_some_and(|n| u64::try_from(n).is_ok()),
            "zero or more, under 2^64 ns",
        )?;
        // The test passed: whole nanoseconds that fit.
        Ok(secs.map(|f| Duration::from_nanos(u64::try_from((f * ns).trunc()).unwrap_or(0))))
    }

    /// `None` for `"none"`; else the number, which `ok` must take. A number
    /// is read as its shortest decimal form, so `0.35` is exactly 0.35.
    fn number(
        &self,
        key: &str,
        ok: impl Fn(Decimal) -> bool,
        must: &str,
    ) -> Result<Option<Decimal>, String> {
        let text = match self {
            Self::Number(f) => f.to_string(),
            Self::Text(w) if w.eq_ignore_ascii_case("none") => return Ok(None),
            Self::Text(w) => w.clone(),
        };
        match text.parse::<Decimal>() {
            Ok(f) if ok(f) => Ok(Some(f)),
            Ok(f) => Err(format!("{key} {f}: must be {must}")),
            Err(_) => Err(format!("{key} {text:?}: a number or \"none\"")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExCfg {
    /// `SPY` or `BTC/USD`.
    pub symbol: String,
    pub qty: Decimal,
    pub every_minutes: u64,
    #[serde(default = "default_step")]
    pub step_seconds: u64,
    #[serde(default = "default_away")]
    pub away: Decimal,
    #[serde(default)]
    pub tick: Option<Decimal>,
}

fn default_step() -> u64 {
    20
}

fn default_away() -> Decimal {
    Decimal::new(2, 2)
}

/// The effective limits: the config's, but never above the hard caps.
#[derive(Debug, Clone, PartialEq)]
pub struct Effective {
    pub order: Decimal,
    pub position: Decimal,
    pub open_orders: usize,
    pub daily_loss: Decimal,
    pub price_band: Option<Decimal>,
    pub band_max_age: Option<Duration>,
}

impl Limits {
    /// Under the default hard caps.
    #[cfg(test)]
    pub fn effective(&self) -> Effective {
        self.effective_under(&HardCaps::default())
    }

    /// The config's limits, never above `hard`.
    pub fn effective_under(&self, hard: &HardCaps) -> Effective {
        let cap = |v: Option<Decimal>, hard: Decimal| v.map_or(hard, |v| v.min(hard));
        Effective {
            order: cap(self.max_order_usd, hard.order),
            position: cap(self.max_position_usd, hard.position),
            open_orders: self
                .max_open_orders
                .map_or(hard.open_orders, |v| v.min(hard.open_orders)),
            daily_loss: cap(self.max_daily_loss_usd, hard.daily_loss),
            price_band: match &self.price_band {
                None => stratwright_engine::RiskLimits::default().price_band,
                // `parse` refused a bad band.
                Some(b) => b.value().unwrap_or(None),
            },
            band_max_age: match &self.band_max_age_seconds {
                None => stratwright_engine::RiskLimits::default().band_max_age,
                Some(a) => a.age().unwrap_or(None),
            },
        }
    }
}

impl PaperConfig {
    pub fn parse(text: &str) -> Result<Self, String> {
        let c: Self = toml::from_str(text).map_err(|e| e.to_string())?;
        if c.exerciser.is_empty() && c.strategy.is_empty() {
            return Err("no strategies: add an [[exerciser]] or a [[strategy]]".into());
        }
        for e in &c.exerciser {
            check_exerciser(e)?;
        }
        if let Some(b) = &c.limits.price_band {
            b.value()?;
        }
        if let Some(a) = &c.limits.band_max_age_seconds {
            a.age()?;
        }
        c.data_timeouts.resolve()?;
        Ok(c)
    }
}

use crate::registry::instrument_of;

fn tick_of(e: &ExCfg) -> Decimal {
    e.tick.unwrap_or(Decimal::new(1, 2))
}

/// The symbols another bot owns on this account, from the environment:
/// separated by commas or blanks, brackets and quotes ignored. Anything that
/// is still not a plain ticker is an error, so a format surprise cannot
/// silently block nothing.
fn blocked() -> Result<BTreeSet<String>, String> {
    parse_blocked(&std::env::var("SW_BLOCKED_SYMBOLS").unwrap_or_default())
}

fn parse_blocked(v: &str) -> Result<BTreeSet<String>, String> {
    let mut out = BTreeSet::new();
    for t in v.split(|c: char| c == ',' || c.is_whitespace()) {
        let t = t
            .trim_matches(|c: char| matches!(c, '[' | ']' | '"' | '\''))
            .to_uppercase();
        if t.is_empty() {
            continue;
        }
        if !t
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '/' | '-'))
        {
            return Err("refusing: SW_BLOCKED_SYMBOLS has an entry that is not a ticker".into());
        }
        out.insert(t);
    }
    Ok(out)
}

/// What a reloaded config changes, as engine config events; or why it
/// needs a restart instead. Hot: the risk limits the engine enforces (still
/// clamped to the hard caps), each exerciser's qty, cadence and distance,
/// and each `[[strategy]]` table, sent whole to its strategy, which applies
/// or refuses it. Everything else (journal, seed, budget, the number of
/// strategies, a table's `kind`, symbols, ticks, the daily loss limit) is
/// fixed for the run. The adapter's own per-order guard keeps its startup
/// value, so loosening below the hard cap takes a restart to reach the
/// venue.
pub fn reload_changes(
    old: &PaperConfig,
    new: &PaperConfig,
) -> Result<Vec<stratwright_core::ConfigChange>, String> {
    if let Some(e) = needs_restart(old, new) {
        return Err(e);
    }
    Ok(diff(hot_settings(old)?, hot_settings(new)?))
}

/// The settings of `now` that differ from `was` (both from
/// [`hot_settings`], so in the same order).
fn diff(
    was: Vec<stratwright_core::ConfigChange>,
    now: Vec<stratwright_core::ConfigChange>,
) -> Vec<stratwright_core::ConfigChange> {
    now.into_iter()
        .zip(was)
        .filter(|(n, w)| n != w)
        .map(|(n, _)| n)
        .collect()
}

/// What in `new` a session that runs `old` cannot take while it runs, as
/// "restart needed: … changed"; `None` if nothing.
fn needs_restart(old: &PaperConfig, new: &PaperConfig) -> Option<String> {
    let fixed = |what: &str| Some(format!("restart needed: {what} changed"));
    if old.journal != new.journal {
        return fixed("journal");
    }
    if old.seed != new.seed {
        return fixed("seed");
    }
    if old.budget_usd != new.budget_usd {
        return fixed("budget_usd");
    }
    if old.exerciser.len() != new.exerciser.len() {
        return fixed("the list of strategies");
    }
    if old.strategy.len() != new.strategy.len() {
        return fixed("the list of [[strategy]] tables");
    }
    if old
        .strategy
        .iter()
        .zip(&new.strategy)
        .any(|(a, b)| a.get("kind") != b.get("kind"))
    {
        return fixed("a [[strategy]] table's kind");
    }
    if old.bar_adjustment != new.bar_adjustment {
        return fixed("bar_adjustment");
    }
    if old.data_timeouts != new.data_timeouts {
        return fixed("[data_timeouts]");
    }
    if old.effective().daily_loss != new.effective().daily_loss {
        return fixed("max_daily_loss_usd");
    }
    for (a, b) in old.exerciser.iter().zip(&new.exerciser) {
        if a.symbol != b.symbol || tick_of(a) != tick_of(b) {
            return fixed("an exerciser's symbol or tick");
        }
    }
    None
}

/// Every hot setting of `cfg` as absolute config events (the limits, then
/// each exerciser), with the clamps and checks startup applies, so a value
/// startup takes is never refused on reload and the reverse.
pub fn hot_settings(cfg: &PaperConfig) -> Result<Vec<stratwright_core::ConfigChange>, String> {
    use stratwright_core::{ConfigChange, StrategyId};
    let l = cfg.effective();
    let mut out = vec![ConfigChange {
        target: None,
        text: format!(
            "max_order_notional={}\nmax_position_notional={}\nmax_open_orders_per_strategy={}\nmax_open_orders_total={}\nprice_band={}\nband_max_age={}",
            l.order,
            l.position,
            l.open_orders,
            l.open_orders,
            l.price_band
                .map_or_else(|| "none".to_string(), |b| b.to_string()),
            l.band_max_age.map_or_else(
                || "none".to_string(),
                |a| (Decimal::from(a.as_nanos() as u64) / Decimal::from(1_000_000_000u64))
                    .normalize()
                    .to_string()
            )
        ),
    }];
    for (i, e) in cfg.exerciser.iter().enumerate() {
        check_exerciser(e)?;
        out.push(ConfigChange {
            target: Some(StrategyId(i as u16)),
            text: format!(
                "qty={}\nevery_minutes={}\nstep_seconds={}\naway={}",
                e.qty,
                e.every_minutes.max(1),
                e.step_seconds.max(5),
                e.away
            ),
        });
    }
    // Registry strategies come after the exercisers (see `build_engine`).
    for (i, t) in cfg.strategy.iter().enumerate() {
        let id = u16::try_from(cfg.exerciser.len() + i).map_err(|_| "too many strategies")?;
        out.push(strategy_setting(StrategyId(id), t)?);
    }
    Ok(out)
}

/// A `[[strategy]]` table as its strategy's config event: the whole table,
/// `kind` included, as TOML (keys sorted, values as typed: the same table
/// always gives the same text). Only a table its kind's factory builds
/// from, so startup and reload take the same tables.
fn strategy_setting(
    target: stratwright_core::StrategyId,
    t: &toml::Table,
) -> Result<stratwright_core::ConfigChange, String> {
    crate::registry::registry().build(t)?;
    Ok(stratwright_core::ConfigChange {
        target: Some(target),
        text: table_text(t)?,
    })
}

/// A table as TOML text: keys sorted, integers, floats and dates as
/// typed, and reading it back gives the same table.
fn table_text(t: &toml::Table) -> Result<String, String> {
    toml::to_string(&sorted_table(t)).map_err(|e| format!("[[strategy]] table: {e}"))
}

/// `t` with the keys of every table in it in sorted order. A plain
/// `toml::Table` sorts already, unless a program that links this one turns
/// on toml's `preserve_order`: then it keeps the file's order, and moving
/// a line would read as a change.
fn sorted_table(t: &toml::Table) -> toml::Table {
    fn sorted(v: &toml::Value) -> toml::Value {
        match v {
            toml::Value::Table(t) => toml::Value::Table(sorted_table(t)),
            toml::Value::Array(a) => toml::Value::Array(a.iter().map(sorted).collect()),
            other => other.clone(),
        }
    }
    let mut keys: Vec<&String> = t.keys().collect();
    keys.sort_unstable();
    keys.into_iter()
        .map(|k| (k.clone(), sorted(&t[k])))
        .collect()
}

/// The config file at `path` for a session that trades (paper, dry run,
/// live): [`parse_checked`].
pub fn read_checked(
    registry: &crate::registry::Registry,
    path: &Path,
) -> Result<PaperConfig, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    parse_checked(registry, &text).map_err(|e| format!("{}: {e}", path.display()))
}

/// `text` as a session's config: the registry's check first (see
/// [`Registry::with_check`](crate::registry::Registry::with_check)), then
/// [`PaperConfig::parse`]. At a session's start and before each reload.
pub fn parse_checked(
    registry: &crate::registry::Registry,
    text: &str,
) -> Result<PaperConfig, String> {
    registry
        .check(text)
        .map_err(|e| format!("config check: {e}"))?;
    PaperConfig::parse(text)
}

/// What the exerciser itself would refuse.
fn check_exerciser(e: &ExCfg) -> Result<(), String> {
    if e.qty <= Decimal::ZERO {
        return Err(format!("{}: qty must be positive", e.symbol));
    }
    if e.away <= Decimal::ZERO || e.away >= Decimal::new(5, 1) {
        return Err(format!("{}: away must be between 0 and 0.5", e.symbol));
    }
    Ok(())
}

/// Where a journal keeps a copy of the config it began with.
fn origin_path(journal: &Path) -> PathBuf {
    journal.with_extension("config0.toml")
}

/// The config `cfg.journal` began with: the journal's saved copy, or `cfg`
/// when there is none (a new journal, or one from before copies were
/// kept), under the journal's hard caps ([`journal_caps`]). Replays build
/// from this; journaled config events carry it forward to the present.
pub fn origin_of(cfg: &PaperConfig) -> Result<PaperConfig, String> {
    let p = origin_path(&cfg.journal);
    let mut c = match std::fs::read_to_string(&p) {
        Ok(t) => {
            let mut c = PaperConfig::parse(&t).map_err(|e| format!("{}: {e}", p.display()))?;
            c.journal = cfg.journal.clone();
            c
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => cfg.clone(),
        Err(e) => return Err(format!("{}: {e}", p.display())),
    };
    // Under the caps the journal began with.
    c.hard_caps = journal_caps(&cfg.journal)?;
    Ok(c)
}

/// The seed for this config's journal: the journal's own if it exists,
/// else a fresh one.
pub fn session_seed(cfg: &PaperConfig) -> Result<u64, String> {
    if let Some(s) =
        journal::seed_of(&cfg.journal).map_err(|e| format!("{}: {e}", cfg.journal.display()))?
    {
        return Ok(s);
    }
    #[allow(clippy::disallowed_methods)] // a new journal's seed: the live edge
    let ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    Ok(fresh_seed(cfg.seed, ns, std::process::id()))
}

/// A new journal's seed from the config's, the start time and the
/// process: splitmix64 of the three, so nearby start times give unrelated
/// seeds.
fn fresh_seed(seed: u64, ns: u64, pid: u32) -> u64 {
    let mut z = seed ^ ns ^ u64::from(pid).rotate_left(32);
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The engine a config describes; `paper` and `replay` build the same one.
pub fn build_engine(cfg: &PaperConfig, seed: u64) -> Result<Engine, String> {
    let lim = cfg.effective();
    let mut inst = Instruments::new();
    for e in &cfg.exerciser {
        let id = instrument_of(&e.symbol);
        if inst.lookup(&id).is_none() {
            inst.intern(Instrument {
                tick: Price(tick_of(e)),
                ..Instrument::with_defaults(id)
            });
        }
    }
    let mut built = vec![];
    for t in &cfg.strategy {
        let b = crate::registry::registry().build(t)?;
        for id in &b.instruments {
            if inst.lookup(id).is_none() {
                inst.intern(Instrument::with_defaults(id.clone()));
            }
        }
        built.push(b.strategy);
    }
    let mut ec = EngineConfig::new(stratwright_alpaca::capabilities(), Money(cfg.budget_usd));
    ec.seed = seed;
    ec.risk.max_order_notional = Some(Money(lim.order));
    ec.risk.max_position_notional = Some(Money(lim.position));
    ec.risk.max_open_orders_total = Some(lim.open_orders);
    ec.risk.max_open_orders_per_strategy = Some(lim.open_orders);
    ec.risk.price_band = lim.price_band;
    ec.risk.band_max_age = lim.band_max_age;
    let mut engine = Engine::new(ec, inst);
    for e in &cfg.exerciser {
        engine
            .add_strategy(Box::new(Exerciser::new(ExerciserConfig {
                instrument: instrument_of(&e.symbol),
                qty: e.qty,
                every: Duration::from_secs(e.every_minutes.max(1) * 60),
                step: Duration::from_secs(e.step_seconds.max(5)),
                away: e.away,
                tick: tick_of(e),
            })))
            .map_err(|e| e.to_string())?;
    }
    for s in built {
        engine.add_strategy(s).map_err(|e| e.to_string())?;
    }
    Ok(engine)
}

fn log_line(ts: Timestamp, strategy: Option<StrategyId>, level: LogLevel, msg: &str) {
    let who = strategy.map_or_else(|| "engine".to_owned(), |s| format!("s{s}"));
    eprintln!("{ts} {level:?} {who}: {msg}");
    if matches!(level, LogLevel::Warn | LogLevel::Error) {
        crate::notify::notify(&format!("{level:?} {who}: {msg}"));
    }
}

/// The status as a Prometheus textfile (node_exporter's textfile
/// collector): see [`prom_text`].
fn write_prom(path: &Path, v: &serde_json::Value) {
    let tmp = path.with_extension("prom.tmp");
    if std::fs::write(&tmp, prom_text(v)).is_ok() {
        let _ = std::fs::rename(tmp, path);
    }
}

/// Every number and flag in the status as `stratwright_<key>`, every time
/// as `stratwright_<key>_seconds` (Unix), and an object's as
/// `stratwright_<object>_<key>`. A null, or other text, is left out.
fn prom_text(v: &serde_json::Value) -> String {
    fn walk(prefix: &str, v: &serde_json::Value, out: &mut String) {
        let Some(m) = v.as_object() else {
            return;
        };
        for (k, x) in m {
            let key = format!("{prefix}{k}");
            let (name, n) = match x {
                serde_json::Value::Bool(b) => (key, if *b { 1.0 } else { 0.0 }),
                serde_json::Value::Number(n) => match n.as_f64() {
                    Some(n) => (key, n),
                    None => continue,
                },
                serde_json::Value::String(t) => match t.parse::<jiff::Timestamp>() {
                    Ok(t) => (format!("{key}_seconds"), t.as_second() as f64),
                    Err(_) => continue,
                },
                serde_json::Value::Object(_) => {
                    walk(&format!("{key}_"), x, out);
                    continue;
                }
                _ => continue,
            };
            out.push_str(&format!("stratwright_{name} {n}\n"));
        }
    }
    let mut out = String::new();
    walk("", v, &mut out);
    out
}

/// The status page's `session`: what the venue's clock last said, and
/// since when it cannot be read (see [`SessionClock`]).
fn session_status(c: &stratwright_alpaca::SessionClock) -> serde_json::Value {
    let t = |t: Option<Timestamp>| t.map(|t| t.to_string());
    serde_json::json!({
        "phase": if c.open { "open" } else { "closed" },
        "open": c.open,
        "closes_at": t(c.closes_at),
        "next_open": t(c.next_open),
        "clock_at": t(c.clock_at),
        "failing_since": t(c.failing_since),
    })
}

/// The shadow-gap report for a config's journal, its archives first, as
/// Markdown.
pub fn shadow(
    cfg: &PaperConfig,
    fill: Box<dyn stratwright_sim::models::FillModel>,
    latency: Box<dyn stratwright_sim::models::LatencyModel>,
    day: Option<(Timestamp, Timestamp)>,
) -> Result<String, String> {
    let seed = journal::seed_of(&cfg.journal)
        .map_err(|e| format!("{}: {e}", cfg.journal.display()))?
        .ok_or_else(|| format!("{}: no journal", cfg.journal.display()))?;
    let engine = build_engine(&origin_of(cfg)?, seed)?;
    let records = stratwright_live::archive::read_chain(&cfg.journal)?.records;
    let inst = engine.instruments().clone();
    let mut sh = stratwright_parity::shadow(
        &records,
        inst.clone(),
        stratwright_alpaca::capabilities(),
        fill,
        latency,
    );
    let mut title = format!("Shadow gap: {}", cfg.journal.display());
    if let Some((a, b)) = day {
        sh.pairs.retain(|p| p.sent >= a && p.sent < b);
        title = format!("{title}, orders sent {a} to {b}");
    }
    Ok(sh.markdown(&title, |s| {
        inst.get(s)
            .map_or_else(|| s.to_string(), |i| i.id.to_string())
    }))
}

/// The decisions recorded in the journal, its archives first, stamped with
/// the time of the input that produced them and named after their
/// strategies.
pub fn decisions(cfg: &PaperConfig) -> Result<Vec<stratwright_research::decisions::Row>, String> {
    let seed = journal::seed_of(&cfg.journal)
        .map_err(|e| format!("{}: {e}", cfg.journal.display()))?
        .ok_or_else(|| format!("{}: no journal", cfg.journal.display()))?;
    let engine = build_engine(&origin_of(cfg)?, seed)?;
    let records = stratwright_live::archive::read_chain(&cfg.journal)?.records;
    let mut at = Timestamp::EPOCH;
    let mut cmds = vec![];
    for r in &records {
        match r {
            journal::Record::Start { ts, .. }
            | journal::Record::In { ts, .. }
            | journal::Record::Stop { ts } => at = *ts,
            journal::Record::Out { cmds: out } => cmds.extend(out.iter().map(|c| (at, c))),
            journal::Record::Checkpoint { .. } | journal::Record::Link { .. } => {}
        }
    }
    Ok(stratwright_research::decisions::from_commands(cmds, |id| {
        engine
            .strategy_name(id)
            .map_or_else(|| format!("s{}", id.0), str::to_owned)
    }))
}

/// Archives the journal (see `stratwright journal archive`), once a fresh
/// engine restores the checkpoint it will begin at
/// ([`stratwright_live::archive::verify`]).
pub fn archive(cfg: &PaperConfig) -> Result<String, String> {
    use stratwright_live::archive;
    let path = &cfg.journal;
    let plan = archive::plan(path)?;
    archive::verify(path, &plan, build_engine(&origin_of(cfg)?, plan.seed)?)?;
    let a = archive::archive(path, &plan)?;
    Ok(format!(
        "records 0..={} ({} bytes) archived to {} (sha256 {})\n{} now begins at that checkpoint: {} bytes\n",
        plan.at,
        a.bytes,
        a.archive.display(),
        a.sha256,
        path.display(),
        a.kept,
    ))
}

/// Replays the journal (see `stratwright replay`), its archives first: with
/// `verify`, also from each of its checkpoints.
pub fn replay(cfg: &PaperConfig, verify: bool) -> Result<String, String> {
    let seed = journal::seed_of(&cfg.journal)
        .map_err(|e| format!("{}: {e}", cfg.journal.display()))?
        .ok_or_else(|| format!("{}: no journal to replay", cfg.journal.display()))?;
    let origin = origin_of(cfg)?;
    let mut engine = build_engine(&origin, seed)?;
    let history = stratwright_live::archive::read_chain(&cfg.journal)?;
    let (archives, records) = (history.files.len() - 1, history.records);
    let rep = journal::replay(&mut engine, seed, &records).map_err(|e| e.to_string())?;
    let st = engine.stats();
    let mut out = if archives > 0 {
        format!("{archives} archives, each as its link says; ")
    } else {
        String::new()
    };
    out += &format!(
        "{} records, {} inputs, {} commands; {}; last session {}{}\nengine: {} orders held ({} closed ones forgotten), cash {}, {} risk rejects\n",
        records.len(),
        rep.inputs,
        rep.commands,
        match &rep.first_mismatch {
            None => match &rep.first_log_mismatch {
                None => "commands identical".to_owned(),
                Some((at, ..)) => format!(
                    "commands identical, but for the wording of the engine's own log lines (first at record {at}: another version wrote it)"
                ),
            },
            Some((at, want, got)) =>
                format!("MISMATCH at record {at}: journal {want:?}, replay {got:?}"),
        },
        if rep.stopped {
            "stopped cleanly"
        } else {
            "did not stop (crash or still running)"
        },
        if rep.torn.is_empty() {
            String::new()
        } else {
            format!("; {} unsent commands at the tail", rep.torn.len())
        },
        engine.orders().count(),
        st.forgotten_orders,
        engine.ledger().cash().0,
        st.risk_rejects,
    );
    if rep.checkpoints > 0 {
        out.push_str(&match rep.checkpoint_mismatch {
            None => format!(
                "checkpoints: {}, each the replayed state\n",
                rep.checkpoints
            ),
            Some(at) => format!(
                "checkpoints: {}; MISMATCH at record {at}: not the replayed state\n",
                rep.checkpoints
            ),
        });
    }
    if verify {
        out.push_str(&verify_checkpoints(
            &records,
            seed,
            &engine.snapshot(),
            || build_engine(&origin, seed),
        )?);
    }
    Ok(out)
}

/// `replay --verify-checkpoints`: restores an engine from `build` at each
/// checkpoint and replays the rest of the journal; each must make the
/// journal's commands, rebuild every later checkpoint's state, and end in
/// `end` (the replay from the start's final state).
fn verify_checkpoints(
    records: &[journal::Record],
    seed: u64,
    end: &stratwright_engine::EngineSnapshot,
    build: impl Fn() -> Result<Engine, String>,
) -> Result<String, String> {
    let at: Vec<usize> = records
        .iter()
        .enumerate()
        .filter(|(_, r)| matches!(r, journal::Record::Checkpoint { .. }))
        .map(|(i, _)| i)
        .collect();
    let mut failed = vec![];
    for &i in &at {
        let mut e = build()?;
        let why = match journal::replay_from(&mut e, seed, records, i) {
            Err(err) => Some(err.to_string()),
            Ok(r) => match (r.first_mismatch, r.checkpoint_mismatch) {
                (Some((m, _, _)), _) => Some(format!("commands differ at record {m}")),
                (None, Some(c)) => Some(format!("state differs at checkpoint record {c}")),
                (None, None) if e.snapshot() != *end => Some("ends in another state".into()),
                (None, None) => None,
            },
        };
        if let Some(why) = why {
            failed.push(format!("record {i}: {why}"));
        }
    }
    Ok(if failed.is_empty() {
        format!(
            "restored from each of {} checkpoints: same commands, same end state\n",
            at.len()
        )
    } else {
        format!(
            "restored from {} checkpoints, {} FAILED:\n  {}\n",
            at.len(),
            failed.len(),
            failed.join("\n  ")
        )
    })
}

fn write_status(path: &Path, v: &serde_json::Value) {
    let tmp = path.with_extension("tmp");
    if std::fs::write(&tmp, v.to_string()).is_ok() {
        let _ = std::fs::rename(tmp, path);
    }
}

/// The runtime's settings for a session of `cfg` with id seed `seed`;
/// `seeded`: a dry run given a seed account, whose cash it takes.
pub fn live_config(cfg: &PaperConfig, seed: u64, seeded: bool) -> Result<LiveConfig, String> {
    let mut lc = LiveConfig::new(seed, cfg.journal.clone());
    lc.adopt_cash = seeded;
    lc.max_daily_loss = Some(Money(cfg.effective().daily_loss));
    lc.adopt = cfg.adopt.clone();
    lc.log = Some(log_line);
    lc.data_timeouts = cfg.data_timeouts.resolve()?;
    Ok(lc)
}

/// `seed_state` ([`read_seed_state`]): on the journal's first start, the
/// strategies start from these states.
pub fn paper(cfg: PaperConfig, path: PathBuf, seed_state: Option<&Path>) -> Result<String, String> {
    if std::env::var("STRATWRIGHT_MODE").as_deref() != Ok("paper") {
        return Err("refusing: run under scripts/paper-env.sh (paper keys only)".into());
    }
    let seed_state = seed_state.map(read_seed_state).transpose()?;
    session(cfg, Mode::Paper, path, None, seed_state, Attend::Attended)
}

/// `paper --dry-run`: the paper session on Alpaca market data (polled over
/// REST every 5 s, so it can run beside a session that holds the key's
/// stream), with orders filled in-process by SimBroker (QuoteTouch,
/// Alpaca's fees). Nothing is sent to the account; the journal is
/// `<journal>.dry.jsonl`. `[[adopt]]` rules read the account (only read
/// it): on the dry journal's first start, the in-process venue takes the
/// positions they adopt, and every restart starts it from the replayed
/// books.
///
/// `seed_account` ([`read_seed_account`]): on the dry journal's first
/// start, adopt from that recorded account instead of the real one, and
/// take its cash in place of `budget_usd`. The first `Start` records both,
/// so a restart or replay never reads the file again. `seed_state`, as for
/// [`paper`]: with both, a dry run rehearses a cutover from another
/// program, its book and its strategies' states.
pub fn dry_run(
    cfg: PaperConfig,
    path: PathBuf,
    seed_account: Option<&Path>,
    seed_state: Option<&Path>,
) -> Result<String, String> {
    if std::env::var("STRATWRIGHT_MODE").as_deref() != Ok("paper") {
        return Err("refusing: run under scripts/paper-env.sh (paper keys only)".into());
    }
    let seed_account = seed_account.map(read_seed_account).transpose()?;
    let seed_state = seed_state.map(read_seed_state).transpose()?;
    session(
        cfg,
        Mode::DryRun,
        path,
        seed_account,
        seed_state,
        Attend::Attended,
    )
}

/// Strategies' states for a journal's first start (`--seed-state`): a
/// JSON object from a strategy, by its id (`"1"`) or its name, to the text
/// its `load` takes (what its `save` gives). A key of digits is always an
/// id.
pub fn read_seed_state(path: &Path) -> Result<BTreeMap<String, String>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let states: BTreeMap<String, String> = serde_json::from_str(&text).map_err(|e| {
        format!(
            "{}: not an object of strategy ids or names to states: {e}",
            path.display()
        )
    })?;
    if states.is_empty() {
        return Err(format!("{}: no states", path.display()));
    }
    Ok(states)
}

/// The strategies of `engine` that `states` name, in id order: a key of
/// digits is an id, any other the name of exactly one strategy.
fn seeds_for(engine: &Engine, states: &BTreeMap<String, String>) -> Result<Vec<Seeded>, String> {
    let names: Vec<&str> = (0..)
        .map_while(|i| engine.strategy_name(StrategyId(i)))
        .collect();
    let mut by_id: BTreeMap<u16, (&str, &str)> = BTreeMap::new();
    for (key, state) in states {
        let id = if !key.is_empty() && key.bytes().all(|b| b.is_ascii_digit()) {
            key.parse::<u16>()
                .ok()
                .filter(|&i| usize::from(i) < names.len())
        } else {
            let named: Vec<u16> = (0..names.len())
                .filter(|&i| names[i] == key)
                .map(|i| i as u16)
                .collect();
            if named.len() > 1 {
                return Err(format!(
                    "seed state: {} strategies are named {key:?}: give its id",
                    named.len()
                ));
            }
            named.first().copied()
        };
        let Some(id) = id else {
            return Err(format!("seed state: {key:?} names no strategy"));
        };
        if let Some((other, _)) = by_id.insert(id, (key, state)) {
            return Err(format!(
                "seed state: {other:?} and {key:?} are both strategy {id}"
            ));
        }
    }
    Ok(by_id
        .into_iter()
        .map(|(id, (_, state))| Seeded {
            strategy: StrategyId(id),
            state: state.to_owned(),
        })
        .collect())
}

/// Runs `f` with panics unreported: a strategy's `load` may panic on a
/// state it does not read, and the refusal says why already. Only where
/// no other thread runs (a start's checks come before any).
fn quietly<T>(f: impl FnOnce() -> T) -> T {
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let out = f();
    std::panic::set_hook(hook);
    out
}

/// The states the journal at `path` began from: its first record's, if
/// that is a `Start`.
fn began_from(path: &Path) -> Result<Option<Vec<Seeded>>, String> {
    let first = journal::records(path)
        .and_then(|mut it| it.next().transpose())
        .map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(match first {
        Some((_, journal::Record::Start { seeded, .. })) => Some(seeded),
        _ => None,
    })
}

/// A recorded account for `paper --dry-run --seed-account`: an
/// [`AccountSnapshot`](stratwright_core::AccountSnapshot) as JSON, as an
/// account reply is journaled. It must report its cash; of its positions,
/// `id`, `qty` and `avg_entry_price` are what an adoption reads, and it
/// may leave out `positions` and `orders` when empty.
pub fn read_seed_account(path: &Path) -> Result<stratwright_core::AccountSnapshot, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let a: stratwright_core::AccountSnapshot = serde_json::from_str(&text)
        .map_err(|e| format!("{}: not an account: {e}", path.display()))?;
    if a.cash.is_none() {
        return Err(format!(
            "{}: no cash: a seeded dry run takes its cash from it",
            path.display()
        ));
    }
    Ok(a)
}

/// Only a dry run may begin from a book the venue did not report.
fn seed_allowed(mode: Mode, seeded: bool) -> Result<(), String> {
    if seeded && mode != Mode::DryRun {
        return Err(
            "refusing: only a dry run may begin from a book the venue did not report".into(),
        );
    }
    Ok(())
}

/// The seed account a session of `cfg` takes, and what it says of it: none
/// once its journal `existed` (it began from the book its first start
/// recorded).
fn seed_for(
    seed: Option<stratwright_core::AccountSnapshot>,
    existed: bool,
    cfg: &PaperConfig,
) -> (Option<stratwright_core::AccountSnapshot>, Option<String>) {
    match seed {
        None => (None, None),
        Some(_) if existed => (
            None,
            Some(format!(
                "note: {} already began, from the book its first start recorded: the seed account is not read",
                cfg.journal.display()
            )),
        ),
        Some(a) => {
            let note = seed_note(&a, cfg.budget_usd, cfg.adopt.len());
            (Some(a), Some(note))
        }
    }
}

/// What a seeded dry run says it starts from: the seed's cash (and the
/// `budget_usd` it replaces, if they differ) and its positions.
fn seed_note(a: &stratwright_core::AccountSnapshot, budget: Decimal, rules: usize) -> String {
    let cash = a.cash.map_or(Decimal::ZERO, |c| c.0);
    let replaced = if cash == budget {
        String::new()
    } else {
        format!(" in place of budget_usd {budget}")
    };
    let taken = if rules == 0 {
        "no [[adopt]] rules, so none are adopted".to_owned()
    } else {
        format!("adopted by {rules} [[adopt]] rules")
    };
    format!(
        "seed account: cash {cash}{replaced}; {} positions, {taken}",
        a.positions.len()
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Paper,
    Live,
    DryRun,
}

/// Checks before `live` reads a key or opens a socket. Each refusal says
/// what is missing; all three are needed.
pub fn live_preflight(flag: bool, mode_env: Option<&str>, terminal: bool) -> Result<(), String> {
    if !flag {
        return Err("refusing: `live` trades real money; pass --live to mean it".into());
    }
    if mode_env != Some("live") {
        return Err("refusing: live needs STRATWRIGHT_MODE=live (paper-env.sh sets paper)".into());
    }
    if !terminal {
        return Err("refusing: live needs a person at a terminal to confirm".into());
    }
    Ok(())
}

/// What the person must type to confirm live trading on `account` under
/// `caps`: raised caps are typed too.
pub fn live_phrase(account: &str, caps: &HardCaps) -> String {
    if *caps == HardCaps::default() {
        format!("TRADE LIVE {account}")
    } else {
        format!("TRADE LIVE {account} WITH {}", caps.render())
    }
}

/// The banner a live start shows once its checks pass: the caps it runs
/// under, and what it does about unattended starts.
fn live_banner(cfg: &PaperConfig, path: &Path, caps: &HardCaps, attend: Attend) {
    let lim = cfg.effective();
    eprintln!(
        "\n==================== LIVE TRADING: REAL MONEY ====================\n\
         config {}, {} strategies, journal {}\n\
         caps{}: ${} per order, ${} per position, {} open orders, ${} daily loss\n\
         =================================================================\n",
        path.display(),
        cfg.exerciser.len() + cfg.strategy.len(),
        cfg.journal.display(),
        raised_by(Mode::Live, caps),
        lim.order,
        lim.position,
        lim.open_orders,
        lim.daily_loss,
    );
    let consent = crate::consent::consent_path(&cfg.journal);
    match attend {
        Attend::Consenting => eprintln!(
            "unattended starts: this start writes {} once confirmed, allowing them for this \
             journal on this account; delete it to withdraw\n",
            consent.display()
        ),
        Attend::Attended => {
            if let Ok(c) = crate::consent::read(&consent) {
                eprintln!(
                    "unattended starts: allowed by {} (account {}, since {}, by {}); delete it to \
                     withdraw\n",
                    consent.display(),
                    c.account,
                    c.created_at,
                    c.by
                );
            }
        }
        Attend::Unattended => {}
    }
}

/// Who starts a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attend {
    /// A person at a terminal (as `live` needs; paper and dry runs need
    /// none).
    Attended,
    /// A person at a terminal who, with the confirmation, consents to
    /// unattended starts of this journal on this account
    /// (`--allow-unattended`; see [`crate::consent`]).
    Consenting,
    /// No one: under such a consent (`--unattended`).
    Unattended,
}

/// Trades on a **live** Alpaca account, with the same strategies, caps and
/// journal as `paper`. Never run by stratwright's own automation (ADR-0008).
/// `attend` says who starts it (ADR-0012): unattended, it needs no
/// terminal, only the consent an attended start wrote.
pub fn live(
    cfg: PaperConfig,
    flag: bool,
    path: PathBuf,
    seed_state: Option<&Path>,
    attend: Attend,
) -> Result<String, String> {
    use std::io::IsTerminal;
    let terminal = std::io::stdin().is_terminal() && std::io::stderr().is_terminal();
    live_preflight(
        flag,
        std::env::var("STRATWRIGHT_MODE").ok().as_deref(),
        terminal || attend == Attend::Unattended,
    )?;
    let seed_state = seed_state.map(read_seed_state).transpose()?;
    session(cfg, Mode::Live, path, None, seed_state, attend)
}

/// The config file's new `text` as the running session reads it: its
/// journal moved aside for a dry run, and the session's hard caps, which
/// the file cannot change.
fn reloaded(
    registry: &crate::registry::Registry,
    text: &str,
    current: &PaperConfig,
    mode: Mode,
) -> Result<PaperConfig, String> {
    let mut c = parse_checked(registry, text)?;
    if mode == Mode::DryRun {
        c.journal = dry_journal(&c.journal);
    }
    c.hard_caps = current.hard_caps;
    Ok(c)
}

/// The journal's record of the caps a session runs under: a config change
/// of one comment line, which changes nothing.
pub fn caps_record(caps: &HardCaps) -> stratwright_core::ConfigChange {
    stratwright_core::ConfigChange {
        target: None,
        text: format!("# hard caps: {}", caps.render()),
    }
}

/// Polls `path` every 10 s; a changed, valid config is sent to the engine
/// as config events (see [`reload_changes`]). Refusals are logged and the
/// running config stays.
fn spawn_reloader(
    path: PathBuf,
    mut current: PaperConfig,
    reports: tokio::sync::mpsc::UnboundedSender<EventKind>,
    mode: Mode,
) {
    tokio::spawn(async move {
        // Compared by content, from the config this session started with:
        // an edit made while connecting is not missed.
        let mut last_text = None;
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let Ok(text) = std::fs::read_to_string(&path) else {
                continue;
            };
            if last_text.as_ref() == Some(&text) {
                continue;
            }
            last_text = Some(text.clone());
            let next = match reloaded(crate::registry::registry(), &text, &current, mode) {
                Ok(c) => {
                    if c == current {
                        continue;
                    }
                    c
                }
                Err(e) => {
                    eprintln!(
                        "config reload: {}: {e}; keeping the running config",
                        path.display()
                    );
                    continue;
                }
            };
            match reload_changes(&current, &next) {
                Ok(changes) => {
                    eprintln!("config reload: {} change(s) sent", changes.len());
                    for c in changes {
                        let _ = reports.send(EventKind::Config(c));
                    }
                    current = next;
                }
                Err(e) => eprintln!("config reload: {e}; keeping the running config"),
            }
        }
    });
}

/// What a session of `cfg` starts from, once every check a start makes
/// before it reads keys, touches the network or writes a file has passed.
/// [`check`] stops here; `session` goes on from it.
struct Planned {
    /// As the session runs it: the dry run's journal, the hard caps.
    cfg: PaperConfig,
    caps: HardCaps,
    /// The caps are not saved beside the journal yet.
    unsaved: bool,
    existed: bool,
    engine: Engine,
    blocked: BTreeSet<String>,
    /// How the file differs from the config the journal began with
    /// ([`reload_changes`]).
    changed: Vec<stratwright_core::ConfigChange>,
    /// What the session sends first: the caps record, then, on a journal
    /// that began, every hot setting.
    startup: Vec<stratwright_core::ConfigChange>,
    lc: LiveConfig,
    seed_account: Option<stratwright_core::AccountSnapshot>,
    note: Option<String>,
    /// The states this start gives strategies (in `lc` too).
    seeded: Vec<Seeded>,
    /// The journal began from the states given: nothing to seed.
    seeds_taken: bool,
    /// An unattended start's consent, checked but for the account.
    unattended: Option<crate::consent::Unattended>,
}

fn plan(
    mut cfg: PaperConfig,
    mode: Mode,
    seed_account: Option<stratwright_core::AccountSnapshot>,
    seed_state: Option<BTreeMap<String, String>>,
    unattended: bool,
) -> Result<Planned, String> {
    seed_allowed(mode, seed_account.is_some())?;
    if mode == Mode::DryRun {
        cfg.journal = dry_journal(&cfg.journal);
    }
    let blocked = blocked()?;
    let existed = journal::seed_of(&cfg.journal)
        .map_err(|e| format!("{}: {e}", cfg.journal.display()))?
        .is_some();
    let (seed_account, note) = seed_for(seed_account, existed, &cfg);
    let (caps, unsaved) = caps_for(mode, &cfg.journal, existed, |var| std::env::var(var).ok())?;
    cfg.hard_caps = caps;
    let seed = session_seed(&cfg)?;
    let mut origin = origin_of(&cfg)?;
    origin.hard_caps = caps;
    // What only a new journal can change, then the file's settings as a
    // start sends them: a value a strategy or exerciser refuses is refused
    // in its own words, journal or not.
    if let Some(e) = needs_restart(&origin, &cfg) {
        return Err(format!(
            "refusing: {e} since {} began; start a new journal",
            cfg.journal.display()
        ));
    }
    let settings = hot_settings(&cfg)?;
    let unattended = if unattended {
        if mode != Mode::Live {
            return Err("refusing: --unattended is for `live`".into());
        }
        if seed_state.is_some() {
            return Err(
                "refusing: --seed-state is for a journal's first start, which an unattended \
                 start never makes"
                    .into(),
            );
        }
        Some(crate::consent::check(
            crate::registry::registry(),
            &cfg,
            &settings,
            hot_settings(&origin)?,
            seed,
            existed,
        )?)
    } else {
        None
    };
    let changed = if existed {
        diff(hot_settings(&origin)?, settings.clone())
    } else {
        vec![]
    };
    let engine = build_engine(&origin, seed)?;
    // A dry run sends no order anywhere, so it may follow any symbol.
    if mode != Mode::DryRun {
        for (_, i) in engine.instruments().iter() {
            let root = match &i.id {
                InstrumentId::Crypto { base, .. } => base.clone(),
                InstrumentId::Equity { ticker } => ticker.clone(),
                InstrumentId::EquityOption { underlying, .. } => underlying.clone(),
            };
            if blocked.contains(&root.to_uppercase()) {
                return Err(format!(
                    "refusing: {} is blocked on this account (SW_BLOCKED_SYMBOLS; a --dry-run may follow it)",
                    i.id
                ));
            }
        }
    }
    // A journal that existed has been replayed to its own last settings;
    // this session runs on the file's, sent as absolute values.
    // First, for the journal's record: the caps this session runs under
    // (a comment, so it changes nothing).
    let mut startup = vec![caps_record(&caps)];
    if let Some(u) = &unattended {
        startup.push(u.note());
    }
    if existed {
        startup.extend(settings);
    }
    // Strategies' states: for a journal's first start, which tries them
    // on an engine of its own; a journal that began took them, or refuses.
    let (seeded, seeds_taken) = match seed_state {
        None => (vec![], false),
        Some(states) => {
            let seeds = seeds_for(&engine, &states)?;
            if existed {
                if began_from(&cfg.journal)?.as_ref() != Some(&seeds) {
                    return Err(format!(
                        "refusing: {} has begun, and not from these states: a seeded state \
                         is only for a journal's first start",
                        cfg.journal.display()
                    ));
                }
                (vec![], true)
            } else {
                let mut probe = build_engine(&origin, seed)?;
                for s in &seeds {
                    quietly(|| probe.seed_state(s.strategy, &s.state))
                        .map_err(|e| e.to_string())?;
                }
                (seeds, false)
            }
        }
    };
    let mut lc = live_config(&cfg, seed, seed_account.is_some())?;
    lc.seed_state.clone_from(&seeded);
    lc.keep_kill_switch = unattended.is_some();
    Ok(Planned {
        cfg,
        caps,
        unsaved,
        existed,
        engine,
        blocked,
        changed,
        startup,
        lc,
        seed_account,
        note,
        seeded,
        seeds_taken,
        unattended,
    })
}

/// `check`: whether a session of `cfg` (read from `path`) would start, and
/// what it would run, without starting it. It runs every check a start
/// runs before it reads keys, touches the network or writes a file, in the
/// same order and with the same messages. `dry_run` and `live` check the
/// start of that kind of session (the dry run's journal, no blocked-symbol
/// refusal; live caps, which only `SW_LIVE_CAPS` raises). It does not
/// check what is outside the config: keys, `STRATWRIGHT_MODE`, `--live`
/// and its confirmation.
///
/// It reports each strategy (in id order: exercisers, then
/// `[[strategy]]` tables), the caps and limits in force, and whether the
/// journal has begun. If it has, it lists what in the file differs from
/// the config the journal began with: the settings a start sends that
/// change something ([`reload_changes`]).
pub fn check(
    cfg: PaperConfig,
    path: &Path,
    dry_run: bool,
    live: bool,
    unattended: bool,
    seed_state: Option<&Path>,
) -> Result<String, String> {
    use std::fmt::Write as _;
    let mode = match (dry_run, live) {
        (true, true) => return Err("refusing: --dry-run or --live, not both".into()),
        (true, false) => Mode::DryRun,
        (false, true) => Mode::Live,
        (false, false) => Mode::Paper,
    };
    let seed_state = seed_state.map(read_seed_state).transpose()?;
    let p = plan(cfg, mode, None, seed_state, unattended)?;
    let c = &p.cfg;
    let exercisers = c.exerciser.len();
    let mut what = std::collections::BTreeMap::new();
    for (i, e) in c.exerciser.iter().enumerate() {
        what.insert(i, format!("exerciser on {}", e.symbol));
    }
    for (k, t) in c.strategy.iter().enumerate() {
        let built = crate::registry::registry().build(t)?;
        let kind = t
            .get("kind")
            .and_then(toml::Value::as_str)
            .unwrap_or_default();
        let on: Vec<String> = built.instruments.iter().map(ToString::to_string).collect();
        what.insert(exercisers + k, format!("{kind} on {}", on.join(", ")));
    }
    let kind = match mode {
        Mode::Paper => "paper",
        Mode::DryRun => "dry-run",
        Mode::Live => "live",
    };
    let mut out = format!("ok: a {kind} session of {} would start\n", path.display());
    for (id, w) in &what {
        let _ = writeln!(out, "strategy {id}: {w}");
    }
    for s in &p.seeded {
        let _ = writeln!(
            out,
            "seed state: strategy {} starts from the {} bytes given",
            s.strategy,
            s.state.len()
        );
    }
    if p.seeds_taken {
        let _ = writeln!(
            out,
            "seed state: the journal began from these states; a start seeds nothing"
        );
    }
    let lim = c.effective();
    let _ = writeln!(
        out,
        "caps{}: ${} per order, ${} per position, {} open orders, ${} daily loss; hard caps {}",
        raised_by(mode, &p.caps),
        lim.order,
        lim.position,
        lim.open_orders,
        lim.daily_loss,
        p.caps.render()
    );
    let j = c.journal.display();
    if !p.existed {
        let _ = writeln!(
            out,
            "journal {j}: new; its first start keeps this file as its starting config"
        );
    } else if p.changed.is_empty() {
        let _ = writeln!(
            out,
            "journal {j}: begun; the file changes nothing in the config it began with"
        );
    } else {
        let names: Vec<String> = p
            .changed
            .iter()
            .map(|ch| match ch.target {
                None => "limits".to_owned(),
                Some(id) => {
                    let id = usize::from(id.0);
                    format!(
                        "strategy {id} ({})",
                        what.get(&id).map_or("?", String::as_str)
                    )
                }
            })
            .collect();
        let _ = writeln!(
            out,
            "journal {j}: begun; a start changes, from the config it began with: {}",
            names.join("; ")
        );
    }
    if let Some(u) = &p.unattended {
        let c = &u.consent;
        let _ = writeln!(
            out,
            "unattended: consent of {} by {} for account {} (the start checks the account and the kill switch)",
            c.created_at, c.by, c.account
        );
        for t in &u.taken {
            let _ = writeln!(out, "unattended: a start sends new {t}");
        }
    }
    Ok(out)
}

fn session(
    cfg: PaperConfig,
    mode: Mode,
    path: PathBuf,
    seed_account: Option<stratwright_core::AccountSnapshot>,
    seed_state: Option<BTreeMap<String, String>>,
    attend: Attend,
) -> Result<String, String> {
    let Planned {
        cfg,
        caps,
        unsaved,
        existed,
        engine,
        blocked,
        startup,
        lc,
        seed_account,
        note,
        seeds_taken,
        unattended,
        ..
    } = plan(
        cfg,
        mode,
        seed_account,
        seed_state,
        attend == Attend::Unattended,
    )?;
    if mode == Mode::Live {
        live_banner(&cfg, &path, &caps, attend);
    }
    let creds = Credentials::from_env()?;
    if let Some(n) = note {
        eprintln!("{n}");
    }
    if seeds_taken {
        eprintln!(
            "note: {} began from the states given (--seed-state): nothing to seed",
            cfg.journal.display()
        );
    }
    let lim = cfg.effective();
    if let Some(dir) = cfg.journal.parent() {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    }
    let op = origin_path(&cfg.journal);
    if !op.exists() {
        if existed {
            eprintln!(
                "note: {} has no saved starting config; taking the current file as it",
                cfg.journal.display()
            );
        }
        let text =
            std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        std::fs::write(&op, text).map_err(|e| format!("{}: {e}", op.display()))?;
    }
    if unsaved {
        let cp = caps_path(&cfg.journal);
        std::fs::write(&cp, caps_text(mode, caps)).map_err(|e| format!("{}: {e}", cp.display()))?;
    }
    eprintln!(
        "caps{}: ${} per order, ${} per position, {} open orders, ${} daily loss; hard caps {}",
        raised_by(mode, &caps),
        lim.order,
        lim.position,
        lim.open_orders,
        lim.daily_loss,
        caps.render()
    );
    // What a consenting start writes once confirmed, but the account.
    let draft = match attend {
        Attend::Consenting => Some(crate::consent::Consent {
            account: String::new(),
            journal: crate::consent::journal_key(&cfg.journal)?,
            journal_seed: crate::consent::seed_hex(lc.seed),
            config: std::fs::canonicalize(&path).map_err(|e| format!("{}: {e}", path.display()))?,
            settings_sha256: crate::consent::settings_hash(&hot_settings(&cfg)?),
            created_at: String::new(),
            by: std::env::var("USER")
                .or_else(|_| std::env::var("LOGNAME"))
                .unwrap_or_else(|_| "unknown".into()),
        }),
        Attend::Attended | Attend::Unattended => None,
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let notifier = crate::notify::init(cfg.journal.with_extension("notify.log"));
    eprintln!(
        "notifications: {}",
        if notifier.is_dry_run() {
            "dry-run (logged only)"
        } else {
            "Telegram"
        }
    );
    if mode == Mode::DryRun {
        eprintln!(
            "dry run: Alpaca market data, orders filled in-process; journal {}",
            cfg.journal.display()
        );
    }
    rt.block_on(async move {
        let (h, inputs) = channels(&lc);
        let acfg = AdapterConfig {
            guard: PaperGuard {
                max_order_notional: Money(lim.order),
                blocked,
            },
            stock_feed: alpacars::data::enums::DataFeed::Iex,
            trading_url: None,
            trading_stream_url: None,
            data_stream_url: None,
            market_data: true,
            data_url: None,
            bar_adjustment: cfg.bar_adjustment.map(Into::into),
        };
        let inst = engine.instruments().clone();
        let clock = Clock::system();
        match mode {
            Mode::Paper => {
                let v = AlpacaVenue::connect_paper(
                    creds,
                    acfg,
                    inst,
                    h.reports.clone(),
                    h.market.clone(),
                )
                .await?;
                let tasks = v.spawn();
                drive(
                    engine,
                    v.clone(),
                    v,
                    tasks,
                    h,
                    inputs,
                    clock,
                    lc,
                    cfg,
                    path,
                    mode,
                    startup,
                )
                .await
            }
            Mode::Live => {
                let typed = || {
                    let mut line = String::new();
                    std::io::stdin().read_line(&mut line).ok().map(|_| line)
                };
                let v = AlpacaVenue::connect_live(
                    creds,
                    acfg,
                    inst,
                    h.reports.clone(),
                    h.market.clone(),
                    |number, equity| {
                        confirm_live(
                            attend,
                            unattended.as_ref(),
                            draft.as_ref(),
                            &caps,
                            number,
                            equity,
                            typed,
                        )
                        .map_err(|e| eprintln!("{e}"))
                        .is_ok()
                    },
                )
                .await?;
                let tasks = v.spawn();
                drive(
                    engine,
                    v.clone(),
                    v,
                    tasks,
                    h,
                    inputs,
                    clock,
                    lc,
                    cfg,
                    path,
                    mode,
                    startup,
                )
                .await
            }
            Mode::DryRun => {
                // The real adapter only streams market data: its order
                // reports go nowhere, and it is never asked to trade.
                let (nowhere, _keep) = tokio::sync::mpsc::unbounded_channel();
                let data = AlpacaVenue::connect_paper(
                    creds,
                    acfg,
                    inst.clone(),
                    nowhere,
                    h.market.clone(),
                )
                .await?;
                // Polled, not streamed: another session on these keys
                // (the soak, another bot) may hold the one stream allowed.
                let mut tasks = data.spawn_polled_market_data(Duration::from_secs(5));
                let sim = stratwright_live::SimVenue::new(
                    stratwright_alpaca::capabilities(),
                    inst,
                    h.reports.clone(),
                    clock,
                )
                .with_fees(Box::new(stratwright_alpaca::AlpacaFees::default()))
                // The in-process account starts with the engine's budget,
                // then takes the engine's books as the session starts:
                // what it adopted, or the replayed ones on a restart.
                .with_cash(Money(cfg.budget_usd));
                let v = stratwright_live::DryRun::new(data.clone(), sim);
                let v = Arc::new(match seed_account {
                    Some(a) => v.with_seed_account(a),
                    None => v,
                });
                // What it works or holds that nobody streams, polled for
                // its fills and marks alone.
                tasks.push(v.spawn_venue_quotes(Duration::from_secs(5)));
                drive(
                    engine, v, data, tasks, h, inputs, clock, lc, cfg, path, mode, startup,
                )
                .await
            }
        }
    })
}

/// Confirms a live start on `account` (holding `equity`) under `caps` as
/// `attend` says, before the adapter is built. Attended, the person types
/// the phrase, which names raised caps (`typed` reads it); consenting, the
/// consent `draft` (all but the account and the time) is then written.
/// Unattended, the consent must name the account.
#[allow(clippy::too_many_arguments)]
fn confirm_live(
    attend: Attend,
    unattended: Option<&crate::consent::Unattended>,
    draft: Option<&crate::consent::Consent>,
    caps: &HardCaps,
    account: &str,
    equity: &str,
    typed: impl FnOnce() -> Option<String>,
) -> Result<(), String> {
    if attend == Attend::Unattended {
        let c = &unattended
            .ok_or("refusing: an unattended start without a consent")?
            .consent;
        crate::consent::account_matches(c, account)?;
        let what = format!(
            "UNATTENDED live start on account {account}, equity {equity}: consent of {} by {}",
            c.created_at, c.by
        );
        eprintln!("{what}");
        crate::notify::notify(&what);
        return Ok(());
    }
    let want = live_phrase(account, caps);
    eprintln!(
        "Live account {account}, equity {equity}.\nType exactly `{want}` to start, anything else to stop:"
    );
    if typed().as_deref().map(|l| l.trim_end_matches(['\r', '\n'])) != Some(want.as_str()) {
        return Err(format!("refusing: `{want}` was not typed"));
    }
    if let Some(d) = draft {
        #[allow(clippy::disallowed_methods)] // when the person consented
        let now = jiff::Timestamp::now().to_string();
        let c = crate::consent::Consent {
            account: account.to_owned(),
            created_at: now,
            ..d.clone()
        };
        let p = crate::consent::consent_path(&c.journal);
        crate::consent::write(&p, &c)
            .map_err(|e| format!("refusing: the consent was not written: {e}"))?;
        eprintln!(
            "wrote {}: unattended starts of this journal on this account",
            p.display()
        );
    }
    Ok(())
}

/// A dry run's journal: `x.jsonl` becomes `x.dry.jsonl`, so a dry run never
/// resumes (or is replayed as) a real session.
pub fn dry_journal(j: &Path) -> PathBuf {
    j.with_extension("dry.jsonl")
}

#[allow(clippy::too_many_arguments)]
async fn drive<V: stratwright_live::Venue>(
    engine: Engine,
    venue: Arc<V>,
    alpaca: Arc<AlpacaVenue>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    h: stratwright_live::Handles,
    inputs: stratwright_live::Inputs,
    clock: Clock,
    lc: LiveConfig,
    cfg: PaperConfig,
    path: PathBuf,
    mode: Mode,
    startup: Vec<stratwright_core::ConfigChange>,
) -> Result<String, String> {
    {
        let h = h.clone();
        alpaca.on_fatal(Box::new(move |why| h.kill(why)));
    }
    alpaca.on_note(Box::new(move |level, msg| {
        log_line(clock.now(), None, level, &format!("alpaca: {msg}"));
    }));
    for c in startup {
        let _ = h.reports.send(EventKind::Config(c));
    }
    crate::notify::notify(&format!(
        "stratwright {mode:?} started: {} strategies, journal {}",
        cfg.exerciser.len() + cfg.strategy.len(),
        cfg.journal.display()
    ));
    spawn_reloader(path, cfg.clone(), h.reports.clone(), mode);
    let _watchdog = spawn_watchdog(h.clone(), clock, Duration::from_secs(30));
    // Status: overwritten every minute, for whoever checks on the soak.
    let status_path = cfg.journal.with_extension("status.json");
    let prom_path = cfg.journal.with_extension("prom");
    let status = {
        let h = h.clone();
        let alpaca = alpaca.clone();
        tokio::spawn(async move {
            let started = clock.now();
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                let x = &h.exec_stats;
                let v = serde_json::json!({
                        "started": started.to_string(),
                        "at": clock.now().to_string(),
                        "inputs": h.health.inputs.load(Relaxed),
                        "last_step": Timestamp::from_nanos(h.health.last_step_ns.load(Relaxed)).to_string(),
                        "conflated_quotes": h.health.conflated_quotes.load(Relaxed),
                        "stale_halts": h.health.stale_halts.load(Relaxed),
                        "dropped_market": h.health.dropped_market.load(Relaxed),
                        "halted": h.health.halted.load(Relaxed),
                        "venue_calls": x.calls.load(Relaxed),
                        "rejected": x.rejected.load(Relaxed),
                        "rate_limited": x.rate_limited.load(Relaxed),
                        "unknown_outcome": x.unknown_outcome.load(Relaxed),
                        "unresolved": x.unresolved.load(Relaxed),
                        "refused_killed": x.refused_killed.load(Relaxed),
                        "trade_stream_starts": alpaca.stream_starts.load(Relaxed),
                        "session": session_status(&alpaca.session_clock()),
                });
                write_status(&status_path, &v);
                write_prom(&prom_path, &v);
            }
        })
    };
    let stopper = {
        let h = h.clone();
        tokio::spawn(async move {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            eprintln!("stopping: open orders stay open");
            h.stop().await;
        })
    };
    let s = run(engine, venue, h, inputs, clock, lc)
        .await
        .map_err(|e| e.to_string())?;
    stopper.abort();
    status.abort();
    for t in tasks {
        t.abort();
    }
    let end = format!(
        "{mode:?} session ended: {} inputs, {} commands, resumed {}, halted {:?}, {}",
        s.inputs,
        s.commands,
        s.resumed,
        s.halted,
        account_checks(&s.reconcile)
    );
    crate::notify::notify_wait(&end).await;
    Ok(format!("{end}\n"))
}

/// What the session's reconciliations found, for its last line. A problem
/// that lasts counts once for each check that finds it.
fn account_checks(c: &stratwright_live::recon::Counts) -> String {
    format!(
        "account checks: {} run, {} unexpected open orders, {} missing orders, {} position mismatches",
        c.runs, c.orphans, c.missing, c.mismatches
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_line_says_what_the_account_checks_found() {
        let c = stratwright_live::recon::Counts {
            runs: 1460,
            orphans: 2,
            missing: 3,
            foreign_positions: 50,
            mismatches: 4,
            graced: 60,
        };
        assert_eq!(
            account_checks(&c),
            "account checks: 1460 run, 2 unexpected open orders, 3 missing orders, 4 position mismatches"
        );
    }

    macro_rules! dec {
        ($e:literal) => {
            stringify!($e).parse::<Decimal>().unwrap()
        };
    }

    fn cfg(limits: &str) -> PaperConfig {
        PaperConfig::parse(&format!(
            r#"
journal = "x.jsonl"
seed = 1
budget_usd = 1000
{limits}
[[exerciser]]
symbol = "BTC/USD"
qty = "0.0001"
every_minutes = 30
"#
        ))
        .unwrap()
    }

    #[test]
    fn a_new_journals_seed_is_splitmix64_of_seed_time_and_process() {
        // splitmix64's first outputs from states 0, 1 << 32 and 5.
        assert_eq!(fresh_seed(0, 0, 0), 0xE220_A839_7B1D_CDAF);
        assert_eq!(fresh_seed(0, 0, 1), 0xC42C_5A1A_A382_0138);
        assert_eq!(fresh_seed(1, 4, 0), 0x6303_3B0C_A389_C35A);
        assert_eq!(fresh_seed(3, 3, 0), fresh_seed(0, 0, 0), "combined by xor");
        assert_eq!(
            fresh_seed(0, 1 << 32, 1),
            fresh_seed(0, 0, 0),
            "the process too, high"
        );
    }

    #[test]
    fn an_unreadable_caps_or_origin_file_is_an_error_not_a_default() {
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("j.jsonl");
        let mut c = cfg("");
        c.journal = journal.clone();
        // Missing: the defaults, and the caps still to be written.
        assert_eq!(journal_caps(&journal), Ok(HardCaps::default()));
        assert!(caps_for(Mode::Paper, &journal, false, |_| None).unwrap().1);
        assert_eq!(origin_of(&c).unwrap().journal, journal);
        // There, but not readable (a directory in its place): refused.
        std::fs::create_dir(origin_path(&journal)).unwrap();
        let e = origin_of(&c).unwrap_err();
        assert!(e.contains("j.config0.toml"), "{e}");
        std::fs::create_dir(caps_path(&journal)).unwrap();
        let e = journal_caps(&journal).unwrap_err();
        assert!(e.contains("j.caps"), "{e}");
        let e = caps_for(Mode::Paper, &journal, true, |_| None).unwrap_err();
        assert!(e.contains("j.caps"), "{e}");
    }

    #[test]
    fn an_exercised_symbol_takes_its_tick_or_a_cent() {
        let mut c = cfg("");
        let id = instrument_of("BTC/USD");
        let tick = |c: &PaperConfig| {
            let e = build_engine(c, 1).unwrap();
            let i = e.instruments();
            i.get(i.lookup(&id).unwrap()).unwrap().tick
        };
        assert_eq!(tick(&c), Price(dec!(0.01)));
        c.exerciser[0].tick = Some(dec!(0.5));
        assert_eq!(tick(&c), Price(dec!(0.5)));
    }

    #[test]
    fn limits_only_tighten() {
        let d = cfg("").limits.effective();
        assert_eq!(d.order, Decimal::from(MAX_ORDER_USD));
        assert_eq!(d.open_orders, MAX_OPEN_ORDERS);
        let loose = cfg("[limits]\nmax_order_usd = 5000\nmax_position_usd = 1e5\nmax_open_orders = 50\nmax_daily_loss_usd = 9999")
            .limits
            .effective();
        assert_eq!(loose, d);
        let tight = cfg("[limits]\nmax_order_usd = 10\nmax_open_orders = 2")
            .limits
            .effective();
        assert_eq!(tight.order, Decimal::from(10));
        assert_eq!(tight.open_orders, 2);
        assert_eq!(tight.position, Decimal::from(MAX_POSITION_USD));
    }

    #[test]
    fn hard_caps_parse_every_key_or_refuse_the_lot() {
        let d = HardCaps::default();
        assert_eq!(HardCaps::parse("").unwrap(), d);
        let c = HardCaps::parse("order=2000, position=60000\topen_orders=20,daily_loss=1000.5")
            .unwrap();
        assert_eq!(c.order, dec!(2000));
        assert_eq!(c.position, dec!(60000));
        assert_eq!(c.open_orders, 20);
        assert_eq!(c.daily_loss, dec!(1000.5));
        assert_eq!(
            HardCaps::parse(&c.render()).unwrap(),
            c,
            "render reads back"
        );
        // Keys left out keep the default.
        let o = HardCaps::parse("order=75").unwrap();
        assert_eq!((o.order, o.position), (dec!(75), d.position));
        for bad in [
            "order",
            "order=",
            "order=0",
            "order=-5",
            "order=lots",
            "open_orders=1.5",
            "open_orders=0",
            "orders=10",
            "order=10,max=1",
        ] {
            assert!(HardCaps::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn raised_caps_raise_the_ceiling_and_limits_still_only_tighten() {
        let mut c = cfg("");
        assert_eq!(c.effective(), c.limits.effective(), "the defaults");
        c.hard_caps =
            HardCaps::parse("order=2000,position=60000,open_orders=20,daily_loss=1000").unwrap();
        let e = c.effective();
        assert_eq!(
            (e.order, e.position, e.open_orders, e.daily_loss),
            (dec!(2000), dec!(60000), 20, dec!(1000))
        );
        let mut t = cfg("[limits]\nmax_order_usd = 500\nmax_open_orders = 50");
        t.hard_caps = c.hard_caps;
        let e = t.effective();
        assert_eq!(
            (e.order, e.open_orders),
            (dec!(500), 20),
            "below, and capped"
        );
        let eng = build_engine(&c, 1).unwrap();
        assert_eq!(eng.risk().max_order_notional, Some(Money(dec!(2000))));
        assert_eq!(eng.risk().max_open_orders_total, Some(20));
        // A reload under the same caps keeps them.
        let mut lower = c.clone();
        lower.limits.max_order_usd = Some(dec!(900));
        let ch = reload_changes(&c, &lower).unwrap();
        assert!(
            ch.iter().any(|x| x.text.contains("max_order_notional=900")),
            "{ch:?}"
        );
    }

    #[test]
    fn a_journal_keeps_the_caps_it_began_with_and_live_raises_only_its_own() {
        let d = HardCaps::default();
        let raised = "order=2000,position=60000,open_orders=20,daily_loss=1000";
        let r = HardCaps::parse(raised).unwrap();
        let live_r = format!("live:{raised}");
        for live in [false, true] {
            let var = if live {
                "SW_LIVE_CAPS"
            } else {
                "SW_PAPER_CAPS"
            };
            let saved = if live { live_r.as_str() } else { raised };
            // A new journal takes the override, or the defaults.
            assert_eq!(session_caps(live, Some(raised), None, false).unwrap(), r);
            assert_eq!(session_caps(live, None, None, false).unwrap(), d);
            // A journal keeps its own; the override must agree or be absent.
            assert_eq!(session_caps(live, None, Some(saved), true).unwrap(), r);
            assert_eq!(
                session_caps(live, Some(raised), Some(saved), true).unwrap(),
                r
            );
            let e = session_caps(live, Some("order=3000"), Some(saved), true).unwrap_err();
            assert_eq!(
                e,
                format!(
                    "refusing: {var} (order=3000,position=250,open_orders=5,daily_loss=100) differs \
                     from the caps this journal began with ({raised}); start a new journal"
                )
            );
            // One from before caps were saved ran under the defaults.
            assert_eq!(session_caps(live, None, None, true).unwrap(), d);
            assert!(session_caps(live, Some(raised), None, true).is_err());
            assert_eq!(
                session_caps(live, Some("order=nope"), None, false).unwrap_err(),
                format!("{var}: order=nope is not a positive number")
            );
        }
        // Live never takes a journal that ran under raised paper caps, and
        // paper never one a live session began.
        let e = session_caps(true, None, Some(raised), true).unwrap_err();
        assert!(
            e.starts_with("refusing: this journal ran under raised paper caps (order=2000,"),
            "{e}"
        );
        assert_eq!(
            session_caps(true, None, Some(&d.render()), true).unwrap(),
            d
        );
        for saved in [live_r.clone(), format!("live:{}", d.render())] {
            assert_eq!(
                session_caps(false, None, Some(&saved), true).unwrap_err(),
                "refusing: a live session began this journal; paper and dry runs need their own"
            );
        }
        let s = SavedCaps {
            caps: r,
            live: true,
        };
        assert_eq!(s.render(), live_r);
        assert_eq!(SavedCaps::parse(&format!(" {live_r}\n")).unwrap(), s);
        assert_eq!(
            SavedCaps::parse(raised).unwrap(),
            SavedCaps {
                caps: r,
                live: false
            }
        );
        assert!(
            SavedCaps::parse("live:order=x")
                .unwrap_err()
                .starts_with("the journal's live caps: ")
        );
    }

    #[test]
    fn replays_build_under_the_caps_the_journal_began_with() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = cfg("");
        c.journal = dir.path().join("j.jsonl");
        assert_eq!(origin_of(&c).unwrap().hard_caps, HardCaps::default());
        std::fs::write(caps_path(&c.journal), "order=2000,open_orders=20").unwrap();
        let o = origin_of(&c).unwrap();
        assert_eq!(
            (o.hard_caps.order, o.hard_caps.open_orders),
            (dec!(2000), 20)
        );
        let e = build_engine(&o, 1).unwrap();
        assert_eq!(e.risk().max_order_notional, Some(Money(dec!(2000))));
        std::fs::write(caps_path(&c.journal), "order=zero").unwrap();
        assert!(origin_of(&c).is_err(), "an unreadable caps file refuses");
    }

    #[test]
    fn adopt_rules_parse_strictly_and_a_reload_may_change_them() {
        let base = "journal = \"x.jsonl\"\nseed = 1\nbudget_usd = 1000\n\
                    [[strategy]]\nkind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = 5\nslow = 20\nweight = 0.1\n";
        let rule = "[[adopt]]\nroot = \"SPY\"\nasset = \"equity\"\ndirection = \"long\"\nstrategy = \"s\"\n";
        let c = PaperConfig::parse(&format!("{base}{rule}")).unwrap();
        assert_eq!(c.adopt.len(), 1);
        assert_eq!(c.adopt[0].root, "SPY");
        assert!(PaperConfig::parse(&format!("{base}{rule}size = 1\n")).is_err());
        let without = PaperConfig::parse(base).unwrap();
        assert!(without.adopt.is_empty());
        // Read only on a journal's first start: nothing to restart for.
        assert_eq!(reload_changes(&without, &c), Ok(vec![]));
    }

    #[test]
    fn reloads_keep_the_sessions_caps_and_the_record_changes_nothing() {
        let text = r#"
journal = "x.jsonl"
seed = 1
budget_usd = 1000
[limits]
max_order_usd = 900
[[exerciser]]
symbol = "BTC/USD"
qty = "0.0001"
every_minutes = 30
"#;
        let mut current = PaperConfig::parse(text).unwrap();
        current.hard_caps = HardCaps::parse("order=2000").unwrap();
        let reg = crate::registry::Registry::builtin();
        let next = reloaded(&reg, text, &current, Mode::Paper).unwrap();
        assert_eq!(next, current, "the same file is no change");
        assert!(reload_changes(&current, &next).unwrap().is_empty());
        let dry = reloaded(&reg, text, &current, Mode::DryRun).unwrap();
        assert_eq!(dry.journal, dry_journal(&current.journal));
        assert!(reloaded(&reg, "seed = ", &current, Mode::Paper).is_err());
        // The registry's check refuses a reload before it is read.
        let mut strict = crate::registry::Registry::builtin();
        strict.with_check(|_| Err("no".into()));
        assert_eq!(
            reloaded(&strict, text, &current, Mode::Paper).unwrap_err(),
            "config check: no"
        );

        let r = caps_record(&current.hard_caps);
        assert_eq!(r.target, None);
        assert!(r.text.starts_with("# hard caps: order=2000,"), "{}", r.text);
        assert_eq!(r.pairs().unwrap(), vec![], "a comment only");
        let e = build_engine(&current, 1).unwrap();
        assert_eq!(e.risk().with_changes(&r).unwrap(), *e.risk());
    }

    #[test]
    fn each_kind_of_session_reads_its_own_caps_variable_and_saves_its_kind() {
        let dir = tempfile::tempdir().unwrap();
        let j = dir.path().join("j.jsonl");
        let env = |want: &'static str| {
            move |var: &str| {
                assert_eq!(var, want);
                Some("order=2000".to_owned())
            }
        };
        let (c, unsaved) = caps_for(Mode::Live, &j, false, env("SW_LIVE_CAPS")).unwrap();
        assert_eq!((c.order, unsaved), (dec!(2000), true));
        for mode in [Mode::Paper, Mode::DryRun] {
            let (c, unsaved) = caps_for(mode, &j, false, env("SW_PAPER_CAPS")).unwrap();
            assert_eq!((c.order, unsaved), (dec!(2000), true));
        }
        assert_eq!(caps_text(Mode::Live, c), format!("live:{}", c.render()));
        assert_eq!(caps_text(Mode::Paper, c), c.render());
        assert_eq!(caps_text(Mode::DryRun, c), c.render());
        // Saved by a live session: kept, read back for replays, refused to
        // paper.
        std::fs::write(caps_path(&j), caps_text(Mode::Live, c)).unwrap();
        assert_eq!(
            caps_for(Mode::Live, &j, true, |_| None).unwrap(),
            (c, false)
        );
        assert_eq!(journal_caps(&j).unwrap(), c);
        assert!(caps_for(Mode::Paper, &j, true, |_| None).is_err());
        // Saved raised by paper: live refuses it.
        std::fs::write(caps_path(&j), caps_text(Mode::Paper, c)).unwrap();
        assert_eq!(
            caps_for(Mode::Paper, &j, true, |_| None).unwrap(),
            (c, false)
        );
        assert_eq!(journal_caps(&j).unwrap(), c);
        assert!(caps_for(Mode::Live, &j, true, |_| None).is_err());
        assert_eq!(
            journal_caps(&dir.path().join("none.jsonl")).unwrap(),
            HardCaps::default()
        );
        assert_eq!(raised_by(Mode::Live, &c), " (raised by SW_LIVE_CAPS)");
        assert_eq!(raised_by(Mode::Paper, &c), " (raised by SW_PAPER_CAPS)");
        assert_eq!(raised_by(Mode::DryRun, &c), " (raised by SW_PAPER_CAPS)");
        assert_eq!(raised_by(Mode::Live, &HardCaps::default()), "");
        assert_eq!(raised_by(Mode::Paper, &HardCaps::default()), "");
    }

    #[test]
    fn price_bands_are_a_number_or_none_and_reload() {
        let default = stratwright_engine::RiskLimits::default().price_band;
        assert_eq!(cfg("").limits.effective().price_band, default);
        let wide = cfg("[limits]\nprice_band = 0.35");
        assert_eq!(
            wide.limits.effective().price_band,
            Some(Decimal::new(35, 2))
        );
        let off = cfg("[limits]\nprice_band = \"none\"");
        assert_eq!(off.limits.effective().price_band, None);
        for bad in ["0", "-0.1", "\"wide\""] {
            let text = format!(
                "journal = \"x.jsonl\"\nseed = 1\nbudget_usd = 1000\n[limits]\nprice_band = {bad}\n[[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n"
            );
            let err = PaperConfig::parse(&text).unwrap_err();
            assert!(err.contains("price_band"), "{bad}: {err}");
        }
        // The engine takes it, at start and on reload.
        assert_eq!(build_engine(&off, 1).unwrap().risk().price_band, None);
        let changed = reload_changes(&wide, &off).unwrap();
        assert_eq!(changed.len(), 1);
        assert!(
            changed[0].text.contains("price_band=none"),
            "{:?}",
            changed[0]
        );
        let back = stratwright_engine::RiskLimits::default()
            .with_changes(&hot_settings(&wide).unwrap()[0])
            .unwrap();
        assert_eq!(back.price_band, Some(Decimal::new(35, 2)));
    }

    #[test]
    fn the_bands_age_limit_is_seconds_or_none_and_reloads() {
        let default = stratwright_engine::RiskLimits::default().band_max_age;
        assert_eq!(cfg("").limits.effective().band_max_age, default);
        assert_eq!(default, Some(Duration::from_secs(60)));
        let short = cfg("[limits]\nband_max_age_seconds = 2.5");
        assert_eq!(
            short.limits.effective().band_max_age,
            Some(Duration::from_millis(2500))
        );
        let zero = cfg("[limits]\nband_max_age_seconds = 0");
        assert_eq!(zero.limits.effective().band_max_age, Some(Duration::ZERO));
        let any = cfg("[limits]\nband_max_age_seconds = \"none\"");
        assert_eq!(any.limits.effective().band_max_age, None);
        let text = cfg("[limits]\nband_max_age_seconds = \"90\"");
        assert_eq!(
            text.limits.effective().band_max_age,
            Some(Duration::from_secs(90))
        );
        for bad in ["-1", "\"old\"", "1e30"] {
            let text = format!(
                "journal = \"x.jsonl\"\nseed = 1\nbudget_usd = 1000\n[limits]\nband_max_age_seconds = {bad}\n[[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n"
            );
            let err = PaperConfig::parse(&text).unwrap_err();
            assert!(err.contains("band_max_age_seconds"), "{bad}: {err}");
        }
        // The engine takes it, at start and on reload, exactly.
        assert_eq!(build_engine(&any, 1).unwrap().risk().band_max_age, None);
        assert_eq!(
            build_engine(&short, 1).unwrap().risk().band_max_age,
            Some(Duration::from_millis(2500))
        );
        let changed = reload_changes(&short, &any).unwrap();
        assert_eq!(changed.len(), 1);
        assert!(
            changed[0].text.contains("\nband_max_age=none"),
            "{:?}",
            changed[0]
        );
        for c in [&short, &zero, &any, &cfg("")] {
            let back = stratwright_engine::RiskLimits::default()
                .with_changes(&hot_settings(c).unwrap()[0])
                .unwrap();
            assert_eq!(back.band_max_age, c.limits.effective().band_max_age);
        }
        assert!(
            hot_settings(&short).unwrap()[0]
                .text
                .ends_with("\nband_max_age=2.5")
        );
    }

    #[test]
    fn data_timeouts_are_seconds_per_kind_and_need_a_restart() {
        let s = Duration::from_secs;
        // Absent: the runtime's defaults, into the session's settings.
        let plain = cfg("");
        assert_eq!(
            live_config(&plain, 1, false).unwrap().data_timeouts,
            DataTimeouts::default()
        );
        let set = cfg(
            "[data_timeouts]\noption_chain_seconds = 90\nbars_seconds = 2.5\nquotes_seconds = 0.1\naccount_seconds = 30",
        );
        let lc = live_config(&set, 1, false).unwrap();
        assert_eq!(
            lc.data_timeouts,
            DataTimeouts {
                bars: Duration::from_millis(2500),
                quotes: Duration::from_millis(100),
                option_chain: s(90),
                account: s(30),
            }
        );
        // The rest of the session's settings are as before.
        assert_eq!(lc.seed, 1);
        assert_eq!(lc.max_daily_loss, Some(Money(set.effective().daily_loss)));
        // Whole nanoseconds: a fraction of one is dropped.
        let fine = cfg("[data_timeouts]\nbars_seconds = 1.0000000005");
        assert_eq!(fine.data_timeouts.resolve().unwrap().bars, s(1));
        // One key leaves the others at their defaults.
        let one = cfg("[data_timeouts]\nquotes_seconds = 4");
        assert_eq!(
            one.data_timeouts.resolve().unwrap(),
            DataTimeouts {
                quotes: s(4),
                ..DataTimeouts::default()
            }
        );
        for (bad, key) in [
            ("bars_seconds = 0", "bars_seconds"),
            ("quotes_seconds = -1", "quotes_seconds"),
            ("option_chain_seconds = 1e-10", "option_chain_seconds"),
            ("account_seconds = 1e30", "account_seconds"),
            ("account_seconds = nan", "account_seconds"),
            ("bars_seconds = inf", "bars_seconds"),
        ] {
            let text = format!(
                "journal = \"x.jsonl\"\nseed = 1\nbudget_usd = 1000\n[data_timeouts]\n{bad}\n[[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n"
            );
            let err = PaperConfig::parse(&text).unwrap_err();
            assert!(
                err.contains(&format!("[data_timeouts] {key}")),
                "{bad}: {err}"
            );
        }
        let text = "journal = \"x.jsonl\"\nseed = 1\nbudget_usd = 1000\n[data_timeouts]\nchain_seconds = 9\n[[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n";
        assert!(
            PaperConfig::parse(text)
                .unwrap_err()
                .contains("chain_seconds")
        );
        // The runner reads them once.
        assert_eq!(
            reload_changes(&plain, &one).unwrap_err(),
            "restart needed: [data_timeouts] changed"
        );
        assert!(reload_changes(&one, &one.clone()).unwrap().is_empty());
    }

    /// A seed account file: an account reply as JSON, decimals as text,
    /// with only what an adoption reads; it must report its cash.
    #[test]
    fn a_seed_account_is_a_recorded_account_with_its_cash() {
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, text: &str| {
            let p = dir.path().join(name);
            std::fs::write(&p, text).unwrap();
            p
        };
        let good = file(
            "seed.json",
            r#"{
              "cash": "25000.50",
              "positions": [
                {"id": {"Equity": {"ticker": "SPY"}}, "qty": "100", "avg_entry_price": "480.25"},
                {"id": {"EquityOption": {"underlying": "SPY", "expiry": "2027-01-15",
                        "right": "Put", "strike": "500"}},
                 "qty": "-2", "avg_entry_price": "4.20"}
              ]
            }"#,
        );
        let a = read_seed_account(&good).unwrap();
        assert_eq!(a.cash, Some(Money(dec!(25000.50))));
        assert_eq!(a.orders, vec![]);
        assert_eq!(a.positions.len(), 2);
        assert_eq!(a.positions[0].id, InstrumentId::equity("SPY"));
        assert_eq!(a.positions[0].qty.0, dec!(100));
        assert_eq!(a.positions[0].avg_entry_price, Some(Price(dec!(480.25))));
        assert_eq!(
            a.positions[1].id,
            InstrumentId::parse_occ("SPY270115P00500000").unwrap()
        );
        assert_eq!(a.positions[1].qty.0, dec!(-2));
        // What the session says it starts from: both cash figures when they
        // differ, one when they agree.
        assert_eq!(
            seed_note(&a, dec!(1000), 2),
            "seed account: cash 25000.50 in place of budget_usd 1000; 2 positions, adopted by 2 [[adopt]] rules"
        );
        assert_eq!(
            seed_note(&a, dec!(25000.5), 0),
            "seed account: cash 25000.50; 2 positions, no [[adopt]] rules, so none are adopted"
        );

        let refused = |name: &str, text: &str| read_seed_account(&file(name, text)).unwrap_err();
        assert!(refused("a.json", r#"{"positions": []}"#).contains("a.json: no cash"));
        assert!(refused("b.json", "not json").contains("b.json: not an account"));
        assert!(
            refused("c.json", r#"{"cash": 5}"#).contains("c.json: not an account"),
            "a number, not decimal text"
        );
        let err = read_seed_account(&dir.path().join("none.json")).unwrap_err();
        assert!(err.contains("none.json"), "{err}");
        // Taken by a journal's first start alone.
        let c = cfg("");
        assert_eq!(seed_for(None, false, &c), (None, None));
        let (taken, note) = seed_for(Some(a.clone()), false, &c);
        assert_eq!(taken.as_ref(), Some(&a));
        assert_eq!(note.unwrap(), seed_note(&a, c.budget_usd, 0));
        let (taken, note) = seed_for(Some(a.clone()), true, &c);
        assert_eq!(taken, None);
        assert_eq!(
            note.unwrap(),
            "note: x.jsonl already began, from the book its first start recorded: the seed account is not read"
        );
        // A seeded session takes the seed's cash; another does not.
        assert!(live_config(&c, 1, true).unwrap().adopt_cash);
        assert!(!live_config(&c, 1, false).unwrap().adopt_cash);
        // Only a dry run takes one, whatever calls the session (which
        // checks this first, before anything else).
        for mode in [Mode::Paper, Mode::Live] {
            assert_eq!(
                seed_allowed(mode, true).unwrap_err(),
                "refusing: only a dry run may begin from a book the venue did not report"
            );
            assert_eq!(seed_allowed(mode, false), Ok(()));
        }
        assert_eq!(seed_allowed(Mode::DryRun, true), Ok(()));
    }

    #[test]
    fn blocked_lists_parse_in_any_shape() {
        let want: BTreeSet<String> = ["AAPL", "SPY"].map(String::from).into();
        for v in [
            "AAPL,SPY",
            "AAPL SPY",
            "\"AAPL SPY\"",
            "[aapl, 'spy']",
            " AAPL ,, SPY ",
        ] {
            assert_eq!(parse_blocked(v).unwrap(), want, "{v}");
        }
        assert!(parse_blocked("AAPL;SPY").is_err());
        assert!(parse_blocked("").unwrap().is_empty());
    }

    #[test]
    fn unknown_keys_are_errors() {
        assert!(PaperConfig::parse("journal = \"x\"\nseed = 1\nbudget_usd = 1\nlive = true\n[[exerciser]]\nsymbol = \"F\"\nqty = \"1\"\nevery_minutes = 1").is_err());
    }

    #[test]
    fn the_engine_carries_the_caps() {
        let e = build_engine(&cfg(""), 1).unwrap();
        assert_eq!(e.instruments().len(), 1);
    }

    #[test]
    fn new_journals_get_fresh_seeds_and_old_ones_keep_theirs() {
        let dir = std::env::temp_dir().join(format!("sw-seed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut c = cfg("");
        c.journal = dir.join("j.jsonl");
        let a = session_seed(&c).unwrap();
        std::thread::sleep(Duration::from_millis(2));
        assert_ne!(
            a,
            session_seed(&c).unwrap(),
            "two new journals must not share ids"
        );
        std::fs::write(&c.journal, "{\"r\":\"start\",\"ts\":1,\"seed\":42}\n").unwrap();
        assert_eq!(session_seed(&c).unwrap(), 42);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reloads_send_limits_and_parameters_and_refuse_structure() {
        let base = cfg("");
        // Nothing changed: nothing to send.
        assert!(reload_changes(&base, &base.clone()).unwrap().is_empty());
        // Tighter limits go to the engine, clamped as at startup.
        let mut n = base.clone();
        n.limits.max_order_usd = Some(Decimal::from(20));
        n.limits.max_position_usd = Some(Decimal::from(9999));
        let c = reload_changes(&base, &n).unwrap();
        assert_eq!(c.len(), 1);
        assert_eq!(c[0].target, None);
        assert!(c[0].text.contains("max_order_notional=20"), "{}", c[0].text);
        assert!(
            c[0].text
                .contains(&format!("max_position_notional={MAX_POSITION_USD}"))
        );
        // An exerciser's cadence goes to that strategy only.
        let mut n = base.clone();
        n.exerciser[0].every_minutes = 45;
        let c = reload_changes(&base, &n).unwrap();
        assert_eq!(c.len(), 1);
        assert_eq!(c[0].target, Some(StrategyId(0)));
        assert!(c[0].text.contains("every_minutes=45"));
        // Structure needs a restart.
        let mut n = base.clone();
        n.exerciser[0].symbol = "ETH/USD".into();
        assert!(reload_changes(&base, &n).unwrap_err().contains("restart"));
        let mut n = base.clone();
        n.limits.max_daily_loss_usd = Some(Decimal::from(10));
        assert!(
            reload_changes(&base, &n)
                .unwrap_err()
                .contains("max_daily_loss_usd")
        );
        let mut n = base.clone();
        n.seed += 1;
        assert!(reload_changes(&base, &n).unwrap_err().contains("seed"));
    }

    #[test]
    fn reloads_clamp_like_startup_and_refuse_what_the_strategy_would() {
        let base = cfg("");
        // step_seconds=2 starts (clamped to 5); editing qty must not be
        // refused because of it.
        let mut a = base.clone();
        a.exerciser[0].step_seconds = 2;
        let mut b = a.clone();
        b.exerciser[0].qty = Decimal::new(2, 4);
        let c = reload_changes(&a, &b).unwrap();
        assert_eq!(c.len(), 1);
        assert!(c[0].text.contains("step_seconds=5"), "{}", c[0].text);
        // A value the strategy would refuse is refused here, before sending.
        let mut bad = base.clone();
        bad.exerciser[0].away = Decimal::ONE;
        assert!(reload_changes(&base, &bad).unwrap_err().contains("away"));
        // And at startup.
        assert!(PaperConfig::parse(
            "journal = \"x\"\nseed = 1\nbudget_usd = 1\n[[exerciser]]\nsymbol = \"F\"\nqty = \"0\"\nevery_minutes = 1"
        )
        .unwrap_err()
        .contains("qty"));
    }

    #[test]
    fn a_journal_keeps_the_config_it_began_with() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = cfg("");
        c.journal = dir.path().join("j.jsonl");
        // No saved copy: the config itself.
        assert_eq!(origin_of(&c).unwrap(), c);
        // A saved copy wins over the current file.
        let mut first = c.clone();
        first.exerciser[0].away = Decimal::new(3, 2);
        std::fs::write(
            origin_path(&c.journal),
            "journal = \"elsewhere\"\nseed = 1\nbudget_usd = 1000\n[[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\naway = \"0.03\"",
        )
        .unwrap();
        let o = origin_of(&c).unwrap();
        assert_eq!(o.exerciser[0].away, Decimal::new(3, 2));
        assert_eq!(o.journal, c.journal, "the journal path is the one in use");
    }

    #[test]
    fn live_refuses_without_flag_env_and_terminal() {
        let e = |r: Result<(), String>| r.unwrap_err();
        assert!(e(live_preflight(false, Some("live"), true)).contains("--live"));
        assert!(e(live_preflight(true, None, true)).contains("STRATWRIGHT_MODE=live"));
        assert!(e(live_preflight(true, Some("paper"), true)).contains("STRATWRIGHT_MODE=live"));
        assert!(e(live_preflight(true, Some("live"), false)).contains("terminal"));
        live_preflight(true, Some("live"), true).unwrap();
        assert_eq!(
            live_phrase("123ABC", &HardCaps::default()),
            "TRADE LIVE 123ABC"
        );
        assert_eq!(
            live_phrase("123ABC", &HardCaps::parse("order=300").unwrap()),
            "TRADE LIVE 123ABC WITH order=300,position=250,open_orders=5,daily_loss=100"
        );
    }

    #[test]
    fn live_refuses_before_reading_keys() {
        // No --live: refused at once, whatever the environment holds.
        let e = live(
            cfg(""),
            false,
            PathBuf::from("unused.toml"),
            None,
            Attend::Attended,
        )
        .unwrap_err();
        assert!(e.contains("--live"), "{e}");
    }

    #[test]
    fn paper_refuses_outside_paper_env() {
        // The test runner is not under scripts/paper-env.sh.
        if std::env::var("STRATWRIGHT_MODE").as_deref() == Ok("paper") {
            return;
        }
        let e = paper(cfg(""), PathBuf::from("unused.toml"), None).unwrap_err();
        assert!(e.contains("paper-env.sh"), "{e}");
    }
}

#[cfg(test)]
mod example_tests {
    use super::*;
    #[test]
    fn paper_examples_parse() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/paper");
        let mut n = 0;
        for e in std::fs::read_dir(&dir).unwrap() {
            let p = e.unwrap().path();
            if p.extension().is_some_and(|x| x == "toml") {
                let c = super::PaperConfig::parse(&std::fs::read_to_string(&p).unwrap())
                    .unwrap_or_else(|e| panic!("{}: {e}", p.display()));
                let e = super::build_engine(&c, 1).unwrap();
                // Every rule names a strategy the config builds.
                let names: Vec<String> = (0..)
                    .map_while(|i| {
                        e.strategy_name(stratwright_core::StrategyId(i))
                            .map(str::to_owned)
                    })
                    .collect();
                let none = stratwright_core::AccountSnapshot {
                    as_of: None,
                    cash: None,
                    equity: None,
                    last_equity: None,
                    buying_power: None,
                    options_buying_power: None,
                    maintenance_margin: None,
                    positions: vec![],
                    orders: vec![],
                    unmodelled: vec![],
                };
                stratwright_live::adopt::plan(&c.adopt, &none, e.instruments(), &names)
                    .unwrap_or_else(|e| panic!("{}: {e:?}", p.display()));
                n += 1;
            }
        }
        assert!(n > 0);
    }

    const SMA_ONLY: &str = r#"
journal = "runs/x.jsonl"
seed = 1
budget_usd = 1000

[[strategy]]
kind = "sma_cross"
symbol = "SPY"
fast = 5
slow = 20
weight = 0.1
"#;

    /// Seeds go to the strategies they name, by id or name, in id order; a
    /// name two strategies share must be given by id. The plan hands them
    /// to the session; an archived journal (its first start in its
    /// archive) refuses them.
    #[test]
    fn seeds_go_to_the_strategies_they_name_in_id_order() {
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("j.jsonl");
        let sma = "[[strategy]]\nkind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = 5\nslow = 20\nweight = 0.1\n";
        let text = format!(
            "journal = {journal:?}\nseed = 1\nbudget_usd = 1000\n\
             [[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n\
             {sma}{sma}"
        );
        let c = PaperConfig::parse(&text).unwrap();
        let engine = build_engine(&c, 1).unwrap();
        let ex = engine.strategy_name(StrategyId(0)).unwrap().to_owned();
        let m = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect()
        };
        let seeded = |id, state: &str| Seeded {
            strategy: StrategyId(id),
            state: state.into(),
        };
        assert_eq!(
            seeds_for(&engine, &m(&[("2", "b"), (&ex, "a")])),
            Ok(vec![seeded(0, "a"), seeded(2, "b")])
        );
        assert_eq!(
            seeds_for(&engine, &m(&[("sma5x20", "x")])),
            Err("seed state: 2 strategies are named \"sma5x20\": give its id".into())
        );
        for key in ["", "3", "70000", "-1", "1 "] {
            assert_eq!(
                seeds_for(&engine, &m(&[(key, "x")])),
                Err(format!("seed state: {key:?} names no strategy"))
            );
        }

        let state = engine_state(&c, 1);
        let p = plan(
            c.clone(),
            Mode::DryRun,
            None,
            Some(m(&[("1", &state)])),
            false,
        )
        .unwrap();
        assert_eq!(p.seeded, [seeded(1, &state)]);
        assert_eq!(p.lc.seed_state, p.seeded);
        assert!(!p.seeds_taken);
        let p = plan(c.clone(), Mode::DryRun, None, None, false).unwrap();
        assert!(p.seeded.is_empty() && p.lc.seed_state.is_empty());

        let link = journal::Record::Link {
            archive: "j.dry.1.jsonl".into(),
            sha256: "0".repeat(64),
            records: 9,
            part: 1,
            seed: 1,
            target: None,
        };
        let dry = dry_journal(&journal);
        std::fs::write(&dry, serde_json::to_string(&link).unwrap() + "\n").unwrap();
        std::fs::write(origin_path(&dry), &text).unwrap();
        assert_eq!(
            plan(c, Mode::DryRun, None, Some(m(&[("1", &state)])), false).err(),
            Some(format!(
                "refusing: {} has begun, and not from these states: a seeded state is only \
                 for a journal's first start",
                dry.display()
            ))
        );
    }

    /// Strategy `id`'s state as a fresh engine of `c` saves it.
    fn engine_state(c: &PaperConfig, id: u16) -> String {
        build_engine(c, 1).unwrap().snapshot().strategies()[usize::from(id)]
            .state
            .clone()
            .unwrap()
    }

    /// The textfile has every number and flag, every time as Unix seconds,
    /// and an object's under its name; no nulls, no other text.
    #[test]
    fn the_prom_text_has_numbers_flags_times_and_objects() {
        let v = serde_json::json!({
            "inputs": 12,
            "halted": false,
            "ratio": 0.5,
            "at": "2027-01-15T14:30:00Z",
            "note": "not a time",
            "missing": null,
            "list": [1, 2],
            "session": {
                "phase": "open",
                "open": true,
                "closes_at": "2027-01-15T21:00:00Z",
                "next_open": null,
                "deep": {"n": 3},
            },
        });
        let mut lines: Vec<String> = prom_text(&v).lines().map(str::to_owned).collect();
        lines.sort();
        assert_eq!(
            lines,
            [
                "stratwright_at_seconds 1800023400",
                "stratwright_halted 0",
                "stratwright_inputs 12",
                "stratwright_ratio 0.5",
                "stratwright_session_closes_at_seconds 1800046800",
                "stratwright_session_deep_n 3",
                "stratwright_session_open 1",
            ]
        );
        assert_eq!(prom_text(&serde_json::json!([1])), "");

        // Both files are replaced whole: written aside, then renamed.
        let dir = tempfile::tempdir().unwrap();
        let (status, prom) = (dir.path().join("j.status.json"), dir.path().join("j.prom"));
        std::fs::write(&prom, "old").unwrap();
        write_status(&status, &v);
        write_prom(&prom, &v);
        let back: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&status).unwrap()).unwrap();
        assert_eq!(back, v);
        assert_eq!(std::fs::read_to_string(&prom).unwrap(), prom_text(&v));
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            2,
            "no tmp left"
        );
    }

    /// The status page's session: open with its close, or closed with the
    /// next open; when the clock was read, and since when it fails.
    #[test]
    fn the_session_status_says_what_the_clock_said() {
        let t = |s: i64| Timestamp::from_secs(1_800_000_000 + s);
        let mut c = stratwright_alpaca::SessionClock::default();
        assert_eq!(
            session_status(&c),
            serde_json::json!({"phase": "closed", "open": false, "closes_at": null,
                               "next_open": null, "clock_at": null, "failing_since": null})
        );
        c.read(t(0), true, t(80_000), t(20_000));
        c.failed(t(60), "503");
        assert_eq!(
            session_status(&c),
            serde_json::json!({"phase": "open", "open": true,
                               "closes_at": t(20_000).to_string(),
                               "next_open": t(80_000).to_string(),
                               "clock_at": t(0).to_string(),
                               "failing_since": t(60).to_string()})
        );
        let prom = prom_text(&serde_json::json!({ "session": session_status(&c) }));
        assert!(prom.contains("stratwright_session_open 1\n"), "{prom}");
        assert!(
            prom.contains("stratwright_session_failing_since_seconds 1800000060\n"),
            "{prom}"
        );
        assert!(
            prom.contains("stratwright_session_clock_at_seconds 1800000000\n"),
            "{prom}"
        );
    }

    /// `check` numbers strategies as the engine does (exercisers, then
    /// tables) and names what each trades; it takes one kind of session.
    #[test]
    fn check_reports_strategies_in_id_order() {
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("j.jsonl");
        let text = format!(
            "journal = {journal:?}\nseed = 1\nbudget_usd = 1000\n\
             [[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n\
             [[exerciser]]\nsymbol = \"ETH/USD\"\nqty = \"0.001\"\nevery_minutes = 30\n\
             [[strategy]]\nkind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = 5\nslow = 20\nweight = 0.1\n\
             [[strategy]]\nkind = \"sma_cross\"\nsymbol = \"QQQ\"\nfast = 2\nslow = 9\nweight = 0.2\n"
        );
        let c = PaperConfig::parse(&text).unwrap();
        let out = check(c.clone(), Path::new("c.toml"), true, false, false, None).unwrap();
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines[0], "ok: a dry-run session of c.toml would start");
        assert_eq!(
            lines[1..5],
            [
                "strategy 0: exerciser on BTC/USD",
                "strategy 1: exerciser on ETH/USD",
                "strategy 2: sma_cross on SPY",
                "strategy 3: sma_cross on QQQ",
            ]
        );
        assert_eq!(
            check(c.clone(), Path::new("c.toml"), true, true, false, None).unwrap_err(),
            "refusing: --dry-run or --live, not both"
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

        // What the session would send first: on a new journal only the
        // caps record (its strategies are built from this file); on one
        // that began, every setting too, as absolute values.
        let p = plan(c.clone(), Mode::DryRun, None, None, false).unwrap();
        assert!(!p.existed);
        assert_eq!(p.startup, [caps_record(&p.caps)]);
        let dry = dry_journal(&journal);
        let start = stratwright_live::Record::Start {
            ts: Timestamp::from_secs(1_800_000_000),
            seed: 1,
            target: None,
            adopted: vec![],
            cash: None,
            seeded: vec![],
        };
        std::fs::write(&dry, serde_json::to_string(&start).unwrap() + "\n").unwrap();
        std::fs::write(origin_path(&dry), &text).unwrap();
        let p = plan(c.clone(), Mode::DryRun, None, None, false).unwrap();
        assert!(p.existed);
        let mut want = vec![caps_record(&p.caps)];
        want.extend(hot_settings(&p.cfg).unwrap());
        assert_eq!(want.len(), 6, "the limits, 2 exercisers, 2 tables");
        assert_eq!(p.startup, want);
        assert_eq!(p.changed, vec![], "the file it began with");
    }

    /// An unattended start: only `live`, never with seeded states, never a
    /// first start; under its consent it keeps the kill switch and journals
    /// a note after the caps record, and `check` says whose consent it is.
    #[test]
    fn an_unattended_live_start_is_planned_under_its_consent() {
        use crate::consent::{self, Consent};
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("j.jsonl");
        let text = format!(
            "journal = {journal:?}\nseed = 1\nbudget_usd = 1000\n\
             [[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n"
        );
        let c = PaperConfig::parse(&text).unwrap();
        let refused = |mode, seeds: Option<BTreeMap<String, String>>| {
            plan(c.clone(), mode, None, seeds, true).err().unwrap()
        };
        for mode in [Mode::Paper, Mode::DryRun] {
            assert_eq!(refused(mode, None), "refusing: --unattended is for `live`");
        }
        assert_eq!(
            refused(Mode::Live, Some(BTreeMap::new())),
            "refusing: --seed-state is for a journal's first start, which an unattended start never makes"
        );
        assert!(refused(Mode::Live, None).contains("never begins a journal"));
        let start = stratwright_live::Record::Start {
            ts: Timestamp::from_secs(1_800_000_000),
            seed: 5,
            target: None,
            adopted: vec![],
            cash: None,
            seeded: vec![],
        };
        std::fs::write(&journal, serde_json::to_string(&start).unwrap() + "\n").unwrap();
        std::fs::write(origin_path(&journal), &text).unwrap();
        let mine = Consent {
            account: "A1".into(),
            journal: consent::journal_key(&journal).unwrap(),
            journal_seed: consent::seed_hex(5),
            config: "/c.toml".into(),
            settings_sha256: "not this file's".into(),
            created_at: "T".into(),
            by: "ops".into(),
        };
        consent::write(&consent::consent_path(&journal), &mine).unwrap();
        let hot = hot_settings(&c).unwrap();
        let p = plan(c.clone(), Mode::Live, None, None, true).unwrap();
        let u = p.unattended.clone().unwrap();
        assert_eq!(u.consent, mine);
        assert!(p.lc.keep_kill_switch);
        let mut want = vec![caps_record(&p.caps), u.note()];
        want.extend(hot.clone());
        assert_eq!(p.startup, want);
        let p = plan(c.clone(), Mode::Live, None, None, false).unwrap();
        assert_eq!((p.lc.keep_kill_switch, p.unattended), (false, None));
        assert_eq!(p.startup.len(), 1 + hot.len());
        let out = check(c.clone(), Path::new("c.toml"), false, true, true, None).unwrap();
        assert!(
            out.starts_with("ok: a live session of c.toml would start\n"),
            "{out}"
        );
        assert!(
            out.ends_with(
                "unattended: consent of T by ops for account A1 (the start checks the account and the kill switch)\n"
            ),
            "{out}"
        );
        let out = check(c.clone(), Path::new("c.toml"), false, true, false, None).unwrap();
        assert!(!out.contains("unattended"), "{out}");
    }

    /// Attended, the phrase typed exactly (and, consenting, the consent
    /// written once it is); unattended, the consent's account, no phrase.
    #[test]
    fn a_live_start_is_confirmed_by_the_phrase_or_by_the_consent() {
        use crate::consent::{self, Consent, Unattended};
        let dir = tempfile::tempdir().unwrap();
        let j = dir.path().join("j.jsonl");
        let at = consent::consent_path(&j);
        let draft = Consent {
            account: String::new(),
            journal: consent::journal_key(&j).unwrap(),
            journal_seed: consent::seed_hex(5),
            config: "/c.toml".into(),
            settings_sha256: "h".into(),
            created_at: String::new(),
            by: "ops".into(),
        };
        let typed = |s: &'static str| move || Some(s.to_owned());
        let ok = |a, d: Option<&Consent>, line| {
            confirm_live(a, None, d, &HardCaps::default(), "A1", "100", typed(line))
        };
        assert_eq!(ok(Attend::Attended, None, "TRADE LIVE A1\n"), Ok(()));
        assert_eq!(
            ok(Attend::Attended, None, "TRADE LIVE A2\n"),
            Err("refusing: `TRADE LIVE A1` was not typed".into())
        );
        assert!(
            confirm_live(
                Attend::Attended,
                None,
                None,
                &HardCaps::default(),
                "A1",
                "1",
                || None
            )
            .is_err()
        );
        // Raised caps are typed too.
        let raised = HardCaps::parse("order=300,daily_loss=900").unwrap();
        let with = |line: &'static str| {
            confirm_live(
                Attend::Attended,
                None,
                None,
                &raised,
                "A1",
                "1",
                typed(line),
            )
        };
        assert!(with("TRADE LIVE A1").is_err());
        assert_eq!(
            with("TRADE LIVE A1 WITH order=300,position=250,open_orders=5,daily_loss=900\n"),
            Ok(())
        );
        assert!(ok(Attend::Consenting, Some(&draft), "trade live A1").is_err());
        assert!(!at.exists(), "no consent without the phrase");
        ok(Attend::Consenting, Some(&draft), "TRADE LIVE A1\r\n").unwrap();
        let c = consent::read(&at).unwrap();
        assert!(
            c.created_at.parse::<jiff::Timestamp>().is_ok(),
            "{}",
            c.created_at
        );
        assert_eq!(
            Consent {
                created_at: String::new(),
                ..c.clone()
            },
            Consent {
                account: "A1".into(),
                ..draft.clone()
            }
        );
        let u = Unattended {
            consent: c,
            taken: vec![],
        };
        let unattended = |u, account| {
            confirm_live(
                Attend::Unattended,
                u,
                None,
                &HardCaps::default(),
                account,
                "1",
                || -> Option<String> { panic!("no phrase is read") },
            )
        };
        assert_eq!(unattended(Some(&u), "A1"), Ok(()));
        assert_eq!(
            unattended(Some(&u), "B2"),
            Err("refusing: the keys reach account B2; the consent is for account A1".into())
        );
        assert!(unattended(None, "A1").is_err());
        // A consent that cannot be written refuses the start.
        let nowhere = Consent {
            journal: dir.path().join("missing/j.jsonl"),
            ..draft
        };
        let e = ok(Attend::Consenting, Some(&nowhere), "TRADE LIVE A1").unwrap_err();
        assert!(
            e.starts_with("refusing: the consent was not written: "),
            "{e}"
        );
    }

    /// Every start on an existing journal sends each table as its
    /// strategy's setting, after the exercisers', in the table's own types.
    #[test]
    fn strategy_tables_follow_the_exercisers_and_keep_their_types() {
        let text = format!(
            "{SMA_ONLY}\n[[strategy]]\nkind = \"sma_cross\"\nsymbol = \"QQQ\"\nfast = 2\nslow = 9\nweight = 0.25\n\n[[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n"
        );
        let c = PaperConfig::parse(&text).unwrap();
        let hot = hot_settings(&c).unwrap();
        let targets: Vec<_> = hot.iter().map(|h| h.target).collect();
        assert_eq!(
            targets,
            [
                None,
                Some(StrategyId(0)),
                Some(StrategyId(1)),
                Some(StrategyId(2))
            ]
        );
        let e = build_engine(&c, 1).unwrap();
        assert_eq!(e.strategy_name(StrategyId(1)), Some("sma5x20"));
        assert_eq!(e.strategy_name(StrategyId(2)), Some("sma2x9"));
        for (h, t) in hot[2..].iter().zip(&c.strategy) {
            assert_eq!(toml::from_str::<toml::Table>(&h.text).unwrap(), *t);
        }
        assert_eq!(
            hot[3].text,
            "fast = 2\nkind = \"sma_cross\"\nslow = 9\nsymbol = \"QQQ\"\nweight = 0.25\n"
        );
        // Integers, floats, dates and nested tables come back as written,
        // keys sorted at every depth.
        let t: toml::Table = toml::from_str(
            "n = 3\nkind = \"x\"\nrate = 0.0425\nskip = [2027-01-27, 2027-03-01]\nlegs = [{ z = 1, a = 2 }]\n[cap]\nlegs = 2\ndelta = 0.12\n",
        )
        .unwrap();
        let out = table_text(&t).unwrap();
        assert_eq!(
            out,
            "kind = \"x\"\nn = 3\nrate = 0.0425\nskip = [2027-01-27, 2027-03-01]\n\n[cap]\ndelta = 0.12\nlegs = 2\n\n[[legs]]\na = 2\nz = 1\n"
        );
        assert_eq!(toml::from_str::<toml::Table>(&out).unwrap(), t);
        let keys = |t: &toml::Table| t.keys().cloned().collect::<Vec<_>>();
        let s = sorted_table(&t);
        assert_eq!(keys(&s), ["cap", "kind", "legs", "n", "rate", "skip"]);
        assert_eq!(keys(s["cap"].as_table().unwrap()), ["delta", "legs"]);
        assert_eq!(keys(s["legs"][0].as_table().unwrap()), ["a", "z"]);
        // Moving lines or adding comments changes nothing on reload.
        let moved = PaperConfig::parse(
            &text.replace("fast = 5\nslow = 20", "slow = 20 # slower\nfast = 5"),
        )
        .unwrap();
        assert_eq!(reload_changes(&c, &moved), Ok(vec![]));
        // Only the table that changed is sent.
        let one = PaperConfig::parse(&text.replace("weight = 0.25", "weight = 0.3")).unwrap();
        let sent = reload_changes(&c, &one).unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].target, Some(StrategyId(2)));
        assert!(sent[0].text.contains("weight = 0.3\n"), "{}", sent[0].text);
    }

    /// A registry's check sees the whole config text before a session
    /// starts and before a reload is sent; an error refuses either.
    #[test]
    fn a_registry_check_refuses_a_start_or_a_reload() {
        let mut r = crate::registry::Registry::builtin();
        assert_eq!(r.check("anything"), Ok(()));
        assert_eq!(parse_checked(&r, SMA_ONLY), PaperConfig::parse(SMA_ONLY));
        r.with_check(|t| {
            if t.contains("slow = 30") {
                Err("slow must stay 20".into())
            } else {
                Ok(())
            }
        });
        assert_eq!(r.check(SMA_ONLY), Ok(()));
        assert_eq!(parse_checked(&r, SMA_ONLY), PaperConfig::parse(SMA_ONLY));
        assert_eq!(
            parse_checked(&r, &SMA_ONLY.replace("slow = 20", "slow = 30")).unwrap_err(),
            "config check: slow must stay 20"
        );
        // The check runs first: a text that would not parse either is
        // refused by it.
        assert_eq!(
            parse_checked(&r, "slow = 30").unwrap_err(),
            "config check: slow must stay 20"
        );
        // From a file, as a session reads its config.
        let dir = std::env::temp_dir().join(format!("sw-check-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (ok, refused) = (dir.join("ok.toml"), dir.join("refused.toml"));
        std::fs::write(&ok, SMA_ONLY).unwrap();
        std::fs::write(&refused, SMA_ONLY.replace("slow = 20", "slow = 30")).unwrap();
        assert_eq!(read_checked(&r, &ok), PaperConfig::parse(SMA_ONLY));
        assert_eq!(
            read_checked(&r, &refused).unwrap_err(),
            format!("{}: config check: slow must stay 20", refused.display())
        );
        assert!(
            read_checked(&r, &dir.join("missing.toml"))
                .unwrap_err()
                .starts_with(&format!("{}: ", dir.join("missing.toml").display()))
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn registry_strategies_run_on_their_own_and_take_their_table_on_reload() {
        let c = PaperConfig::parse(SMA_ONLY).unwrap();
        let e = build_engine(&c, 1).unwrap();
        let ids: Vec<_> = e.instruments().iter().map(|(_, i)| i.id.clone()).collect();
        assert_eq!(ids, vec![InstrumentId::equity("SPY")]);

        let bad = SMA_ONLY.replace("sma_cross", "nope");
        let err = build_engine(&PaperConfig::parse(&bad).unwrap(), 1).unwrap_err();
        assert!(err.contains("unknown strategy kind"), "{err}");

        // A changed value: the whole table, to its strategy, alone.
        let slower = PaperConfig::parse(&SMA_ONLY.replace("slow = 20", "slow = 30")).unwrap();
        assert_eq!(
            reload_changes(&c, &slower).unwrap(),
            vec![stratwright_core::ConfigChange {
                target: Some(StrategyId(0)),
                text: "fast = 5\nkind = \"sma_cross\"\nslow = 30\nsymbol = \"SPY\"\nweight = 0.1\n"
                    .into(),
            }]
        );
        assert_eq!(reload_changes(&c, &c.clone()).unwrap(), vec![]);
        // Still a restart: another kind, or another number of tables.
        let other = PaperConfig::parse(&bad).unwrap();
        assert_eq!(
            reload_changes(&c, &other).unwrap_err(),
            "restart needed: a [[strategy]] table's kind changed"
        );
        let two = PaperConfig::parse(&format!(
            "{SMA_ONLY}\n[[strategy]]\nkind = \"sma_cross\"\nsymbol = \"QQQ\"\nfast = 2\nslow = 9\nweight = 0.2\n"
        ))
        .unwrap();
        assert_eq!(
            reload_changes(&c, &two).unwrap_err(),
            "restart needed: the list of [[strategy]] tables changed"
        );
        // A table its factory would refuse at a journal's start is
        // refused on reload too.
        let broken = PaperConfig::parse(&SMA_ONLY.replace("slow = 20", "slow = 3")).unwrap();
        let err = reload_changes(&c, &broken).unwrap_err();
        assert_eq!(err, "[[strategy]] sma_cross: need 0 < fast < slow");
        assert_eq!(hot_settings(&broken).unwrap_err(), err);

        let none = "journal = \"x.jsonl\"\nseed = 1\nbudget_usd = 1000\n";
        assert!(
            PaperConfig::parse(none)
                .unwrap_err()
                .contains("no strategies")
        );
    }

    #[test]
    fn a_dry_run_keeps_its_own_journal() {
        assert_eq!(
            dry_journal(Path::new("runs/paper/soak.jsonl")),
            PathBuf::from("runs/paper/soak.dry.jsonl")
        );
        assert_eq!(
            origin_path(&dry_journal(Path::new("runs/a.jsonl"))),
            PathBuf::from("runs/a.dry.config0.toml")
        );
    }
}

/// `replay`'s checkpoint report and `--verify-checkpoints`.
#[cfg(test)]
mod checkpoint_tests {
    use stratwright_core::SymbolId;

    use super::*;

    macro_rules! dec {
        ($e:literal) => {
            stringify!($e).parse::<Decimal>().unwrap()
        };
    }

    fn cfg() -> PaperConfig {
        PaperConfig::parse(
            r#"
journal = "x.jsonl"
seed = 1
budget_usd = 1000
[[exerciser]]
symbol = "BTC/USD"
qty = "0.0001"
every_minutes = 30
"#,
        )
        .unwrap()
    }

    fn write_journal(path: &Path, records: &[journal::Record]) {
        let mut j = journal::Journal::open(path, None).unwrap();
        for r in records {
            j.write(r).unwrap();
        }
        j.sync().unwrap();
    }

    fn checkpoint_lines(records: &[journal::Record]) -> Vec<usize> {
        records
            .iter()
            .enumerate()
            .filter(|(_, r)| matches!(r, journal::Record::Checkpoint { .. }))
            .map(|(i, _)| i)
            .collect()
    }

    #[test]
    fn replay_tells_reworded_engine_logs_from_other_commands() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = cfg();
        c.journal = dir.path().join("j.jsonl");
        let ts = Timestamp::from_secs(1_790_000_000);
        let mut e = build_engine(&c, 5).unwrap();
        let mut start = e.start(ts).unwrap().to_vec();
        let mut write = |extra: stratwright_core::Command| {
            let _ = std::fs::remove_file(&c.journal);
            start.push(extra);
            write_journal(
                &c.journal,
                &[
                    journal::Record::Start {
                        ts,
                        seed: 5,
                        target: Some(journal::build_target()),
                        adopted: vec![],
                        cash: None,
                        seeded: vec![],
                    },
                    journal::Record::Out {
                        cmds: start.clone(),
                    },
                ],
            );
            replay(&c, false).unwrap()
        };
        let line = |strategy| stratwright_core::Command::Log {
            strategy,
            level: stratwright_core::LogLevel::Info,
            msg: "as another version put it".into(),
        };
        let out = write(line(None));
        assert!(
            out.contains("commands identical, but for the wording of the engine's own log lines (first at record 0:"),
            "{out}"
        );
        let out = write(line(Some(stratwright_core::StrategyId(0))));
        assert!(out.contains("MISMATCH at record 0"), "{out}");
    }

    #[test]
    fn replay_reports_checkpoints_and_what_verifying_them_finds() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = cfg();
        c.journal = dir.path().join("j.jsonl");
        let ts = Timestamp::from_secs(1_790_000_000);
        let mut e = build_engine(&c, 5).unwrap();
        let mut records = vec![journal::Record::Start {
            ts,
            seed: 5,
            target: Some(journal::build_target()),
            adopted: vec![],
            cash: None,
            seeded: vec![],
        }];
        let cmds = e.start(ts).unwrap().to_vec();
        records.push(journal::Record::Out { cmds });
        let state = serde_json::to_string(&e.snapshot()).unwrap();
        records.push(journal::Record::Checkpoint {
            ts,
            hash: journal::state_hash(&state),
            state: state.clone(),
        });
        let at = records.len() - 1;
        records.push(journal::Record::Stop { ts });
        let cmds = e.stop(ts).unwrap().to_vec();
        if !cmds.is_empty() {
            records.push(journal::Record::Out { cmds });
        }
        write_journal(&c.journal, &records);

        let out = replay(&c, false).unwrap();
        assert!(out.contains("commands identical"), "{out}");
        assert!(
            out.contains("checkpoints: 1, each the replayed state\n"),
            "{out}"
        );
        assert!(!out.contains("restored from"), "{out}");
        let out = replay(&c, true).unwrap();
        assert!(
            out.contains("restored from each of 1 checkpoints: same commands, same end state\n"),
            "{out}"
        );

        // Written by a build whose strategies saved nothing: verifying it
        // says it does not restore.
        let unsaved = unsaved(&state);
        records[at] = journal::Record::Checkpoint {
            ts,
            hash: journal::state_hash(&unsaved),
            state: unsaved,
        };
        std::fs::remove_file(&c.journal).unwrap();
        write_journal(&c.journal, &records);
        let out = replay(&c, true).unwrap();
        assert!(
            out.contains(&format!(
                "restored from 1 checkpoints, 1 FAILED:\n  record {at}: replay: checkpoint record {at}: strategies saved no state: "
            )),
            "{out}"
        );

        // Its hash damaged: the replay says so.
        if let journal::Record::Checkpoint { hash, .. } = &mut records[at] {
            *hash = "0".repeat(64);
        }
        std::fs::remove_file(&c.journal).unwrap();
        write_journal(&c.journal, &records);
        let out = replay(&c, false).unwrap();
        assert!(
            out.contains(&format!(
                "checkpoints: 1; MISMATCH at record {at}: not the replayed state\n"
            )),
            "{out}"
        );

        // No checkpoints: nothing said of them, nothing to verify.
        records.remove(at);
        std::fs::remove_file(&c.journal).unwrap();
        write_journal(&c.journal, &records);
        let out = replay(&c, true).unwrap();
        assert!(!out.lines().any(|l| l.starts_with("checkpoints:")), "{out}");
        assert!(
            out.contains("restored from each of 0 checkpoints: same commands, same end state\n"),
            "{out}"
        );
    }

    /// A built-in strategy saves its state, so a journal of one, mid-cycle
    /// at its checkpoint, archives: the cut verifies, and replay, decisions
    /// and the shadow report read on through the archive.
    #[test]
    fn a_built_in_strategys_journal_archives() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = cfg();
        c.journal = dir.path().join("j.jsonl");
        let t = |s: i64| Timestamp::from_secs(1_790_000_000 + s);
        let mut e = build_engine(&c, 5).unwrap();
        let mut records = vec![journal::Record::Start {
            ts: t(0),
            seed: 5,
            target: Some(journal::build_target()),
            adopted: vec![],
            cash: None,
            seeded: vec![],
        }];
        let cmds = e.start(t(0)).unwrap().to_vec();
        records.push(journal::Record::Out { cmds });
        let sym = e
            .instruments()
            .lookup(&stratwright_core::InstrumentId::crypto("BTC", "USD"))
            .unwrap();
        let feed = |e: &mut Engine, records: &mut Vec<journal::Record>, ts, input| {
            let cmds = journal::apply(e, ts, &input).unwrap();
            records.push(journal::Record::In { ts, input });
            if !cmds.is_empty() {
                records.push(journal::Record::Out { cmds });
            }
        };
        let quote = |bid: f64| {
            journal::Input::Quote(stratwright_core::Quote {
                sym,
                bid,
                ask: bid + 1.0,
                bid_size: 1.0,
                ask_size: 1.0,
            })
        };
        feed(&mut e, &mut records, t(10), quote(60_000.0));
        // The first cycle rests a buy: mid-cycle at the checkpoint.
        feed(&mut e, &mut records, t(40), journal::Input::Advance);
        assert!(e.orders().count() == 1, "a resting order");
        records.push(journal::checkpoint(&e, t(40)).expect("it saves"));
        feed(&mut e, &mut records, t(50), quote(60_010.0));
        feed(&mut e, &mut records, t(80), journal::Input::Advance);
        records.push(journal::Record::Stop { ts: t(81) });
        let cmds = e.stop(t(81)).unwrap().to_vec();
        if !cmds.is_empty() {
            records.push(journal::Record::Out { cmds });
        }
        write_journal(&c.journal, &records);
        let (rows, gap) = (decisions(&c).unwrap(), shadow_of(&c).unwrap());

        let out = archive(&c).unwrap();
        assert!(
            out.contains("archived to") && out.contains("now begins at that checkpoint"),
            "{out}"
        );
        assert!(dir.path().join("j.1.jsonl").exists());
        let out = replay(&c, false).unwrap();
        assert!(
            out.starts_with("1 archives, each as its link says; "),
            "{out}"
        );
        assert!(out.contains("commands identical"), "{out}");
        assert_eq!(decisions(&c).unwrap(), rows);
        assert_eq!(shadow_of(&c).unwrap(), gap);
    }

    /// `state` as a build whose strategies save nothing would write it.
    fn unsaved(state: &str) -> String {
        let mut v: serde_json::Value = serde_json::from_str(state).unwrap();
        for s in v["strategies"].as_array_mut().unwrap() {
            s["state"] = serde_json::Value::Null;
        }
        let snap: stratwright_engine::EngineSnapshot = serde_json::from_value(v).unwrap();
        assert_eq!(snap.unrestorable().count(), 1);
        serde_json::to_string(&snap).unwrap()
    }

    fn shadow_of(c: &PaperConfig) -> Result<String, String> {
        shadow_on(c, None)
    }

    fn shadow_on(c: &PaperConfig, day: Option<(Timestamp, Timestamp)>) -> Result<String, String> {
        shadow(
            c,
            Box::new(stratwright_sim::models::QuoteTouch),
            Box::new(stratwright_sim::models::FixedLatency(
                std::time::Duration::from_millis(50),
            )),
            day,
        )
    }

    /// `shadow --day` keeps the orders sent from the day's start, up to but
    /// not at its end, and says so in the title.
    #[test]
    fn a_shadow_day_takes_the_orders_sent_within_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = cfg();
        c.journal = dir.path().join("j.jsonl");
        let t = |s: i64| Timestamp::from_secs(1_790_000_000 + s);
        let mut e = build_engine(&c, 5).unwrap();
        let mut records = vec![journal::Record::Start {
            ts: t(0),
            seed: 5,
            target: Some(journal::build_target()),
            adopted: vec![],
            cash: None,
            seeded: vec![],
        }];
        let cmds = e.start(t(0)).unwrap().to_vec();
        records.push(journal::Record::Out { cmds });
        let sym = e
            .instruments()
            .lookup(&stratwright_core::InstrumentId::crypto("BTC", "USD"))
            .unwrap();
        for (ts, input) in [
            (
                t(10),
                journal::Input::Quote(stratwright_core::Quote {
                    sym,
                    bid: 60_000.0,
                    ask: 60_001.0,
                    bid_size: 1.0,
                    ask_size: 1.0,
                }),
            ),
            (t(40), journal::Input::Advance),
        ] {
            let cmds = journal::apply(&mut e, ts, &input).unwrap();
            records.push(journal::Record::In { ts, input });
            if !cmds.is_empty() {
                records.push(journal::Record::Out { cmds });
            }
        }
        write_journal(&c.journal, &records);
        let sent = stratwright_parity::shadow(
            &records,
            e.instruments().clone(),
            stratwright_alpaca::capabilities(),
            Box::new(stratwright_sim::models::QuoteTouch),
            Box::new(stratwright_sim::models::FixedLatency(
                std::time::Duration::from_millis(50),
            )),
        )
        .pairs
        .iter()
        .map(|p| p.sent)
        .collect::<Vec<_>>();
        let [at] = sent[..] else {
            panic!("one order: {sent:?}")
        };
        let body = |r: String| r.split_once('\n').unwrap().1.to_owned();
        let all = shadow_of(&c).unwrap();
        let none = shadow_on(&c, Some((t(-100), t(-50)))).unwrap();
        assert_ne!(
            body(all.clone()),
            body(none.clone()),
            "an order to leave out"
        );
        let ns = std::time::Duration::from_nanos(1);
        for (a, b, kept) in [
            (at, at.saturating_add(ns), true),
            (t(-100), at, false),
            (at.saturating_add(ns), t(100), false),
            (t(-100), t(100), true),
        ] {
            let r = shadow_on(&c, Some((a, b))).unwrap();
            assert!(
                r.starts_with(&format!(
                    "# Shadow gap: {}, orders sent {a} to {b}\n",
                    c.journal.display()
                )),
                "{r}"
            );
            let want = if kept { &all } else { &none };
            assert_eq!(body(r), body(want.clone()), "{a} to {b}");
        }
    }

    #[test]
    fn archiving_refuses_what_this_build_cannot_resume_and_every_reader_follows_the_chain() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = cfg();
        c.journal = dir.path().join("j.jsonl");
        let ts = Timestamp::from_secs(1_790_000_000);
        let mut e = build_engine(&c, 5).unwrap();
        let mut records = vec![journal::Record::Start {
            ts,
            seed: 5,
            target: Some(journal::build_target()),
            adopted: vec![],
            cash: None,
            seeded: vec![],
        }];
        let cmds = e.start(ts).unwrap().to_vec();
        records.push(journal::Record::Out { cmds });
        // Written by a build whose strategies saved nothing: a checkpoint
        // no build restores.
        let state = unsaved(&serde_json::to_string(&e.snapshot()).unwrap());
        records.push(journal::Record::Checkpoint {
            ts,
            hash: journal::state_hash(&state),
            state,
        });
        records.push(journal::Record::Stop { ts });
        let cmds = e.stop(ts).unwrap().to_vec();
        if !cmds.is_empty() {
            records.push(journal::Record::Out { cmds });
        }
        write_journal(&c.journal, &records);
        let before = std::fs::read(&c.journal).unwrap();
        let (rows, gap) = (decisions(&c).unwrap(), shadow_of(&c).unwrap());

        let err = archive(&c).unwrap_err();
        assert!(
            err.contains("not archived")
                && err.contains("record 2")
                && err.contains("does not restore"),
            "{err}"
        );
        assert_eq!(std::fs::read(&c.journal).unwrap(), before);
        assert!(!dir.path().join("j.1.jsonl").exists());

        // Archived all the same: replay, decisions and the shadow report
        // read the whole history, as before.
        let plan = stratwright_live::archive::plan(&c.journal).unwrap();
        stratwright_live::archive::archive(&c.journal, &plan).unwrap();
        assert_eq!(journal::read(&c.journal).unwrap().len(), records.len() - 1);
        let out = replay(&c, false).unwrap();
        assert!(
            out.starts_with("1 archives, each as its link says; "),
            "{out}"
        );
        assert!(out.contains("commands identical"), "{out}");
        assert_eq!(decisions(&c).unwrap(), rows);
        assert_eq!(shadow_of(&c).unwrap(), gap);
        // No archive: nothing said of archives.
        assert!(
            !replay(&cfg_at(&dir, &records), false)
                .unwrap()
                .contains("archives")
        );

        // Its archive altered: each refuses, naming it.
        std::fs::write(dir.path().join("j.1.jsonl"), "{}\n").unwrap();
        for err in [
            replay(&c, false).unwrap_err(),
            decisions(&c).unwrap_err(),
            shadow_of(&c).unwrap_err(),
        ] {
            assert!(
                err.contains("j.1.jsonl") && err.contains("altered"),
                "{err}"
            );
        }
    }

    /// `cfg()` with a fresh journal of `records` in `dir`.
    fn cfg_at(dir: &tempfile::TempDir, records: &[journal::Record]) -> PaperConfig {
        let mut c = cfg();
        c.journal = dir.path().join("whole.jsonl");
        write_journal(&c.journal, records);
        c
    }

    /// Counts bars; buys on every third. Its count is its state; `leaks`
    /// loses one on load.
    struct Counting {
        bars: u64,
        leaks: bool,
    }

    impl stratwright_engine::Strategy for Counting {
        fn name(&self) -> &str {
            "counting"
        }
        fn on_start(&mut self, ctx: &mut stratwright_engine::Ctx<'_>) {
            ctx.subscribe(SymbolId(0));
        }
        fn on_event(
            &mut self,
            ev: &stratwright_core::Event,
            ctx: &mut stratwright_engine::Ctx<'_>,
        ) {
            if let EventKind::Bar(_) = ev.kind {
                self.bars += 1;
                if self.bars.is_multiple_of(3) {
                    ctx.submit(stratwright_core::OrderIntent {
                        sym: SymbolId(0),
                        side: stratwright_core::Side::Buy,
                        qty: stratwright_core::Qty(dec!(1)),
                        kind: stratwright_core::OrderKind::Market,
                        tif: stratwright_core::TimeInForce::Day,
                        extended_hours: false,
                        position_intent: None,
                    });
                }
            }
        }
        fn save(&self) -> Option<String> {
            Some(self.bars.to_string())
        }
        fn load(&mut self, state: &str) {
            self.bars = state.parse::<u64>().unwrap() - u64::from(self.leaks);
        }
    }

    fn counting(leaks: bool) -> Engine {
        let mut inst = Instruments::new();
        inst.intern(Instrument::with_defaults(
            stratwright_core::InstrumentId::equity("SPY"),
        ));
        let mut ec = EngineConfig::new(
            stratwright_core::VenueCapabilities::permissive(),
            Money(dec!(100000)),
        );
        ec.seed = 9;
        let mut e = Engine::new(ec, inst);
        e.add_strategy(Box::new(Counting { bars: 0, leaks }))
            .unwrap();
        e
    }

    #[test]
    fn verifying_checkpoints_restores_from_each_and_names_what_differs() {
        let t = |s: i64| Timestamp::from_secs(1_790_000_000 + s);
        let mut e = counting(false);
        let mut records = vec![journal::Record::Start {
            ts: t(0),
            seed: 9,
            target: Some(journal::build_target()),
            adopted: vec![],
            cash: None,
            seeded: vec![],
        }];
        let cmds = e.start(t(0)).unwrap().to_vec();
        records.push(journal::Record::Out { cmds });
        for i in 1..=12 {
            let input = journal::Input::Bar(stratwright_core::Bar {
                sym: SymbolId(0),
                span_secs: 60,
                open: 500.0,
                high: 501.0,
                low: 499.0,
                close: 500.0 + i as f64,
                volume: 100.0,
            });
            records.push(journal::Record::In {
                ts: t(i),
                input: input.clone(),
            });
            let cmds = journal::apply(&mut e, t(i), &input).unwrap();
            if !cmds.is_empty() {
                records.push(journal::Record::Out { cmds });
            }
            if i % 4 == 0 {
                records.push(journal::checkpoint(&e, t(i)).unwrap());
            }
        }
        let at = checkpoint_lines(&records);
        assert_eq!(at.len(), 3);
        let end = e.snapshot();
        let ok = verify_checkpoints(&records, 9, &end, || Ok(counting(false))).unwrap();
        assert_eq!(
            ok,
            "restored from each of 3 checkpoints: same commands, same end state\n"
        );
        // A strategy that loses state on load: caught at each checkpoint.
        let leaky = verify_checkpoints(&records, 9, &end, || Ok(counting(true))).unwrap();
        assert!(
            leaky.starts_with("restored from 3 checkpoints, 3 FAILED:\n"),
            "{leaky}"
        );
        for i in &at {
            assert!(leaky.contains(&format!("record {i}: ")), "{leaky}");
        }
        // The replay from the start ended elsewhere.
        let other = counting(false).snapshot();
        let elsewhere = verify_checkpoints(&records, 9, &other, || Ok(counting(false))).unwrap();
        assert_eq!(
            elsewhere.matches(": ends in another state").count(),
            3,
            "{elsewhere}"
        );
        assert!(verify_checkpoints(&records, 9, &end, || Err("no engine".into())).is_err());
    }
}
