//! A paper-trading exerciser: walks every order path on a schedule, with
//! tiny sizes, so a soak shows the runtime and the venue agreeing on each.
//! Not a trading strategy.
//!
//! Each cycle, one step apart:
//! 1. rest a limit buy `away` below the bid;
//! 2. replace it (fresh id) halfway to the bid;
//! 3. cancel whatever is still open;
//! 4. buy with a marketable limit just above the ask;
//! 5. sell everything held with a marketable limit just below the bid.
//!
//! Equities only cycle while the session is open, and not in its last ten
//! minutes.

use std::time::Duration;

use rust_decimal::{Decimal, RoundingStrategy};
use stratwright_core::{
    AssetClass, Event, EventKind, InstrumentId, LogLevel, OrderIntent, OrderKind, Price, Qty,
    SessionPhase, Side, SymbolId, TimeInForce, Timestamp,
};
use stratwright_engine::{Ctx, Strategy};

#[derive(Debug, Clone)]
pub struct ExerciserConfig {
    pub instrument: InstrumentId,
    pub qty: Decimal,
    /// Time between cycle starts.
    pub every: Duration,
    /// Time between steps within a cycle.
    pub step: Duration,
    /// How far below the bid the resting order sits (0.02 = 2%).
    pub away: Decimal,
    /// Price increment; prices are rounded onto it (away from the touch).
    pub tick: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Idle,
    Resting,
    Replaced,
    Canceled,
    Bought,
}

const CYCLE: u64 = 1;
const STEP: u64 = 2;

#[derive(Debug)]
pub struct Exerciser {
    cfg: ExerciserConfig,
    name: String,
    sym: Option<SymbolId>,
    phase: Phase,
    session_open: bool,
    closes_at: Option<Timestamp>,
    pub cycles: u64,
}

impl Exerciser {
    /// A hot reload: `qty`, `every_minutes`, `step_seconds`, `away`. All
    /// or nothing; takes effect from the next order or cycle. The
    /// instrument and tick are fixed for the run.
    fn reconfigure(&mut self, c: &stratwright_core::ConfigChange, ctx: &mut Ctx<'_>) {
        let parsed = (|| -> Result<ExerciserConfig, String> {
            let mut n = self.cfg.clone();
            let num = |k: &str, v: &str| {
                v.parse::<Decimal>()
                    .map_err(|_| format!("{k}: not a number: {v}"))
            };
            for (k, v) in c.pairs()? {
                match k {
                    "qty" => n.qty = num(k, v)?,
                    "every_minutes" => {
                        let m: u64 = v
                            .parse()
                            .map_err(|_| format!("{k}: not whole minutes: {v}"))?;
                        n.every = Duration::from_secs(m * 60);
                    }
                    "step_seconds" => {
                        let s: u64 = v
                            .parse()
                            .map_err(|_| format!("{k}: not whole seconds: {v}"))?;
                        n.step = Duration::from_secs(s);
                    }
                    "away" => n.away = num(k, v)?,
                    other => return Err(format!("{other} cannot change while running")),
                }
            }
            if n.qty <= Decimal::ZERO {
                return Err("qty must be positive".into());
            }
            if n.every < Duration::from_secs(60) || n.step < Duration::from_secs(5) {
                return Err("every_minutes must be ≥ 1 and step_seconds ≥ 5".into());
            }
            if n.away <= Decimal::ZERO || n.away >= Decimal::new(5, 1) {
                return Err("away must be between 0 and 0.5".into());
            }
            Ok(n)
        })();
        match parsed {
            Ok(n) => {
                ctx.log(
                    LogLevel::Info,
                    format!(
                        "reconfigured: qty {} every {}s step {}s away {}",
                        n.qty,
                        n.every.as_secs(),
                        n.step.as_secs(),
                        n.away
                    ),
                );
                self.cfg = n;
            }
            Err(e) => ctx.log(LogLevel::Warn, format!("config change refused: {e}")),
        }
    }

    pub fn new(cfg: ExerciserConfig) -> Self {
        let name = format!("exerciser-{}", cfg.instrument).replace('/', "");
        Self {
            cfg,
            name,
            sym: None,
            phase: Phase::Idle,
            session_open: false,
            closes_at: None,
            cycles: 0,
        }
    }

    fn class(&self) -> AssetClass {
        self.cfg.instrument.asset_class()
    }

    fn tif(&self) -> TimeInForce {
        match self.class() {
            AssetClass::Crypto => TimeInForce::Gtc,
            _ => TimeInForce::Day,
        }
    }

    fn px(&self, x: Decimal, up: bool) -> Option<Price> {
        let t = self.cfg.tick;
        let r = if up {
            RoundingStrategy::ToPositiveInfinity
        } else {
            RoundingStrategy::ToNegativeInfinity
        };
        let p = if t > Decimal::ZERO {
            (x / t).round_dp_with_strategy(0, r) * t
        } else {
            x.round_dp_with_strategy(2, r)
        };
        (p > Decimal::ZERO).then_some(Price(p.normalize()))
    }

    fn may_trade(&self, now: Timestamp) -> bool {
        match self.class() {
            AssetClass::Crypto => true,
            _ => {
                self.session_open
                    && self
                        .closes_at
                        .is_none_or(|c| now.saturating_add(Duration::from_secs(600)) < c)
            }
        }
    }

    fn limit(&self, sym: SymbolId, side: Side, qty: Decimal, px: Price) -> OrderIntent {
        OrderIntent {
            sym,
            side,
            qty: Qty(qty),
            kind: OrderKind::Limit { limit: px },
            tif: self.tif(),
            extended_hours: false,
            position_intent: None,
        }
    }

    fn cancel_mine(&self, ctx: &mut Ctx<'_>) {
        let open: Vec<_> = ctx.open_orders().map(|o| o.cid).collect();
        for c in open {
            ctx.cancel(c);
        }
    }

    fn step(&mut self, ctx: &mut Ctx<'_>) {
        let Some(sym) = self.sym else { return };
        let quote = ctx.quote(sym).copied().filter(|q| q.is_two_sided());
        let (bid, ask) = match quote {
            Some(q) => (
                Price::from_f64(q.bid).map(|p| p.0),
                Price::from_f64(q.ask).map(|p| p.0),
            ),
            None => (None, None),
        };
        let held = ctx.portfolio().qty(sym).0;
        let next = match self.phase {
            Phase::Idle => {
                if !self.may_trade(ctx.now()) || ctx.open_orders().next().is_some() {
                    None
                } else if let Some(px) =
                    bid.and_then(|b| self.px(b * (Decimal::ONE - self.cfg.away), false))
                {
                    self.cycles += 1;
                    ctx.log(
                        LogLevel::Info,
                        format!("cycle {}: rest at {}", self.cycles, px.0),
                    );
                    ctx.submit(self.limit(sym, Side::Buy, self.cfg.qty, px));
                    Some(Phase::Resting)
                } else {
                    None
                }
            }
            Phase::Resting => {
                let half = self.cfg.away / Decimal::TWO;
                let rest: Vec<_> = ctx.open_orders().map(|o| o.cid).collect();
                if let (Some(c), Some(px)) = (
                    rest.first(),
                    bid.and_then(|b| self.px(b * (Decimal::ONE - half), false)),
                ) {
                    ctx.replace(*c, Qty(self.cfg.qty), OrderKind::Limit { limit: px });
                }
                Some(Phase::Replaced)
            }
            Phase::Replaced => {
                self.cancel_mine(ctx);
                Some(Phase::Canceled)
            }
            Phase::Canceled => {
                let up = Decimal::new(3, 3);
                if self.may_trade(ctx.now())
                    && let Some(px) = ask.and_then(|a| self.px(a * (Decimal::ONE + up), true))
                {
                    ctx.submit(self.limit(sym, Side::Buy, self.cfg.qty, px));
                }
                Some(Phase::Bought)
            }
            Phase::Bought => {
                self.cancel_mine(ctx);
                let down = Decimal::new(3, 3);
                if held > Decimal::ZERO
                    && let Some(px) = bid.and_then(|b| self.px(b * (Decimal::ONE - down), false))
                {
                    ctx.submit(self.limit(sym, Side::Sell, held, px));
                }
                None
            }
        };
        match next {
            Some(p) => {
                self.phase = p;
                ctx.schedule(ctx.now().saturating_add(self.cfg.step), STEP);
            }
            None => {
                self.phase = Phase::Idle;
                ctx.schedule(ctx.now().saturating_add(self.cfg.every), CYCLE);
            }
        }
    }
}

/// What [`Exerciser`] saves: where it is in its cycle, what it knows of the
/// session, and the settings a reload may have changed (the instrument and
/// tick are fixed for a run).
#[derive(serde::Serialize, serde::Deserialize)]
struct Saved {
    /// The format, for a later build to read this one's.
    v: u32,
    sym: Option<SymbolId>,
    phase: Phase,
    session_open: bool,
    closes_at: Option<Timestamp>,
    cycles: u64,
    qty: String,
    every: Duration,
    step: Duration,
    away: String,
}

impl Strategy for Exerciser {
    fn name(&self) -> &str {
        &self.name
    }

    fn save(&self) -> Option<String> {
        serde_json::to_string(&Saved {
            v: 1,
            sym: self.sym,
            phase: self.phase,
            session_open: self.session_open,
            closes_at: self.closes_at,
            cycles: self.cycles,
            qty: self.cfg.qty.to_string(),
            every: self.cfg.every,
            step: self.cfg.step,
            away: self.cfg.away.to_string(),
        })
        .ok()
    }

    /// # Panics
    ///
    /// On text [`save`](Strategy::save) did not write: the restore fails
    /// rather than carry on mid-cycle without knowing it.
    fn load(&mut self, state: &str) {
        let bad = |e: &dyn std::fmt::Display| -> ! {
            panic!("{}: saved state does not read: {e}", self.name)
        };
        let s: Saved = serde_json::from_str(state).unwrap_or_else(|e| bad(&e));
        assert_eq!(
            s.v, 1,
            "{}: saved state format {} is unknown",
            self.name, s.v
        );
        self.cfg.qty = s.qty.parse().unwrap_or_else(|e| bad(&e));
        self.cfg.away = s.away.parse().unwrap_or_else(|e| bad(&e));
        self.cfg.every = s.every;
        self.cfg.step = s.step;
        self.sym = s.sym;
        self.phase = s.phase;
        self.session_open = s.session_open;
        self.closes_at = s.closes_at;
        self.cycles = s.cycles;
    }

    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        self.sym = ctx.lookup(&self.cfg.instrument);
        let Some(sym) = self.sym else {
            ctx.log(
                LogLevel::Error,
                format!("{} is not registered", self.cfg.instrument),
            );
            return;
        };
        ctx.subscribe(sym);
        // First cycle once quotes have had time to arrive.
        ctx.schedule(ctx.now().saturating_add(Duration::from_secs(30)), CYCLE);
    }

    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        match &ev.kind {
            EventKind::Session(s) => match s.phase {
                SessionPhase::Open => {
                    self.session_open = true;
                    self.closes_at = s.closes_at;
                }
                SessionPhase::Close => self.session_open = false,
                SessionPhase::PreOpen => {}
            },
            EventKind::Timer(t) if t.timer.tag == CYCLE || t.timer.tag == STEP => self.step(ctx),
            EventKind::Config(c) => self.reconfigure(c, ctx),
            _ => {}
        }
    }
}
