//! The engine's whole decision state between two steps: what a checkpoint
//! holds, and what [`Engine::restore`] rebuilds.
//!
//! Every field a decision can read is here: the books, every order ever
//! seen, the instruments (runtime-registered contracts included), the
//! market cache, pending timers, subscriptions and data requests, the id
//! generator's position, the halt, the risk limits as config changes left
//! them, and each strategy's own [`Strategy::save`](crate::Strategy::save)
//! state. What is left out is configuration
//! ([`EngineConfig`](crate::EngineConfig) builds it again) and what is
//! derived (indexes, rebuilt on restore).

use std::{collections::BTreeSet, fmt};

use indexmap::{IndexMap, IndexSet};
use rand_chacha::ChaCha8Rng;
use rand_core::SeedableRng;
use rust_decimal::Decimal;
use stratwright_core::{
    InstrumentId, Instruments, Ledger, Order, RequestId, StrategyId, SymbolId, Timer, Timestamp,
};

use crate::{
    Engine, HaltKind, MarketCache, RiskLimits, Stats,
    engine::{Book, VenuePositions},
};

/// (instrument, quantity) pairs: a map keyed by instrument, as JSON can
/// hold it.
type Pairs = Vec<(InstrumentId, Decimal)>;

/// One strategy's part of a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct StrategyState {
    /// [`Strategy::name`](crate::Strategy::name), checked on restore.
    pub name: String,
    /// [`Strategy::save`](crate::Strategy::save)'s answer: `None` when the strategy cannot be
    /// restored from a snapshot.
    pub state: Option<String>,
}

/// The engine's state between two steps. See the module docs.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EngineSnapshot {
    seed: u64,
    /// The id generator's position in its stream, in decimal (a `u128`).
    rng_word_pos: String,
    next_timer: u64,
    next_req: u64,
    now: Timestamp,
    started: bool,
    strategies: Vec<StrategyState>,
    instruments: Instruments,
    ledger: Ledger,
    strategy_ledgers: Vec<Ledger>,
    conflicted: BTreeSet<SymbolId>,
    /// The latest `Account` reply's positions and this engine's fills
    /// since, as (instrument, quantity) pairs.
    venue_positions: Option<(Pairs, Pairs)>,
    /// Every order ever seen, oldest first.
    orders: Vec<Order>,
    cache: MarketCache,
    subs: Vec<BTreeSet<SymbolId>>,
    subscribed: BTreeSet<SymbolId>,
    timers: Vec<(Timestamp, Timer)>,
    requests: Vec<(RequestId, StrategyId)>,
    halted: Option<(HaltKind, String)>,
    risk: RiskLimits,
    stats: Stats,
    applied_expiries: BTreeSet<String>,
}

impl EngineSnapshot {
    /// Engine time when it was taken.
    pub fn now(&self) -> Timestamp {
        self.now
    }

    /// Whether the engine was mid-session (started, not stopped).
    pub fn started(&self) -> bool {
        self.started
    }

    pub fn strategies(&self) -> &[StrategyState] {
        &self.strategies
    }

    /// The strategies whose [`Strategy::save`](crate::Strategy::save)
    /// returned `None`: while there are any, the snapshot cannot be
    /// restored.
    pub fn unrestorable(&self) -> impl Iterator<Item = &str> {
        self.strategies
            .iter()
            .filter(|s| s.state.is_none())
            .map(|s| s.name.as_str())
    }
}

/// Why [`Engine::restore`] refused a snapshot. The engine is unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreError {
    /// Only a freshly built engine, never started or stepped, takes one.
    NotFresh,
    /// The engine was built with another id seed.
    Seed { engine: u64, snapshot: u64 },
    /// The engine's strategies are not the snapshot's, by name and order.
    Strategies {
        engine: Vec<String>,
        snapshot: Vec<String>,
    },
    /// These strategies saved no state.
    Unrestorable(Vec<String>),
    /// The snapshot does not hold together (an index out of range, a
    /// stream position that does not parse).
    Invalid(String),
}

impl fmt::Display for RestoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFresh => f.write_str("only a freshly built engine can be restored"),
            Self::Seed { engine, snapshot } => {
                write!(f, "engine seed {engine}, snapshot seed {snapshot}")
            }
            Self::Strategies { engine, snapshot } => write!(
                f,
                "engine strategies {engine:?}, snapshot strategies {snapshot:?}"
            ),
            Self::Unrestorable(names) => {
                write!(
                    f,
                    "strategies saved no state, so cannot be restored: {names:?}"
                )
            }
            Self::Invalid(why) => write!(f, "invalid snapshot: {why}"),
        }
    }
}

impl std::error::Error for RestoreError {}

impl Engine {
    /// The engine's whole state, between two steps (see [`EngineSnapshot`]).
    /// Each strategy's part is its
    /// [`Strategy::save`](crate::Strategy::save).
    pub fn snapshot(&self) -> EngineSnapshot {
        self.snapshot_with(self.strategy_states())
    }

    /// [`Engine::snapshot`], if an engine can be restored from it. If not,
    /// the strategies whose [`Strategy::save`](crate::Strategy::save)
    /// returned `None`, and nothing else is copied: cheap enough to try at
    /// every step.
    pub fn restorable_snapshot(&self) -> Result<EngineSnapshot, Vec<String>> {
        let states = self.strategy_states();
        let missing: Vec<String> = states
            .iter()
            .filter(|s| s.state.is_none())
            .map(|s| s.name.clone())
            .collect();
        if missing.is_empty() {
            Ok(self.snapshot_with(states))
        } else {
            Err(missing)
        }
    }

    fn strategy_states(&self) -> Vec<StrategyState> {
        self.strategies
            .iter()
            .map(|s| StrategyState {
                name: s.name().to_owned(),
                state: s.save(),
            })
            .collect()
    }

    fn snapshot_with(&self, strategies: Vec<StrategyState>) -> EngineSnapshot {
        let st = &self.st;
        let b = &st.book;
        let pairs = |m: &std::collections::BTreeMap<InstrumentId, Decimal>| {
            m.iter().map(|(k, v)| (k.clone(), *v)).collect::<Vec<_>>()
        };
        EngineSnapshot {
            seed: st.ids.seed,
            rng_word_pos: st.ids.rng.get_word_pos().to_string(),
            next_timer: st.ids.next_timer,
            next_req: st.ids.next_req,
            now: st.now,
            started: st.started,
            strategies,
            instruments: b.instruments.clone(),
            ledger: b.ledger.clone(),
            strategy_ledgers: b.strategy_ledgers.clone(),
            conflicted: b.conflicted.clone(),
            venue_positions: b
                .venue_positions
                .as_ref()
                .map(|v| (pairs(&v.reported), pairs(&v.fills_since))),
            orders: b.orders.values().cloned().collect(),
            cache: b.cache.clone(),
            subs: st.subs.clone(),
            subscribed: st.subscribed.clone(),
            timers: st.timers.iter().map(|((at, _), t)| (*at, *t)).collect(),
            requests: st.requests.iter().map(|(r, s)| (*r, *s)).collect(),
            halted: st.halted.clone(),
            risk: st.risk.clone(),
            stats: st.stats,
            applied_expiries: st.applied_expiries.clone(),
        }
    }

    /// Puts a freshly built engine (the snapshot's strategies registered in
    /// the same order, the same id seed) into `snap`'s state, handing each
    /// strategy its saved state through
    /// [`Strategy::load`](crate::Strategy::load). Configuration stays the
    /// engine's own, except the risk limits, which take the snapshot's (as
    /// config changes left them).
    ///
    /// A mid-session snapshot leaves the engine started, ready for the next
    /// step; one taken after a stop leaves it ready for
    /// [`Engine::start`].
    pub fn restore(&mut self, snap: EngineSnapshot) -> Result<(), RestoreError> {
        let st = &self.st;
        if st.started
            || st.now != Timestamp::MIN
            || st.stats.steps != 0
            || !st.book.orders.is_empty()
        {
            return Err(RestoreError::NotFresh);
        }
        if st.ids.seed != snap.seed {
            return Err(RestoreError::Seed {
                engine: st.ids.seed,
                snapshot: snap.seed,
            });
        }
        let mine: Vec<String> = self
            .strategies
            .iter()
            .map(|s| s.name().to_owned())
            .collect();
        let theirs: Vec<String> = snap.strategies.iter().map(|s| s.name.clone()).collect();
        if mine != theirs {
            return Err(RestoreError::Strategies {
                engine: mine,
                snapshot: theirs,
            });
        }
        let missing: Vec<String> = snap.unrestorable().map(str::to_owned).collect();
        if !missing.is_empty() {
            return Err(RestoreError::Unrestorable(missing));
        }
        let invalid = |why: String| Err(RestoreError::Invalid(why));
        let n = self.strategies.len();
        if snap.strategy_ledgers.len() != n || snap.subs.len() != n {
            return invalid(format!(
                "{} strategy ledgers and {} subscription sets for {n} strategies",
                snap.strategy_ledgers.len(),
                snap.subs.len()
            ));
        }
        let word_pos: u128 = match snap.rng_word_pos.parse() {
            Ok(w) => w,
            Err(_) => return invalid(format!("stream position {:?}", snap.rng_word_pos)),
        };
        let known = |s: &StrategyId| (s.0 as usize) < n;
        if let Some(o) = snap.orders.iter().find(|o| !known(&o.strategy)) {
            return invalid(format!("order {} of strategy {}", o.cid, o.strategy));
        }
        if let Some((_, t)) = snap.timers.iter().find(|(_, t)| !known(&t.strategy)) {
            return invalid(format!("timer of strategy {}", t.strategy));
        }
        if let Some((r, s)) = snap.requests.iter().find(|(_, s)| !known(s)) {
            return invalid(format!("request {r} of strategy {s}"));
        }

        let mut rng = ChaCha8Rng::seed_from_u64(snap.seed);
        rng.set_word_pos(word_pos);
        let orders: IndexMap<_, _> = snap.orders.into_iter().map(|o| (o.cid, o)).collect();
        let open: IndexSet<_> = orders
            .values()
            .filter(|o| o.status().is_open())
            .map(|o| o.cid)
            .collect();
        let map = |v: Vec<(InstrumentId, Decimal)>| v.into_iter().collect();
        let st = &mut self.st;
        st.book = Book {
            instruments: snap.instruments,
            ledger: snap.ledger,
            strategy_ledgers: snap.strategy_ledgers,
            conflicted: snap.conflicted,
            venue_positions: snap
                .venue_positions
                .map(|(reported, fills_since)| VenuePositions {
                    reported: map(reported),
                    fills_since: map(fills_since),
                }),
            closed: Book::closed_index(&orders),
            orders,
            open,
            cache: snap.cache,
        };
        st.ids.rng = rng;
        st.ids.next_timer = snap.next_timer;
        st.ids.next_req = snap.next_req;
        st.now = snap.now;
        st.started = snap.started;
        st.subs = snap.subs;
        st.subscribed = snap.subscribed;
        st.timers = snap
            .timers
            .iter()
            .map(|(at, t)| ((*at, t.id), *t))
            .collect();
        st.timer_at = snap.timers.iter().map(|(at, t)| (t.id, *at)).collect();
        st.requests = snap.requests.into_iter().collect();
        st.halted = snap.halted;
        st.risk = snap.risk;
        st.stats = snap.stats;
        st.applied_expiries = snap.applied_expiries;
        for (s, saved) in self.strategies.iter_mut().zip(snap.strategies) {
            s.load(saved.state.as_deref().unwrap_or_default());
        }
        Ok(())
    }
}
