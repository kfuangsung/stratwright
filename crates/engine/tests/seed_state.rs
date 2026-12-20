//! `Engine::seed_state`: a strategy's state given before the engine first
//! starts, as its `load` takes it, refused unless it takes.

use std::sync::{Arc, Mutex};

use rust_decimal_macros::dec;
use stratwright_core::{Event, Money, StrategyId, Timestamp, VenueCapabilities};
use stratwright_engine::{Ctx, Engine, EngineConfig, EngineError, Strategy};

/// What each `on_start` saw.
type Seen = Arc<Mutex<Vec<Option<u64>>>>;

/// A count, saved as its number. Text that is not one is not
/// taken: `explains` says why (by `load_error`), or it saves nothing.
struct Mark {
    name: &'static str,
    mark: Option<u64>,
    error: Option<String>,
    explains: bool,
    seen: Seen,
}

impl Strategy for Mark {
    fn name(&self) -> &str {
        self.name
    }
    fn on_start(&mut self, _: &mut Ctx<'_>) {
        self.seen.lock().unwrap().push(self.mark);
    }
    fn on_event(&mut self, _: &Event, _: &mut Ctx<'_>) {}
    fn save(&self) -> Option<String> {
        if self.error.is_some() {
            return None;
        }
        Some(self.mark.map_or_else(|| "none".into(), |m| m.to_string()))
    }
    fn load(&mut self, state: &str) {
        assert_ne!(state, "panic", "{}: will not read {state:?}", self.name);
        match state {
            "static" => panic!("a static message"),
            "any" => std::panic::panic_any(7_u8),
            _ => {}
        }
        match state.parse() {
            Ok(m) => (self.mark, self.error) = (Some(m), None),
            Err(e) => self.error = Some(format!("{state:?}: {e}")),
        }
    }
    fn load_error(&self) -> Option<String> {
        self.error.clone().filter(|_| self.explains)
    }
}

/// Saves nothing: it cannot be restored or seeded.
struct Stateless;

impl Strategy for Stateless {
    fn name(&self) -> &str {
        "stateless"
    }
    fn on_event(&mut self, _: &Event, _: &mut Ctx<'_>) {}
}

/// Strategies 0 and 1 keep marks (1 cannot say why a load fails); 2 is
/// stateless.
fn engine() -> (Engine, Seen) {
    let seen = Seen::default();
    let cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(1000)));
    let mut e = Engine::new(cfg, stratwright_core::Instruments::new());
    for (name, explains) in [("a", true), ("b", false)] {
        e.add_strategy(Box::new(Mark {
            name,
            mark: None,
            error: None,
            explains,
            seen: seen.clone(),
        }))
        .unwrap();
    }
    e.add_strategy(Box::new(Stateless)).unwrap();
    (e, seen)
}

fn refused(r: Result<(), EngineError>) -> String {
    match r.unwrap_err() {
        EngineError::SeedState(why) => why,
        other => panic!("{other:?}"),
    }
}

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_800_000_000 + s)
}

#[test]
fn a_seeded_state_is_there_from_on_start_and_in_every_snapshot() {
    let (mut e, seen) = engine();
    e.seed_state(StrategyId(1), "42").unwrap();
    e.start(t(0)).unwrap();
    assert_eq!(*seen.lock().unwrap(), [None, Some(42)]);
    let snap = e.snapshot();
    let states: Vec<Option<&str>> = snap
        .strategies()
        .iter()
        .map(|s| s.state.as_deref())
        .collect();
    assert_eq!(states, [Some("none"), Some("42"), None]);
    // The last seed of a strategy is the one it starts from.
    let (mut e, seen) = engine();
    e.seed_state(StrategyId(0), "1").unwrap();
    e.seed_state(StrategyId(0), "2").unwrap();
    e.start(t(0)).unwrap();
    assert_eq!(seen.lock().unwrap()[0], Some(2));
}

#[test]
fn a_seed_is_refused_unless_it_is_taken_before_the_first_start() {
    let (mut e, _) = engine();
    assert_eq!(
        refused(e.seed_state(StrategyId(3), "1")),
        "there is no strategy 3"
    );
    assert_eq!(
        refused(e.seed_state(StrategyId(2), "1")),
        "strategy 2 (stateless) saves no state"
    );
    assert_eq!(
        refused(e.seed_state(StrategyId(0), "x")),
        r#"strategy 0 (a) did not take its seeded state: "x": invalid digit found in string"#
    );
    assert_eq!(
        refused(e.seed_state(StrategyId(1), "x")),
        "strategy 1 (b) did not take its seeded state"
    );
    // A load that panics, as a restore's may, is refused with its message.
    let (mut e, _) = engine();
    assert_eq!(
        refused(e.seed_state(StrategyId(1), "panic")),
        "strategy 1 (b) did not take its seeded state: assertion `left != right` failed: \
         b: will not read \"panic\"\n  left: \"panic\"\n right: \"panic\""
    );
    let (mut e, _) = engine();
    assert_eq!(
        refused(e.seed_state(StrategyId(0), "static")),
        "strategy 0 (a) did not take its seeded state: a static message"
    );
    let (mut e, _) = engine();
    assert_eq!(
        refused(e.seed_state(StrategyId(0), "any")),
        "strategy 0 (a) did not take its seeded state: a panic"
    );
    assert_eq!(
        EngineError::SeedState("why".into()).to_string(),
        "seed state: why"
    );

    let (mut e, _) = engine();
    e.start(t(0)).unwrap();
    assert_eq!(
        refused(e.seed_state(StrategyId(0), "1")),
        "only before the engine first starts"
    );
    // Nor after a stop: the engine has run.
    e.stop(t(1)).unwrap();
    assert_eq!(
        refused(e.seed_state(StrategyId(0), "1")),
        "only before the engine first starts"
    );
}
