//! The built-in strategies save their state: an engine restored from a
//! snapshot taken after any step, through JSON, carries on exactly as the
//! one that never stopped, to the same commands and the same end state.

use std::{collections::VecDeque, time::Duration};

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use stratwright_core::{
    Bar, Command, ConfigChange, Event, EventKind, Instrument, InstrumentId, Instruments, Money,
    OrderEvent, OrderUpdate, Price, Quote, SessionEvent, SessionPhase, Side, StrategyId, SymbolId,
    Timestamp, VenueCapabilities,
};
use stratwright_engine::{Engine, EngineConfig, EngineSnapshot, Strategy};
use stratwright_strategies::{Exerciser, ExerciserConfig, SmaCross};

const SPY: SymbolId = SymbolId(0);

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_767_000_000 + s)
}

fn engine(strategy: Box<dyn Strategy>) -> Engine {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
    cfg.seed = 11;
    let mut e = Engine::new(cfg, inst);
    e.add_strategy(strategy).unwrap();
    e
}

fn sma() -> Engine {
    engine(Box::new(SmaCross::new(
        InstrumentId::equity("SPY"),
        3,
        6,
        dec!(0.5),
    )))
}

fn exerciser() -> Engine {
    engine(Box::new(Exerciser::new(ExerciserConfig {
        instrument: InstrumentId::equity("SPY"),
        qty: dec!(1),
        every: Duration::from_secs(60),
        step: Duration::from_secs(5),
        away: dec!(0.02),
        tick: dec!(0.01),
    })))
}

fn bid(s: i64) -> f64 {
    100.0 + 2.0 * (s as f64 * 0.05).sin()
}

/// A venue that acks every order a second later and fills it whole two
/// seconds later if it was marketable when sent (a market order at the
/// mid), else lets it rest; answers replaces and cancels a second later.
/// Its state is kept across an engine swap, as a real venue's would be.
#[derive(Default)]
struct Venue {
    due: VecDeque<Event>,
}

impl Venue {
    fn take(&mut self, now: Timestamp, s: i64, cmds: &[Command]) {
        let at = |n: u64| now.saturating_add(Duration::from_secs(n));
        let ev = |ts, cid, update| Event::new(ts, EventKind::Order(OrderEvent { cid, update }));
        let (b, a) = (bid(s), bid(s) + 0.02);
        for c in cmds {
            match c {
                Command::Submit { cid, intent, .. } => {
                    self.due.push_back(ev(at(1), *cid, OrderUpdate::Accepted));
                    let px = match intent.kind.limit() {
                        None => Price::from_f64((a + b) / 2.0),
                        Some(l) => {
                            let l = l.to_f64();
                            let marketable = match intent.side {
                                Side::Buy => l >= a,
                                Side::Sell => l <= b,
                            };
                            marketable.then(|| Price::from_f64(l)).flatten()
                        }
                    };
                    if let Some(px) = px {
                        let fill = OrderUpdate::Fill {
                            cum_qty: intent.qty,
                            avg_px: px,
                            cum_fee: Money::ZERO,
                        };
                        self.due.push_back(ev(at(2), *cid, fill));
                    }
                }
                Command::Replace { cid, new_cid, .. } => {
                    let replaced = OrderUpdate::Replaced { new_cid: *new_cid };
                    self.due.push_back(ev(at(1), *cid, replaced));
                    self.due
                        .push_back(ev(at(1), *new_cid, OrderUpdate::Accepted));
                }
                Command::Cancel { cid, .. } => {
                    self.due.push_back(ev(at(1), *cid, OrderUpdate::Canceled));
                }
                _ => {}
            }
        }
        self.due
            .make_contiguous()
            .sort_by_key(|e| (e.ts, e.priority()));
    }
}

/// The run's inputs at second `s`: a quote every 2 s, a bar every 10 s; a
/// session open at 1 s, closed from 450 s to 500 s, then open until 1150 s
/// (an exerciser stops cycling ten minutes before: at 550 s); a reload at
/// 250 s.
fn market(s: i64) -> Vec<EventKind> {
    let mut out = vec![];
    let open = |at: i64, closes: i64| {
        EventKind::Session(SessionEvent {
            phase: SessionPhase::Open,
            closes_at: Some(t(closes)),
            opens_at: Some(t(at)),
        })
    };
    match s {
        1 => out.push(open(1, 2000)),
        450 => out.push(EventKind::Session(SessionEvent::new(SessionPhase::Close))),
        500 => out.push(open(500, 1150)),
        250 => out.push(EventKind::Config(ConfigChange {
            target: Some(StrategyId(0)),
            text: "qty=2\naway=0.03\nstep_seconds=6\nevery_minutes=2".into(),
        })),
        _ => {}
    }
    if s % 2 == 0 {
        out.push(EventKind::Quote(Quote {
            sym: SPY,
            bid: bid(s),
            ask: bid(s) + 0.02,
            bid_size: 100.0,
            ask_size: 100.0,
        }));
    }
    if s % 10 == 0 {
        let close = 100.0 + 3.0 * (s as f64 * 0.02).sin();
        out.push(EventKind::Bar(Bar {
            sym: SPY,
            span_secs: 10,
            open: close,
            high: close + 0.5,
            low: close - 0.5,
            close,
            volume: 1000.0,
        }));
    }
    out
}

const SECONDS: i64 = 700;

fn through_json(s: EngineSnapshot) -> EngineSnapshot {
    let text = serde_json::to_string(&s).unwrap();
    let back: EngineSnapshot = serde_json::from_str(&text).unwrap();
    assert_eq!(serde_json::to_string(&back).unwrap(), text);
    assert_eq!(back.unrestorable().count(), 0, "every strategy saved");
    back
}

/// Runs to the end, swapping in a fresh engine restored from a snapshot
/// after `swap_after` steps. Every command, with its step and second; the
/// final snapshot; how many steps there were.
fn run(
    build: fn() -> Engine,
    swap_after: Option<usize>,
) -> (Vec<(usize, i64, Command)>, EngineSnapshot, usize) {
    let mut e = build();
    let mut venue = Venue::default();
    let mut out = vec![];
    let cmds = e.start(t(0)).unwrap().to_vec();
    venue.take(t(0), 0, &cmds);
    out.extend(cmds.into_iter().map(|c| (0, 0, c)));
    let mut step = 0;
    for s in 0..SECONDS {
        let mut batch: Vec<Event> = market(s).into_iter().map(|k| Event::new(t(s), k)).collect();
        while venue.due.front().is_some_and(|e| e.ts <= t(s)) {
            batch.push(venue.due.pop_front().unwrap());
        }
        batch.sort_by_key(|e| (e.ts, e.priority()));
        for ev in batch {
            if Some(step) == swap_after {
                let mut fresh = build();
                fresh.restore(through_json(e.snapshot())).unwrap();
                e = fresh;
            }
            step += 1;
            let cmds = e.step(&ev).unwrap().to_vec();
            venue.take(ev.ts, s, &cmds);
            out.extend(cmds.into_iter().map(|c| (step, s, c)));
        }
        let cmds = e.advance_to(t(s + 1)).unwrap().to_vec();
        venue.take(t(s + 1), s, &cmds);
        out.extend(cmds.into_iter().map(|c| (step, s, c)));
    }
    (out, e.snapshot(), step)
}

fn count(cmds: &[(usize, i64, Command)], f: fn(&Command) -> bool) -> usize {
    cmds.iter().filter(|(_, _, c)| f(c)).count()
}

/// Restored after every step in turn, the run is the same run.
fn restores_anywhere(build: fn() -> Engine) -> Vec<(usize, i64, Command)> {
    let (want, end, steps) = run(build, None);
    for k in 0..=steps {
        let (got, got_end, _) = run(build, Some(k));
        assert_eq!(got, want, "swapped after step {k}");
        assert_eq!(got_end, end, "end state, swapped after step {k}");
    }
    want
}

#[test]
fn an_sma_cross_restored_after_any_step_carries_on_exactly() {
    let want = restores_anywhere(sma);
    let sells = want
        .iter()
        .filter(
            |(_, _, c)| matches!(c, Command::Submit { intent, .. } if intent.side == Side::Sell),
        )
        .count();
    assert!(sells >= 2, "crossed down and back: {want:?}");
    assert!(count(&want, |c| matches!(c, Command::Submit { .. })) >= 2 * sells);
}

#[test]
fn an_exerciser_restored_after_any_step_carries_on_exactly() {
    let want = restores_anywhere(exerciser);
    let submits = count(&want, |c| matches!(c, Command::Submit { .. }));
    assert!(submits >= 10, "{submits} submits");
    assert!(count(&want, |c| matches!(c, Command::Replace { .. })) >= 3);
    assert!(count(&want, |c| matches!(c, Command::Cancel { .. })) >= 3);
    // The reload took: orders of 2 after it, of 1 before.
    let qtys: Vec<(usize, Decimal)> = want
        .iter()
        .filter_map(|(k, _, c)| match c {
            Command::Submit { intent, .. } if intent.side == Side::Buy => Some((*k, intent.qty.0)),
            _ => None,
        })
        .collect();
    assert!(qtys.iter().any(|q| q.1 == dec!(1)) && qtys.iter().any(|q| q.1 == dec!(2)));
    assert!(qtys.windows(2).all(|w| w[0].1 <= w[1].1), "{qtys:?}");
}

#[test]
fn a_built_in_refuses_a_state_it_did_not_write() {
    for (build, name) in [
        (sma as fn() -> Engine, "sma3x6"),
        (exerciser, "exerciser-SPY"),
    ] {
        let (_, state, _) = run(build, None);
        let good = serde_json::to_string(&state).unwrap();
        assert!(good.contains(name), "{good}");
        // Its state replaced with one it never wrote: the restore panics,
        // naming the strategy, rather than carry on without it.
        let mut snap: serde_json::Value = serde_json::from_str(&good).unwrap();
        snap["strategies"][0]["state"] = serde_json::Value::String("{\"v\":1}".into());
        let snap: EngineSnapshot = serde_json::from_value(snap).unwrap();
        let err = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            build().restore(snap).unwrap();
        }))
        .unwrap_err();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(
            msg.starts_with(&format!("{name}: saved state does not read")),
            "{msg}"
        );

        // A later format, which this build does not know.
        let mut snap: serde_json::Value = serde_json::from_str(&good).unwrap();
        let state = snap["strategies"][0]["state"].as_str().unwrap().to_owned();
        assert!(state.starts_with("{\"v\":1,"), "{state}");
        snap["strategies"][0]["state"] = serde_json::Value::String(state.replacen('1', "2", 1));
        let snap: EngineSnapshot = serde_json::from_value(snap).unwrap();
        let err = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            build().restore(snap).unwrap();
        }))
        .unwrap_err();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(
            msg.contains(&format!("{name}: saved state format 2 is unknown")),
            "{msg}"
        );
    }
}

/// The exerciser as these runs drive it: it cycles, but never while the
/// session is closed, nor in its last ten minutes; the reloaded cadence
/// (2 minutes) after the reload.
#[test]
fn the_exerciser_keeps_to_the_session_and_its_reloaded_cadence() {
    let (want, _, _) = run(exerciser, None);
    let rests: Vec<i64> = want
        .iter()
        .filter_map(|(_, s, c)| match c {
            Command::Log { msg, .. } if msg.contains(": rest at") => Some(*s),
            _ => None,
        })
        .collect();
    assert!(rests.len() >= 4, "{rests:?}");
    assert!(
        rests.iter().all(|s| !(450..500).contains(s) && *s < 550),
        "{rests:?}"
    );
    let after: Vec<i64> = rests.iter().copied().filter(|s| *s > 300).collect();
    assert!(after.windows(2).all(|w| w[1] - w[0] >= 120), "{rests:?}");
}

/// An average that overflowed cannot go into JSON: the strategy saves
/// nothing, so no checkpoint is written, rather than one that would not
/// restore.
#[test]
fn an_sma_cross_with_an_overflowed_average_saves_nothing() {
    let mut e = sma();
    e.start(t(0)).unwrap();
    let bar = |s: i64, close: f64| {
        Event::new(
            t(s),
            EventKind::Bar(Bar {
                sym: SPY,
                span_secs: 10,
                open: close,
                high: close,
                low: close,
                close,
                volume: 1.0,
            }),
        )
    };
    e.step(&bar(10, 100.0)).unwrap();
    assert_eq!(e.snapshot().unrestorable().count(), 0);
    e.step(&bar(20, 1.7e308)).unwrap();
    e.step(&bar(30, 1.7e308)).unwrap();
    assert_eq!(e.snapshot().unrestorable().collect::<Vec<_>>(), ["sma3x6"]);
}

#[test]
fn a_built_ins_state_is_versioned_text() {
    let (_, state, _) = run(exerciser, None);
    let text = serde_json::to_value(&state).unwrap()["strategies"][0]["state"]
        .as_str()
        .unwrap()
        .to_owned();
    let v: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(v["v"], 1);
    assert_eq!(v["qty"], "2");
    assert_eq!(v["away"], "0.03");
    assert_eq!(v["step"], serde_json::json!({"secs": 6, "nanos": 0}));
    let (_, state, _) = run(sma, None);
    let text = serde_json::to_value(&state).unwrap()["strategies"][0]["state"]
        .as_str()
        .unwrap()
        .to_owned();
    let v: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(v["v"], 1);
    assert_eq!(v["sym"], 0);
    assert_eq!(v["fast"]["n"], 3);
}
