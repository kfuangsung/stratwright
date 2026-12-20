//! Journal checkpoints: what is written, what a restore accepts, and that
//! a replay from any checkpoint ends where the replay from the start does.

use rust_decimal_macros::dec;
use stratwright_core::{
    Command, Event, EventKind, Instrument, InstrumentId, Instruments, Money, OrderIntent,
    OrderKind, Price, Qty, Quote, Side, SymbolId, TimeInForce, Timestamp, VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_live::journal::{self, Input, Journal, Record};

const SPY: SymbolId = SymbolId(0);
const SEED: u64 = 11;

/// Counts quotes; bids on every fourth. Its count is its state, saved only
/// when `saves`.
struct Counter {
    quotes: u64,
    saves: bool,
}

impl Strategy for Counter {
    fn name(&self) -> &str {
        "counter"
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        if let EventKind::Quote(q) = &ev.kind {
            self.quotes += 1;
            if self.quotes.is_multiple_of(4) {
                ctx.submit(OrderIntent {
                    sym: SPY,
                    side: Side::Buy,
                    qty: Qty(dec!(1)),
                    kind: OrderKind::Limit {
                        limit: Price::from_f64(q.bid).unwrap(),
                    },
                    tif: TimeInForce::Day,
                    extended_hours: false,
                    position_intent: None,
                });
            }
        }
    }
    fn save(&self) -> Option<String> {
        self.saves.then(|| self.quotes.to_string())
    }
    fn load(&mut self, state: &str) {
        self.quotes = state.parse().unwrap();
    }
}

fn engine(saves: bool) -> Engine {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
    cfg.seed = SEED;
    let mut e = Engine::new(cfg, inst);
    e.add_strategy(Box::new(Counter { quotes: 0, saves }))
        .unwrap();
    e
}

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_790_000_000 + s)
}

fn quote(i: i64) -> Input {
    let bid = 500.0 + (i as f64 * 0.7).sin();
    Input::Quote(Quote {
        sym: SPY,
        bid,
        ask: bid + 0.02,
        bid_size: 10.0,
        ask_size: 10.0,
    })
}

/// A journal as the runtime writes one: a session of 40 quotes with a
/// checkpoint after every tenth, then a stop and its checkpoint.
fn recorded(saves: bool) -> (Vec<Record>, Engine) {
    let mut e = engine(saves);
    let mut out = vec![Record::Start {
        ts: t(0),
        seed: SEED,
        target: Some(journal::build_target()),
        adopted: vec![],
    }];
    let emit = |out: &mut Vec<Record>, cmds: Vec<Command>| {
        if !cmds.is_empty() {
            out.push(Record::Out { cmds });
        }
    };
    let cmds = e.start(t(0)).unwrap().to_vec();
    emit(&mut out, cmds);
    for i in 1..=40 {
        let input = quote(i);
        out.push(Record::In {
            ts: t(i),
            input: input.clone(),
        });
        let cmds = journal::apply(&mut e, t(i), &input).unwrap();
        emit(&mut out, cmds);
        if i % 10 == 0
            && let Some(c) = journal::checkpoint(&e, t(i))
        {
            out.push(c);
        }
    }
    out.push(Record::Stop { ts: t(41) });
    let cmds = e.stop(t(41)).unwrap().to_vec();
    emit(&mut out, cmds);
    if let Some(c) = journal::checkpoint(&e, t(41)) {
        out.push(c);
    }
    (out, e)
}

fn checkpoints(records: &[Record]) -> Vec<usize> {
    records
        .iter()
        .enumerate()
        .filter(|(_, r)| matches!(r, Record::Checkpoint { .. }))
        .map(|(i, _)| i)
        .collect()
}

#[test]
fn the_state_hash_is_sha256_in_hex() {
    assert_eq!(
        journal::state_hash(""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        journal::state_hash("abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn a_checkpoint_holds_the_state_text_and_its_hash_and_reads_back() {
    let (records, e) = recorded(true);
    let at = checkpoints(&records);
    assert_eq!(at.len(), 5, "four in the session, one after the stop");
    assert!(matches!(records.last(), Some(Record::Checkpoint { .. })));
    let Some(Record::Checkpoint { ts, hash, state }) = records.last() else {
        unreachable!()
    };
    assert_eq!(*ts, t(41));
    assert_eq!(*hash, journal::state_hash(state));
    assert_eq!(
        journal::checkpoint_snapshot(hash, state).unwrap(),
        e.snapshot()
    );

    // Through a file: one line each, the state a JSON string.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let mut j = Journal::open(&path, None).unwrap();
    for r in &records {
        j.write(r).unwrap();
    }
    j.sync().unwrap();
    assert_eq!(journal::read(&path).unwrap(), records);
    let text = std::fs::read_to_string(&path).unwrap();
    let last = text.lines().last().unwrap();
    assert!(
        last.starts_with(r#"{"r":"checkpoint","ts":"#),
        "{}",
        &last[..60]
    );
    let v: serde_json::Value = serde_json::from_str(last).unwrap();
    assert!(v["state"].is_string());
}

#[test]
fn no_checkpoint_while_a_strategy_saves_no_state() {
    let (records, _) = recorded(false);
    assert!(checkpoints(&records).is_empty());
    assert_eq!(journal::checkpoint(&engine(false), t(0)), None);
}

#[test]
fn a_checkpoint_restores_only_when_it_is_whole_and_this_versions() {
    let (records, _) = recorded(true);
    let Some(Record::Checkpoint { hash, state, .. }) = records.last() else {
        unreachable!()
    };
    let refuse = |hash: &str, state: &str| journal::checkpoint_snapshot(hash, state).unwrap_err();

    assert_eq!(
        refuse(&"0".repeat(64), state),
        "its state does not match its hash"
    );
    let cut = &state[..state.len() - 1];
    assert!(
        refuse(&journal::state_hash(cut), cut).starts_with("its state does not read"),
        "{}",
        refuse(&journal::state_hash(cut), cut)
    );
    // Another version: a field this one does not know, or lacks.
    let extra = format!("{},\"later\":1}}", &state[..state.len() - 1]);
    assert_eq!(
        refuse(&journal::state_hash(&extra), &extra),
        "its state was written by another version"
    );
    let mut v: serde_json::Value = serde_json::from_str(state).unwrap();
    v.as_object_mut().unwrap().remove("stats");
    let lacking = serde_json::to_string(&v).unwrap();
    assert!(
        refuse(&journal::state_hash(&lacking), &lacking).starts_with("its state does not read"),
        "a missing field does not read"
    );
    // A strategy that saved nothing.
    let mut e = engine(false);
    e.start(t(0)).unwrap();
    let unsaved = serde_json::to_string(&e.snapshot()).unwrap();
    assert_eq!(
        refuse(&journal::state_hash(&unsaved), &unsaved),
        r#"strategies saved no state: ["counter"]"#
    );
    assert!(journal::checkpoint_snapshot(hash, state).is_ok());
}

#[test]
fn a_replay_from_any_checkpoint_ends_where_the_replay_from_the_start_does() {
    let (records, live) = recorded(true);
    let mut full = engine(true);
    let rep = journal::replay(&mut full, SEED, &records).unwrap();
    assert_eq!(rep.first_mismatch, None);
    assert_eq!(rep.checkpoints, 5);
    assert_eq!(rep.checkpoint_mismatch, None);
    assert_eq!(rep.restored_from, None);
    let end = full.snapshot();
    assert_eq!(end, live.snapshot());
    assert!(full.orders().count() >= 10);

    for at in checkpoints(&records) {
        let mut e = engine(true);
        let r = journal::replay_from(&mut e, SEED, &records, at).unwrap();
        assert_eq!(r.restored_from, Some(at));
        assert_eq!(r.first_mismatch, None, "from {at}");
        assert_eq!(r.checkpoint_mismatch, None, "from {at}");
        let inputs_after = records[at..]
            .iter()
            .filter(|r| matches!(r, Record::In { .. }))
            .count() as u64;
        assert_eq!(r.inputs, inputs_after, "only what follows {at}");
        assert_eq!(
            r.checkpoints,
            checkpoints(&records).iter().filter(|&&c| c >= at).count() as u64
        );
        assert!(r.stopped);
        assert_eq!(e.snapshot(), end, "from {at}");
    }
}

#[test]
fn a_mid_session_checkpoint_resumes_a_session_that_never_stopped() {
    let (mut records, _) = recorded(true);
    // A crash after the third checkpoint and five more quotes.
    let third = checkpoints(&records)[2];
    let crash = third
        + records[third..]
            .iter()
            .enumerate()
            .filter(|(_, r)| matches!(r, Record::In { .. }))
            .nth(5)
            .unwrap()
            .0;
    records.truncate(crash);
    let mut e = engine(true);
    let rep = journal::resume(&mut e, SEED, &records).unwrap();
    assert_eq!(rep.restored_from, Some(third));
    assert_eq!(rep.inputs, 5);
    assert!(!rep.stopped, "mid-session");
    assert_eq!(rep.checkpoint_skipped, None);
    let mut full = engine(true);
    let whole = journal::replay(&mut full, SEED, &records).unwrap();
    assert!(!whole.stopped);
    assert_eq!(e.snapshot(), full.snapshot());
    // Both carry on alike.
    let next = quote(99);
    assert_eq!(
        journal::apply(&mut e, t(99), &next).unwrap(),
        journal::apply(&mut full, t(99), &next).unwrap()
    );
}

#[test]
fn resume_replays_everything_when_the_latest_checkpoint_cannot_be_restored() {
    let (mut records, _) = recorded(true);
    let at = *checkpoints(&records).last().unwrap();
    if let Record::Checkpoint { hash, .. } = &mut records[at] {
        *hash = "0".repeat(64);
    }
    let mut e = engine(true);
    let rep = journal::resume(&mut e, SEED, &records).unwrap();
    assert_eq!(rep.restored_from, None);
    assert_eq!(
        rep.checkpoint_skipped,
        Some((
            at,
            format!("record {at}: its state does not match its hash")
        ))
    );
    assert_eq!(rep.inputs, 40, "the whole journal");
    assert_eq!(rep.first_mismatch, None);
    // The replay from the start sees the tampered one too.
    assert_eq!(rep.checkpoint_mismatch, Some(at));
    let (clean, live) = recorded(true);
    assert_eq!(e.snapshot(), live.snapshot());

    // Its state damaged instead, the hash right: skipped as well, and the
    // replay agrees with the hash, so the state text was what broke.
    let mut damaged = clean.clone();
    if let Record::Checkpoint { state, .. } = &mut damaged[at] {
        *state = state.replacen("\"steps\":", "\"steps\":1", 1);
    }
    let mut e = engine(true);
    let rep = journal::resume(&mut e, SEED, &damaged).unwrap();
    assert_eq!(rep.restored_from, None);
    assert_eq!(
        rep.checkpoint_skipped.map(|(_, why)| why),
        Some(format!("record {at}: its state does not match its hash"))
    );
    assert_eq!(rep.checkpoint_mismatch, None);
    assert_eq!(e.snapshot(), live.snapshot());

    // Without checkpoints, resume is the replay from the start.
    let plain: Vec<Record> = clean
        .into_iter()
        .filter(|r| !matches!(r, Record::Checkpoint { .. }))
        .collect();
    let mut a = engine(true);
    let mut b = engine(true);
    assert_eq!(
        journal::resume(&mut a, SEED, &plain).unwrap(),
        journal::replay(&mut b, SEED, &plain).unwrap()
    );
}

#[test]
fn replay_from_refuses_what_is_not_a_restorable_checkpoint_and_changes_nothing() {
    let (records, _) = recorded(true);
    let fresh = engine(true).snapshot();
    let mut e = engine(true);
    let err = journal::replay_from(&mut e, SEED, &records, 1).unwrap_err();
    assert_eq!(
        err.to_string(),
        "replay: checkpoint record 1: not a checkpoint"
    );
    assert_eq!(e.snapshot(), fresh);
    let err = journal::replay_from(&mut e, SEED, &records, records.len()).unwrap_err();
    assert!(err.to_string().ends_with("not a checkpoint"), "{err}");

    // Another strategy set: the engine refuses it, unchanged.
    let at = checkpoints(&records)[0];
    let mut other = engine(true);
    other
        .add_strategy(Box::new(Counter {
            quotes: 0,
            saves: true,
        }))
        .unwrap();
    let before = other.snapshot();
    let err = journal::replay_from(&mut other, SEED, &records, at).unwrap_err();
    assert!(err.to_string().contains("strategies"), "{err}");
    assert_eq!(other.snapshot(), before);

    // A header problem is not a checkpoint problem: resume does not hide it.
    let err = journal::resume(&mut engine(true), SEED + 1, &records).unwrap_err();
    assert!(err.to_string().contains("journal seed"), "{err}");
}

#[test]
fn a_strategy_whose_state_does_not_survive_save_and_load_is_reported() {
    /// Forgets half its count on load.
    struct Leaky(Counter);
    impl Strategy for Leaky {
        fn name(&self) -> &str {
            "counter"
        }
        fn on_start(&mut self, ctx: &mut Ctx<'_>) {
            self.0.on_start(ctx);
        }
        fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
            self.0.on_event(ev, ctx);
        }
        fn save(&self) -> Option<String> {
            self.0.save()
        }
        fn load(&mut self, state: &str) {
            self.0.load(state);
            self.0.quotes /= 2;
        }
    }
    let (records, _) = recorded(true);
    let at = checkpoints(&records)[1];
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
    cfg.seed = SEED;
    let mut e = Engine::new(cfg, inst);
    e.add_strategy(Box::new(Leaky(Counter {
        quotes: 0,
        saves: true,
    })))
    .unwrap();
    let rep = journal::replay_from(&mut e, SEED, &records, at).unwrap();
    assert_eq!(rep.checkpoint_mismatch, Some(at));
    assert!(rep.first_mismatch.is_some(), "and it trades differently");
}
