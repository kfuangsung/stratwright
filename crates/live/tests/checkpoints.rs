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
        cash: None,
        seeded: vec![],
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

/// Writes `records` as a journal file, then `extra` (a torn line, say).
fn write(dir: &std::path::Path, name: &str, records: &[Record], extra: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    let mut text = String::new();
    for r in records {
        text.push_str(&serde_json::to_string(r).unwrap());
        text.push('\n');
    }
    text.push_str(extra);
    std::fs::write(&path, text).unwrap();
    path
}

/// `resume_path` on the file against `resume` on the records read whole:
/// the same report, engine, records shown and append offset, whatever it
/// could keep in memory.
fn same_as_resume(path: &std::path::Path, saves: bool) {
    let (records, valid) = journal::read_valid(path).unwrap();
    let mut whole = engine(saves);
    let want = journal::resume(&mut whole, SEED, &records);
    let size = std::fs::metadata(path).unwrap().len();
    for keep in [journal::KEEP, size, size / 3, 200, 0] {
        let mut e = engine(saves);
        let mut seen = vec![];
        let got = journal::resume_path(&mut e, SEED, path, keep, |i, r| {
            seen.push((i, r.clone()));
        });
        let shown: Vec<Record> = seen.iter().map(|(_, r)| r.clone()).collect();
        assert_eq!(shown, records, "keep {keep}: every record, in order");
        assert!(seen.iter().enumerate().all(|(k, (i, _))| k == *i));
        match (&want, got) {
            (Ok(want), Ok(Some(got))) => {
                assert_eq!(&got.report, want, "keep {keep}");
                assert_eq!((got.records, got.valid), (records.len(), valid));
                assert_eq!(e.snapshot(), whole.snapshot(), "keep {keep}");
            }
            (Err(want), Err(got)) => assert_eq!(got.to_string(), want.to_string()),
            (want, got) => panic!("keep {keep}: {want:?} but {got:?}"),
        }
    }
}

#[test]
fn resume_path_replays_every_journal_shape_as_resume_does_whatever_it_keeps() {
    let dir = tempfile::tempdir().unwrap();
    let (full, _) = recorded(true);
    let cps = checkpoints(&full);
    same_as_resume(&write(dir.path(), "full", &full, ""), true);
    // A crash after the third checkpoint, mid-session.
    same_as_resume(&write(dir.path(), "crash", &full[..cps[2] + 9], ""), true);
    // A crash right after a checkpoint: nothing follows it.
    same_as_resume(&write(dir.path(), "at", &full[..=cps[1]], ""), true);
    // The latest checkpoint damaged: the replay from the start.
    let mut damaged = full.clone();
    if let Record::Checkpoint { hash, .. } = &mut damaged[*cps.last().unwrap()] {
        *hash = "0".repeat(64);
    }
    same_as_resume(&write(dir.path(), "damaged", &damaged, ""), true);
    // No checkpoints: strategies that save nothing.
    let (plain, _) = recorded(false);
    assert!(checkpoints(&plain).is_empty());
    same_as_resume(&write(dir.path(), "plain", &plain, ""), false);
    // A torn last line, unended or cut inside a string, is not a record.
    let torn = serde_json::to_string(&full[5]).unwrap();
    same_as_resume(
        &write(dir.path(), "torn", &full, &torn[..torn.len() / 2]),
        true,
    );
    same_as_resume(
        &write(
            dir.path(),
            "cut",
            &full,
            &format!("{}\n", &torn[..torn.len() / 2]),
        ),
        true,
    );
    // Two sessions, the second begun after the first's last checkpoint.
    let mut two = full.clone();
    two.push(Record::Start {
        ts: t(50),
        seed: SEED,
        target: Some(journal::build_target()),
        adopted: vec![],
        cash: None,
        seeded: vec![],
    });
    same_as_resume(&write(dir.path(), "two", &two, ""), true);
    // An output after the restored checkpoint, and one in a journal with
    // none, that this engine does not make: the same mismatch, at the
    // same record.
    let tamper = |records: &mut Vec<Record>, after: usize| {
        let i = (after..records.len())
            .find(|&i| matches!(&records[i], Record::Out { cmds } if !cmds.is_empty()))
            .unwrap();
        if let Record::Out { cmds } = &mut records[i] {
            cmds.pop();
        }
        i
    };
    let mut late = full[..cps[2] + 9].to_vec();
    let i = tamper(&mut late, cps[2]);
    let mut e = engine(true);
    let rep = journal::resume(&mut e, SEED, &late).unwrap();
    assert_eq!(rep.first_mismatch.map(|(at, ..)| at), Some(i - 1));
    same_as_resume(&write(dir.path(), "late", &late, ""), true);
    let mut early = plain.clone();
    tamper(&mut early, 20);
    same_as_resume(&write(dir.path(), "early", &early, ""), false);
    // Refusals read the same: another seed, a journal not begun by `Start`.
    let mut seeded = full.clone();
    if let Record::Start { seed, .. } = &mut seeded[0] {
        *seed = SEED + 1;
    }
    same_as_resume(&write(dir.path(), "seed", &seeded, ""), true);
    same_as_resume(&write(dir.path(), "headless", &full[1..], ""), true);
    same_as_resume(&write(dir.path(), "headless-two", &two[1..], ""), true);
}

#[test]
fn resume_path_without_a_journal_or_records_replays_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut e = engine(true);
    let missing = dir.path().join("none");
    assert_eq!(
        journal::resume_path(&mut e, SEED, &missing, journal::KEEP, |_, _| {}).unwrap(),
        None
    );
    for (name, text) in [("empty", ""), ("torn", "{\"r\":\"sta")] {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        let got = journal::resume_path(&mut e, SEED, &path, journal::KEEP, |_, _| {})
            .unwrap()
            .unwrap();
        assert_eq!((got.records, got.valid), (0, 0), "{name}");
        assert_eq!(got.report, journal::ReplayReport::default());
    }
    assert_eq!(e.snapshot(), engine(true).snapshot(), "nothing replayed");
    // Only a missing journal is no journal: one that cannot be read (here,
    // a path under a file) is an error, not a fresh start.
    let under = dir.path().join("empty").join("j");
    let err = journal::resume_path(&mut e, SEED, &under, journal::KEEP, |_, _| {}).unwrap_err();
    assert!(matches!(err, journal::ReplayError::Io(_)), "{err}");
    assert!(journal::seed_of(&under).is_err());
    assert_eq!(journal::seed_of(&missing).unwrap(), None);
    // A bad line before the end is an error, as `read` has it.
    let (full, _) = recorded(true);
    let path = write(dir.path(), "bad", &full[..3], "nonsense\n");
    std::fs::write(
        &path,
        format!(
            "{}{}\n",
            std::fs::read_to_string(&path).unwrap(),
            serde_json::to_string(&full[3]).unwrap()
        ),
    )
    .unwrap();
    let err = journal::resume_path(&mut engine(true), SEED, &path, journal::KEEP, |_, _| {})
        .unwrap_err()
        .to_string();
    assert!(err.starts_with("replay: journal line 4: "), "{err}");
    assert_eq!(
        journal::read(&path).unwrap_err().to_string(),
        err.trim_start_matches("replay: ")
    );
}

#[test]
fn records_come_one_at_a_time_with_their_offsets_and_seed_of_reads_only_the_head() {
    let dir = tempfile::tempdir().unwrap();
    let (full, _) = recorded(true);
    let path = write(dir.path(), "j", &full, "{\"r\":");
    let mut it = journal::records(&path).unwrap();
    let mut at = 0;
    for (k, r) in it.by_ref().enumerate() {
        let (offset, rec) = r.unwrap();
        assert_eq!(offset, at);
        assert_eq!(rec, full[k]);
        at += serde_json::to_string(&rec).unwrap().len() as u64 + 1;
    }
    assert_eq!(it.valid(), at, "the torn tail is not counted");
    assert_eq!(journal::read_valid(&path).unwrap().1, at);
    assert!(it.next().is_none(), "done stays done");

    // Only the first `Start` is read for the seed: damage after it does
    // not matter there.
    let head = write(dir.path(), "head", &full[..1], "nonsense\nnonsense\n");
    assert_eq!(journal::seed_of(&head).unwrap(), Some(SEED));
    assert!(journal::read(&head).is_err());
    assert_eq!(journal::seed_of(&dir.path().join("none")).unwrap(), None);
    let empty = write(dir.path(), "empty", &[], "");
    assert_eq!(journal::seed_of(&empty).unwrap(), None);
}

/// A reader of a journal that is still being written resumes where it
/// stopped, from `valid()` and `index()`. A partly written last line is
/// left for the next call, which reads it once it is complete. An offset
/// that is not where a record begins is refused.
#[test]
fn records_from_resumes_where_a_reader_stopped() {
    use std::io::{ErrorKind, Write as _};
    let dir = tempfile::tempdir().unwrap();
    let (full, _) = recorded(true);
    let lines: Vec<String> = full
        .iter()
        .map(|r| serde_json::to_string(r).unwrap() + "\n")
        .collect();
    let half = full.len() / 2;
    let path = write(dir.path(), "j", &full[..half], "");
    let append = |text: &str| {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        f.write_all(text.as_bytes()).unwrap();
    };
    let len = |p: &std::path::Path| std::fs::metadata(p).unwrap().len();
    let place = |it: &journal::Records| (it.valid(), it.index());

    // The first batch: all there is.
    let mut it = journal::records_from(&path, 0, 0).unwrap();
    assert_eq!(it.by_ref().count(), half);
    let at = place(&it);
    assert_eq!(at, (len(&path), half));
    // Nothing new: nothing read, the same place.
    let mut it = journal::records_from(&path, at.0, at.1).unwrap();
    assert!(it.next().is_none());
    assert_eq!(place(&it), at);

    // A line partly written: not read, and the place stays at its start.
    let next = &lines[half];
    let (a, b) = next.split_at(next.len() / 2);
    for part in [a, b.trim_end_matches('\n')] {
        append(part);
        let mut it = journal::records_from(&path, at.0, at.1).unwrap();
        assert!(it.next().is_none(), "still partly written");
        assert_eq!(place(&it), at);
    }
    // Complete, and more after it: read from the same place.
    append("\n");
    for l in &lines[half + 1..] {
        append(l);
    }
    let mut it = journal::records_from(&path, at.0, at.1).unwrap();
    let rest: Vec<_> = it.by_ref().map(Result::unwrap).collect();
    assert_eq!(place(&it), (len(&path), full.len()));
    let whole: Vec<_> = journal::records(&path)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(rest[..], whole[half..], "the same offsets and records");
    assert_eq!(rest[0].0, at.0);

    // A line that ends but does not read is partly written while it is
    // last: the place stays. Once something follows it, it is an error,
    // numbered from the index given.
    let end = place(&it);
    append("{\"In\":\n");
    let mut it = journal::records_from(&path, end.0, end.1).unwrap();
    assert!(it.next().is_none());
    assert_eq!(place(&it), end);
    append(&lines[0]);
    let err = journal::records_from(&path, end.0, end.1)
        .unwrap()
        .next()
        .unwrap()
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(
        err.to_string()
            .starts_with(&format!("journal line {}: ", full.len() + 1)),
        "{err}"
    );

    // Refused: the middle of a line, past the end, record 0 elsewhere.
    let n = len(&path);
    for (offset, index, why) in [
        (
            at.0 + 1,
            at.1,
            format!("journal offset {} is not where a record begins", at.0 + 1),
        ),
        (
            at.0 - 1,
            at.1,
            format!("journal offset {} is not where a record begins", at.0 - 1),
        ),
        (
            n + 1,
            at.1,
            format!("journal offset {} is past its end ({n} bytes)", n + 1),
        ),
        (
            0,
            3,
            "journal offset 0 is record 0, not record 3".to_owned(),
        ),
    ] {
        let err = journal::records_from(&path, offset, index).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert_eq!(err.to_string(), why);
    }
    // The very end is a place to resume from.
    let mut it = journal::records_from(&path, n, 99).unwrap();
    assert!(it.next().is_none());
    assert_eq!(place(&it), (n, 99));
    assert_eq!(
        journal::records_from(&dir.path().join("none"), 0, 0)
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );
}

/// What follows the latest checkpoint is held only while it fits: with no
/// room, it is read again, so a change made after the first pass shows.
#[test]
fn resume_path_reads_again_what_it_had_no_room_to_keep() {
    let dir = tempfile::tempdir().unwrap();
    let (full, _) = recorded(true);
    let last = *checkpoints(&full).last().unwrap();
    let original = write(dir.path(), "original", &full, "");
    let mut damaged = full.clone();
    if let Record::Checkpoint { hash, .. } = &mut damaged[last] {
        *hash = "0".repeat(64);
    }
    // The same length: only the checkpoint's hash differs.
    let tampered = write(dir.path(), "tampered", &damaged, "");
    let path = dir.path().join("j");
    let run = |keep: u64| {
        std::fs::copy(&original, &path).unwrap();
        let n = full.len();
        journal::resume_path(&mut engine(true), SEED, &path, keep, |i, _| {
            if i + 1 == n {
                std::fs::copy(&tampered, &path).unwrap();
            }
        })
        .unwrap()
        .unwrap()
        .report
    };
    let kept = run(journal::KEEP);
    assert_eq!(kept.restored_from, Some(last), "replayed from memory");
    let reread = run(0);
    assert_eq!(reread.restored_from, None, "read again: the damaged hash");
    assert!(reread.checkpoint_skipped.is_some());
    // The room is in bytes, the latest checkpoint's line and every line
    // after it: exactly that much fits; a byte less does not.
    let tail: u64 = full[last..]
        .iter()
        .map(|r| serde_json::to_string(r).unwrap().len() as u64 + 1)
        .sum();
    assert_eq!(run(tail).restored_from, Some(last), "exactly fits");
    assert_eq!(run(tail - 1).restored_from, None, "a byte short");
}

/// A journal counts the records it writes; `flush` hands them to the OS
/// (a reader sees them), and opening with a valid length cuts a torn tail.
#[test]
fn a_journal_counts_its_records_and_flush_makes_them_readable() {
    let dir = tempfile::tempdir().unwrap();
    let (full, _) = recorded(true);
    let path = dir.path().join("j");
    let mut j = journal::Journal::open(&path, None).unwrap();
    for r in &full[..3] {
        j.write(r).unwrap();
    }
    assert_eq!(j.records(), 3);
    j.flush().unwrap();
    assert_eq!(journal::read(&path).unwrap(), full[..3], "flushed");
    drop(j);
    // A torn tail, then reopened at the valid length and appended to.
    let mut text = std::fs::read_to_string(&path).unwrap();
    text.push_str("{\"Stop\":");
    std::fs::write(&path, &text).unwrap();
    let (_, valid) = journal::read_valid(&path).unwrap();
    let mut j = journal::Journal::open(&path, Some(valid)).unwrap();
    assert_eq!(j.records(), 0, "counted from the open");
    j.write(&full[3]).unwrap();
    j.sync().unwrap();
    assert_eq!(journal::read(&path).unwrap(), full[..4]);
}
