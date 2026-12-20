//! Archiving a journal's history: the journal resumes from where it was
//! cut as the whole one did; its chain of archives, checked link by link,
//! reads back the whole history record for record; and anything unsafe or
//! altered is refused, leaving the journal as it was.

use std::path::{Path, PathBuf};

use rust_decimal_macros::dec;
use stratwright_core::{
    Command, ConfigChange, Event, EventKind, Instrument, InstrumentId, Instruments, Money,
    OrderIntent, OrderKind, Price, Qty, Quote, Side, SymbolId, TimeInForce, Timestamp,
    VenueCapabilities,
};
use stratwright_engine::{Ctx, Engine, EngineConfig, Strategy};
use stratwright_live::{
    archive,
    journal::{self, Input, Record},
};

const SPY: SymbolId = SymbolId(0);
const SEED: u64 = 13;

/// Counts quotes; bids on every `every`th (4th as journaled). Its count is
/// its state, which it loses one of on load when `leaks`. Named `name`.
struct Counter {
    quotes: u64,
    every: u64,
    leaks: bool,
    name: &'static str,
}

impl Strategy for Counter {
    fn name(&self) -> &str {
        self.name
    }
    fn on_start(&mut self, ctx: &mut Ctx<'_>) {
        ctx.subscribe(SPY);
    }
    fn on_event(&mut self, ev: &Event, ctx: &mut Ctx<'_>) {
        if let EventKind::Quote(q) = &ev.kind {
            self.quotes += 1;
            if self.quotes.is_multiple_of(self.every) {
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
        Some(self.quotes.to_string())
    }
    fn load(&mut self, state: &str) {
        self.quotes = state.parse::<u64>().unwrap() - u64::from(self.leaks);
    }
}

fn engine() -> Engine {
    engine_of(4, false, "counter")
}

fn engine_of(every: u64, leaks: bool, name: &'static str) -> Engine {
    let mut inst = Instruments::new();
    inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
    let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
    cfg.seed = SEED;
    let mut e = Engine::new(cfg, inst);
    e.add_strategy(Box::new(Counter {
        quotes: 0,
        every,
        leaks,
        name,
    }))
    .unwrap();
    e
}

fn t(s: i64) -> Timestamp {
    Timestamp::from_secs(1_790_000_000 + s)
}

/// Sessions as the runtime journals them: 25 quotes each, a checkpoint
/// after every tenth, then a stop, and its checkpoint when `at_stop`.
/// Returns the records and where each session ends.
fn sessions(n: usize, at_stop: bool) -> (Vec<Record>, Vec<usize>) {
    sessions_with(n, at_stop, |_, _| None)
}

/// [`sessions`], with the config change `config(session, quote)` gives
/// journaled before that quote.
fn sessions_with(
    n: usize,
    at_stop: bool,
    config: impl Fn(i64, i64) -> Option<ConfigChange>,
) -> (Vec<Record>, Vec<usize>) {
    let mut e = engine();
    let (mut out, mut ends) = (vec![], vec![]);
    let emit = |out: &mut Vec<Record>, cmds: Vec<Command>| {
        if !cmds.is_empty() {
            out.push(Record::Out { cmds });
        }
    };
    for s in 0..n as i64 {
        let t0 = s * 100;
        out.push(Record::Start {
            ts: t(t0),
            seed: SEED,
            target: Some(journal::build_target()),
            adopted: vec![],
            cash: None,
            seeded: vec![],
        });
        let cmds = e.start(t(t0)).unwrap().to_vec();
        emit(&mut out, cmds);
        for i in 1..=25 {
            if let Some(c) = config(s, i) {
                let input = Input::Config(c);
                out.push(Record::In {
                    ts: t(t0 + i),
                    input: input.clone(),
                });
                let cmds = journal::apply(&mut e, t(t0 + i), &input).unwrap();
                emit(&mut out, cmds);
            }
            let bid = 500.0 + ((t0 + i) as f64 * 0.7).sin();
            let input = Input::Quote(Quote {
                sym: SPY,
                bid,
                ask: bid + 0.02,
                bid_size: 10.0,
                ask_size: 10.0,
            });
            out.push(Record::In {
                ts: t(t0 + i),
                input: input.clone(),
            });
            let cmds = journal::apply(&mut e, t(t0 + i), &input).unwrap();
            emit(&mut out, cmds);
            if i % 10 == 0 {
                out.push(journal::checkpoint(&e, t(t0 + i)).unwrap());
            }
        }
        out.push(Record::Stop { ts: t(t0 + 26) });
        let cmds = e.stop(t(t0 + 26)).unwrap().to_vec();
        emit(&mut out, cmds);
        if at_stop {
            out.push(journal::checkpoint(&e, t(t0 + 26)).unwrap());
        }
        ends.push(out.len());
    }
    (out, ends)
}

fn text(records: &[Record]) -> String {
    records
        .iter()
        .map(|r| serde_json::to_string(r).unwrap() + "\n")
        .collect()
}

fn write(path: &Path, records: &[Record]) {
    std::fs::write(path, text(records)).unwrap();
}

fn append(path: &Path, records: &[Record]) {
    use std::io::Write as _;
    let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    f.write_all(text(records).as_bytes()).unwrap();
}

/// The engine a resume of the journal at `path` ends with, and its report.
fn resumed(path: &Path) -> (Engine, journal::ReplayReport) {
    let mut e = engine();
    let r = journal::resume_path(&mut e, SEED, path, journal::KEEP, |_, _| {})
        .unwrap()
        .unwrap();
    (e, r.report)
}

/// The whole replay of `records` from their start: its report and engine.
fn replayed(records: &[Record]) -> (journal::ReplayReport, Engine) {
    let mut e = engine();
    let rep = journal::replay(&mut e, SEED, records).unwrap();
    (rep, e)
}

fn checkpoints_in(records: &[Record]) -> u64 {
    records
        .iter()
        .filter(|r| matches!(r, Record::Checkpoint { .. }))
        .count() as u64
}

fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn checkpoint_at(records: &[Record]) -> usize {
    records
        .iter()
        .rposition(|r| matches!(r, Record::Checkpoint { .. }))
        .unwrap()
}

#[test]
fn an_archived_journal_resumes_as_the_whole_did_and_its_chain_is_the_whole() {
    for at_stop in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.jsonl");
        let (records, _) = sessions(2, at_stop);
        write(&path, &records);
        let before = std::fs::read(&path).unwrap();
        let (whole, _) = resumed(&path);

        let plan = archive::plan(&path).unwrap();
        let at = checkpoint_at(&records);
        assert_eq!((plan.at, plan.seed, plan.part), (at, SEED, 1));
        assert_eq!(plan.archive, dir.path().join("j.1.jsonl"));
        let done = archive::archive(&path, &plan).unwrap();

        // The archive: the journal's bytes through the checkpoint's line.
        let kept = text(&records[..=at]);
        let a = std::fs::read(&plan.archive).unwrap();
        assert_eq!(a, &before[..kept.len()]);
        assert_eq!(done.sha256, sha256(&a));
        assert_eq!((done.records, done.bytes), (at as u64 + 1, a.len() as u64));
        // The journal: the link, then that checkpoint and what followed it.
        let now = journal::read(&path).unwrap();
        assert_eq!(
            now[0],
            Record::Link {
                archive: "j.1.jsonl".into(),
                sha256: done.sha256.clone(),
                records: at as u64 + 1,
                part: 1,
                seed: SEED,
                target: Some(journal::build_target()),
            }
        );
        assert_eq!(now[1..], records[at..]);
        assert_eq!(done.kept, std::fs::metadata(&path).unwrap().len());
        assert_eq!(journal::seed_of(&path).unwrap(), Some(SEED));
        assert!(!dir.path().join("j.jsonl.archiving").exists());
        assert!(!dir.path().join("j.1.jsonl.tmp").exists());

        // It resumes, from the checkpoint it begins with on, to the same
        // engine; a replay of it alone begins there too.
        let (e, rep) = resumed(&path);
        assert_eq!(e.snapshot(), whole.snapshot(), "at_stop {at_stop}");
        assert_eq!(rep.restored_from, Some(1));
        let (rep, e) = replayed(&now);
        assert_eq!(rep.restored_from, Some(1));
        assert_eq!((rep.first_mismatch, rep.checkpoint_mismatch), (None, None));
        assert!(rep.stopped);
        assert_eq!(e.snapshot(), whole.snapshot());

        // The chain: the whole history, which replays as the journal did.
        let h = archive::read_chain(&path).unwrap();
        assert_eq!(h.files, [plan.archive.clone(), path.clone()]);
        assert_eq!(h.records, records);
        assert_eq!(replayed(&h.records).0, replayed(&records).0);
    }
}

#[test]
fn archiving_again_extends_the_chain_and_it_reads_back_every_session() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let (records, ends) = sessions(3, true);
    write(&path, &records[..ends[0]]);
    archive::archive(&path, &archive::plan(&path).unwrap()).unwrap();
    // Nothing new since: nothing to archive.
    let err = archive::plan(&path).unwrap_err();
    assert!(err.contains("nothing to archive"), "{err}");

    // Two more sessions, then archive again: the second archive begins
    // with the link to the first.
    append(&path, &records[ends[0]..ends[2]]);
    let plan = archive::plan(&path).unwrap();
    assert_eq!(plan.part, 2);
    assert_eq!(plan.archive, dir.path().join("j.2.jsonl"));
    archive::archive(&path, &plan).unwrap();
    let second = journal::read(&plan.archive).unwrap();
    assert!(matches!(&second[0], Record::Link { part: 1, archive, .. } if archive == "j.1.jsonl"));
    assert!(matches!(
        &journal::read(&path).unwrap()[0],
        Record::Link { part: 2, .. }
    ));

    let h = archive::read_chain(&path).unwrap();
    assert_eq!(
        h.files,
        [
            dir.path().join("j.1.jsonl"),
            plan.archive.clone(),
            path.clone()
        ]
    );
    assert_eq!(h.records, records);
    let (rep, e) = replayed(&h.records);
    assert_eq!((rep.first_mismatch, rep.checkpoint_mismatch), (None, None));
    assert_eq!(e.snapshot(), resumed(&path).0.snapshot());
    // A fourth session goes on from the journal as it is.
    let mut e = resumed(&path).0;
    assert!(e.start(t(1000)).is_ok());
}

/// The config changes of a whole history, across its archives, in order;
/// a torn last line is dropped, any other bad one is an error.
#[test]
fn the_config_history_reads_across_archives_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let change = |s: i64, i: i64| ConfigChange {
        target: (i == 15).then_some(stratwright_core::StrategyId(0)),
        text: format!("# session {s}, quote {i}"),
    };
    let (records, ends) = sessions_with(3, true, |s, i| [5, 15].contains(&i).then(|| change(s, i)));
    let want: Vec<ConfigChange> = (0..3).flat_map(|s| [change(s, 5), change(s, 15)]).collect();
    write(&path, &records[..ends[0]]);
    assert_eq!(archive::config_history(&path).unwrap(), want[..2]);
    archive::archive(&path, &archive::plan(&path).unwrap()).unwrap();
    append(&path, &records[ends[0]..ends[1]]);
    archive::archive(&path, &archive::plan(&path).unwrap()).unwrap();
    append(&path, &records[ends[1]..]);
    assert_eq!(archive::read_chain(&path).unwrap().files.len(), 3);
    assert_eq!(archive::config_history(&path).unwrap(), want);
    // A torn last line, unended or cut inside a string, is dropped.
    let line = serde_json::to_string(&Record::In {
        ts: t(999),
        input: Input::Config(change(9, 9)),
    })
    .unwrap();
    let whole = std::fs::read_to_string(&path).unwrap();
    for torn in [line.clone(), format!("{}\n", &line[..line.len() - 4])] {
        std::fs::write(&path, format!("{whole}{torn}")).unwrap();
        assert_eq!(archive::config_history(&path).unwrap(), want, "{torn}");
    }
    // Ended, it counts; followed by more, a bad one is an error.
    std::fs::write(&path, format!("{whole}{line}\n")).unwrap();
    assert_eq!(
        archive::config_history(&path).unwrap().last(),
        Some(&change(9, 9))
    );
    let bad = format!("{}\n{line}\n", &line[..line.len() - 4]);
    std::fs::write(&path, format!("{whole}{bad}")).unwrap();
    let n = whole.lines().count() + 1;
    let e = archive::config_history(&path).unwrap_err();
    assert!(e.contains(&format!("j.jsonl: journal line {n}: ")), "{e}");
    // A broken chain is the chain's error.
    std::fs::remove_file(dir.path().join("j.1.jsonl")).unwrap();
    assert!(
        archive::config_history(&path)
            .unwrap_err()
            .contains("j.1.jsonl")
    );
}

#[test]
fn a_journal_that_did_not_stop_cleanly_or_has_no_checkpoint_is_not_archived() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let (records, ends) = sessions(2, true);
    let refused = |records: &[Record], extra: &str, why: &str| {
        std::fs::write(&path, text(records) + extra).unwrap();
        let before = std::fs::read(&path).unwrap();
        let err = archive::plan(&path).unwrap_err();
        assert!(err.contains(why), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), before);
    };
    // Crashed (or running): the second session has no stop.
    let crashed = &records[..ends[0] + 20];
    refused(crashed, "", "did not stop cleanly");
    // A torn last line.
    refused(&records, "{\"r\":\"in\",\"ts\"", "did not stop cleanly");
    // No checkpoint at all.
    let none: Vec<Record> = records
        .iter()
        .filter(|r| !matches!(r, Record::Checkpoint { .. }))
        .cloned()
        .collect();
    refused(&none, "", "no checkpoint");
    // Not a journal; an empty file; none at all.
    refused(&records[1..], "", "nothing to archive");
    refused(&[], "", "nothing to archive");
    std::fs::remove_file(&path).unwrap();
    assert!(archive::plan(&path).is_err());
    // A link that is not the first record.
    let mut linked = records.clone();
    linked.insert(
        3,
        Record::Link {
            archive: "x.jsonl".into(),
            sha256: String::new(),
            records: 0,
            part: 1,
            seed: SEED,
            target: None,
        },
    );
    refused(&linked, "", "only a first record");
}

#[test]
fn an_archive_file_in_the_way_is_taken_over_only_if_it_holds_the_same_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let (records, _) = sessions(1, true);
    write(&path, &records);
    let before = std::fs::read(&path).unwrap();
    let plan = archive::plan(&path).unwrap();

    // Something else there: refused, nothing changed.
    std::fs::write(&plan.archive, "something else\n").unwrap();
    let err = archive::archive(&path, &plan).unwrap_err();
    assert!(err.contains("already there"), "{err}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(std::fs::read(&plan.archive).unwrap(), b"something else\n");

    // The very bytes (an attempt that crashed before replacing the
    // journal): taken over.
    std::fs::write(&plan.archive, &before).unwrap();
    archive::archive(&path, &plan).unwrap();
    assert_eq!(archive::read_chain(&path).unwrap().records, records);
}

#[test]
fn a_journal_that_changed_since_it_was_planned_is_not_archived() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let (records, ends) = sessions(2, true);
    write(&path, &records[..ends[0]]);
    let plan = archive::plan(&path).unwrap();
    // A session started meanwhile.
    append(&path, &records[ends[0]..ends[0] + 3]);
    let before = std::fs::read(&path).unwrap();
    let err = archive::archive(&path, &plan).unwrap_err();
    assert!(err.contains("changed while"), "{err}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(!plan.archive.exists());

    // Rewritten to the same length, its records no longer the planned
    // ones: refused, with no archive left behind, or one in the way kept.
    write(&path, &records[..ends[0]]);
    let plan = archive::plan(&path).unwrap();
    let mut bytes = std::fs::read(&path).unwrap();
    let nl = bytes.iter().position(|b| *b == b'\n').unwrap();
    bytes[nl] = b' ';
    std::fs::write(&path, &bytes).unwrap();
    let err = archive::archive(&path, &plan).unwrap_err();
    assert!(err.contains("changed while"), "{err}");
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert!(!plan.archive.exists());
    assert!(!dir.path().join("j.1.jsonl.tmp").exists());
    std::fs::write(&plan.archive, &bytes[..plan_end(&plan, &bytes)]).unwrap();
    let err = archive::archive(&path, &plan).unwrap_err();
    assert!(err.contains("changed while"), "{err}");
}

/// The bytes through the planned checkpoint's line, as planned: its record
/// count's worth of lines, less the one joined.
fn plan_end(plan: &archive::Plan, bytes: &[u8]) -> usize {
    let mut lines = 0;
    for (i, b) in bytes.iter().enumerate() {
        if *b == b'\n' {
            lines += 1;
            if lines == plan.at {
                return i + 1;
            }
        }
    }
    unreachable!()
}

/// A journal never archived can be cut at its second record, a checkpoint
/// right after its first start: the archive then holds that start and the
/// checkpoint the journal goes on from.
/// One that begins with a link cannot be cut at the checkpoint after it.
#[test]
fn a_checkpoint_right_after_the_first_start_is_a_cut_but_not_after_a_link() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    // No strategy, so a start sends nothing and is one record.
    let bare = || {
        let mut inst = Instruments::new();
        inst.intern(Instrument::with_defaults(InstrumentId::equity("SPY")));
        let mut cfg = EngineConfig::new(VenueCapabilities::permissive(), Money(dec!(100000)));
        cfg.seed = SEED;
        Engine::new(cfg, inst)
    };
    let mut e = bare();
    let mut records = vec![Record::Start {
        ts: t(0),
        seed: SEED,
        target: Some(journal::build_target()),
        adopted: vec![],
        cash: None,
        seeded: vec![],
    }];
    assert!(e.start(t(0)).unwrap().is_empty());
    records.push(journal::checkpoint(&e, t(0)).unwrap());
    for i in 1..=3 {
        let input = Input::Quote(Quote {
            sym: SPY,
            bid: 500.0 + i as f64,
            ask: 500.02 + i as f64,
            bid_size: 10.0,
            ask_size: 10.0,
        });
        assert!(journal::apply(&mut e, t(i), &input).unwrap().is_empty());
        records.push(Record::In { ts: t(i), input });
    }
    records.push(Record::Stop { ts: t(4) });
    assert!(e.stop(t(4)).unwrap().is_empty());
    write(&path, &records);
    let plan = archive::plan(&path).unwrap();
    assert_eq!((plan.at, plan.part), (1, 1));
    archive::verify(&path, &plan, bare()).unwrap();
    archive::archive(&path, &plan).unwrap();
    assert_eq!(journal::read(&plan.archive).unwrap(), records[..2]);
    let now = journal::read(&path).unwrap();
    assert!(matches!(now[0], Record::Link { part: 1, .. }));
    assert_eq!(now[1..], records[1..]);
    let err = archive::plan(&path).unwrap_err();
    assert!(
        err.ends_with("nothing to archive: no checkpoint since the one it begins with"),
        "{err}"
    );
    assert_eq!(archive::read_chain(&path).unwrap().records, records);
}

/// Archives a two-session journal; returns its path and the archive's.
fn archived(dir: &Path) -> (PathBuf, PathBuf, Vec<Record>) {
    let path = dir.join("j.jsonl");
    let (records, _) = sessions(2, true);
    write(&path, &records);
    let plan = archive::plan(&path).unwrap();
    archive::archive(&path, &plan).unwrap();
    (path, plan.archive, records)
}

#[test]
fn an_altered_missing_or_misnamed_archive_breaks_the_chain_but_not_the_resume() {
    let dir = tempfile::tempdir().unwrap();
    let (path, a, _) = archived(dir.path());
    let whole = resumed(&path).0.snapshot();

    // One byte changed.
    let mut bytes = std::fs::read(&a).unwrap();
    let k = bytes.len() / 2;
    bytes[k] = if bytes[k] == b'1' { b'2' } else { b'1' };
    std::fs::write(&a, &bytes).unwrap();
    let err = archive::read_chain(&path).unwrap_err();
    assert!(err.contains("altered or replaced"), "{err}");
    assert_eq!(
        resumed(&path).0.snapshot(),
        whole,
        "a resume never reads it"
    );
    // A line dropped, so the count is off too.
    let lines: Vec<&str> = std::str::from_utf8(&bytes).unwrap().lines().collect();
    std::fs::write(&a, lines[1..].join("\n") + "\n").unwrap();
    assert!(archive::read_chain(&path).unwrap_err().contains("altered"));
    // Gone.
    std::fs::remove_file(&a).unwrap();
    let err = archive::read_chain(&path).unwrap_err();
    assert!(
        err.contains("j.1.jsonl") && err.contains("links to"),
        "{err}"
    );

    // A link naming a path elsewhere, or no file, or itself.
    for (name, why) in [
        ("../j.1.jsonl", "not a file name"),
        ("sub\\j.1.jsonl", "not a file name"),
        ("", "not a file name"),
        (".", "not a file name"),
        ("..", "not a file name"),
        ("j.jsonl", "loop"),
    ] {
        let mut now = journal::read(&path).unwrap();
        if let Record::Link { archive, .. } = &mut now[0] {
            *archive = name.into();
        }
        write(&path, &now);
        let err = archive::read_chain(&path).unwrap_err();
        assert!(err.contains(why), "{name}: {err}");
    }
}

#[test]
fn a_journal_that_does_not_continue_its_archive_breaks_the_chain() {
    let dir = tempfile::tempdir().unwrap();
    let (path, _, records) = archived(dir.path());
    // The checkpoint after the link swapped for an earlier one.
    let mut now = journal::read(&path).unwrap();
    let earlier = records
        .iter()
        .find(|r| matches!(r, Record::Checkpoint { .. }))
        .unwrap();
    now[1] = earlier.clone();
    write(&path, &now);
    let err = archive::read_chain(&path).unwrap_err();
    assert!(err.contains("is not the checkpoint"), "{err}");
}

#[test]
fn a_replay_of_an_archived_journal_needs_its_link_first_and_a_checkpoint_it_can_restore() {
    let dir = tempfile::tempdir().unwrap();
    let (path, _, _) = archived(dir.path());
    let now = journal::read(&path).unwrap();
    let mut e = engine();
    let err = |records: &[Record]| {
        let mut e = engine();
        journal::replay(&mut e, SEED, records)
            .unwrap_err()
            .to_string()
    };
    // The checkpoint missing after the link.
    let no_checkpoint = [now[0].clone()];
    assert!(err(&no_checkpoint).contains("not followed by its checkpoint"));
    assert_eq!(
        now.len(),
        2,
        "after a clean stop: the link and the checkpoint"
    );
    let swapped = [now[0].clone(), Record::Stop { ts: t(0) }, now[1].clone()];
    assert!(err(&swapped).contains("not followed by its checkpoint"));
    // Its state damaged: it says where the history before it is.
    let mut damaged = now.clone();
    if let Record::Checkpoint { hash, .. } = &mut damaged[1] {
        *hash = "0".repeat(64);
    }
    let e2 = err(&damaged);
    assert!(e2.contains("the history before it is in j.1.jsonl"), "{e2}");
    // A link to a checkpoint taken mid-session, and nothing after: the
    // session had not stopped.
    let (open, _) = sessions(1, false);
    let mid = open[checkpoint_at(&open)].clone();
    let mut e4 = engine();
    let rep = journal::replay(&mut e4, SEED, &[now[0].clone(), mid]).unwrap();
    assert!(!rep.stopped);
    assert!(replayed(&now).0.stopped);
    // The checkpoint it begins from is one compared, and so is each after.
    assert_eq!(rep.checkpoints, 1);
    // The session after the two archived, from the same engine.
    let (three, ends) = sessions(3, true);
    let mut longer = now.clone();
    longer.extend_from_slice(&three[ends[1]..]);
    let rep = replayed(&longer).0;
    assert_eq!(rep.checkpoints, checkpoints_in(&longer), "every one");
    assert_eq!(rep.checkpoint_mismatch, None);
    // A link anywhere but first.
    let (whole, _) = sessions(1, true);
    let mut late = whole.clone();
    late.insert(3, now[0].clone());
    let e3 = err(&late);
    assert!(
        e3.contains("record 3") && e3.contains("only ever a journal's first"),
        "{e3}"
    );
    // The link's seed is the journal's: another is refused, as a `Start`'s.
    let mut reseeded = now.clone();
    if let Record::Link { seed, .. } = &mut reseeded[0] {
        *seed = SEED + 1;
    }
    assert!(err(&reseeded).contains("seed"), "{}", err(&reseeded));
    // Another seed.
    assert!(
        journal::replay(&mut e, SEED + 1, &now)
            .unwrap_err()
            .to_string()
            .contains("seed")
    );
}

#[test]
fn only_a_build_that_restores_the_cut_resumes_from_it_and_verify_says_so() {
    for at_stop in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.jsonl");
        let (records, _) = sessions(2, at_stop);
        write(&path, &records);
        let before = std::fs::read(&path).unwrap();
        let plan = archive::plan(&path).unwrap();
        archive::verify(&path, &plan, engine()).unwrap();
        // State lost on load: the state differs (and, when inputs follow
        // the cut, maybe the commands too).
        let err = archive::verify(&path, &plan, engine_of(4, true, "counter")).unwrap_err();
        assert!(
            err.contains("not archived")
                && err.contains(&format!("record {}", plan.at))
                && err.contains("differ"),
            "{err}"
        );
        if at_stop {
            assert!(err.contains("the state differs"), "{err}");
        }
        // State kept, but other decisions: the commands differ, once
        // inputs follow the cut.
        let other = archive::verify(&path, &plan, engine_of(5, false, "counter"));
        if at_stop {
            other.unwrap();
        } else {
            let err = other.unwrap_err();
            assert!(err.contains("the commands differ"), "{err}");
        }
        // Other strategies: it does not restore.
        let err = archive::verify(&path, &plan, engine_of(4, false, "other")).unwrap_err();
        assert!(err.contains("does not restore"), "{err}");
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "verify changes nothing"
        );
        // A journal gone meanwhile; one that no longer replays.
        std::fs::remove_file(&path).unwrap();
        let err = archive::verify(&path, &plan, engine()).unwrap_err();
        assert!(err.contains("gone"), "{err}");
        std::fs::write(&path, "not json\n{}\n").unwrap();
        let err = archive::verify(&path, &plan, engine()).unwrap_err();
        assert!(err.contains("replay fails"), "{err}");
    }
}

#[test]
fn a_plan_that_a_resume_would_not_begin_at_is_not_verified() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("j.jsonl");
    let (records, _) = sessions(1, true);
    write(&path, &records);
    let mut plan = archive::plan(&path).unwrap();
    plan.at -= 1;
    let err = archive::verify(&path, &plan, engine()).unwrap_err();
    assert!(err.contains("does not begin there"), "{err}");
}
