//! The write-ahead journal: every input the engine saw, with its stamp, and
//! every command it produced, one JSON object per line.
//!
//! - An input is written before the engine sees it.
//! - The commands it caused are written, and synced to disk when they
//!   include orders, before any of them leaves the process.
//!
//! So after a crash the journal holds everything the venue may have been
//! told. Replaying the inputs through a fresh engine with the same strategies
//! and seed reproduces the commands exactly ([`replay`]), which both checks
//! determinism and rebuilds the engine's state on restart.
//!
//! The engine's own log lines are the exception: they are compared, but
//! only reported apart ([`ReplayReport::first_log_mismatch`]). Their words
//! change between versions, and a bot must still restart after an upgrade
//! on a journal whose every order, request and decision it reproduces. What
//! a strategy logs is the strategy's, and is held to the letter.
//!
//! Checkpoints ([`Record::Checkpoint`]) hold the engine's whole state between
//! two inputs. A restart restores the latest one and replays only what
//! follows it ([`resume`]); a replay from the start checks each one against
//! the engine it rebuilt.
//!
//! A journal's history up to a checkpoint can be moved to an archive file
//! ([`crate::archive`]): the journal then begins with a [`Record::Link`] to
//! it, followed by that checkpoint, from which a replay begins.

use std::{
    borrow::Borrow,
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::Path,
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use stratwright_core::{
    AccountEvent, Adoption, Bar, Command, ConfigChange, CorporateAction, DataEvent, DataPayload,
    Event, EventKind, OrderEvent, Quote, RequestId, SessionEvent, StrategyId, Timestamp, Trade,
};
use stratwright_engine::{Engine, EngineError, EngineSnapshot};

/// One thing from outside that the engine acted on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "k", content = "v", rename_all = "snake_case")]
pub enum Input {
    Session(SessionEvent),
    Corporate(CorporateAction),
    Account(AccountEvent),
    Order(OrderEvent),
    Quote(Quote),
    Trade(Trade),
    Bar(Bar),
    Data {
        req: RequestId,
        payload: DataPayload,
    },
    /// A config hot reload (see `ConfigChange`).
    Config(ConfigChange),
    /// Fire every timer due up to and including the stamp.
    Advance,
    /// The operator's kill switch: no new orders, closes included.
    /// (Journals from before automatic halts existed record every halt
    /// this way, and replay them as they ran.)
    Halt(String),
    /// An automatic halt (a loss limit, a dead feed, a reconcile mismatch,
    /// a stuck step): no new orders but closes that only reduce.
    AutoHalt(String),
}

impl Input {
    /// The event this input is, if it is one.
    pub fn from_event(ev: &Event) -> Option<Self> {
        Some(match &ev.kind {
            EventKind::Session(s) => Self::Session(*s),
            EventKind::Corporate(c) => Self::Corporate(*c),
            EventKind::Account(a) => Self::Account(a.clone()),
            EventKind::Order(o) => Self::Order(o.clone()),
            EventKind::Quote(q) => Self::Quote(*q),
            EventKind::Trade(t) => Self::Trade(*t),
            EventKind::Bar(b) => Self::Bar(*b),
            EventKind::Data(d) => Self::Data {
                req: d.req,
                payload: (*d.payload).clone(),
            },
            EventKind::Config(c) => Self::Config(c.clone()),
            EventKind::Timer(_) | EventKind::Custom(_) => return None,
        })
    }

    /// The engine event this input delivers; `None` for `Advance` and the
    /// halts.
    pub fn event_kind(&self) -> Option<EventKind> {
        Some(match self {
            Self::Session(s) => EventKind::Session(*s),
            Self::Corporate(c) => EventKind::Corporate(*c),
            Self::Account(a) => EventKind::Account(a.clone()),
            Self::Order(o) => EventKind::Order(o.clone()),
            Self::Quote(q) => EventKind::Quote(*q),
            Self::Trade(t) => EventKind::Trade(*t),
            Self::Bar(b) => EventKind::Bar(*b),
            Self::Config(c) => EventKind::Config(c.clone()),
            Self::Data { req, payload } => EventKind::Data(DataEvent {
                req: *req,
                payload: Arc::new(payload.clone()),
            }),
            Self::Advance | Self::Halt(_) | Self::AutoHalt(_) => return None,
        })
    }
}

/// A strategy's state as a journal's first start gave it
/// ([`Engine::seed_state`]): the text its `load` takes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seeded {
    pub strategy: StrategyId,
    pub state: String,
}

/// A journal line.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "r", rename_all = "snake_case")]
pub enum Record {
    /// The engine started at `ts`. `seed` is the engine's id seed; a replay
    /// must use the same one. `target` is the [`build_target`] that wrote
    /// it (absent in journals from before it was recorded).
    Start {
        ts: Timestamp,
        seed: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target: Option<String>,
        /// Positions the venue held when the journal began, taken into the
        /// books before the first start ([`Engine::adopt`]; see
        /// [`crate::adopt`]). Only ever in a journal's first `Start`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        adopted: Vec<Adoption>,
        /// The account's cash when the journal began, in place of the
        /// engine's configured cash ([`Engine::set_cash`]): taken from the
        /// account adopted from, when the runtime is told to (a dry run
        /// seeded from a recorded account). Only ever in a journal's first
        /// `Start`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cash: Option<stratwright_core::Money>,
        /// Strategies' states when the journal began, given them before the
        /// first start, before anything was adopted
        /// ([`Engine::seed_state`]): what another program or an earlier
        /// journal kept. Only ever in a journal's first `Start`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        seeded: Vec<Seeded>,
    },
    In {
        ts: Timestamp,
        input: Input,
    },
    /// The commands the preceding `Start`, `In` or `Stop` produced; left
    /// out when there were none.
    Out {
        cmds: Vec<Command>,
    },
    Stop {
        ts: Timestamp,
    },
    /// The engine's whole state at `ts`, between two inputs: an
    /// [`EngineSnapshot`] as JSON text, and the SHA-256 of that text in
    /// hex. The text is kept as written (a string, not nested JSON), so the
    /// hash covers exactly these bytes, and a state another version wrote
    /// is skipped rather than making the journal unreadable.
    ///
    /// Written by the runtime at intervals and at a clean stop, only when
    /// every strategy saves its state (see [`checkpoint`]).
    Checkpoint {
        ts: Timestamp,
        hash: String,
        state: String,
    },
    /// Only ever a journal's first record: its history up to the checkpoint
    /// that follows was moved to `archive`, a file beside it, by
    /// [`crate::archive::archive`]. The archive holds `records` records,
    /// the last of them that checkpoint, and its bytes hash to `sha256`
    /// (hex). `part` numbers it along the chain of archives, 1 the oldest;
    /// `seed` and `target` are the journal's, as its archived `Start`s had
    /// them. A replay restores the engine from the checkpoint that follows
    /// ([`crate::archive::read_chain`] reads the whole history).
    Link {
        archive: String,
        sha256: String,
        records: u64,
        part: u32,
        seed: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target: Option<String>,
    },
}

/// The platform this build runs on: architecture, OS and C library, as in
/// `x86_64-linux-gnu`.
///
/// Strategies' floating-point math (`exp`, `ln`, `powf`) comes from the
/// platform's libm, and glibc, musl and others round some results
/// differently. A journal records where it was written, and a replay
/// elsewhere is refused rather than allowed to diverge by a bit.
pub fn build_target() -> String {
    let libc = if cfg!(target_env = "gnu") {
        "gnu"
    } else if cfg!(target_env = "musl") {
        "musl"
    } else if cfg!(target_env = "msvc") {
        "msvc"
    } else {
        "none"
    };
    format!("{}-{}-{libc}", std::env::consts::ARCH, std::env::consts::OS)
}

/// Applies one input to the engine, the same way live and in replay: fire
/// the timers due before `ts`, then the input itself.
pub fn apply(
    engine: &mut Engine,
    ts: Timestamp,
    input: &Input,
) -> Result<Vec<Command>, EngineError> {
    match input {
        Input::Advance => Ok(engine
            .advance_to(ts.saturating_add(std::time::Duration::from_nanos(1)))?
            .to_vec()),
        Input::Halt(reason) => {
            let cmds = engine.advance_to(ts)?.to_vec();
            engine.halt(reason.clone());
            Ok(cmds)
        }
        Input::AutoHalt(reason) => {
            let cmds = engine.advance_to(ts)?.to_vec();
            engine.halt_automatic(reason.clone());
            Ok(cmds)
        }
        _ => {
            let mut cmds = engine.advance_to(ts)?.to_vec();
            let kind = input.event_kind().expect("every other input is an event");
            cmds.extend_from_slice(engine.step(&Event::new(ts, kind))?);
            Ok(cmds)
        }
    }
}

/// Whether a batch of commands asks the venue to change anything. Those
/// are synced to disk before they are sent.
pub fn touches_orders(cmds: &[Command]) -> bool {
    cmds.iter().any(|c| {
        matches!(
            c,
            Command::Submit { .. }
                | Command::SubmitCombo { .. }
                | Command::Cancel { .. }
                | Command::Replace { .. }
        )
    })
}

#[derive(Debug)]
pub struct Journal {
    w: BufWriter<File>,
    records: u64,
}

impl Journal {
    /// Opens `path` for appending, creating it if needed. `valid_len`
    /// (from [`read_valid`]) cuts off a torn tail first.
    pub fn open(path: &Path, valid_len: Option<u64>) -> io::Result<Self> {
        if let Some(len) = valid_len {
            OpenOptions::new().write(true).open(path)?.set_len(len)?;
        }
        let f = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            w: BufWriter::new(f),
            records: 0,
        })
    }

    pub fn write(&mut self, r: &Record) -> io::Result<()> {
        serde_json::to_writer(&mut self.w, r)?;
        self.w.write_all(b"\n")?;
        self.records += 1;
        Ok(())
    }

    /// Hands everything written so far to the OS.
    pub fn flush(&mut self) -> io::Result<()> {
        self.w.flush()
    }

    /// Flushes and waits for the disk.
    pub fn sync(&mut self) -> io::Result<()> {
        self.w.flush()?;
        self.w.get_ref().sync_data()
    }

    pub fn records(&self) -> u64 {
        self.records
    }
}

/// Reads a journal. A torn last line (a crash mid-write) is dropped; any
/// other bad line is an error.
pub fn read(path: &Path) -> io::Result<Vec<Record>> {
    read_valid(path).map(|(r, _)| r)
}

/// [`read`], plus the length in bytes of the part that holds whole
/// records: where appending must resume.
pub fn read_valid(path: &Path) -> io::Result<(Vec<Record>, u64)> {
    let mut it = records(path)?;
    let out = it
        .by_ref()
        .map(|r| r.map(|(_, rec)| rec))
        .collect::<io::Result<_>>()?;
    Ok((out, it.valid()))
}

/// A journal's records one at a time, as [`read`] reads them, each with the
/// byte offset it begins at: memory for one record, however long the
/// journal.
pub fn records(path: &Path) -> io::Result<Records> {
    records_from(path, 0, 0)
}

/// [`records`] from the record that begins at byte `offset` and is record
/// `index` (counted from 0), without reading what comes before it. A
/// reader that stops resumes with `records_from(path, r.valid(),
/// r.index())`, where `r` is the [`Records`] it stopped with.
///
/// For a journal that is still being written, a last line that is only
/// partly written is not read: the records end there, and `valid()` and
/// `index()` stay at that line's start. A later call from the same place
/// reads the line once it is complete.
///
/// An `offset` past the file's end, or one in the middle of a line, is an
/// error of kind [`io::ErrorKind::InvalidInput`], and so is record 0 at
/// any `offset` other than 0. A line holds no newline of its own, so the
/// check is exact, and it reads one byte. `index` is otherwise taken on
/// trust: it numbers the records, and the lines an error names.
///
/// Offsets hold for this file only. [`crate::archive`] replaces the file
/// with one that begins with a [`Record::Link`], and its records are
/// numbered from 0 again.
pub fn records_from(path: &Path, offset: u64, index: usize) -> io::Result<Records> {
    let refuse = |why: String| Err(io::Error::new(io::ErrorKind::InvalidInput, why));
    let mut f = File::open(path)?;
    let len = f.metadata()?.len();
    if offset > len {
        return refuse(format!(
            "journal offset {offset} is past its end ({len} bytes)"
        ));
    }
    if offset == 0 && index != 0 {
        return refuse(format!("journal offset 0 is record 0, not record {index}"));
    }
    if offset > 0 {
        // The byte before a record is the newline that ended the one
        // before it. Reading it leaves the file at `offset`.
        f.seek(SeekFrom::Start(offset - 1))?;
        let mut before = [0u8];
        f.read_exact(&mut before)?;
        if before != *b"\n" {
            return refuse(format!(
                "journal offset {offset} is not where a record begins"
            ));
        }
    }
    Ok(Records {
        r: BufReader::new(f),
        buf: String::new(),
        index,
        valid: offset,
        done: false,
    })
}

/// See [`records`].
#[derive(Debug)]
pub struct Records {
    r: BufReader<File>,
    buf: String,
    index: usize,
    valid: u64,
    done: bool,
}

impl Records {
    /// The bytes of whole records read so far: once the records are done,
    /// where appending must resume. Also where the next record begins.
    pub fn valid(&self) -> u64 {
        self.valid
    }

    /// The index of the next record: the number of whole records before
    /// [`valid`](Self::valid), counting from the `index` the reader began
    /// at ([`records_from`]).
    pub fn index(&self) -> usize {
        self.index
    }

    fn read(&mut self) -> io::Result<Option<(u64, Record)>> {
        self.buf.clear();
        let len = self.r.read_line(&mut self.buf)?;
        // Only the last line can be torn: unended, or (cut at a newline
        // inside a string) unreadable.
        let Some(line) = self.buf.strip_suffix('\n') else {
            return Ok(None);
        };
        match serde_json::from_str(line) {
            Ok(rec) => {
                let at = self.valid;
                self.valid += len as u64;
                self.index += 1;
                Ok(Some((at, rec)))
            }
            Err(_) if self.r.fill_buf()?.is_empty() => Ok(None),
            Err(e) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("journal line {}: {e}", self.index + 1),
            )),
        }
    }
}

impl Iterator for Records {
    type Item = io::Result<(u64, Record)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let r = self.read().transpose();
        self.done = !matches!(r, Some(Ok(_)));
        r
    }
}

/// The id seed a journal was started with: what a resume or replay must
/// use. `None` for a missing or empty journal. Reads only up to the first
/// `Start` (or the [`Record::Link`] an archived journal begins with).
pub fn seed_of(path: &Path) -> io::Result<Option<u64>> {
    let it = match records(path) {
        Ok(it) => it,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    for r in it {
        if let (_, Record::Start { seed, .. } | Record::Link { seed, .. }) = r? {
            return Ok(Some(seed));
        }
    }
    Ok(None)
}

/// The SHA-256 of a checkpoint's state text, in lowercase hex.
pub fn state_hash(text: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(64);
    for b in Sha256::digest(text.as_bytes()) {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// A checkpoint of `engine` at `ts`, or `None` when it could not be
/// restored: a strategy saves no state ([`Strategy::save`] returns `None`,
/// always or just now). Declining costs only the strategies' `save` calls.
///
/// [`Strategy::save`]: stratwright_engine::Strategy::save
pub fn checkpoint(engine: &Engine, ts: Timestamp) -> Option<Record> {
    let snap = engine.restorable_snapshot().ok()?;
    let state = serde_json::to_string(&snap).ok()?;
    Some(Record::Checkpoint {
        ts,
        hash: state_hash(&state),
        state,
    })
}

/// The snapshot a checkpoint holds, if an engine can be restored from it:
/// its text hashes to `hash`, reads as an [`EngineSnapshot`] and writes back
/// byte for byte (a state from another version, with a field this one lacks
/// or does not know, does not), and every strategy saved its state.
pub fn checkpoint_snapshot(hash: &str, state: &str) -> Result<EngineSnapshot, String> {
    if state_hash(state) != hash {
        return Err("its state does not match its hash".into());
    }
    let snap: EngineSnapshot =
        serde_json::from_str(state).map_err(|e| format!("its state does not read: {e}"))?;
    if serde_json::to_string(&snap).ok().as_deref() != Some(state) {
        return Err("its state was written by another version".into());
    }
    let missing: Vec<&str> = snap.unrestorable().collect();
    if !missing.is_empty() {
        return Err(format!("strategies saved no state: {missing:?}"));
    }
    Ok(snap)
}

/// Whether `engine`'s state is the one `hash` was taken of.
fn state_matches(engine: &Engine, hash: &str) -> bool {
    serde_json::to_string(&engine.snapshot()).is_ok_and(|t| state_hash(&t) == hash)
}

#[derive(Debug, Default, PartialEq)]
pub struct ReplayReport {
    pub inputs: u64,
    pub commands: u64,
    /// The first place the replayed commands differ from the journal's:
    /// (record index, journaled, replayed). The engine's own log lines do
    /// not count.
    pub first_mismatch: Option<(usize, Vec<Command>, Vec<Command>)>,
    /// The first place where only the engine's own log lines differ, as
    /// [`Self::first_mismatch`]: another version, which words them
    /// otherwise, wrote the journal.
    pub first_log_mismatch: Option<(usize, Vec<Command>, Vec<Command>)>,
    /// The journal ends after an input whose commands were never written
    /// (a crash between the two): those commands, which were never sent.
    pub torn: Vec<Command>,
    /// The last session ended with `Stop` (or there was none).
    pub stopped: bool,
    /// Checkpoints compared with the engine the replay rebuilt (the one it
    /// began from included).
    pub checkpoints: u64,
    /// The first checkpoint (record index) whose hash is not of the rebuilt
    /// engine's state there. For the checkpoint a replay began from: a
    /// strategy's state did not survive save, load, save.
    pub checkpoint_mismatch: Option<usize>,
    /// The checkpoint (record index) the replay began from, restoring the
    /// engine, instead of the journal's start.
    pub restored_from: Option<usize>,
    /// [`resume`]: the latest checkpoint (record index), and why the replay
    /// did not begin from it.
    pub checkpoint_skipped: Option<(usize, String)>,
}

/// A log line of the engine's own, not a strategy's.
fn engine_log(c: &Command) -> bool {
    matches!(c, Command::Log { strategy: None, .. })
}

/// Whether two batches are the same but for the engine's own log lines.
fn same_but_engine_logs(a: &[Command], b: &[Command]) -> bool {
    let rest = |c: &&Command| !engine_log(c);
    a.iter().filter(rest).eq(b.iter().filter(rest))
}

#[derive(Debug)]
pub enum ReplayError {
    Engine(EngineError),
    /// The journal does not start with `Start` (or a [`Record::Link`]
    /// and its checkpoint), or the seed or the build target differs.
    Header(String),
    /// [`replay_from`]: the engine cannot be restored from that record.
    /// The engine is unchanged.
    Checkpoint(String),
    /// [`resume_path`]: the journal could not be read.
    Io(io::Error),
}

impl std::fmt::Display for ReplayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Engine(e) => write!(f, "replay: {e}"),
            Self::Header(s) => write!(f, "replay: {s}"),
            Self::Checkpoint(s) => write!(f, "replay: checkpoint {s}"),
            Self::Io(e) => write!(f, "replay: {e}"),
        }
    }
}

impl std::error::Error for ReplayError {}

/// Every session's header: the journal begins with one (or with the link
/// to its archive), each was written with `seed`, and on this platform.
fn check_headers(seed: u64, records: &[Record]) -> Result<(), ReplayError> {
    let starts = records.iter().filter_map(header);
    check_starts(seed, records.first().and_then(header).is_some(), starts)
}

/// A `Start`'s or a `Link`'s seed and target.
fn header(r: &Record) -> Option<(u64, Option<&str>)> {
    match r {
        Record::Start { seed, target, .. } | Record::Link { seed, target, .. } => {
            Some((*seed, target.as_deref()))
        }
        _ => None,
    }
}

/// [`check_headers`], given whether the journal begins with `Start` (or
/// `Link`) and each one's seed and target.
fn check_starts<'a>(
    seed: u64,
    begins: bool,
    starts: impl IntoIterator<Item = (u64, Option<&'a str>)>,
) -> Result<(), ReplayError> {
    if !begins {
        return Err(ReplayError::Header(
            "journal does not begin with start".into(),
        ));
    }
    let here = build_target();
    for (s, target) in starts {
        if s != seed {
            return Err(ReplayError::Header(format!(
                "journal seed {s}, engine seed {seed}"
            )));
        }
        if let Some(t) = target
            && t != here
        {
            return Err(ReplayError::Header(format!(
                "journal written on {t}, replaying on {here}: floating-point results \
                 may differ, so it replays only where it was written"
            )));
        }
    }
    Ok(())
}

/// Feeds a journal's inputs through `engine` (built like the recorded one,
/// not started) and compares every batch of commands with the recorded
/// batch, and every checkpoint with the engine's state there. Afterwards
/// the engine holds the recorded session's state.
pub fn replay(
    engine: &mut Engine,
    seed: u64,
    records: &[Record],
) -> Result<ReplayReport, ReplayError> {
    check_headers(seed, records)?;
    let mut rep = ReplayReport {
        stopped: true,
        ..ReplayReport::default()
    };
    replay_records(engine, records.iter().enumerate().map(Ok), &mut rep)?;
    Ok(rep)
}

/// [`replay`], beginning at the checkpoint `records[at]`: restores `engine`
/// (built like the recorded one, not started) from it, then replays only
/// the records after it. Refused, leaving the engine unchanged, when the
/// checkpoint cannot be restored (see [`checkpoint_snapshot`] and
/// [`Engine::restore`]).
pub fn replay_from(
    engine: &mut Engine,
    seed: u64,
    records: &[Record],
    at: usize,
) -> Result<ReplayReport, ReplayError> {
    check_headers(seed, records)?;
    let Some(Record::Checkpoint { hash, state, .. }) = records.get(at) else {
        return Err(ReplayError::Checkpoint(format!(
            "record {at}: not a checkpoint"
        )));
    };
    let mut rep = restore_at(engine, at, hash, state)?;
    let after = records.iter().enumerate().skip(at + 1).map(Ok);
    replay_records(engine, after, &mut rep)?;
    Ok(rep)
}

/// Restores `engine` from the checkpoint at record `at`: the report of a
/// replay that begins there.
fn restore_at(
    engine: &mut Engine,
    at: usize,
    hash: &str,
    state: &str,
) -> Result<ReplayReport, ReplayError> {
    let snap = checkpoint_snapshot(hash, state)
        .map_err(|e| ReplayError::Checkpoint(format!("record {at}: {e}")))?;
    let started = snap.started();
    engine
        .restore(snap)
        .map_err(|e| ReplayError::Checkpoint(format!("record {at}: {e}")))?;
    Ok(ReplayReport {
        stopped: !started,
        checkpoints: 1,
        checkpoint_mismatch: (!state_matches(engine, hash)).then_some(at),
        restored_from: Some(at),
        ..ReplayReport::default()
    })
}

/// How a restart continues a journal: from its latest checkpoint when the
/// engine can be restored from it ([`replay_from`]), else from the start
/// ([`replay`]), saying why in [`ReplayReport::checkpoint_skipped`].
pub fn resume(
    engine: &mut Engine,
    seed: u64,
    records: &[Record],
) -> Result<ReplayReport, ReplayError> {
    let Some(at) = records
        .iter()
        .rposition(|r| matches!(r, Record::Checkpoint { .. }))
    else {
        return replay(engine, seed, records);
    };
    match replay_from(engine, seed, records, at) {
        Err(ReplayError::Checkpoint(why)) => {
            let mut rep = replay(engine, seed, records)?;
            rep.checkpoint_skipped = Some((at, why));
            Ok(rep)
        }
        r => r,
    }
}

/// The most bytes of records after a journal's latest checkpoint that
/// [`resume_path`] holds in memory; past it, it reads them again.
pub const KEEP: u64 = 16 << 20;

/// What [`resume_path`] read and replayed.
#[derive(Debug, PartialEq)]
pub struct Resumed {
    /// The replay's report: the default when the journal holds no records.
    pub report: ReplayReport,
    /// The records the journal holds; none: nothing was replayed.
    pub records: usize,
    /// The bytes of whole records: where appending must resume.
    pub valid: u64,
}

/// [`resume`], reading the journal at `path` as it goes: memory for at most
/// `keep` bytes of records ([`KEEP`]), however long the journal. `None`
/// when there is no journal.
///
/// One pass reads every record, showing each to `observe` with its index,
/// and notes the latest checkpoint, keeping the records from it while they
/// fit in `keep`. The engine is restored from it, and what follows it is
/// replayed: from memory, or read again from the checkpoint. A replay from
/// the start (no checkpoint, or one that cannot be restored) reads the
/// journal again, unless all of it fit.
pub fn resume_path(
    engine: &mut Engine,
    seed: u64,
    path: &Path,
    keep: u64,
    mut observe: impl FnMut(usize, &Record),
) -> Result<Option<Resumed>, ReplayError> {
    let mut it = match records(path) {
        Ok(it) => it,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(ReplayError::Io(e)),
    };
    let (mut n, mut begins, mut starts) = (0, false, vec![]);
    // The latest checkpoint (its index and offset), and the records from it
    // (from the start, before one) while they fit.
    let mut latest: Option<(usize, u64)> = None;
    let (mut kept, mut kept_bytes) = (Some(vec![]), 0);
    while let Some(r) = it.next() {
        let (offset, rec) = r.map_err(ReplayError::Io)?;
        observe(n, &rec);
        match &rec {
            Record::Start { seed, target, .. } | Record::Link { seed, target, .. } => {
                begins |= n == 0;
                starts.push((*seed, target.clone()));
            }
            Record::Checkpoint { .. } => {
                latest = Some((n, offset));
                (kept, kept_bytes) = (Some(vec![]), 0);
            }
            _ => {}
        }
        if let Some(k) = &mut kept {
            kept_bytes += it.valid() - offset;
            if kept_bytes > keep {
                kept = None;
            } else {
                k.push(rec);
            }
        }
        n += 1;
    }
    let valid = it.valid();
    drop(it);
    if n == 0 {
        return Ok(Some(Resumed {
            report: ReplayReport::default(),
            records: 0,
            valid,
        }));
    }
    check_starts(seed, begins, starts.iter().map(|(s, t)| (*s, t.as_deref())))?;
    let from_start = |engine: &mut Engine, kept: Option<Vec<Record>>| {
        let mut rep = ReplayReport {
            stopped: true,
            ..ReplayReport::default()
        };
        match kept {
            Some(k) => replay_records(engine, k.into_iter().enumerate().map(Ok), &mut rep)?,
            None => replay_records(engine, stream(path, 0, 0)?, &mut rep)?,
        }
        Ok::<_, ReplayError>(rep)
    };
    let report = match latest {
        None => from_start(engine, kept)?,
        Some((at, offset)) => {
            let mut tail: Box<dyn Iterator<Item = Result<(usize, Record), ReplayError>>> =
                match kept {
                    Some(k) => {
                        Box::new(k.into_iter().enumerate().map(move |(i, r)| Ok((at + i, r))))
                    }
                    None => Box::new(stream(path, offset, at)?),
                };
            let Some(Ok((_, Record::Checkpoint { hash, state, .. }))) = tail.next() else {
                return Err(ReplayError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("record {at} changed while it was read"),
                )));
            };
            match restore_at(engine, at, &hash, &state) {
                Ok(mut rep) => {
                    replay_records(engine, tail, &mut rep)?;
                    rep
                }
                Err(ReplayError::Checkpoint(why)) => {
                    drop(tail);
                    let mut rep = from_start(engine, None)?;
                    rep.checkpoint_skipped = Some((at, why));
                    rep
                }
                Err(e) => return Err(e),
            }
        }
    };
    Ok(Some(Resumed {
        report,
        records: n,
        valid,
    }))
}

/// The records from byte `offset`, record `index`, numbered.
fn stream(
    path: &Path,
    offset: u64,
    index: usize,
) -> Result<impl Iterator<Item = Result<(usize, Record), ReplayError>>, ReplayError> {
    let it = records_from(path, offset, index).map_err(ReplayError::Io)?;
    Ok(it
        .enumerate()
        .map(move |(k, r)| r.map(|(_, rec)| (index + k, rec)).map_err(ReplayError::Io)))
}

/// Replays `records`, each with its index in the journal, into `rep`.
fn replay_records<R: Borrow<Record>>(
    engine: &mut Engine,
    records: impl IntoIterator<Item = Result<(usize, R), ReplayError>>,
    rep: &mut ReplayReport,
) -> Result<(), ReplayError> {
    let mut pending: Option<(usize, Vec<Command>)> = None;
    // A link was the first record: the checkpoint next is the beginning.
    let mut linked: Option<(usize, String)> = None;
    let check = |rep: &mut ReplayReport, at: usize, got: Vec<Command>, want: &[Command]| {
        rep.commands += want.len() as u64;
        if got == want {
            return;
        }
        let first = if same_but_engine_logs(&got, want) {
            &mut rep.first_log_mismatch
        } else {
            &mut rep.first_mismatch
        };
        if first.is_none() {
            *first = Some((at, want.to_vec(), got));
        }
    };
    for item in records {
        let (i, r) = item?;
        let r = r.borrow();
        if let Some((at, archive)) = linked.take() {
            let Record::Checkpoint { hash, state, .. } = r else {
                return Err(ReplayError::Header(format!(
                    "record {i}: the link at record {at} is not followed by its checkpoint"
                )));
            };
            let begun = restore_at(engine, i, hash, state).map_err(|e| match e {
                ReplayError::Checkpoint(why) => {
                    ReplayError::Checkpoint(format!("{why}; the history before it is in {archive}"))
                }
                e => e,
            })?;
            rep.checkpoints += begun.checkpoints;
            rep.checkpoint_mismatch = rep.checkpoint_mismatch.or(begun.checkpoint_mismatch);
            rep.restored_from = begun.restored_from;
            rep.stopped = begun.stopped;
            continue;
        }
        // A batch with no `Out` after it produced no commands.
        if !matches!(r, Record::Out { .. })
            && let Some((at, got)) = pending.take()
        {
            check(rep, at, got, &[]);
        }
        match r {
            Record::Start {
                ts,
                adopted,
                cash,
                seeded,
                ..
            } => {
                for s in seeded {
                    engine
                        .seed_state(s.strategy, &s.state)
                        .map_err(ReplayError::Engine)?;
                }
                if let Some(c) = cash {
                    engine.set_cash(*c).map_err(ReplayError::Engine)?;
                }
                let mut got = vec![];
                for a in adopted {
                    got.extend(engine.adopt(a).map_err(ReplayError::Engine)?);
                }
                // A later session restarts the same engine after its `Stop`.
                got.extend_from_slice(engine.start(*ts).map_err(ReplayError::Engine)?);
                pending = Some((i, got));
                rep.stopped = false;
            }
            Record::In { ts, input } => {
                rep.inputs += 1;
                pending = Some((i, apply(engine, *ts, input).map_err(ReplayError::Engine)?));
            }
            Record::Stop { ts } => {
                pending = Some((i, engine.stop(*ts).map_err(ReplayError::Engine)?.to_vec()));
                rep.stopped = true;
            }
            Record::Out { cmds } => {
                let Some((at, got)) = pending.take() else {
                    return Err(ReplayError::Header(format!(
                        "output at record {i} without input"
                    )));
                };
                check(rep, at, got, cmds);
            }
            Record::Checkpoint { hash, .. } => {
                rep.checkpoints += 1;
                if rep.checkpoint_mismatch.is_none() && !state_matches(engine, hash) {
                    rep.checkpoint_mismatch = Some(i);
                }
            }
            Record::Link { archive, .. } => {
                if i != 0 {
                    return Err(ReplayError::Header(format!(
                        "record {i}: a link is only ever a journal's first record"
                    )));
                }
                linked = Some((i, archive.clone()));
            }
        }
    }
    if let Some((at, _)) = linked {
        return Err(ReplayError::Header(format!(
            "the link at record {at} is not followed by its checkpoint"
        )));
    }
    // The last batch's commands were computed but never written, so never
    // sent (orders are synced before they leave).
    rep.torn = pending.map(|(_, got)| got).unwrap_or_default();
    Ok(())
}

#[cfg(test)]
mod tests {
    use stratwright_core::{
        ChainGreeks, ChainQuote, Decision, Field, InstrumentId, QuoteAt, StrategyId, SymbolId,
    };

    use super::*;

    #[test]
    fn build_target_names_arch_os_and_libc() {
        let t = build_target();
        let parts: Vec<&str> = t.split('-').collect();
        assert_eq!(parts.len(), 3, "{t}");
        assert_eq!(parts[0], std::env::consts::ARCH);
        assert_eq!(parts[1], std::env::consts::OS);
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        assert_eq!(parts[2], "gnu");
    }

    fn bare_engine() -> Engine {
        Engine::new(
            stratwright_engine::EngineConfig::new(
                stratwright_core::VenueCapabilities::permissive(),
                stratwright_core::Money::ZERO,
            ),
            stratwright_core::Instruments::new(),
        )
    }

    fn start(ts: i64, target: Option<&str>) -> Record {
        Record::Start {
            ts: Timestamp::from_secs(ts),
            seed: 9,
            target: target.map(str::to_owned),
            adopted: vec![],
            cash: None,
            seeded: vec![],
        }
    }

    /// A first `Start`'s adoptions read back exactly and replay into the
    /// books, with no venue; one the engine refuses fails the replay.
    #[test]
    fn adoptions_journaled_in_a_start_replay_into_the_books() {
        use stratwright_core::{Adoption, Instrument, Price, Qty};
        let put = Instrument::with_defaults(InstrumentId::parse_occ("SPY270115P00500000").unwrap());
        let adopted = vec![Adoption {
            strategy: "s".into(),
            instrument: put.clone(),
            qty: Qty(rust_decimal_macros::dec!(-2)),
            avg_cost: Price(rust_decimal_macros::dec!(4.2)),
        }];
        let rec = Record::Start {
            ts: Timestamp::from_secs(1000),
            seed: 9,
            target: None,
            adopted: adopted.clone(),
            cash: None,
            seeded: vec![],
        };
        let line = serde_json::to_string(&rec).unwrap();
        assert!(line.contains(r#""adopted":[{"strategy":"s","#), "{line}");
        assert!(!line.contains("cash"), "{line}");
        assert_eq!(serde_json::from_str::<Record>(&line).unwrap(), rec);
        // With the account's cash: written, read back.
        let Record::Start {
            ts, seed, target, ..
        } = rec.clone()
        else {
            unreachable!()
        };
        let with_cash = Record::Start {
            ts,
            seed,
            target,
            adopted: adopted.clone(),
            cash: Some(stratwright_core::Money(rust_decimal_macros::dec!(25000.5))),
            seeded: vec![],
        };
        let cash_line = serde_json::to_string(&with_cash).unwrap();
        assert!(cash_line.contains(r#""cash":"#), "{cash_line}");
        assert!(!cash_line.contains("seeded"), "{cash_line}");
        assert_eq!(
            serde_json::from_str::<Record>(&cash_line).unwrap(),
            with_cash
        );
        // With seeded states: written as the strategy's id and its text.
        let with_seeds = Record::Start {
            ts,
            seed,
            target: None,
            adopted: vec![],
            cash: None,
            seeded: vec![Seeded {
                strategy: StrategyId(1),
                state: r#"{"mark":"5"}"#.into(),
            }],
        };
        let seeds_line = serde_json::to_string(&with_seeds).unwrap();
        assert_eq!(
            seeds_line,
            r#"{"r":"start","ts":1000000000000,"seed":9,"seeded":[{"strategy":1,"state":"{\"mark\":\"5\"}"}]}"#
        );
        assert_eq!(
            serde_json::from_str::<Record>(&seeds_line).unwrap(),
            with_seeds
        );

        struct Idle;
        impl stratwright_engine::Strategy for Idle {
            fn name(&self) -> &str {
                "s"
            }
            fn on_event(&mut self, _: &Event, _: &mut stratwright_engine::Ctx<'_>) {}
        }
        let engine = || {
            let mut e = bare_engine();
            e.add_strategy(Box::new(Idle)).unwrap();
            e
        };
        // The adoption's registration is the session's first output.
        let out = Record::Out {
            cmds: vec![Command::Register {
                sym: stratwright_core::SymbolId(0),
                instrument: put,
            }],
        };
        let mut e = engine();
        let rep = replay(&mut e, 9, &[rec.clone(), out.clone()]).unwrap();
        assert_eq!(rep.first_mismatch, None);
        assert_eq!(
            e.ledger().qty(stratwright_core::SymbolId(0)),
            Qty(rust_decimal_macros::dec!(-2))
        );
        assert_eq!(e.ledger().cash(), stratwright_core::Money::ZERO);
        // The journaled cash replaces the configured, before the adoption.
        let mut e = engine();
        let rep = replay(&mut e, 9, &[with_cash, out.clone()]).unwrap();
        assert_eq!(rep.first_mismatch, None);
        assert_eq!(
            e.ledger().cash(),
            stratwright_core::Money(rust_decimal_macros::dec!(25000.5))
        );
        assert_eq!(
            e.ledger().qty(stratwright_core::SymbolId(0)),
            Qty(rust_decimal_macros::dec!(-2))
        );
        // Without the registration journaled, the replay diverges.
        let rep = replay(
            &mut engine(),
            9,
            &[rec.clone(), Record::Out { cmds: vec![] }],
        )
        .unwrap();
        // Reported at the input whose output differs: the `Start`.
        assert_eq!(rep.first_mismatch.map(|(at, ..)| at), Some(0));
        // An adoption for a strategy this engine lacks is refused.
        assert!(matches!(
            replay(&mut bare_engine(), 9, &[rec]),
            Err(ReplayError::Engine(EngineError::Adoption(_)))
        ));
    }

    /// A journal of 0.1.0's, whose engine printed its limits without
    /// `band_max_age`: the words differ, the replay does not. Anything but
    /// the engine's own log lines still must match.
    #[test]
    fn only_the_engines_own_log_lines_may_be_worded_otherwise() {
        let old = [
            r#"{"r":"in","ts":1796957269406582467,"input":{"k":"config","v":{"target":null,"text":"max_order_notional=50"}}}"#,
            r#"{"r":"out","cmds":[{"Log":{"strategy":null,"level":"Info","msg":"risk limits changed: RiskLimits { max_order_notional: Some(Money(50)) }"}}]}"#,
        ]
        .map(|l| serde_json::from_str::<Record>(l).unwrap());
        let replay = |out: Vec<Command>| {
            let records = [
                start(1_796_957_269, None),
                old[0].clone(),
                Record::Out { cmds: out },
            ];
            replay(&mut bare_engine(), 9, &records).unwrap()
        };
        let Record::Out { cmds } = &old[1] else {
            panic!("{old:?}")
        };

        let rep = replay(cmds.clone());
        assert_eq!(rep.first_mismatch, None);
        let (at, want, got) = rep.first_log_mismatch.unwrap();
        assert_eq!((at, &want), (1, cmds));
        assert!(matches!(&got[..], [Command::Log { msg, .. }] if msg.contains("band_max_age")));
        // Its own words: nothing to report.
        let same = replay(got.clone());
        assert_eq!((same.first_mismatch, same.first_log_mismatch), (None, None));
        // A line more or less is wording too.
        let rep = replay(vec![]);
        assert_eq!(rep.first_mismatch, None);
        assert_eq!(rep.first_log_mismatch.map(|(at, ..)| at), Some(1));

        // Anything else beside it is not.
        for other in [
            Command::Log {
                strategy: Some(StrategyId(0)),
                level: stratwright_core::LogLevel::Info,
                msg: "a strategy's".into(),
            },
            Command::Subscribe {
                sym: stratwright_core::SymbolId(0),
            },
        ] {
            let mut out = cmds.clone();
            out.push(other);
            let rep = replay(out.clone());
            assert_eq!(rep.first_mismatch, Some((1, out, got.clone())));
            assert_eq!(rep.first_log_mismatch, None);
        }
    }

    /// Journals from before the target was recorded still read and replay;
    /// a journal from another platform, in any session, is refused.
    #[test]
    fn replay_checks_the_build_target_of_every_session() {
        let old = r#"{"r":"start","ts":1000000000000,"seed":9}"#;
        let rec: Record = serde_json::from_str(old).unwrap();
        assert_eq!(rec, start(1000, None));
        assert_eq!(serde_json::to_string(&rec).unwrap(), old, "old shape kept");

        let here = build_target();
        let stop = |ts| Record::Stop {
            ts: Timestamp::from_secs(ts),
        };
        for ok in [
            vec![start(1, None)],
            vec![start(1, Some(&here))],
            vec![start(1, None), stop(2), start(3, Some(&here))],
        ] {
            let rep = replay(&mut bare_engine(), 9, &ok).unwrap();
            assert_eq!(rep.first_mismatch, None);
        }
        for bad in [
            vec![start(1, Some("aarch64-linux-musl"))],
            vec![
                start(1, Some(&here)),
                stop(2),
                start(3, Some("aarch64-linux-musl")),
            ],
        ] {
            let e = replay(&mut bare_engine(), 9, &bad).unwrap_err();
            let msg = e.to_string();
            assert!(
                msg.contains("aarch64-linux-musl") && msg.contains(&here),
                "{msg}"
            );
        }
        let e = replay(&mut bare_engine(), 8, &[start(1, Some(&here))]).unwrap_err();
        assert!(e.to_string().contains("seed"), "{e}");
    }

    fn data_line(payload: DataPayload) -> Record {
        Record::In {
            ts: Timestamp::from_secs(1_800_000_000),
            input: Input::Data {
                req: RequestId(7),
                payload,
            },
        }
    }

    fn put() -> InstrumentId {
        InstrumentId::parse_occ("SPY270115P00600000").unwrap()
    }

    /// Quote and chain replies journaled before quote times, IV, Greeks,
    /// open interest and tradability existed still read, with those
    /// `None`; and a reply with none of them is written in exactly the old
    /// shape.
    #[test]
    fn data_replies_journaled_before_the_new_fields_still_read() {
        let old_quotes = r#"{"r":"in","ts":1800000000000000000,"input":{"k":"data","v":{"req":7,"payload":{"Quotes":[{"sym":3,"bid":1.5,"ask":1.75,"bid_size":2.0,"ask_size":4.0}]}}}}"#;
        let q = stratwright_core::Quote {
            sym: SymbolId(3),
            bid: 1.5,
            ask: 1.75,
            bid_size: 2.0,
            ask_size: 4.0,
        };
        let rec = data_line(DataPayload::Quotes(vec![QuoteAt::new(q, None)]));
        assert_eq!(serde_json::from_str::<Record>(old_quotes).unwrap(), rec);
        assert_eq!(serde_json::to_string(&rec).unwrap(), old_quotes);

        let id = serde_json::to_value(put()).unwrap();
        let old_chain = serde_json::json!({"r": "in", "ts": 1_800_000_000_000_000_000_i64,
        "input": {"k": "data", "v": {"req": 7, "payload": {"OptionChain": [
            {"id": id, "bid": 0.45, "ask": 0.46, "bid_size": 256.0, "ask_size": 164.0}
        ]}}}});
        let rec = data_line(DataPayload::OptionChain(vec![ChainQuote::new(
            put(),
            0.45,
            0.46,
            256.0,
            164.0,
        )]));
        assert_eq!(
            serde_json::from_value::<Record>(old_chain.clone()).unwrap(),
            rec
        );
        assert_eq!(serde_json::to_value(&rec).unwrap(), old_chain);
    }

    #[test]
    fn bar_requests_journal_their_adjustment_only_when_they_name_one() {
        let out = |adjustment| Record::Out {
            cmds: vec![Command::Request {
                strategy: stratwright_core::StrategyId(0),
                req: RequestId(4),
                request: stratwright_core::DataRequest::Bars {
                    sym: SymbolId(1),
                    timeframe_secs: 60,
                    start: Timestamp::from_secs(1_800_000_000),
                    end: Timestamp::from_secs(1_800_000_600),
                    adjustment,
                },
            }],
        };
        // None: as journaled before requests had one.
        let old = serde_json::to_string(&out(None)).unwrap();
        assert!(!old.contains("adjustment"), "{old}");
        assert_eq!(serde_json::from_str::<Record>(&old).unwrap(), out(None));
        for (a, text) in [
            (stratwright_core::Adjustment::Raw, "raw"),
            (stratwright_core::Adjustment::Split, "split"),
            (stratwright_core::Adjustment::All, "all"),
        ] {
            let line = serde_json::to_string(&out(Some(a))).unwrap();
            assert!(
                line.contains(&format!("\"adjustment\":\"{text}\"")),
                "{line}"
            );
            assert_eq!(serde_json::from_str::<Record>(&line).unwrap(), out(Some(a)));
        }
    }

    #[test]
    fn sessions_journaled_before_opens_at_still_read() {
        let line = |s: stratwright_core::SessionEvent| Record::In {
            ts: Timestamp::from_secs(1_800_000_000),
            input: Input::Session(s),
        };
        let open = stratwright_core::SessionEvent {
            phase: stratwright_core::SessionPhase::Open,
            closes_at: Some(Timestamp::from_secs(1_800_020_000)),
            opens_at: None,
        };
        let old = r#"{"r":"in","ts":1800000000000000000,"input":{"k":"session","v":{"phase":"Open","closes_at":1800020000000000000}}}"#;
        assert_eq!(serde_json::from_str::<Record>(old).unwrap(), line(open));
        assert_eq!(serde_json::to_string(&line(open)).unwrap(), old);
        let known = stratwright_core::SessionEvent {
            opens_at: Some(Timestamp::from_secs(1_799_996_400)),
            ..open
        };
        let text = serde_json::to_string(&line(known)).unwrap();
        assert!(text.contains(r#""opens_at":1799996400000000000"#), "{text}");
        assert_eq!(serde_json::from_str::<Record>(&text).unwrap(), line(known));
    }

    proptest::proptest! {
        /// Any finite market data reads back bit for bit: a replay must see
        /// the numbers the live run saw.
        #[test]
        fn floats_read_back_bit_for_bit(
            bid in proptest::num::f64::NORMAL | proptest::num::f64::SUBNORMAL | proptest::num::f64::ZERO,
            ask in proptest::num::f64::NORMAL,
            iv in proptest::num::f64::POSITIVE,
            theta in proptest::num::f64::NORMAL,
        ) {
            let q = stratwright_core::Quote { sym: SymbolId(1), bid, ask, bid_size: iv, ask_size: theta };
            let rec = data_line(DataPayload::Quotes(vec![QuoteAt::new(q, None)]));
            let back: Record = serde_json::from_str(&serde_json::to_string(&rec).unwrap()).unwrap();
            let Record::In { input: Input::Data { payload: DataPayload::Quotes(b), .. }, .. } = back else {
                panic!("shape");
            };
            let b = b[0].quote;
            proptest::prop_assert_eq!(
                [b.bid, b.ask, b.bid_size, b.ask_size].map(f64::to_bits),
                [bid, ask, iv, theta].map(f64::to_bits)
            );
            let g = ChainGreeks { delta: bid, gamma: ask, vega: iv, theta, rho: -theta };
            let c = ChainQuote { iv: Some(iv), greeks: Some(g), ..ChainQuote::new(put(), bid, ask, 1.0, 1.0) };
            let back: ChainQuote = serde_json::from_str(&serde_json::to_string(&c).unwrap()).unwrap();
            proptest::prop_assert_eq!(back.greeks.map(|g| [g.delta, g.gamma, g.vega, g.theta, g.rho].map(f64::to_bits)),
                Some([bid, ask, iv, theta, -theta].map(f64::to_bits)));
        }
    }

    #[test]
    fn account_replies_round_trip_exactly() {
        use stratwright_core::{
            AccountOrder, AccountPosition, AccountSnapshot, ClientOrderId, Money, PositionIntent,
            Price, Qty, Side, VenueOrderStatus,
        };
        let d = |s: &str| s.parse::<rust_decimal::Decimal>().unwrap();
        let order = |status, intent| AccountOrder {
            venue_id: "61e69015-8549-4bfd-b9c3-01e75843f47d".into(),
            client_id: "someone-else-7".into(),
            cid: None,
            id: put(),
            sym: None,
            side: Side::Buy,
            position_intent: intent,
            qty: None,
            filled_qty: Qty(d("0")),
            limit_price: Some(Price(d("0.05"))),
            status,
        };
        let rec = data_line(DataPayload::Account(AccountSnapshot {
            as_of: Some(Timestamp::from_nanos(1_797_628_499_131_954_740)),
            cash: Some(Money(d("98765.4321"))),
            equity: None,
            last_equity: Some(Money(d("99000"))),
            buying_power: None,
            options_buying_power: Some(Money(d("-1.000000001"))),
            maintenance_margin: Some(Money(d("0"))),
            positions: vec![AccountPosition {
                id: put(),
                sym: Some(SymbolId(4)),
                qty: Qty(d("-2")),
                qty_available: Some(Qty(d("-2"))),
                avg_entry_price: Some(Price(d("0.95"))),
                current_price: None,
                market_value: Some(Money(d("-90"))),
                unrealized_pl: Some(Money(d("100.00"))),
                unrealized_plpc: Some(d("0.5263157894736842105263157895")),
            }],
            orders: vec![
                order(VenueOrderStatus::PendingReplace, None),
                AccountOrder {
                    cid: Some(ClientOrderId::from_random_bits(9)),
                    qty: Some(Qty(d("1"))),
                    ..order(
                        VenueOrderStatus::Other("calculated".into()),
                        Some(PositionIntent::BuyToClose),
                    )
                },
            ],
            unmodelled: vec![stratwright_core::UnmodelledEntry {
                kind: stratwright_core::UnmodelledKind::Position,
                symbol: "SPY1 270115P00600000".into(),
                asset_class: Some("us_option".into()),
                qty: Some(d("-1")),
                side: Some(Side::Sell),
                reason: "unparseable symbol".into(),
            }],
        }));
        let back: Record = serde_json::from_str(&serde_json::to_string(&rec).unwrap()).unwrap();
        assert_eq!(back, rec);

        // Nothing left out: the line has no `unmodelled`, so replies
        // journaled before it existed read back the same.
        let DataPayload::Account(mut a) = (match rec {
            Record::In {
                input: Input::Data { payload, .. },
                ..
            } => payload,
            r => panic!("{r:?}"),
        }) else {
            panic!("not an account reply")
        };
        a.unmodelled.clear();
        let line = serde_json::to_string(&a).unwrap();
        assert!(!line.contains("unmodelled"), "{line}");
        assert_eq!(serde_json::from_str::<AccountSnapshot>(&line).unwrap(), a);
    }

    /// Everything new survives the journal exactly, so a replay sees the
    /// same reply the live run did.
    #[test]
    fn quote_times_iv_greeks_and_open_interest_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.jsonl");
        let t = Timestamp::from_nanos(1_797_628_499_131_954_740);
        let q = stratwright_core::Quote {
            sym: SymbolId(3),
            bid: 0.1 + 0.2,
            ask: 1.0 / 3.0,
            bid_size: 1.0,
            ask_size: 2.0,
        };
        let recs = vec![
            data_line(DataPayload::Quotes(vec![
                QuoteAt::new(q, Some(t)),
                QuoteAt::new(q, None),
            ])),
            data_line(DataPayload::OptionChain(vec![
                ChainQuote {
                    ts: Some(t),
                    iv: Some(0.3495),
                    greeks: Some(ChainGreeks {
                        delta: -0.0176,
                        gamma: 0.0006,
                        vega: 8.6,
                        theta: -0.0542 * 365.0,
                        rho: -0.98,
                    }),
                    open_interest: Some(62_378),
                    tradable: Some(true),
                    ..ChainQuote::new(put(), 0.45, 0.46, 256.0, 164.0)
                },
                ChainQuote {
                    open_interest: Some(0),
                    tradable: Some(false),
                    ..ChainQuote::new(put(), 0.0, 0.0, 0.0, 0.0)
                },
            ])),
        ];
        let mut j = Journal::open(&path, None).unwrap();
        for r in &recs {
            j.write(r).unwrap();
        }
        drop(j);
        assert_eq!(read(&path).unwrap(), recs);
    }

    #[test]
    fn decisions_round_trip_through_the_journal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("j.jsonl");
        let rec = Record::Out {
            cmds: vec![Command::Decision {
                strategy: StrategyId(3),
                decision: Decision {
                    key: "entry/SPY".into(),
                    outcome: "taken".into(),
                    fields: vec![
                        ("iv".into(), Field::num(0.31)),
                        ("rv".into(), Field::num(f64::NAN)),
                        ("ok".into(), Field::Flag(true)),
                    ],
                },
            }],
        };
        let mut j = Journal::open(&path, None).unwrap();
        j.write(&rec).unwrap();
        drop(j);
        assert_eq!(read(&path).unwrap(), vec![rec]);
    }

    /// Orders journaled before position intents existed read back without
    /// one and are written back byte for byte; intents round-trip.
    #[test]
    fn orders_journaled_before_position_intents_still_read() {
        use stratwright_core::{ClientOrderId, ComboIntent, ComboLeg, PositionIntent};
        let cid = ClientOrderId::from_random_bits(5);
        let old = format!(
            r#"{{"r":"out","cmds":[{{"Submit":{{"strategy":1,"cid":"{cid}","intent":{{"sym":4,"side":"Sell","qty":"1","kind":{{"Limit":{{"limit":"0.05"}}}},"tif":"Day","extended_hours":false}}}}}}]}}"#
        );
        let rec: Record = serde_json::from_str(&old).unwrap();
        let Record::Out { cmds } = &rec else {
            panic!("{rec:?}")
        };
        let Command::Submit { intent, .. } = &cmds[0] else {
            panic!("{cmds:?}")
        };
        assert_eq!(intent.position_intent, None);
        assert_eq!(serde_json::to_string(&rec).unwrap(), old);

        let close = intent.with_position_intent(PositionIntent::BuyToClose);
        let leg = ComboLeg {
            sym: SymbolId(4),
            side: stratwright_core::Side::Sell,
            ratio: 1,
            position_intent: Some(PositionIntent::SellToOpen),
        };
        let rec = Record::Out {
            cmds: vec![Command::Submit {
                strategy: StrategyId(1),
                cid,
                intent: close,
            }],
        };
        let line = serde_json::to_string(&rec).unwrap();
        assert!(line.contains(r#""position_intent":"BuyToClose""#), "{line}");
        let back: Record = serde_json::from_str(&line).unwrap();
        assert_eq!(back, rec);
        let combo = ComboIntent {
            legs: vec![leg],
            qty: stratwright_core::Qty(rust_decimal::Decimal::ONE),
            net_limit: None,
            tif: stratwright_core::TimeInForce::Day,
        };
        let j = serde_json::to_string(&combo).unwrap();
        assert_eq!(serde_json::from_str::<ComboIntent>(&j).unwrap(), combo);
    }
}
