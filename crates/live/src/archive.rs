//! Moving a journal's history to an archive (`stratwright journal
//! archive`). A journal grows for as long as its deployment runs, and a
//! restart needs only its latest checkpoint and what follows it.
//!
//! [`archive`] cuts a cleanly stopped journal at its latest checkpoint
//! ([`plan`] finds it; [`verify`] checks first that this build restores
//! it).
//! The records up to and including that checkpoint are copied, byte for
//! byte, to a numbered file beside the journal ([`plan`] names it). The
//! journal is then replaced, atomically, by a [`Record::Link`] to that file
//! (with the file's SHA-256), then the checkpoint, then what followed it.
//! A restart restores from that checkpoint and never reads the archive.
//! [`read_chain`] follows the links back, checking each archive against
//! its link, and reads the whole history, record for record as it was
//! before archiving.
//!
//! Any checkpoint is a safe place to cut once the last session has
//! stopped cleanly: the next session begins with its own `Start`, so it
//! needs nothing from before the cut (an unanswered request, whether a
//! market was open). A crash while archiving leaves the journal as it was.
//! At most, it leaves an archive file that nothing links to, which the next
//! attempt takes over only if it holds the same bytes.

use std::{
    fs::{self, File},
    io::{self, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};

use stratwright_core::ConfigChange;
use stratwright_engine::Engine;

use crate::journal::{self, Record};

/// Where [`archive`] will cut a journal, and the file it will write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    /// The checkpoint's record index: records `0..=at` are archived.
    pub at: usize,
    /// The journal's seed.
    pub seed: u64,
    /// The archive's number along the chain (1 the oldest).
    pub part: u32,
    /// The archive file: `<journal stem>.<part>.jsonl`, beside it.
    pub archive: PathBuf,
    /// Where the checkpoint's line begins and ends, in bytes.
    begin: u64,
    end: u64,
    /// The journal's length when planned: [`archive`] refuses if it
    /// changed since.
    len: u64,
    /// The build target of the last `Start` before the cut.
    target: Option<String>,
}

/// What [`archive`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Archived {
    pub archive: PathBuf,
    /// The archive's SHA-256, hex.
    pub sha256: String,
    /// The records moved to the archive, the checkpoint the journal now
    /// begins with among them.
    pub records: u64,
    /// The archive's length in bytes.
    pub bytes: u64,
    /// The journal's length in bytes after.
    pub kept: u64,
}

/// Plans archiving the journal at `path`: at its latest checkpoint. Refused
/// unless the journal's last session stopped cleanly (a crashed or running
/// session is resumed from the journal as it is), and when there is no
/// checkpoint past the one a previous archiving left at its head.
pub fn plan(path: &Path) -> Result<Plan, String> {
    let shown = path.display();
    let io = |e: io::Error| format!("{shown}: {e}");
    let mut it = journal::records(path).map_err(io)?;
    // The journal's seed and the part its link names, if it has one.
    let mut head: Option<(u64, u32)> = None;
    let (mut n, mut target, mut running) = (0usize, None, None);
    let mut latest = None;
    while let Some(r) = it.next() {
        let (offset, rec) = r.map_err(io)?;
        match &rec {
            Record::Start {
                seed, target: t, ..
            } => {
                if n == 0 {
                    head = Some((*seed, 0));
                }
                target.clone_from(t);
                running = Some(true);
            }
            Record::Link {
                seed,
                part,
                target: t,
                ..
            } => {
                if n != 0 {
                    return Err(format!(
                        "{shown}: record {n} is a link, which only a first record can be"
                    ));
                }
                head = Some((*seed, *part));
                target.clone_from(t);
            }
            Record::Stop { .. } => running = Some(false),
            Record::Checkpoint { .. } => latest = Some((n, offset, it.valid(), target.clone())),
            Record::In { .. } | Record::Out { .. } => {}
        }
        n += 1;
    }
    let len = it.valid();
    drop(it);
    let Some((seed, linked)) = head else {
        return Err(format!(
            "{shown}: nothing to archive: empty, or not a journal"
        ));
    };
    if fs::metadata(path).map_err(io)?.len() != len || running == Some(true) {
        return Err(format!(
            "{shown}: its last session did not stop cleanly (it crashed, or is running): \
             start it and stop it cleanly first"
        ));
    }
    let Some((at, begin, end, target)) = latest else {
        return Err(format!(
            "{shown}: no checkpoint to cut at (one is written when every strategy saves its \
             state)"
        ));
    };
    if linked > 0 && at <= 1 {
        return Err(format!(
            "{shown}: nothing to archive: no checkpoint since the one it begins with"
        ));
    }
    let part = linked + 1;
    Ok(Plan {
        at,
        seed,
        part,
        archive: archive_path(path, part),
        begin,
        end,
        len,
        target,
    })
}

/// `<stem>.<part>.jsonl` beside `path`, the stem its file name less
/// `.jsonl`.
fn archive_path(path: &Path, part: u32) -> PathBuf {
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let stem = name.strip_suffix(".jsonl").unwrap_or(&name);
    path.with_file_name(format!("{stem}.{part}.jsonl"))
}

/// Whether `engine`, fresh, restores the checkpoint `plan` cuts at and
/// replays what follows it to the journaled commands and states: after
/// archiving, the journal resumes from that checkpoint, never again from
/// its start, so the build that will resume it must be able to. Build
/// `engine` as the session does, with the strategies it runs.
pub fn verify(path: &Path, plan: &Plan, mut engine: Engine) -> Result<(), String> {
    let refused = |why: String| {
        Err(format!(
            "{}: not archived: the checkpoint at record {} would begin it, but {why}",
            path.display(),
            plan.at
        ))
    };
    let r = match journal::resume_path(&mut engine, plan.seed, path, journal::KEEP, |_, _| {}) {
        Ok(Some(r)) => r.report,
        Ok(None) => return refused("the journal is gone".into()),
        Err(e) => return refused(format!("its replay fails: {e}")),
    };
    if let Some((_, why)) = r.checkpoint_skipped {
        return refused(format!("it does not restore: {why}"));
    }
    if r.restored_from != Some(plan.at) {
        return refused("a resume does not begin there".into());
    }
    if let Some((at, _, _)) = r.first_mismatch {
        return refused(format!("from it, the commands differ at record {at}"));
    }
    if let Some(at) = r.checkpoint_mismatch {
        return refused(format!("from it, the state differs at record {at}"));
    }
    Ok(())
}

/// Archives the journal at `path` as `plan` (from [`plan`]) says, unless the
/// journal changed since: see the module docs. Nothing is changed when it
/// refuses or fails, but maybe an archive file nothing links to.
pub fn archive(path: &Path, plan: &Plan) -> Result<Archived, String> {
    let at = |p: &Path| {
        let p = p.display().to_string();
        move |e: io::Error| format!("{p}: {e}")
    };
    let changed = || {
        format!(
            "{}: changed while it was being archived (is a session running?)",
            path.display()
        )
    };
    let len_now = || fs::metadata(path).map(|m| m.len()).map_err(at(path));
    if len_now()? != plan.len {
        return Err(changed());
    }

    // The archive: the bytes through the checkpoint's line, hashed as they
    // are copied; or a file already there with those very bytes.
    let a = &plan.archive;
    let records = plan.at as u64 + 1;
    // The lines must be the records planned: not so if the journal was
    // rewritten since (its length the same).
    let whole = |lines: u64| (lines == records).then_some(()).ok_or_else(changed);
    let mut src = File::open(path).map_err(at(path))?;
    let sha256 = if a.exists() {
        let (mine, lines) = digest(&mut src, plan.end, None).map_err(at(path))?;
        whole(lines)?;
        let f = File::open(a).map_err(at(a))?;
        if digest(f, u64::MAX, None).map_err(at(a))?.0 != mine {
            return Err(format!(
                "{}: already there, and not this journal's history: move it away",
                a.display()
            ));
        }
        mine
    } else {
        let tmp = with_suffix(a, ".tmp");
        let mut out = File::create(&tmp).map_err(at(&tmp))?;
        let (d, lines) = digest(&mut src, plan.end, Some(&mut out)).map_err(at(&tmp))?;
        out.sync_all().map_err(at(&tmp))?;
        drop(out);
        if let Err(e) = whole(lines) {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        fs::rename(&tmp, a).map_err(at(a))?;
        d
    };

    // The journal anew: the link, then the checkpoint and what follows it.
    let link = Record::Link {
        archive: a
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(),
        sha256: sha256.clone(),
        records,
        part: plan.part,
        seed: plan.seed,
        target: plan.target.clone(),
    };
    let tmp = with_suffix(path, ".archiving");
    let mut out = File::create(&tmp).map_err(at(&tmp))?;
    let mut line = serde_json::to_vec(&link).map_err(|e| e.to_string())?;
    line.push(b'\n');
    out.write_all(&line).map_err(at(&tmp))?;
    src.seek(SeekFrom::Start(plan.begin)).map_err(at(path))?;
    let copied =
        io::copy(&mut (&mut src).take(plan.len - plan.begin), &mut out).map_err(at(&tmp))?;
    out.sync_all().map_err(at(&tmp))?;
    drop(out);
    if copied != plan.len - plan.begin || len_now()? != plan.len {
        let _ = fs::remove_file(&tmp);
        return Err(changed());
    }
    fs::rename(&tmp, path).map_err(at(path))?;
    // The rename itself, to disk.
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty())
        && let Ok(d) = File::open(dir)
    {
        let _ = d.sync_all();
    }
    Ok(Archived {
        archive: a.clone(),
        sha256,
        records,
        bytes: plan.end,
        kept: line.len() as u64 + copied,
    })
}

/// `path` with `suffix` added to its file name.
fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(suffix);
    path.with_file_name(name)
}

/// The SHA-256 (hex) of the first `limit` bytes of `r`, copying them to
/// `out`, and how many lines they end.
fn digest(mut r: impl Read, limit: u64, mut out: Option<&mut File>) -> io::Result<(String, u64)> {
    use std::fmt::Write as _;
    let (mut h, mut lines) = (Sha256::new(), 0u64);
    let mut buf = vec![0u8; 1 << 20];
    let mut left = limit;
    while left > 0 {
        let want = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
        let n = r.read(&mut buf[..want])?;
        if n == 0 {
            break;
        }
        let chunk = &buf[..n];
        h.update(chunk);
        lines += chunk.iter().filter(|b| **b == b'\n').count() as u64;
        if let Some(o) = out.as_mut() {
            o.write_all(chunk)?;
        }
        left -= n as u64;
    }
    let mut hex = String::with_capacity(64);
    for b in h.finalize() {
        let _ = write!(hex, "{b:02x}");
    }
    Ok((hex, lines))
}

/// The files the history of the journal at `path` is in, oldest first, the
/// journal last: each archive that its successor's link names, checked
/// against the hash and the record count the link gives.
pub fn chain(path: &Path) -> Result<Vec<PathBuf>, String> {
    let mut files = vec![path.to_path_buf()];
    loop {
        let cur = files.last().expect("one at least").clone();
        let shown = cur.display();
        let first = journal::records(&cur)
            .map_err(|e| format!("{shown}: {e}"))?
            .next()
            .transpose()
            .map_err(|e| format!("{shown}: {e}"))?;
        let Some((
            _,
            Record::Link {
                archive,
                sha256,
                records,
                ..
            },
        )) = first
        else {
            break;
        };
        // A file name beside it: never a path elsewhere.
        if archive.is_empty() || archive == "." || archive == ".." || archive.contains(['/', '\\'])
        {
            return Err(format!("{shown}: links to {archive:?}, not a file name"));
        }
        let a = cur.with_file_name(&archive);
        if files.contains(&a) {
            return Err(format!("{shown}: its links go round in a loop"));
        }
        let f = File::open(&a)
            .map_err(|e| format!("{}: {e} (the archive {shown} links to)", a.display()))?;
        // The hash covers the record count too.
        let (got, lines) =
            digest(f, u64::MAX, None).map_err(|e| format!("{}: {e}", a.display()))?;
        if got != sha256 {
            return Err(format!(
                "{}: not the archive {shown} links to ({lines} records hashing to {got}; the \
                 link says {records} to {sha256}): altered or replaced",
                a.display()
            ));
        }
        files.push(a);
    }
    files.reverse();
    Ok(files)
}

/// Every config change in the history of the journal at `path`, across
/// its archives ([`chain`]), in the order they were journaled: those
/// [`read_chain`]'s records hold, found without parsing the rest. Only the
/// lines that can hold one are parsed; a torn last line (a crash
/// mid-write) is dropped, as a replay drops it.
pub fn config_history(path: &Path) -> Result<Vec<ConfigChange>, String> {
    use std::io::BufRead;
    let mut out = vec![];
    for f in chain(path)? {
        let shown = f.display();
        let mut r = BufReader::new(File::open(&f).map_err(|e| format!("{shown}: {e}"))?);
        let (mut line, mut n) = (String::new(), 0usize);
        loop {
            line.clear();
            if r.read_line(&mut line)
                .map_err(|e| format!("{shown}: {e}"))?
                == 0
            {
                break;
            }
            n += 1;
            let Some(text) = line.strip_suffix('\n') else {
                break;
            };
            if !text.contains(r#""k":"config""#) {
                continue;
            }
            match serde_json::from_str::<Record>(text) {
                Ok(Record::In {
                    input: journal::Input::Config(c),
                    ..
                }) => out.push(c),
                Ok(_) => {}
                Err(_)
                    if r.fill_buf()
                        .map_err(|e| format!("{shown}: {e}"))?
                        .is_empty() => {}
                Err(e) => return Err(format!("{shown}: journal line {n}: {e}")),
            }
        }
    }
    Ok(out)
}

/// A journal's whole history: see [`read_chain`].
#[derive(Debug, Clone, PartialEq)]
pub struct History {
    /// The files it was read from, oldest first ([`chain`]).
    pub files: Vec<PathBuf>,
    pub records: Vec<Record>,
}

/// The whole history of the journal at `path`, across its archives
/// ([`chain`]): record for record the journal as it was before any
/// archiving. Each later file's link, and its copy of the checkpoint its
/// archive ends with, are left out, after checking that copy.
pub fn read_chain(path: &Path) -> Result<History, String> {
    let files = chain(path)?;
    let mut out: Vec<Record> = vec![];
    for (k, f) in files.iter().enumerate() {
        let recs = journal::read(f).map_err(|e| format!("{}: {e}", f.display()))?;
        let mut recs = recs.into_iter();
        if k > 0 {
            recs.next();
            let copy = recs.next();
            if copy.is_none() || copy.as_ref() != out.last() {
                return Err(format!(
                    "{}: what follows its link is not the checkpoint {} ends with",
                    f.display(),
                    files[k - 1].display()
                ));
            }
        }
        out.extend(recs);
    }
    Ok(History {
        files,
        records: out,
    })
}
