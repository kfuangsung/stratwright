//! Consent to unattended live starts (ADR-0012).
//!
//! `live` needs a person: a terminal and a typed confirmation naming the
//! account (ADR-0008). A supervisor that restarts the process after a crash
//! or on a schedule has neither. With `--allow-unattended`, an attended
//! start writes a consent beside the journal once the person has typed the
//! phrase: this journal, on this account. A later `live --unattended`
//! resumes that journal without a terminal, and only that:
//!
//! - never a first start: the journal must have begun, and be the one the
//!   consent names (its path and its seed, which archiving keeps);
//! - never another account: the keys must reach the account the consent
//!   names, checked before the adapter is built, so before any order;
//! - its config is the one the journal runs (its starting config and every
//!   config change it journaled since), or the one consented to; in a
//!   `[[strategy]]` table, keys its kind lets differ (data another program
//!   refreshes: see
//!   [`Registry::with_unattended_keys`](crate::registry::Registry::with_unattended_keys))
//!   may differ, and the start sends them as a reload would;
//! - never past the kill switch: a journal whose last session ended under
//!   it is refused (an automatic halt is resumed, as after any crash).
//!
//! Each such start journals a note naming the consent. Deleting the file
//! withdraws it.

use std::{
    io::Write as _,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use stratwright_core::ConfigChange;

use crate::{paper::PaperConfig, registry::Registry};

/// What a person consented to at an attended `live --allow-unattended`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Consent {
    /// The live account the keys reached when the phrase was typed.
    pub account: String,
    /// The journal, as an absolute path.
    pub journal: PathBuf,
    /// The journal's seed, in hex: its identity, kept across archives.
    pub journal_seed: String,
    /// The config file the attended start read, as an absolute path.
    pub config: PathBuf,
    /// The SHA-256 of that config's settings as a start sends them
    /// ([`settings_hash`]).
    pub settings_sha256: String,
    /// When, and who (`$USER`).
    pub created_at: String,
    pub by: String,
}

/// Where a journal's consent to unattended live starts is kept: beside it,
/// `<journal stem>.live-consent`. A monitor that probes
/// `check --live --unattended` only once consent was given can ask here.
pub fn consent_path(journal: &Path) -> PathBuf {
    journal.with_extension("live-consent")
}

/// `journal` as an absolute path, its directory's links resolved: the same
/// whichever way it is named, whether or not the file exists yet.
pub fn journal_key(journal: &Path) -> Result<PathBuf, String> {
    let name = journal
        .file_name()
        .ok_or_else(|| format!("{}: not a file name", journal.display()))?;
    let dir = match journal.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    let dir = std::fs::canonicalize(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    Ok(dir.join(name))
}

/// A journal's seed as a consent names it.
pub fn seed_hex(seed: u64) -> String {
    format!("{seed:016x}")
}

/// The SHA-256, in hex, of settings as [`crate::paper::hot_settings`] gives
/// them: each target and text, the text's length first.
pub fn settings_hash(settings: &[ConfigChange]) -> String {
    let mut h = Sha256::new();
    for c in settings {
        let target = c.target.map_or_else(|| "-".to_owned(), |t| t.to_string());
        h.update(format!("{target}:{}:", c.text.len()));
        h.update(c.text.as_bytes());
        h.update(b"\n");
    }
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// Writes `c` to `path` whole (a temporary file renamed over it), readable
/// and writable by its owner alone.
pub fn write(path: &Path, c: &Consent) -> Result<(), String> {
    use std::os::unix::fs::OpenOptionsExt as _;
    let shown = path.display();
    let tmp = path.with_extension("live-consent.tmp");
    let mut text = serde_json::to_string_pretty(c).map_err(|e| e.to_string())?;
    text.push('\n');
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(|e| format!("{}: {e}", tmp.display()))?;
    f.write_all(text.as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|e| format!("{}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("{shown}: {e}"))
}

/// The consent at `path`; refused if others may write it.
pub fn read(path: &Path) -> Result<Consent, String> {
    use std::os::unix::fs::PermissionsExt as _;
    let shown = path.display();
    let meta = std::fs::metadata(path).map_err(|e| format!("{shown}: {e}"))?;
    if meta.permissions().mode() & 0o022 != 0 {
        return Err(format!(
            "{shown}: others may write it (mode {:o}); it must be its owner's alone",
            meta.permissions().mode() & 0o777
        ));
    }
    let text = std::fs::read_to_string(path).map_err(|e| format!("{shown}: {e}"))?;
    serde_json::from_str(&text).map_err(|e| format!("{shown}: {e}"))
}

/// A change that changes nothing: the engine's, of comment lines only (the
/// caps record, an unattended start's note).
fn is_note(c: &ConfigChange) -> bool {
    c.target.is_none()
        && c.text.lines().all(|l| {
            let l = l.trim();
            l.is_empty() || l.starts_with('#')
        })
}

/// The settings a journal runs: those it began with (`origin`, from
/// [`crate::paper::hot_settings`]), each replaced by the last change
/// `history` journaled for its target.
pub fn running(mut origin: Vec<ConfigChange>, history: &[ConfigChange]) -> Vec<ConfigChange> {
    for h in history.iter().filter(|h| !is_note(h)) {
        if let Some(slot) = origin.iter_mut().find(|c| c.target == h.target) {
            slot.text.clone_from(&h.text);
        }
    }
    origin
}

/// How the settings `file` (of `cfg`) differ from `running`: what an
/// unattended start refuses, then what it may send (keys its kinds let
/// differ), each as "<setting>: <keys>".
pub fn differences(
    registry: &Registry,
    cfg: &PaperConfig,
    file: &[ConfigChange],
    running: &[ConfigChange],
) -> (Vec<String>, Vec<String>) {
    let (mut refused, mut taken) = (vec![], vec![]);
    let exercisers = cfg.exerciser.len();
    for (f, r) in file.iter().zip(running) {
        if f == r {
            continue;
        }
        let Some(id) = f.target.map(|t| usize::from(t.0)) else {
            refused.push("[limits]".to_owned());
            continue;
        };
        if id < exercisers {
            refused.push(format!("exerciser on {}", cfg.exerciser[id].symbol));
            continue;
        }
        let k = id - exercisers;
        let table = |text: &str| text.parse::<toml::Table>().unwrap_or_default();
        let (a, b) = (table(&f.text), table(&r.text));
        let kind = a.get("kind").and_then(toml::Value::as_str).unwrap_or("?");
        let keys: std::collections::BTreeSet<&String> = a.keys().chain(b.keys()).collect();
        let (free, fixed): (Vec<&String>, Vec<&String>) = keys
            .into_iter()
            .filter(|key| a.get(*key) != b.get(*key))
            .partition(|key| registry.unattended_keys(kind).contains(key));
        let name = format!("[[strategy]] {k} ({kind})");
        let list = |v: &[&String]| v.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ");
        if fixed.is_empty() {
            taken.push(format!("{name}: {}", list(&free)));
        } else {
            refused.push(format!("{name}: {}", list(&fixed)));
        }
    }
    (refused, taken)
}

/// An unattended start's consent, and the keys it sends that differ from
/// the journal's running config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unattended {
    pub consent: Consent,
    pub taken: Vec<String>,
}

impl Unattended {
    /// The journal's record of this start: a config change of comment
    /// lines, which changes nothing.
    pub fn note(&self) -> ConfigChange {
        let c = &self.consent;
        ConfigChange {
            target: None,
            text: format!(
                "# unattended start: consent of {} by {} for account {}",
                c.created_at, c.by, c.account
            ),
        }
    }
}

/// Checks an unattended start of `cfg` (`file` its settings) on a journal
/// with `seed` that began (`existed`) from `origin` (its settings): all but
/// the account, which only the venue knows ([`account_matches`]).
pub fn check(
    registry: &Registry,
    cfg: &PaperConfig,
    file: &[ConfigChange],
    origin: Vec<ConfigChange>,
    seed: u64,
    existed: bool,
) -> Result<Unattended, String> {
    let j = cfg.journal.display();
    if !existed {
        return Err(format!(
            "refusing: an unattended start never begins a journal, and {j} has not begun"
        ));
    }
    let p = consent_path(&cfg.journal);
    let consent = read(&p).map_err(|e| {
        format!(
            "refusing: an unattended start needs the consent an attended \
             `live --live --allow-unattended` writes: {e}"
        )
    })?;
    if consent.journal_seed != seed_hex(seed) {
        return Err(format!(
            "refusing: {} is for another journal (seed {}; {j} has {})",
            p.display(),
            consent.journal_seed,
            seed_hex(seed)
        ));
    }
    let here = journal_key(&cfg.journal)?;
    if consent.journal != here {
        return Err(format!(
            "refusing: {} names the journal {}, not {}",
            p.display(),
            consent.journal.display(),
            here.display()
        ));
    }
    if settings_hash(file) == consent.settings_sha256 {
        return Ok(Unattended {
            consent,
            taken: vec![],
        });
    }
    let history = stratwright_live::archive::config_history(&cfg.journal)?;
    let (refused, taken) = differences(registry, cfg, file, &running(origin, &history));
    if !refused.is_empty() {
        return Err(format!(
            "refusing: unattended, the config differs from both the one {j} runs and the one \
             consented to, in {}; an attended start takes it",
            refused.join("; ")
        ));
    }
    Ok(Unattended { consent, taken })
}

/// Whether the keys reached the account `c` names.
pub fn account_matches(c: &Consent, account: &str) -> Result<(), String> {
    if account == c.account {
        Ok(())
    } else {
        Err(format!(
            "refusing: the keys reach account {account}; the consent is for account {}",
            c.account
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use stratwright_core::{StrategyId, Timestamp};
    use stratwright_live::journal::{Input, Journal, Record};

    use super::*;
    use crate::paper::hot_settings;

    fn change(target: Option<u16>, text: &str) -> ConfigChange {
        ConfigChange {
            target: target.map(StrategyId),
            text: text.to_owned(),
        }
    }

    const SEED: u64 = 0xABC;

    fn config(journal: &Path, weight: &str, fast: u32) -> PaperConfig {
        PaperConfig::parse(&format!(
            "journal = {journal:?}\nseed = 1\nbudget_usd = 1000\n\
             [[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n\
             [[strategy]]\nkind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = {fast}\nslow = 20\nweight = {weight}\n"
        ))
        .unwrap()
    }

    /// A journal begun with `SEED` that journaled `changes`.
    fn journal(path: &Path, changes: &[ConfigChange]) {
        let mut j = Journal::open(path, None).unwrap();
        j.write(&Record::Start {
            ts: Timestamp::from_secs(1_800_000_000),
            seed: SEED,
            target: None,
            adopted: vec![],
            cash: None,
            seeded: vec![],
        })
        .unwrap();
        for (i, c) in changes.iter().enumerate() {
            j.write(&Record::In {
                ts: Timestamp::from_secs(1_800_000_001 + i as i64),
                input: Input::Config(c.clone()),
            })
            .unwrap();
        }
        j.sync().unwrap();
    }

    fn consent(journal: &Path, settings: &[ConfigChange]) -> Consent {
        Consent {
            account: "123456789".into(),
            journal: journal_key(journal).unwrap(),
            journal_seed: seed_hex(SEED),
            config: "/etc/c.toml".into(),
            settings_sha256: settings_hash(settings),
            created_at: "2026-12-20T10:00:00Z".into(),
            by: "ops".into(),
        }
    }

    #[test]
    fn a_consent_is_written_whole_for_its_owner_alone() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j.live-consent");
        let c = consent(&dir.path().join("j.jsonl"), &[]);
        write(&p, &c).unwrap();
        assert_eq!(read(&p).unwrap(), c);
        let mode = std::fs::metadata(&p).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert!(!dir.path().join("j.live-consent.tmp").exists());
        // Written again, over one of any mode: its owner's alone again.
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(read(&p).unwrap(), c, "others may read it");
        let again = Consent {
            account: "987".into(),
            ..c.clone()
        };
        write(&p, &again).unwrap();
        assert_eq!(read(&p).unwrap(), again);
        for m in [0o620, 0o602] {
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(m)).unwrap();
            let e = read(&p).unwrap_err();
            assert!(
                e.ends_with(&format!(
                    "others may write it (mode {m:o}); it must be its owner's alone"
                )),
                "{e}"
            );
        }
        std::fs::write(&p, "{\"account\": \"1\"}").unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(read(&p).unwrap_err().contains("missing field"));
        let e = read(&dir.path().join("none")).unwrap_err();
        assert!(e.contains("none: No such file"), "{e}");
        assert_eq!(
            consent_path(Path::new("a/j.jsonl")),
            Path::new("a/j.live-consent")
        );
    }

    #[test]
    fn a_journal_is_named_the_same_whichever_way_and_its_seed_in_hex() {
        let dir = tempfile::tempdir().unwrap();
        let real = std::fs::canonicalize(dir.path()).unwrap();
        std::fs::create_dir(real.join("d")).unwrap();
        std::os::unix::fs::symlink(real.join("d"), real.join("link")).unwrap();
        let want = real.join("d/j.jsonl");
        for p in [
            real.join("d/j.jsonl"),
            real.join("link/j.jsonl"),
            real.join("d/../d/j.jsonl"),
        ] {
            assert_eq!(journal_key(&p).unwrap(), want, "{}", p.display());
        }
        assert!(
            journal_key(&real.join("missing/j.jsonl"))
                .unwrap_err()
                .contains("missing")
        );
        assert!(journal_key(Path::new("j.jsonl")).unwrap().is_absolute());
        assert!(journal_key(Path::new("/")).is_err());
        assert_eq!(seed_hex(0xABC), "0000000000000abc");
        assert_eq!(seed_hex(u64::MAX), "ffffffffffffffff");
    }

    #[test]
    fn settings_hash_by_target_and_length_prefixed_text() {
        assert_eq!(
            settings_hash(&[change(None, "abc"), change(Some(2), "x")]),
            "7635af8c7387bd77d7ef6f3338ea1a89089a8d0825ce83a89d0e7cfc0cbe735b"
        );
        assert_eq!(
            settings_hash(&[]),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let one = settings_hash(&[change(Some(1), "a")]);
        assert_ne!(one, settings_hash(&[change(Some(2), "a")]));
        assert_ne!(one, settings_hash(&[change(None, "a")]));
        assert_ne!(one, settings_hash(&[change(Some(1), "b")]));
    }

    #[test]
    fn the_running_settings_are_the_last_journaled_for_each_target() {
        let origin = vec![
            change(None, "max_order_notional=50"),
            change(Some(0), "a"),
            change(Some(1), "b"),
        ];
        let history = [
            change(None, "# hard caps: x"),
            change(Some(1), "b2"),
            change(None, "max_order_notional=40"),
            change(Some(1), "b3"),
            change(None, "\n# unattended start: y\n  \n"),
            change(Some(7), "nowhere"),
            change(Some(0), "# a strategy's own text"),
        ];
        assert_eq!(
            running(origin, &history),
            [
                change(None, "max_order_notional=40"),
                change(Some(0), "# a strategy's own text"),
                change(Some(1), "b3")
            ]
        );
    }

    #[test]
    fn differences_name_what_an_unattended_start_refuses_or_sends() {
        let dir = tempfile::tempdir().unwrap();
        let j = dir.path().join("j.jsonl");
        let mut r = Registry::builtin();
        let was = hot_settings(&config(&j, "0.1", 5)).unwrap();
        let diff =
            |r: &Registry, c: &PaperConfig| differences(r, c, &hot_settings(c).unwrap(), &was);
        let c = config(&j, "0.1", 5);
        assert_eq!(diff(&r, &c), (vec![], vec![]));
        let c = config(&j, "0.2", 6);
        let fixed = vec!["[[strategy]] 0 (sma_cross): fast, weight".to_owned()];
        assert_eq!(diff(&r, &c), (fixed.clone(), vec![]));
        r.with_unattended_keys("sma_cross", &["weight"]);
        assert_eq!(r.unattended_keys("sma_cross"), ["weight"]);
        assert!(r.unattended_keys("other").is_empty());
        assert_eq!(
            diff(&r, &c),
            (vec!["[[strategy]] 0 (sma_cross): fast".to_owned()], vec![])
        );
        let c = config(&j, "0.2", 5);
        assert_eq!(
            diff(&r, &c),
            (
                vec![],
                vec!["[[strategy]] 0 (sma_cross): weight".to_owned()]
            )
        );
        r.with_unattended_keys("sma_cross", &["weight", "fast"]);
        assert_eq!(
            diff(&r, &config(&j, "0.2", 6)).1,
            ["[[strategy]] 0 (sma_cross): fast, weight"]
        );
        // The limits and the exercisers are never free.
        let mut c = config(&j, "0.1", 5);
        c.limits.max_order_usd = Some(rust_decimal::Decimal::from(10));
        c.exerciser[0].qty = rust_decimal::Decimal::new(2, 4);
        assert_eq!(
            diff(&r, &c),
            (
                vec!["[limits]".to_owned(), "exerciser on BTC/USD".to_owned()],
                vec![]
            )
        );
    }

    #[test]
    fn an_unattended_start_needs_the_journal_its_consent_names_and_its_config() {
        let dir = tempfile::tempdir().unwrap();
        let j = dir.path().join("j.jsonl");
        let p = consent_path(&j);
        let mut r = Registry::builtin();
        let c = config(&j, "0.1", 5);
        let origin = hot_settings(&c).unwrap();
        let try_ = |r: &Registry, c: &PaperConfig, existed| {
            check(
                r,
                c,
                &hot_settings(c).unwrap(),
                origin.clone(),
                SEED,
                existed,
            )
        };
        let e = try_(&r, &c, false).unwrap_err();
        assert_eq!(
            e,
            format!(
                "refusing: an unattended start never begins a journal, and {} has not begun",
                j.display()
            )
        );
        journal(&j, &[]);
        let e = try_(&r, &c, true).unwrap_err();
        assert!(
            e.starts_with("refusing: an unattended start needs the consent an attended `live --live --allow-unattended` writes: "),
            "{e}"
        );
        let mine = consent(&j, &origin);
        write(&p, &mine).unwrap();
        let u = try_(&r, &c, true).unwrap();
        assert_eq!(
            u,
            Unattended {
                consent: mine.clone(),
                taken: vec![]
            }
        );
        assert_eq!(
            u.note(),
            change(
                None,
                "# unattended start: consent of 2026-12-20T10:00:00Z by ops for account 123456789"
            )
        );
        assert!(is_note(&u.note()));
        // Another journal's consent, or this one's named elsewhere.
        write(
            &p,
            &Consent {
                journal_seed: seed_hex(1),
                ..mine.clone()
            },
        )
        .unwrap();
        let e = try_(&r, &c, true).unwrap_err();
        assert_eq!(
            e,
            format!(
                "refusing: {} is for another journal (seed 0000000000000001; {} has 0000000000000abc)",
                p.display(),
                j.display()
            )
        );
        write(
            &p,
            &Consent {
                journal: "/elsewhere/j.jsonl".into(),
                ..mine.clone()
            },
        )
        .unwrap();
        let e = try_(&r, &c, true).unwrap_err();
        assert!(
            e.contains("names the journal /elsewhere/j.jsonl, not "),
            "{e}"
        );
        write(&p, &mine).unwrap();
        // A config that differs: refused, unless the journal runs it.
        let next = config(&j, "0.2", 5);
        let e = try_(&r, &next, true).unwrap_err();
        assert_eq!(
            e,
            format!(
                "refusing: unattended, the config differs from both the one {} runs and the one \
                 consented to, in [[strategy]] 0 (sma_cross): weight; an attended start takes it",
                j.display()
            )
        );
        let table = hot_settings(&next).unwrap()[2].clone();
        journal(&j, &[change(None, "# hard caps: x"), table]);
        assert_eq!(try_(&r, &next, true).unwrap().taken, Vec::<String>::new());
        // A key its kind lets differ is sent.
        let later = config(&j, "0.3", 5);
        assert!(try_(&r, &later, true).is_err());
        r.with_unattended_keys("sma_cross", &["weight"]);
        assert_eq!(
            try_(&r, &later, true).unwrap().taken,
            ["[[strategy]] 0 (sma_cross): weight"]
        );
        // The consented config, whatever the journal runs.
        write(
            &p,
            &consent(&j, &hot_settings(&config(&j, "0.4", 7)).unwrap()),
        )
        .unwrap();
        assert!(try_(&Registry::builtin(), &config(&j, "0.4", 7), true).is_ok());
        // A journal it cannot read: a bad config line, not the last.
        journal(&j, &[]);
        let mut text = std::fs::read_to_string(&j).unwrap();
        let n = text.lines().count() + 2;
        text.push_str("not json\n{\"input\":{\"k\":\"config\"}}\n{}\n");
        std::fs::write(&j, text).unwrap();
        let e = try_(&r, &config(&j, "0.5", 5), true).unwrap_err();
        assert!(e.contains(&format!("j.jsonl: journal line {n}: ")), "{e}");
    }

    #[test]
    fn the_account_must_be_the_one_consented_to() {
        let c = consent(Path::new("j.jsonl"), &[]);
        assert_eq!(account_matches(&c, "123456789"), Ok(()));
        assert_eq!(
            account_matches(&c, "999"),
            Err(
                "refusing: the keys reach account 999; the consent is for account 123456789".into()
            )
        );
    }
}
