//! `stratwright check`: a config checked as a start would check it, by the
//! real binary, with no keys in its environment. It reports what a session
//! would run, writes nothing, and refuses with the start's own message.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Command,
};

const CONFIG: &str = r#"journal = "runs/j.jsonl"
seed = 1
budget_usd = 1000

[limits]
max_order_usd = 40

[[exerciser]]
symbol = "BTC/USD"
qty = "0.0001"
every_minutes = 30

[[strategy]]
kind = "sma_cross"
symbol = "SPY"
fast = 5
slow = 20
weight = 0.1
"#;

struct Out {
    code: i32,
    stdout: String,
    stderr: String,
}

/// The binary in `dir`, with `env` and nothing else of ours: no keys, no
/// mode, no caps, no blocked symbols unless given.
fn sw(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Out {
    let mut c = Command::new(env!("CARGO_BIN_EXE_stratwright"));
    c.current_dir(dir).args(args);
    for k in [
        "APCA_API_KEY_ID",
        "APCA_API_SECRET_KEY",
        "STRATWRIGHT_MODE",
        "SW_PAPER_CAPS",
        "SW_LIVE_CAPS",
        "SW_BLOCKED_SYMBOLS",
    ] {
        c.env_remove(k);
    }
    for (k, v) in env {
        c.env(k, v);
    }
    let o = c.output().unwrap();
    Out {
        code: o.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&o.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&o.stderr).into_owned(),
    }
}

/// Every file under `dir`, with its bytes.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                todo.push(p);
            } else {
                out.insert(p.clone(), std::fs::read(&p).unwrap());
            }
        }
    }
    out
}

fn with_config(text: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("c.toml"), text).unwrap();
    dir
}

/// A journal begun from `CONFIG`: its first `Start`, and its saved starting
/// config, as a first start leaves them.
fn begin(dir: &Path, journal: &str) {
    let runs = dir.join("runs");
    std::fs::create_dir_all(&runs).unwrap();
    let start = stratwright_live::Record::Start {
        ts: stratwright_core::Timestamp::from_secs(1_800_000_000),
        seed: 1,
        target: None,
        adopted: vec![],
        cash: None,
        seeded: vec![],
    };
    std::fs::write(
        runs.join(format!("{journal}.jsonl")),
        serde_json::to_string(&start).unwrap() + "\n",
    )
    .unwrap();
    std::fs::write(runs.join(format!("{journal}.config0.toml")), CONFIG).unwrap();
}

#[test]
fn a_new_journal_is_reported_and_nothing_is_written() {
    let dir = with_config(CONFIG);
    let before = files(dir.path());
    let o = sw(dir.path(), &["check", "c.toml"], &[]);
    assert_eq!(o.code, 0, "{}", o.stderr);
    let lines: Vec<&str> = o.stdout.lines().collect();
    assert_eq!(lines.len(), 5, "{}", o.stdout);
    assert_eq!(lines[0], "ok: a paper session of c.toml would start");
    assert_eq!(lines[1], "strategy 0: exerciser on BTC/USD");
    assert_eq!(lines[2], "strategy 1: sma_cross on SPY");
    assert!(
        lines[3].starts_with("caps: $40 per order, $"),
        "{}",
        lines[3]
    );
    assert!(lines[3].contains("; hard caps order="), "{}", lines[3]);
    assert_eq!(
        lines[4],
        "journal runs/j.jsonl: new; its first start keeps this file as its starting config"
    );
    assert_eq!(
        files(dir.path()),
        before,
        "no journal, no copy, no caps file"
    );

    let o = sw(dir.path(), &["check", "c.toml", "--dry-run"], &[]);
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout
            .starts_with("ok: a dry-run session of c.toml would start\n")
    );
    assert!(
        o.stdout.contains("journal runs/j.dry.jsonl: new"),
        "{}",
        o.stdout
    );
    assert_eq!(files(dir.path()), before);
}

#[test]
fn a_begun_journal_reports_what_a_start_would_change() {
    let dir = with_config(CONFIG);
    begin(dir.path(), "j");
    let before = files(dir.path());
    let o = sw(dir.path(), &["check", "c.toml"], &[]);
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout.ends_with(
            "journal runs/j.jsonl: begun; the file changes nothing in the config it began with\n"
        ),
        "{}",
        o.stdout
    );

    // Limits, an exerciser and a table changed: each named, in id order.
    let changed = CONFIG
        .replace("max_order_usd = 40", "max_order_usd = 30")
        .replace("qty = \"0.0001\"", "qty = \"0.0002\"")
        .replace("slow = 20", "slow = 30");
    std::fs::write(dir.path().join("c.toml"), &changed).unwrap();
    let before = BTreeMap::from_iter(before.into_iter().map(|(p, b)| {
        if p.ends_with("c.toml") {
            (p, changed.clone().into_bytes())
        } else {
            (p, b)
        }
    }));
    let o = sw(dir.path(), &["check", "c.toml"], &[]);
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout.ends_with(
            "journal runs/j.jsonl: begun; a start changes, from the config it began with: \
             limits; strategy 0 (exerciser on BTC/USD); strategy 1 (sma_cross on SPY)\n"
        ),
        "{}",
        o.stdout
    );

    // Another kind needs a new journal: refused, as a start refuses it.
    std::fs::write(
        dir.path().join("c.toml"),
        CONFIG.replace("sma_cross", "nope"),
    )
    .unwrap();
    let o = sw(dir.path(), &["check", "c.toml"], &[]);
    assert_eq!(o.code, 1);
    assert_eq!(o.stdout, "");
    assert_eq!(
        o.stderr,
        "error: refusing: restart needed: a [[strategy]] table's kind changed since \
         runs/j.jsonl began; start a new journal\n"
    );
    // A value the strategy refuses is refused in its own words: a new
    // journal would not help.
    std::fs::write(
        dir.path().join("c.toml"),
        CONFIG.replace("slow = 20", "slow = 3"),
    )
    .unwrap();
    let o = sw(dir.path(), &["check", "c.toml"], &[]);
    assert_eq!(o.code, 1);
    assert_eq!(
        o.stderr,
        "error: [[strategy]] sma_cross: need 0 < fast < slow\n"
    );
    // The journal and its copy are as they were.
    let after = files(dir.path());
    for (p, b) in &before {
        if !p.ends_with("c.toml") {
            assert_eq!(after.get(p), Some(b), "{}", p.display());
        }
    }
    assert_eq!(after.len(), before.len());
}

/// What `check` refuses, a start refuses with the same words, and before it
/// looks for keys.
#[test]
fn a_refusal_is_the_starts_own() {
    let dir = with_config(&CONFIG.replace("slow = 20", "slow = 3"));
    let check = sw(dir.path(), &["check", "c.toml"], &[]);
    assert_eq!(check.code, 1);
    assert_eq!(
        check.stderr,
        "error: [[strategy]] sma_cross: need 0 < fast < slow\n"
    );
    let start = sw(
        dir.path(),
        &["paper", "c.toml"],
        &[("STRATWRIGHT_MODE", "paper")],
    );
    assert_eq!(start.code, 1);
    assert_eq!(start.stderr, check.stderr);
    let dry = sw(
        dir.path(),
        &["paper", "c.toml", "--dry-run"],
        &[("STRATWRIGHT_MODE", "paper")],
    );
    assert_eq!(dry.stderr, check.stderr);
    assert_eq!(files(dir.path()).len(), 1, "nothing written by either");

    // A config that would start gets as far as the keys, and no further.
    let dir = with_config(CONFIG);
    let start = sw(
        dir.path(),
        &["paper", "c.toml"],
        &[("STRATWRIGHT_MODE", "paper")],
    );
    assert_eq!(start.code, 1);
    assert!(start.stderr.contains("APCA_API_KEY_ID"), "{}", start.stderr);
    assert_eq!(files(dir.path()).len(), 1);
}

/// A symbol blocked on the account refuses a paper start, not a dry run's;
/// live caps are raised by `SW_LIVE_CAPS` alone, and paper's by
/// `SW_PAPER_CAPS` alone.
#[test]
fn blocked_symbols_and_caps_follow_the_kind_of_session() {
    let dir = with_config(CONFIG);
    let blocked = [("SW_BLOCKED_SYMBOLS", "SPY")];
    let o = sw(dir.path(), &["check", "c.toml"], &blocked);
    assert_eq!(o.code, 1);
    assert_eq!(
        o.stderr,
        "error: refusing: SPY is blocked on this account (SW_BLOCKED_SYMBOLS; a --dry-run may follow it)\n"
    );
    let o = sw(dir.path(), &["check", "c.toml", "--dry-run"], &blocked);
    assert_eq!(o.code, 0, "{}", o.stderr);

    let raised = [("SW_PAPER_CAPS", "order=2000")];
    let o = sw(dir.path(), &["check", "c.toml"], &raised);
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout.contains("\ncaps (raised by SW_PAPER_CAPS): "),
        "{}",
        o.stdout
    );
    assert!(o.stdout.contains("hard caps order=2000,"), "{}", o.stdout);
    let o = sw(dir.path(), &["check", "c.toml", "--live"], &raised);
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout
            .starts_with("ok: a live session of c.toml would start\n")
    );
    assert!(o.stdout.contains("\ncaps: "), "{}", o.stdout);
    assert!(!o.stdout.contains("order=2000"), "{}", o.stdout);
    let live_raised = [("SW_LIVE_CAPS", "order=300,daily_loss=900")];
    let o = sw(dir.path(), &["check", "c.toml", "--live"], &live_raised);
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout.contains(
            "\ncaps (raised by SW_LIVE_CAPS): $40 per order, $250 per position, 5 open orders, \
             $900 daily loss; hard caps order=300,position=250,open_orders=5,daily_loss=900\n"
        ),
        "{}",
        o.stdout
    );
    let o = sw(dir.path(), &["check", "c.toml"], &live_raised);
    assert!(!o.stdout.contains("raised"), "{}", o.stdout);
    let o = sw(
        dir.path(),
        &["check", "c.toml", "--live"],
        &[("SW_LIVE_CAPS", "orders=3")],
    );
    assert_eq!(o.code, 1);
    assert!(
        o.stderr.contains("SW_LIVE_CAPS: unknown key \"orders\""),
        "{}",
        o.stderr
    );

    let o = sw(dir.path(), &["check", "c.toml", "--dry-run", "--live"], &[]);
    assert_eq!(o.code, 2, "clap refuses both");
}

/// Strategy 1's state as it saves it, built as the registry builds it.
fn sma_state(fast: i64) -> String {
    let t: toml::Table =
        format!("kind = \"sma_cross\"\nsymbol = \"SPY\"\nfast = {fast}\nslow = 20\nweight = 0.1\n")
            .parse()
            .unwrap();
    let built = stratwright_cli::registry::registry().build(&t).unwrap();
    built.strategy.save().unwrap()
}

/// `--seed-state`, checked as a start checks it: each state tried on its
/// strategy, by id or name; refused, in the start's words, if a strategy
/// does not take it, a key names none, or the journal began from other
/// states; and nothing written.
#[test]
fn seeded_states_are_checked_as_a_start_checks_them() {
    let dir = with_config(CONFIG);
    let state = sma_state(5);
    let seeds = |json: &str| std::fs::write(dir.path().join("s.json"), json).unwrap();
    let by_id = serde_json::json!({ "1": state }).to_string();
    seeds(&by_id);
    let before = files(dir.path());
    let o = sw(
        dir.path(),
        &["check", "c.toml", "--seed-state", "s.json"],
        &[],
    );
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout.contains(&format!(
            "\nstrategy 1: sma_cross on SPY\nseed state: strategy 1 starts from the {} bytes given\ncaps",
            state.len()
        )),
        "{}",
        o.stdout
    );
    assert_eq!(files(dir.path()), before, "nothing written");
    seeds(&serde_json::json!({ "sma5x20": state }).to_string());
    let by_name = sw(
        dir.path(),
        &["check", "c.toml", "--seed-state", "s.json"],
        &[],
    );
    assert_eq!(by_name.stdout, o.stdout, "by name, the same");

    let refused = |json: &str, args: &[&str], env: &[(&str, &str)]| {
        seeds(json);
        let mut all = vec!["c.toml", "--seed-state", "s.json"];
        all.splice(0..0, args.iter().copied());
        let o = sw(dir.path(), &all, env);
        assert_eq!(o.code, 1, "{json}: {}", o.stdout);
        o.stderr
    };
    let check = |json: &str| refused(json, &["check"], &[]);
    assert_eq!(
        check(r#"{"nope": "1"}"#),
        "error: seed state: \"nope\" names no strategy\n"
    );
    assert_eq!(
        check(r#"{"7": "1"}"#),
        "error: seed state: \"7\" names no strategy\n"
    );
    assert_eq!(
        check(&serde_json::json!({ "1": state, "sma5x20": state }).to_string()),
        "error: seed state: \"1\" and \"sma5x20\" are both strategy 1\n"
    );
    assert_eq!(check("{}"), "error: s.json: no states\n");
    assert!(
        check(r#"{"1": 5}"#)
            .starts_with("error: s.json: not an object of strategy ids or names to states: "),
    );
    // The strategy's own words, and no panic report.
    let bad = check(r#"{"1": "{}"}"#);
    assert!(
        bad.starts_with(
            "error: seed state: strategy 1 (sma5x20) did not take its seeded state: \
             sma5x20: saved state does not read: "
        ),
        "{bad}"
    );
    assert_eq!(bad.lines().count(), 1, "{bad}");
    // A start refuses it in the same words, before it looks for keys.
    let start = refused(
        r#"{"1": "{}"}"#,
        &["paper"],
        &[("STRATWRIGHT_MODE", "paper")],
    );
    assert_eq!(start, bad);
    let dry = refused(
        r#"{"1": "{}"}"#,
        &["paper", "--dry-run"],
        &[("STRATWRIGHT_MODE", "paper")],
    );
    assert_eq!(dry, bad);
    assert_eq!(files(dir.path()).len(), before.len(), "nothing written");
}

/// A journal that began from these states takes them as done; one that
/// began from others, or from none, refuses them.
#[test]
fn a_begun_journal_takes_only_the_states_it_began_from() {
    let dir = with_config(CONFIG);
    begin(dir.path(), "j");
    let state = sma_state(5);
    let seeds = |json: String| std::fs::write(dir.path().join("s.json"), json).unwrap();
    seeds(serde_json::json!({ "1": state }).to_string());
    let run = || {
        sw(
            dir.path(),
            &["check", "c.toml", "--seed-state", "s.json"],
            &[],
        )
    };
    let refusal = "error: refusing: runs/j.jsonl has begun, and not from these states: \
                   a seeded state is only for a journal's first start\n";
    let o = run();
    assert_eq!((o.code, o.stderr.as_str()), (1, refusal), "began from none");

    // Began from these: a start seeds nothing.
    let start = stratwright_live::Record::Start {
        ts: stratwright_core::Timestamp::from_secs(1_800_000_000),
        seed: 1,
        target: None,
        adopted: vec![],
        cash: None,
        seeded: vec![stratwright_live::Seeded {
            strategy: stratwright_core::StrategyId(1),
            state: state.clone(),
        }],
    };
    std::fs::write(
        dir.path().join("runs/j.jsonl"),
        serde_json::to_string(&start).unwrap() + "\n",
    )
    .unwrap();
    let o = run();
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout
            .contains("\nseed state: the journal began from these states; a start seeds nothing\n"),
        "{}",
        o.stdout
    );
    // From others: refused.
    seeds(serde_json::json!({ "1": sma_state(6) }).to_string());
    let o = run();
    assert_eq!((o.code, o.stderr.as_str()), (1, refusal), "other states");
}
