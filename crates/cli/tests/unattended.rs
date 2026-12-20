//! `live --unattended` and `check --live --unattended` by the real binary,
//! with no keys and no terminal: each refusal comes before a key is read,
//! and a start that passes every check stops at the missing key, having
//! written nothing.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Command,
};

const CONFIG: &str = r#"journal = "runs/j.jsonl"
seed = 1
budget_usd = 1000

[[exerciser]]
symbol = "BTC/USD"
qty = "0.0001"
every_minutes = 30
"#;

struct Out {
    code: i32,
    stdout: String,
    stderr: String,
}

fn sw(dir: &Path, args: &[&str], live: bool) -> Out {
    sw_with(dir, args, live, &[])
}

fn sw_with(dir: &Path, args: &[&str], live: bool, env: &[(&str, &str)]) -> Out {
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
    if live {
        c.env("STRATWRIGHT_MODE", "live");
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

/// A journal begun from `CONFIG` with seed 1, as a first start leaves it.
fn begin(dir: &Path) {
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
        runs.join("j.jsonl"),
        serde_json::to_string(&start).unwrap() + "\n",
    )
    .unwrap();
    std::fs::write(runs.join("j.config0.toml"), CONFIG).unwrap();
}

/// The consent an attended start would write for that journal.
fn consent(dir: &Path, account: &str) {
    use std::os::unix::fs::PermissionsExt as _;
    let runs = std::fs::canonicalize(dir.join("runs")).unwrap();
    let p = stratwright_cli::consent_path(&runs.join("j.jsonl"));
    assert_eq!(p, runs.join("j.live-consent"));
    let c = serde_json::json!({
        "account": account,
        "journal": runs.join("j.jsonl"),
        "journal_seed": "0000000000000001",
        "config": dir.join("c.toml"),
        "settings_sha256": "of another file",
        "created_at": "2026-12-20T10:00:00Z",
        "by": "ops",
    });
    std::fs::write(&p, c.to_string()).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
}

#[test]
fn an_unattended_start_passes_its_checks_without_a_terminal_or_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("c.toml"), CONFIG).unwrap();
    let start = ["live", "c.toml", "--live", "--unattended"];
    // Outside a live environment, as any live start.
    let o = sw(d, &start, false);
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("STRATWRIGHT_MODE=live"), "{}", o.stderr);
    let o = sw(d, &start, true);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr.contains(
            "refusing: an unattended start never begins a journal, and runs/j.jsonl has not begun"
        ),
        "{}",
        o.stderr
    );
    begin(d);
    let o = sw(d, &start, true);
    assert!(
        o.stderr
            .contains("needs the consent an attended `live --live --allow-unattended` writes"),
        "{}",
        o.stderr
    );
    consent(d, "123");
    let before = files(d);
    let o = sw(d, &start, true);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr.contains("APCA_API_KEY_ID is not set"),
        "every check passed, so it stops at the key: {}",
        o.stderr
    );
    assert!(!o.stderr.contains("terminal"), "{}", o.stderr);
    assert!(
        o.stderr.contains(
            "LIVE TRADING: REAL MONEY ====================\nconfig c.toml, 1 strategies, journal runs/j.jsonl\ncaps: $50 per order, $250 per position, 5 open orders, $100 daily loss\n"
        ),
        "the banner, before the keys: {}",
        o.stderr
    );
    assert_eq!(files(d), before, "nothing written");
    // Live caps: the journal's, whatever the environment says.
    let o = sw_with(d, &start, true, &[("SW_LIVE_CAPS", "order=300")]);
    assert!(
        o.stderr.contains(
            "refusing: SW_LIVE_CAPS (order=300,position=250,open_orders=5,daily_loss=100) differs \
             from the caps this journal began with (order=50,"
        ),
        "{}",
        o.stderr
    );
    std::fs::write(
        d.join("runs/j.caps"),
        "live:order=300,position=250,open_orders=5,daily_loss=100",
    )
    .unwrap();
    for env in [&[][..], &[("SW_LIVE_CAPS", "order=300")]] {
        let o = sw_with(d, &start, true, env);
        assert!(
            o.stderr.contains("APCA_API_KEY_ID is not set"),
            "{}",
            o.stderr
        );
        assert!(
            o.stderr
                .contains("\ncaps (raised by SW_LIVE_CAPS): $300 per order, "),
            "{}",
            o.stderr
        );
    }
    std::fs::remove_file(d.join("runs/j.caps")).unwrap();
    // The file changed while it was down: refused, naming what.
    std::fs::write(d.join("c.toml"), CONFIG.replace("30", "45")).unwrap();
    let o = sw(d, &start, true);
    assert!(
        o.stderr.contains("the config differs from both the one runs/j.jsonl runs and the one consented to, in exerciser on BTC/USD"),
        "{}",
        o.stderr
    );
}

#[test]
fn check_says_whether_an_unattended_start_would_be_taken() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("c.toml"), CONFIG).unwrap();
    begin(d);
    let check = ["check", "c.toml", "--live", "--unattended"];
    let o = sw(d, &check, false);
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("needs the consent"), "{}", o.stderr);
    consent(d, "123");
    let o = sw(d, &check, false);
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout.ends_with("unattended: consent of 2026-12-20T10:00:00Z by ops for account 123 (the start checks the account and the kill switch)\n"),
        "{}",
        o.stdout
    );
}

#[test]
fn the_flags_that_cannot_go_together_are_refused_and_help_needs_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    for args in [
        &[
            "live",
            "c.toml",
            "--live",
            "--unattended",
            "--seed-state",
            "s.json",
        ][..],
        &[
            "live",
            "c.toml",
            "--live",
            "--unattended",
            "--allow-unattended",
        ],
        &["check", "c.toml", "--unattended"],
        &[
            "check",
            "c.toml",
            "--live",
            "--unattended",
            "--seed-state",
            "s.json",
        ],
    ] {
        let o = sw(d, args, true);
        assert_eq!(o.code, 2, "{args:?}: {}", o.stderr);
    }
    let o = sw(d, &["live", "--help"], false);
    assert_eq!(o.code, 0, "{}", o.stderr);
    for flag in ["--allow-unattended", "--unattended"] {
        assert!(o.stdout.contains(flag), "{}", o.stdout);
    }
}
