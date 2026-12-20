//! `paper --seed-account` is a dry run's alone: the real binary refuses it
//! without `--dry-run` before reading anything, and with it refuses a file
//! that is not a recorded account with its cash before any network use.
//! No keys are in its environment, so it could not reach a venue.

use std::process::Command;

fn paper(args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_stratwright"))
        .arg("paper")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../examples/paper/soak.toml"
        ))
        .args(args)
        .env_remove("APCA_API_KEY_ID")
        .env_remove("APCA_API_SECRET_KEY")
        .env("STRATWRIGHT_MODE", "paper")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn a_seed_account_needs_a_dry_run() {
    let (ok, err) = paper(&["--seed-account", "/nonexistent/seed.json"]);
    assert!(!ok);
    assert!(err.contains("--dry-run"), "{err}");
}

#[test]
fn a_dry_run_refuses_a_seed_that_is_not_an_account_with_cash() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("none.json");
    let (ok, err) = paper(&["--dry-run", "--seed-account", missing.to_str().unwrap()]);
    assert!(!ok);
    assert!(err.contains("none.json"), "{err}");
    let no_cash = dir.path().join("no-cash.json");
    std::fs::write(&no_cash, r#"{"positions": []}"#).unwrap();
    let (ok, err) = paper(&["--dry-run", "--seed-account", no_cash.to_str().unwrap()]);
    assert!(!ok);
    assert!(err.contains("no-cash.json: no cash"), "{err}");
}
