//! `stratwright live` refuses unless every gate is open. These run the real
//! binary with no keys in its environment, so it could not trade if a gate
//! failed open: it would stop at the missing key instead, and the asserted
//! message would not match.

use std::process::Command;

fn live(args: &[&str], mode: Option<&str>) -> (bool, String) {
    let mut c = Command::new(env!("CARGO_BIN_EXE_stratwright"));
    c.arg("live")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../examples/paper/soak.toml"
        ))
        .args(args)
        .env_remove("APCA_API_KEY_ID")
        .env_remove("APCA_API_SECRET_KEY")
        .env_remove("STRATWRIGHT_MODE")
        .env_remove("SW_LIVE_CAPS");
    if let Some(m) = mode {
        c.env("STRATWRIGHT_MODE", m);
    }
    let out = c.output().unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn live_refuses_without_the_flag() {
    let (ok, err) = live(&[], Some("live"));
    assert!(!ok);
    assert!(err.contains("pass --live"), "{err}");
}

#[test]
fn live_refuses_outside_a_live_environment() {
    for mode in [None, Some("paper")] {
        let (ok, err) = live(&["--live"], mode);
        assert!(!ok);
        assert!(err.contains("STRATWRIGHT_MODE=live"), "{err}");
    }
}

#[test]
fn live_refuses_without_a_terminal() {
    // Under `cargo test` stdin is not a terminal.
    let (ok, err) = live(&["--live"], Some("live"));
    assert!(!ok);
    assert!(err.contains("terminal"), "{err}");
}
