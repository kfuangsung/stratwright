//! `stratwright journal archive` runs the real binary: it reads the paper
//! config, finds the journal (or the dry run's), and leaves a journal that
//! this build could not resume from the cut as it was.

use std::process::Command;

fn archive(config: &std::path::Path, args: &[&str]) -> (bool, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_stratwright"))
        .args(["journal", "archive"])
        .arg(config)
        .args(args)
        .env_remove("APCA_API_KEY_ID")
        .env_remove("APCA_API_SECRET_KEY")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn journal_archive_reads_the_config_and_refuses_a_cut_it_could_not_resume_from() {
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("j.jsonl");
    let config = dir.path().join("paper.toml");
    std::fs::write(
        &config,
        format!(
            "journal = {:?}\nseed = 1\nbudget_usd = 1000\n[[exerciser]]\nsymbol = \"BTC/USD\"\nqty = \"0.0001\"\nevery_minutes = 30\n",
            journal.display().to_string()
        ),
    )
    .unwrap();

    // No journal yet.
    let (ok, _, err) = archive(&config, &[]);
    assert!(!ok);
    assert!(err.contains("j.jsonl"), "{err}");

    // A stopped session whose checkpoint does not restore.
    let ts = 1_790_000_000_000_000_000i64;
    let text = format!(
        "{{\"r\":\"start\",\"ts\":{ts},\"seed\":5,\"adopted\":[]}}\n\
         {{\"r\":\"checkpoint\",\"ts\":{ts},\"hash\":\"00\",\"state\":\"{{}}\"}}\n\
         {{\"r\":\"stop\",\"ts\":{ts}}}\n"
    );
    std::fs::write(&journal, &text).unwrap();
    let (ok, out, err) = archive(&config, &[]);
    assert!(!ok, "{out}");
    assert!(
        err.contains("not archived")
            && err.contains("record 1")
            && err.contains("does not restore"),
        "{err}"
    );
    assert_eq!(std::fs::read_to_string(&journal).unwrap(), text);
    assert!(!dir.path().join("j.1.jsonl").exists());

    // `--dry-run`: the dry run's journal, which is not there.
    let (ok, _, err) = archive(&config, &["--dry-run"]);
    assert!(!ok);
    assert!(err.contains("j.dry.jsonl"), "{err}");
}
