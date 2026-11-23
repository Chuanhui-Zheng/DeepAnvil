// Windows gets the account directory from the system profile API, so changing
// HOME on a spawned Windows process cannot isolate its default account home.

use std::fs;
use std::path::Path;
use std::process::Command;

fn deepanvil(account: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
    command
        .current_dir(account)
        .env("HOME", account)
        .env_remove("CARGO_MANIFEST_DIR")
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE");
    command
}

#[test]
fn startup_claim_uses_the_resolved_default_home() {
    let account = tempfile::tempdir().unwrap();
    let current = account.path().join(".deepanvil");
    for args in [
        &["--version"][..],
        &["--help"],
        &["doctor"],
        &["migrate", "--dry-run"],
    ] {
        let output = deepanvil(account.path()).args(args).output().unwrap();
        assert!(!current.exists(), "{args:?}: {output:?}");
    }
    let run_trust = |command: &mut Command| {
        let output = command.args(["trust", "show"]).output().unwrap();
        assert!(output.status.success(), "{output:?}");
    };
    let marker = current.join(deepanvil_core::home::HOME_MARKER_FILE);
    fs::create_dir(&current).unwrap();
    fs::write(current.join("config.toml"), b"# stray").unwrap();
    let legacy = account.path().join(".deepanvil");
    fs::create_dir(&legacy).unwrap();
    run_trust(&mut deepanvil(account.path()));
    assert!(!marker.exists());
    fs::remove_dir(legacy).unwrap();
    run_trust(deepanvil(account.path()).env("DEEPANVIL_HOME", account.path().join("explicit")));
    assert!(!marker.exists());
    run_trust(&mut deepanvil(account.path()));
    assert!(marker.is_file());
}

#[test]
fn startup_claim_failure_warns_and_continues_with_a_read_only_command() {
    let account = tempfile::tempdir().unwrap();
    let marker = account.path().join(".deepanvil/.deepanvil-home");
    fs::create_dir_all(&marker).unwrap();

    let output = deepanvil(account.path())
        .args(["mcp", "list"])
        .output()
        .unwrap();

    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("warning: could not claim the default home"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
