#![cfg(unix)]

#[path = "support/brand_env.rs"]
mod brand_env;

use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use base64::Engine as _;
use brand_env::remove_brand_env;

const PROMPT: &str = "typed TUI PTY submit";
const ASSISTANT_SENTINEL: &str = "Mock runtime completed the headless harness contract.";
const MIGRATION_BLOCKER_ROLE: &str = "DEEPANVIL_TEST_MIGRATION_BLOCKER";

#[cfg(debug_assertions)]
#[test]
fn migration_prompt_remind_later_then_migrate_now_opens_the_tui() {
    let fixture = MigrationPromptFixture::new();
    fixture.with_blocker(|_| {
        for choice in ["2", "1"] {
            let mut process = fixture.spawn();
            let mut output = Vec::new();
            assert_screen_has_text(
                &process,
                &mut output,
                "Remind me next time",
                "migration offer did not open",
            );
            process
                .write(choice.as_bytes())
                .expect("choose migration prompt action");

            if choice == "2" {
                accept_new_workspace(&mut process, &mut output);
                assert!(fixture.legacy().join("config.toml").is_file());
                assert!(
                    !fixture.current().exists(),
                    "the reminder must leave the home in place"
                );
                assert_screen_shows(
                    &process,
                    &mut output,
                    "Message DeepAnvil",
                    "TUI did not open after choosing Remind me next time",
                );
            } else {
                assert_screen_has_text(
                    &process,
                    &mut output,
                    "Done. Press Enter to start DeepAnvil.",
                    "migration did not finish with the Done prompt",
                );
                process.write(b"\r").expect("start DeepAnvil after migration");
                assert_screen_shows(
                    &process,
                    &mut output,
                    "Message DeepAnvil",
                    "TUI did not open after Migrate now",
                );
                assert!(fixture.current().join("config.toml").is_file());
                assert_eq!(
                    fixture.legacy().canonicalize().unwrap(),
                    fixture.current().canonicalize().unwrap()
                );
            }

            arm_idle_exit(&mut process, &mut output);
            assert_eq!(
                process.wait_for_exit(Duration::from_secs(5)).code(),
                Some(130)
            );
            process.close_io_and_join();
        }
    });
}

#[cfg(not(debug_assertions))]
#[test]
fn release_migration_prompt_still_checks_running_processes() {
    let fixture = MigrationPromptFixture::new();
    fixture.with_blocker(|pid| {
        let mut process = fixture.spawn();
        let mut output = Vec::new();
        assert_screen_has_text(
            &process,
            &mut output,
            "Remind me next time",
            "migration offer did not open",
        );
        process.write(b"1").expect("choose Migrate now");
        assert_screen_has_text(
            &process,
            &mut output,
            "Can't migrate while these are running",
            "the release migration must still check the live process table",
        );
        assert_screen_has_text(
            &process,
            &mut output,
            &format!("{pid}  "),
            "the release prompt did not list the DeepAnvil fixture",
        );
        assert!(fixture.legacy().join("config.toml").is_file());
        assert!(!fixture.current().exists());
        process.write(b"\x03").expect("quit blocked migration");
        assert_eq!(
            process.wait_for_exit(Duration::from_secs(5)).code(),
            Some(130)
        );
        process.close_io_and_join();
    });
}

struct MigrationPromptFixture {
    home: tempfile::TempDir,
    cwd: tempfile::TempDir,
    process_table: std::path::PathBuf,
}

impl MigrationPromptFixture {
    fn new() -> Self {
        let home = tempfile::tempdir().expect("temporary account home");
        let cwd = tempfile::tempdir().expect("temporary workspace");
        let process_table = home.path().join("migration-processes.json");
        let fixture = Self {
            home,
            cwd,
            process_table,
        };
        let legacy = fixture.legacy();
        std::fs::create_dir(&legacy).unwrap();
        std::fs::write(legacy.join("config.toml"), "mode = \"suggest\"\n").unwrap();
        std::fs::write(&fixture.process_table, "[]").unwrap();
        fixture
    }

    fn legacy(&self) -> std::path::PathBuf {
        self.home.path().join(".deepanvil")
    }

    fn current(&self) -> std::path::PathBuf {
        self.home.path().join(".deepanvil")
    }

    fn spawn(&self) -> PtyProcess {
        let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
        command
            .args(["--provider", "mock", "--cwd"])
            .arg(self.cwd.path())
            .env("DEEPANVIL_TEST_MIGRATION_PROCESS_TABLE", &self.process_table);
        PtyProcess::spawn_account_home_command(command, self.home.path())
            .expect("spawn TUI migration prompt")
    }

    fn with_blocker(&self, test: impl FnOnce(u32) + std::panic::UnwindSafe) {
        // Both /proc and macOS ps see a real DeepAnvil executable name. The process
        // itself only waits for EOF and never reads an application home.
        let blocker_path = self.home.path().join("deepanvil");
        std::fs::copy(std::env::current_exe().unwrap(), &blocker_path)
            .expect("copy test executable for the blocker");
        let mut blocker = Command::new(blocker_path)
            .args(["--exact", "migration_blocker_fixture"])
            .env(MIGRATION_BLOCKER_ROLE, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn an DeepAnvil-named process");
        let pid = blocker.id();
        let result = std::panic::catch_unwind(|| test(pid));
        drop(blocker.stdin.take());
        let status = blocker.wait().expect("reap DeepAnvil fixture");
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
        assert!(status.success(), "DeepAnvil fixture failed: {status}");
    }
}

#[test]
fn migration_blocker_fixture() {
    if std::env::var_os(MIGRATION_BLOCKER_ROLE).is_some() {
        io::copy(&mut io::stdin().lock(), &mut io::sink()).expect("wait for fixture release");
    }
}

#[test]
fn startup_claim_failure_warns_and_opens_the_interactive_tui() {
    let home = tempfile::tempdir().expect("temporary account home");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    let deepanvil = home.path().join(".deepanvil");
    std::fs::create_dir(&deepanvil).unwrap();
    std::fs::create_dir(deepanvil.join(".deepanvil-home")).unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
    command
        .args(["--provider", "mock", "--cwd"])
        .arg(cwd.path());
    let mut process = PtyProcess::spawn_account_home_command(command, home.path())
        .expect("spawn TUI with an obstructed home marker");
    let mut output = Vec::new();
    assert_screen_shows(
        &process,
        &mut output,
        "review this workspace security boundary",
        "the command did not continue after its home claim failed",
    );
    let text = String::from_utf8_lossy(&output);
    assert!(
        text.contains("warning: could not claim the default home"),
        "{text}"
    );
    process.write(b"\r").expect("trust the workspace");
    assert_screen_shows(
        &process,
        &mut output,
        "Message DeepAnvil",
        "interactive TUI did not open after the warning",
    );
    arm_idle_exit(&mut process, &mut output);
    assert_eq!(
        process.wait_for_exit(Duration::from_secs(5)).code(),
        Some(130)
    );
    process.close_io_and_join();
}

#[test]
fn tui_defaults_to_full_access_and_preserves_the_mode_when_resuming() {
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    let outside = tempfile::tempdir().expect("outside workspace");
    deepanvil_core::config::folder_trust::set_trust_with_config_dir(
        cwd.path(),
        home.path(),
        deepanvil_core::config::folder_trust::TrustLevel::Trusted,
    )
    .expect("trust workspace");

    for resume in [false, true] {
        let marker = outside.path().join(if resume {
            "resumed-default.txt"
        } else {
            "default.txt"
        });
        let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
        remove_brand_env(&mut command);
        command
            .args(["--provider", "mock", "--cwd"])
            .arg(cwd.path());
        if resume {
            command.arg("--continue");
        }
        let completed = if resume {
            "RESUMED_HOST_ACCESS_COMPLETED"
        } else {
            "DEFAULT_HOST_ACCESS_COMPLETED"
        };
        // Encode the sentinel so only the new tool result contains it, never
        // the prompt or the earlier completion replayed from saved history.
        let encoded: String = completed
            .bytes()
            .map(|byte| format!("\\{byte:03o}"))
            .collect();
        command.arg(format!(
            "bash echo DEFAULT_HOST_ACCESS > \"{}\" && printf '{encoded}'",
            marker.display()
        ));
        let mut process =
            PtyProcess::spawn_command(command, home.path()).expect("spawn default TUI");
        let mut output = Vec::new();
        if !resume {
            accept_new_workspace(&mut process, &mut output);
        }
        assert_screen_shows_wrapped_token(
            &process,
            &mut output,
            completed,
            "default TUI did not execute the new tool without approval",
        );
        assert_screen_shows(
            &process,
            &mut output,
            "full-auto",
            "default TUI did not show Full Access",
        );
        assert_eq!(
            std::fs::read_to_string(marker).unwrap().trim(),
            "DEFAULT_HOST_ACCESS"
        );
        arm_idle_exit(&mut process, &mut output);
        let status = process.wait_for_exit(Duration::from_secs(5));
        process.close_io_and_join();
        assert_eq!(status.code(), Some(130), "TUI exited with {status}");
    }
}

#[test]
fn tui_resume_preserves_saved_suggest_despite_the_full_access_default() {
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    std::fs::write(home.path().join("config.toml"), "mode = \"suggest\"\n").unwrap();
    record_suggest_with_model_settings(home.path(), cwd.path());
    std::fs::remove_file(home.path().join("config.toml")).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
    remove_brand_env(&mut command);
    command
        .args(["--continue", "--provider", "mock", "--cwd"])
        .arg(cwd.path())
        .arg("resume the saved suggest settings");
    let mut process = PtyProcess::spawn_command(command, home.path()).expect("resume suggest TUI");
    let mut output = Vec::new();
    accept_new_workspace(&mut process, &mut output);
    receive_until(
        &process,
        &mut output,
        ASSISTANT_SENTINEL,
        Duration::from_secs(10),
        "resumed TUI did not complete",
    );
    assert_screen_shows(
        &process,
        &mut output,
        "⇧Tab suggest",
        "TUI reset the saved mode to its default",
    );
    arm_idle_exit(&mut process, &mut output);
    let status = process.wait_for_exit(Duration::from_secs(5));
    process.close_io_and_join();
    assert_eq!(status.code(), Some(130), "TUI exited with {status}");
}

#[test]
fn tui_yolo_resumes_with_full_auto_without_a_mode_confirmation() {
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    let outside = tempfile::tempdir().expect("outside workspace");
    std::fs::write(home.path().join("config.toml"), "mode = \"suggest\"\n")
        .expect("suggest config");
    deepanvil_core::config::folder_trust::set_trust_with_config_dir(
        cwd.path(),
        home.path(),
        deepanvil_core::config::folder_trust::TrustLevel::Trusted,
    )
    .expect("trust workspace");
    record_suggest_with_model_settings(home.path(), cwd.path());
    let marker = outside.path().join("tui-yolo.txt");
    let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
    remove_brand_env(&mut command);
    command
        .args(["--yolo", "--continue", "--provider", "mock", "--cwd"])
        .arg(cwd.path())
        .arg(format!(
            "bash echo TUI_HOST_ACCESS > \"{}\"",
            marker.display()
        ));
    let mut process = PtyProcess::spawn_command(command, home.path()).expect("spawn yolo TUI");
    let mut output = Vec::new();
    accept_new_workspace(&mut process, &mut output);
    receive_until(
        &process,
        &mut output,
        "Mock completed after tool execution.",
        Duration::from_secs(10),
        "yolo TUI did not finish its tool without an approval",
    );
    assert_screen_shows(
        &process,
        &mut output,
        "full-auto",
        "yolo TUI did not show full-auto",
    );
    assert_eq!(
        std::fs::read_to_string(marker).unwrap().trim(),
        "TUI_HOST_ACCESS"
    );
    arm_idle_exit(&mut process, &mut output);
    let status = process.wait_for_exit(Duration::from_secs(5));
    process.close_io_and_join();
    assert_eq!(status.code(), Some(130), "TUI exited with {status}");
}

#[test]
fn exec_yolo_overrides_saved_runtime_settings_on_resume() {
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    let outside = tempfile::tempdir().expect("outside workspace");
    std::fs::write(home.path().join("config.toml"), "mode = \"suggest\"\n").unwrap();
    record_suggest_with_model_settings(home.path(), cwd.path());
    let marker = outside.path().join("exec-yolo-settings.txt");
    let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
    remove_brand_env(&mut command);
    let output = command
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .args([
            "exec",
            "resume",
            "--last",
            "--yolo",
            "--output-format",
            "jsonl",
        ])
        .args(["--provider", "mock", "--cwd"])
        .arg(cwd.path())
        .arg(format!(
            "bash echo SETTINGS_HOST_ACCESS > \"{}\"",
            marker.display()
        ))
        .output()
        .expect("resume exec with saved settings");
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let events: Vec<serde_json::Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let started = events
        .iter()
        .find(|event| event["type"] == "session.started")
        .unwrap();
    assert_eq!(started["payload"]["approval_mode"], "full-auto");
    assert_eq!(
        std::fs::read_to_string(marker).unwrap().trim(),
        "SETTINGS_HOST_ACCESS"
    );
}

fn record_suggest_with_model_settings(home: &std::path::Path, cwd: &std::path::Path) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
    remove_brand_env(&mut command);
    command
        .args(["--provider", "mock", "--cwd"])
        .arg(cwd)
        .arg("remember settings task");
    let mut source = PtyProcess::spawn_command(command, home).expect("spawn source suggest TUI");
    let mut output = Vec::new();
    accept_new_workspace(&mut source, &mut output);
    receive_until(
        &source,
        &mut output,
        ASSISTANT_SENTINEL,
        Duration::from_secs(10),
        "source task did not finish",
    );
    source
        .write(b"/model deepseek-flash\r")
        .expect("change model");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if std::fs::read_to_string(home.join("config.toml"))
            .is_ok_and(|config| config.contains("model = \"deepseek-flash\""))
        {
            break;
        }
        assert!(Instant::now() < deadline, "model settings did not commit");
        std::thread::sleep(Duration::from_millis(25));
    }
    arm_idle_exit(&mut source, &mut output);
    let status = source.wait_for_exit(Duration::from_secs(5));
    source.close_io_and_join();
    assert_eq!(status.code(), Some(130), "source TUI exited with {status}");
}

#[test]
fn tui_submit_renders_and_restores_the_terminal() {
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    let mut process = PtyProcess::spawn(home.path(), cwd.path()).expect("spawn TUI in PTY");

    let mut output = Vec::new();
    accept_new_workspace(&mut process, &mut output);
    receive_until(
        &process,
        &mut output,
        ASSISTANT_SENTINEL,
        Duration::from_secs(10),
        "TUI did not render the typed assistant terminal",
    );

    arm_idle_exit(&mut process, &mut output);

    let status = process.wait_for_exit(Duration::from_secs(5));
    process.close_io_and_join();
    process.drain_output(&mut output);

    assert_eq!(status.code(), Some(130), "TUI exited with {status}");
    assert!(
        output
            .windows(b"\x1b[?1049h".len())
            .any(|window| window == b"\x1b[?1049h"),
        "TUI did not enter the alternate screen"
    );
    assert!(
        output
            .windows(b"\x1b[?1049l".len())
            .any(|window| window == b"\x1b[?1049l"),
        "TUI did not restore the primary screen"
    );
}

/// A provider-reported usage must reach the cumulative surface totals, so the
/// status bar shows tokens and `/cost` reports the turn's spend. The context
/// meter already came from the same provider response; the usage totals are
/// the ones that used to stay at zero.
#[test]
fn tui_usage_surface_reports_usage_and_cost_after_a_priced_turn() {
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    let mut process = PtyProcess::spawn_with_prompt(home.path(), cwd.path(), "mock_usage")
        .expect("spawn usage TUI in PTY");
    let mut output = Vec::new();
    accept_new_workspace(&mut process, &mut output);
    receive_until(
        &process,
        &mut output,
        "Mock runtime completed with usage accounting.",
        Duration::from_secs(10),
        "TUI did not complete the priced turn",
    );

    // Mock usage is 120 input (10 cached) and 30 output tokens; the cache
    // count is already part of input, so the status cell shows 150. The cost
    // depends on DeepSeek's peak/off-peak clock, so only the token cell is
    // pinned here.
    assert_screen_has_text(
        &process,
        &mut output,
        "· 150 ·",
        "the status bar did not show the turn's tokens",
    );

    process.write(b"/cost\r").expect("open session usage");
    assert_screen_shows(
        &process,
        &mut output,
        "120 input · 30 output · 10 cached",
        "the usage surface did not report cumulative tokens",
    );
    let screen = reconstruct_screen(&output);
    let cost_line = screen
        .lines()
        .find(|line| line.trim_start().starts_with('$'))
        .expect("the usage surface did not report a cost");
    let cost = cost_line
        .split_whitespace()
        .next()
        .unwrap()
        .trim_start_matches('$');
    assert!(
        cost.parse::<f64>().unwrap() > 0.0,
        "the priced turn reported zero: {cost_line}"
    );

    process.write(b"\t").expect("switch to status");
    assert_screen_shows(&process, &mut output, "Endpoint", "Tab did not open status");

    arm_idle_exit(&mut process, &mut output);
    let status = process.wait_for_exit(Duration::from_secs(5));
    process.close_io_and_join();
    assert_eq!(status.code(), Some(130), "TUI exited with {status}");
}

#[test]
fn tui_permission_round_trips_through_the_runtime_surface() {
    if !matches!(
        deepanvil_tools::sandbox::enforcement_state(),
        deepanvil_core::capability::EnforcementState::Enforced
    ) {
        // This contract verifies a successful approval followed by a real
        // sandboxed process. Hosts that cannot install their OS backend must
        // reject execution, so the success-path integration is inapplicable.
        return;
    }
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    std::fs::write(home.path().join("config.toml"), "mode = \"suggest\"\n")
        .expect("configure explicit suggest mode");
    const PERMISSION_SENTINEL: &str = "PTY_PERMISSION_RESUMED";
    let prompt = format!(
        "request_permissions_then_bash {} :: printf '\\120\\124\\131\\137\\120\\105\\122\\115\\111\\123\\123\\111\\117\\116\\137\\122\\105\\123\\125\\115\\105\\104'",
        cwd.path().display()
    );
    assert!(
        !prompt.contains(PERMISSION_SENTINEL),
        "the post-permission sentinel must not be present in the rendered prompt"
    );
    let mut process = PtyProcess::spawn_with_prompt(home.path(), cwd.path(), &prompt)
        .expect("spawn permission TUI in PTY");

    let mut output = Vec::new();
    accept_new_workspace(&mut process, &mut output);
    receive_until(
        &process,
        &mut output,
        "Capability Boundary",
        Duration::from_secs(10),
        "TUI did not render the runtime-owned permission",
    );
    process.write(b"1").expect("allow permission once");
    receive_until(
        &process,
        &mut output,
        "requested shell",
        Duration::from_secs(10),
        "TUI did not advance to the runtime-owned tool approval",
    );
    process.write(b"1").expect("approve bash once");
    assert_screen_shows_wrapped_token(
        &process,
        &mut output,
        PERMISSION_SENTINEL,
        "TUI did not resume after the typed capability response",
    );
    assert_screen_shows(
        &process,
        &mut output,
        "Mock completed after tool execution.",
        "TUI did not complete after the approved tool execution",
    );

    arm_idle_exit(&mut process, &mut output);
    let status = process.wait_for_exit(Duration::from_secs(5));
    process.close_io_and_join();
    assert_eq!(status.code(), Some(130), "TUI exited with {status}");
}

/// A person who denies the approval a turn waits on reads DeepAnvil's notice and
/// nothing that looks like a crash. The runtime ends that turn as failed for
/// want of an approval, which used to put "Task failed without diagnostic
/// details" under the notice. The next prompt then runs as usual.
#[test]
fn tui_denied_approval_ends_the_turn_with_the_notice_and_no_failure_line() {
    const NOTICE: &str = "Denied. Tell DeepAnvil what to do instead.";
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    std::fs::write(home.path().join("config.toml"), "mode = \"suggest\"\n")
        .expect("configure explicit suggest mode");
    let mut process = PtyProcess::spawn_with_prompt(home.path(), cwd.path(), "bash pwd")
        .expect("spawn denied-approval TUI in PTY");

    let mut output = Vec::new();
    accept_new_workspace(&mut process, &mut output);
    receive_until(
        &process,
        &mut output,
        "requested shell",
        Duration::from_secs(20),
        "TUI did not ask to approve bash",
    );
    process.write(b"4").expect("deny bash");
    assert_screen_has_text(
        &process,
        &mut output,
        NOTICE,
        "TUI did not answer the denial with its notice",
    );
    // Typed the way a person types it: the prompt shows in the composer
    // before it is sent.
    process
        .write(PROMPT.as_bytes())
        .expect("type the next prompt");
    assert_screen_has_text(
        &process,
        &mut output,
        PROMPT,
        "the composer did not take the next prompt after the denial",
    );
    process.write(b"\r").expect("send the next prompt");
    assert_screen_shows(
        &process,
        &mut output,
        ASSISTANT_SENTINEL,
        "the prompt after the denial did not run",
    );

    let screen = reconstruct_screen(&output);
    assert_eq!(screen.matches(NOTICE).count(), 1, "screen=\n{screen}");
    assert!(
        !screen.contains("Task failed without diagnostic details"),
        "screen=\n{screen}"
    );
    assert!(
        !contains_rendered_text(&output, "runtime.missing_diagnostic"),
        "a failure line was drawn at some point; screen=\n{screen}"
    );

    arm_idle_exit(&mut process, &mut output);
    let status = process.wait_for_exit(Duration::from_secs(5));
    process.close_io_and_join();
    assert_eq!(status.code(), Some(130), "TUI exited with {status}");
}

#[test]
fn tui_cancel_returns_to_idle_through_the_runtime_surface() {
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    let mut process =
        PtyProcess::spawn_with_prompt(home.path(), cwd.path(), "mock_stream_delay_ms 10000")
            .expect("spawn cancellable TUI in PTY");

    let mut output = Vec::new();
    accept_new_workspace(&mut process, &mut output);
    receive_until(
        &process,
        &mut output,
        "Running 0s",
        Duration::from_secs(20),
        "TUI did not render the active turn before cancellation",
    );
    cancel_running_turn_and_exit(&mut process, &mut output);

    let status = process.wait_for_exit(Duration::from_secs(5));
    process.close_io_and_join();
    process.drain_output(&mut output);
    assert_eq!(status.code(), Some(130), "TUI exited with {status}");
    assert!(
        !String::from_utf8_lossy(&output).contains("Mock slow stream completed."),
        "cancelled PTY turn must not display a post-terminal completion; output={}",
        String::from_utf8_lossy(&output)
    );
}

/// A message sent the moment the command-line prompt's turn has started
/// joins the queue behind it, in view. It used to go down the controller's
/// line behind that whole turn, where nothing showed it, as if it were lost.
#[test]
fn a_message_sent_as_the_command_line_prompt_starts_is_queued_behind_it() {
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    let released = cwd.path().join("released");
    let mut process = PtyProcess::spawn_with_prompt(
        home.path(),
        cwd.path(),
        &format!("mock_stream_release_marker {}", released.display()),
    )
    .expect("spawn TUI in PTY");
    let mut output = Vec::new();
    accept_new_workspace(&mut process, &mut output);
    receive_until(
        &process,
        &mut output,
        "Running 0s",
        Duration::from_secs(20),
        "the prompt's turn did not start",
    );
    process.write(b"sent at once\r").expect("send a message");

    receive_until(
        &process,
        &mut output,
        "Queued 1",
        Duration::from_secs(10),
        "the message was not queued while the prompt's turn ran",
    );
    assert!(
        reconstruct_screen(&output).contains("sent at once"),
        "the queue does not list the message; reconstructed screen=\n{}",
        reconstruct_screen(&output)
    );

    cancel_running_turn_and_exit(&mut process, &mut output);
    let status = process.wait_for_exit(Duration::from_secs(5));
    process.close_io_and_join();
    assert_eq!(status.code(), Some(130), "TUI exited with {status}");
}

/// A queued message the runtime has sent leaves the queue strip: it is the
/// turn under way, which the conversation shows as the user's message, and
/// the strip lists only what still waits. It used to stay at the top of the
/// strip, marked as running, as if it had not been sent.
#[test]
fn a_queued_message_leaves_the_strip_once_it_is_sent() {
    let home = tempfile::tempdir().expect("temporary DEEPANVIL_HOME");
    let cwd = tempfile::tempdir().expect("temporary workspace");
    let first_released = cwd.path().join("first-released");
    let second_released = cwd.path().join("second-released");
    let mut process = PtyProcess::spawn_with_prompt(
        home.path(),
        cwd.path(),
        &format!("mock_stream_release_marker {}", first_released.display()),
    )
    .expect("spawn TUI in PTY");
    let mut output = Vec::new();
    accept_new_workspace(&mut process, &mut output);
    receive_until(
        &process,
        &mut output,
        "Running 0s",
        Duration::from_secs(20),
        "the first turn did not start",
    );
    process
        .write(format!("mock_stream_release_marker {}\r", second_released.display()).as_bytes())
        .expect("queue a message");
    process.write(b"third waits\r").expect("queue another");
    receive_until(
        &process,
        &mut output,
        "Queued 2",
        Duration::from_secs(10),
        "the two messages were not queued",
    );

    std::fs::write(&first_released, "").expect("end the first turn");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let screen = reconstruct_screen(&output);
        let lines = screen.lines().collect::<Vec<_>>();
        // A PTY read can end between the changed queue header and the row
        // below it. Wait for the complete expected screen, rather than
        // asserting against a half-painted frame with the previous row.
        if let Some(header) = lines.iter().position(|line| line.contains("Queued 1"))
            && lines
                .get(header + 1)
                .is_some_and(|line| line.contains("third waits"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the strip did not let go of the message sent; reconstructed screen=\n{screen}"
        );
