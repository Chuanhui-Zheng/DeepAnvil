use std::io::Write;
use std::process::{Command, Stdio};

use serde_json::Value;
use tempfile::TempDir;

use super::parse_jsonl;

/// The mock's `bash_wait` form waits up to 30 s (the tool's maximum) for the
/// command, instead of the default 10 s yield: a cold PowerShell start on a
/// busy Windows runner can take longer than 10 s, and a command still running
/// when the call yields would truncate the history only after the run ended.
fn platform_history_truncation_command() -> &'static str {
    #[cfg(windows)]
    {
        r#"bash_wait 30000 :: Get-ChildItem -LiteralPath $env:DEEPANVIL_HOME -Recurse -Filter '*.jsonl' -File | ForEach-Object { $file = [System.IO.File]::Open($_.FullName, [System.IO.FileMode]::Open, [System.IO.FileAccess]::Write, [System.IO.FileShare]::ReadWrite); try { $file.SetLength(0); if ($file.Length -ne 0) { throw 'history truncation failed' }; [System.IO.File]::WriteAllText((Join-Path (Get-Location) 'truncation-observed.txt'), 'truncated') } finally { $file.Dispose() } }"#
    }
    #[cfg(not(windows))]
    {
        r#"bash_wait 30000 :: find "$DEEPANVIL_HOME/sessions" -name '*.jsonl' -type f -exec sh -c ': > "$1"; test ! -s "$1" && printf "truncated" > truncation-observed.txt' sh {} \;"#
    }
}

fn platform_configure_fixture_shell(command: &mut Command) {
    #[cfg(windows)]
    command.env("DEEPANVIL_SHELL", "powershell.exe");
    #[cfg(not(windows))]
    command.env("DEEPANVIL_SHELL", "/bin/sh");
}

fn assert_observed_workspace_change(observation: &Value, path: &str) {
    assert_eq!(observation["attribution"], "unknown");
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    {
        assert_eq!(observation["changed"], true);
        assert!(
            observation["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["path"] == path)
        );
    }
    #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
    {
        let _ = path;
        assert!(observation["changed"].is_null());
        assert_eq!(observation["complete"], false);
        assert!(
            observation["limitations"]
                .as_array()
                .unwrap()
                .iter()
                .any(|value| value == "safe_directory_traversal_unavailable")
        );
    }
}

#[test]
fn exec_truncated_history_never_advertises_recoverability() {
    let home = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
    platform_configure_fixture_shell(&mut command);
    let output = command
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .current_dir(cwd.path())
        .args([
            "exec",
            "--json",
            "--provider",
            "mock",
            "--yolo",
            "--save-history",
            platform_history_truncation_command(),
        ])
        .output()
        .unwrap();
    let events = parse_jsonl(&output.stdout);
    let payload = &find_event(&events, "session.completed")["payload"];
    assert_eq!(payload["resumable"], false, "{output:?}");
    assert_eq!(payload["resume_unavailable_reason"], "history_write_failed");
    assert!(payload["resume"].is_null());
    assert_eq!(
        std::fs::read_to_string(cwd.path().join("truncation-observed.txt")).unwrap(),
        "truncated",
        "fixture shell must confirm zero-length history before later records append"
    );
}

#[test]
fn exec_completion_exposes_actual_recovery_and_workspace_observation() {
    for save in [false, true] {
        let home = TempDir::new().unwrap();
        let cwd = TempDir::new().unwrap();
        std::fs::write(cwd.path().join("note.txt"), "before").unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
        command
            .env("DEEPANVIL_HOME", home.path())
            .env_remove("DEEPANVIL_HOME")
            .env_remove("DEEPANVIL_INVOKED_AS")
            .env_remove("DEEPANVIL_NPM_BRIDGE")
            .current_dir(cwd.path())
            .args(["exec", "--json", "--provider", "mock", "--yolo"]);
        if save {
            command.arg("--save-history");
        } else {
            command.arg("--no-history");
        }
        let output = command
            .arg("edit note.txt :: before => after")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        let events = parse_jsonl(&output.stdout);
        let payload = &find_event(&events, "session.completed")["payload"];
        assert_eq!(payload["resumable"], save);
        if save {
            assert!(payload["resume"]["session_id"].as_str().is_some());
            assert_eq!(payload["resume"]["command"], "deepanvil exec resume");
        } else {
            assert_eq!(payload["resume_unavailable_reason"], "history_disabled");
            assert!(payload["resume"].is_null());
        }
        assert_observed_workspace_change(&payload["workspace_observation"], "note.txt");
    }
}

#[test]
fn exec_legacy_launch_advertises_deepanvil_resume_in_jsonl_and_text() {
    let cwd = TempDir::new().unwrap();
    for format in ["jsonl", "text"] {
        let home = TempDir::new().unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
            .env("DEEPANVIL_HOME", home.path())
            .env("DEEPANVIL_INVOKED_AS", "deepanvil")
            .env_remove("DEEPANVIL_NPM_BRIDGE")
            .current_dir(cwd.path())
            .args([
                "exec",
                "--output-format",
                format,
                "--save-history",
                "--provider",
                "mock",
                "report_blocker user_decision need a port ? Use port 8080?",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(5), "{output:?}");
        let documents = session_documents(home.path());
        let session_id = documents[0]
            .1
            .iter()
            .find(|record| record["type"] == "session.meta")
            .and_then(|record| record["session_id"].as_str())
            .expect("saved session id");

        if format == "jsonl" {
            let events = parse_jsonl(&output.stdout);
            let payload = &find_event(&events, "session.completed")["payload"];
            assert_eq!(payload["resume"]["session_id"], session_id);
            assert_eq!(payload["resume"]["command"], "deepanvil exec resume");
        } else {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let hint = stdout
                .lines()
                .find(|line| line.starts_with("To continue this session, run:"))
                .expect("resume hint");
            assert_eq!(
                hint,
                format!(
                    "To continue this session, run: deepanvil exec resume {session_id} \"<your answer>\""
                )
            );
        }
    }
}

/// #163: a headless run that records history keeps file checkpoints, so
/// `deepanvil rewind` can undo its writes, even when `--cwd` spells the workspace
/// another way than its canonical path and the process runs from elsewhere,
/// as harnesses run it. On Unix the workspace is reached through a symlink, as
/// macOS reaches `/tmp` and `/var/folders`; on Windows a plain path is not the
/// verbatim `\\?\` form `canonicalize` returns.
#[test]
fn exec_with_saved_history_can_rewind_its_writes() {
    let workspace = TempDir::new().expect("temporary workspace");
    let home = TempDir::new().expect("temporary DEEPANVIL_HOME");
    std::fs::write(workspace.path().join("note.txt"), "before").unwrap();
    #[cfg(unix)]
    let links = TempDir::new().expect("a directory for the link");
    #[cfg(unix)]
    let configured = {
        let linked = links.path().join("workspace");
        std::os::unix::fs::symlink(workspace.path(), &linked).expect("a symlink to the workspace");
        linked
    };
    #[cfg(not(unix))]
    let configured = workspace.path().to_path_buf();
    let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .current_dir(home.path())
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .args([
            "exec",
            "--output-format",
            "jsonl",
            "--provider",
            "mock",
            "--save-history",
            "--mode",
            "full-auto",
            "--cwd",
        ])
        .arg(&configured)
        .arg("edit note.txt :: before => after")
        .stdin(Stdio::null())
        .output()
        .expect("run deepanvil exec");
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("note.txt")).unwrap(),
        "after"
    );

    let rewind = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .current_dir(workspace.path())
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .args(["rewind", "--last", "--mode", "both"])
        .stdin(Stdio::null())
        .output()
        .expect("run deepanvil rewind");

    assert_eq!(rewind.status.code(), Some(0), "{rewind:?}");
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("note.txt")).unwrap(),
        "before",
        "the code rewind restores the file"
    );
    let records = session_documents(home.path())
        .into_iter()
        .flat_map(|(_, records)| records)
        .collect::<Vec<_>>();
    assert!(
        records
            .iter()
            .any(|record| record["type"] == "session.snapshot"),
        "the headless turn recorded a file checkpoint"
    );
    assert!(
        records
            .iter()
            .any(|record| record["type"] == "session.rewind"),
        "the rewind is recorded in the transcript"
    );
}

#[test]
fn exec_session_completed_includes_subagent_writes() {
    for mode in ["sync", "async", "sync subagent sync"] {
        let workspace = TempDir::new().unwrap();
        let home = TempDir::new().unwrap();
        std::fs::write(workspace.path().join("note.txt"), "before").unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
            .current_dir(workspace.path())
            .env("DEEPANVIL_HOME", home.path())
            .env_remove("DEEPANVIL_HOME")
            .env_remove("DEEPANVIL_INVOKED_AS")
            .env_remove("DEEPANVIL_NPM_BRIDGE")
            .args([
                "exec",
                "--output-format",
                "jsonl",
                "--provider",
                "mock",
                "--no-history",
                "--mode",
                "full-auto",
                &format!("subagent {mode} edit note.txt :: before => after"),
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(0), "{mode}: {output:?}");
        assert_eq!(
            std::fs::read_to_string(workspace.path().join("note.txt")).unwrap(),
            "after"
        );
        let events = parse_jsonl(&output.stdout);
        assert_eq!(
            find_event(&events, "session.completed")["payload"]["writes_applied"],
            true,
            "{mode}"
        );
    }
}

#[test]
fn exec_session_completed_does_not_count_readonly_or_failed_subagent_writes() {
    for mode in ["sync", "async"] {
        for prompt in ["read note.txt", "edit note.txt :: missing => after"] {
            let workspace = TempDir::new().unwrap();
            let home = TempDir::new().unwrap();
            std::fs::write(workspace.path().join("note.txt"), "before").unwrap();
            let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
                .current_dir(workspace.path())
                .env("DEEPANVIL_HOME", home.path())
                .env_remove("DEEPANVIL_HOME")
                .env_remove("DEEPANVIL_INVOKED_AS")
                .env_remove("DEEPANVIL_NPM_BRIDGE")
                .args([
                    "exec",
                    "--output-format",
                    "jsonl",
                    "--provider",
                    "mock",
                    "--no-history",
                    "--mode",
                    "full-auto",
                    &format!("subagent {mode} {prompt}"),
                ])
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(0), "{mode} {prompt}: {output:?}");
            assert_eq!(
                std::fs::read_to_string(workspace.path().join("note.txt")).unwrap(),
                "before"
            );
            let events = parse_jsonl(&output.stdout);
            assert_eq!(
                find_event(&events, "session.completed")["payload"]["writes_applied"],
                false,
                "{mode} {prompt}"
            );
        }
    }
}

#[test]
fn exec_pre_model_hook_injects_context_into_model_input() {
    let home = TempDir::new().expect("temp home");
    std::fs::write(
        home.path().join("config.toml"),
        r#"
[[hooks]]
event = "pre_model_call"
command = "printf '%s' '{\"action\":\"inject\",\"context\":\"hooked policy context\"}'"
"#,
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .args([
            "exec",
            "--output-format",
            "jsonl",
            "--provider",
            "mock",
            "mock_system_echo",
        ])
        .output()
        .expect("run deepanvil");

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());

    let events = parse_jsonl(&output.stdout);
    assert!(events.iter().any(|event| {
        event["type"] == "assistant.message.delta"
            && event["payload"]["text"]
                .as_str()
                .unwrap_or("")
                .contains("hooked policy context")
    }));
}

#[test]
fn exec_pre_model_hook_rejects_unknown_structured_action() {
    let home = TempDir::new().expect("temp home");
    std::fs::write(
        home.path().join("config.toml"),
        r#"
[[hooks]]
event = "pre_model_call"
command = "printf '%s' '{\"action\":\"injcet\",\"context\":\"typo should fail\"}'"
"#,
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .args([
            "exec",
            "--output-format",
            "jsonl",
            "--provider",
            "mock",
            "hello",
        ])
        .output()
        .expect("run deepanvil");

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());

    let events = parse_jsonl(&output.stdout);
    assert!(events.iter().any(|event| {
        event["type"] == "error"
            && event["payload"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("unsupported hook action 'injcet'")
    }));
    assert_eq!(events.last().unwrap()["type"], "session.completed");
    assert_eq!(events.last().unwrap()["payload"]["status"], "failed");
}

#[test]
fn exec_post_model_hook_observes_usage_environment() {
    let home = TempDir::new().expect("temp home");
    let usage_path = home.path().join("usage.txt");
    #[cfg(unix)]
    let hook_command = format!(
        "printf '%s %s %s' \"$DEEPANVIL_USAGE_INPUT_TOKENS\" \"$DEEPANVIL_USAGE_OUTPUT_TOKENS\" \"$DEEPANVIL_USAGE_CACHE_TOKENS\" > {}",
        shell_escape(&usage_path)
    );
    #[cfg(windows)]
    let hook_command = format!(
        "Set-Content -LiteralPath '{}' -Value \"$env:DEEPANVIL_USAGE_INPUT_TOKENS $env:DEEPANVIL_USAGE_OUTPUT_TOKENS $env:DEEPANVIL_USAGE_CACHE_TOKENS\" -NoNewline",
        usage_path.display().to_string().replace('\'', "''")
    );
    std::fs::write(
        home.path().join("config.toml"),
        format!(
            r#"
update_check = false
auto_memory = false
mode = "full-auto"

[[hooks]]
event = "post_model_call"
command = {}
"#,
            toml::Value::String(hook_command)
        ),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .args([
            "exec",
            "--output-format",
            "jsonl",
            "--provider",
            "mock",
            "mock_usage",
        ])
        .output()
        .expect("run deepanvil");

    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        std::fs::read_to_string(&usage_path).expect("usage hook output"),
        "120 30 10"
    );
}

#[test]
fn exec_config_layers_respect_project_env_and_cli_precedence() {
    let home = TempDir::new().expect("temp home");
    let project = TempDir::new().expect("temp project");
    std::fs::create_dir_all(project.path().join(".deepanvil")).unwrap();
    std::fs::write(
        home.path().join("config.toml"),
        r#"
model = "deepseek-flash"
mode = "suggest"
"#,
    )
    .unwrap();
    std::fs::write(
        project.path().join(".deepanvil/config.toml"),
        r#"
model = "deepseek-v4-pro"
mode = "auto-edit"
"#,
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .env("DEEPANVIL_MODEL", "deepseek-flash")
        .env("DEEPANVIL_MODE", "full-auto")
        .args([
            "exec",
            "--output-format",
            "jsonl",
            "--provider",
            "mock",
            "--cwd",
            project.path().to_str().unwrap(),
            "--model",
            "auto",
            "--mode",
            "plan",
            "hello",
        ])
        .output()
        .expect("run deepanvil");

    assert_eq!(output.status.code(), Some(0));

    let events = parse_jsonl(&output.stdout);
    assert_eq!(events[0]["payload"]["approval_mode"], "plan");
    let routed = events
        .iter()
        .find(|event| event["type"] == "model.routed")
        .expect("model routed event");
    assert_eq!(routed["payload"]["requested_model"], "auto");
}

#[test]
fn session_completed_carries_durable_session_id_when_history_is_recorded() {
    let home = TempDir::new().expect("temporary DEEPANVIL_HOME");
    let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .args([
            "exec",
            "--output-format",
            "jsonl",
            "--save-history",
            "--provider",
            "mock",
            "mock_usage",
        ])
        .output()
        .expect("run deepanvil");

    assert_eq!(output.status.code(), Some(0));
    let events = parse_jsonl(&output.stdout);
    let terminal = events.last().unwrap();
    assert_eq!(terminal["type"], "session.completed");
    let session_id = terminal["payload"]["session_id"]
        .as_str()
        .expect("durable session id in terminal event");
    assert!(!session_id.is_empty());

    let documents = session_documents(home.path());
    assert_eq!(documents.len(), 1);
    let meta = documents[0]
        .1
        .iter()
        .find(|record| record["type"] == "session.meta")
        .expect("session metadata");
    assert_eq!(meta["session_id"].as_str(), Some(session_id));
}

#[test]
fn session_completed_omits_session_id_when_history_is_disabled() {
    let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .args([
            "exec",
            "--output-format",
            "jsonl",
            "--provider",
            "mock",
            "mock_usage",
        ])
        .output()
        .expect("run deepanvil");

    assert_eq!(output.status.code(), Some(0));
    let events = parse_jsonl(&output.stdout);
    let terminal = events.last().unwrap();
    assert_eq!(terminal["type"], "session.completed");
    assert!(terminal["payload"]["session_id"].is_null());
}

#[test]
fn budget_exhausted_text_mode_prints_resume_hint_with_session_id() {
    let home = TempDir::new().expect("temporary DEEPANVIL_HOME");
    let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .args([
            "exec",
            "--provider",
            "mock",
            "--max-budget",
            "0.000001",
            "mock_usage",
        ])
        .output()
        .expect("run budget-limited fixture");

    assert_eq!(output.status.code(), Some(4));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let documents = session_documents(home.path());
    assert_eq!(documents.len(), 1);
    let session_id = documents[0]
        .1
        .iter()
        .find(|record| record["type"] == "session.meta")
        .and_then(|record| record["session_id"].as_str())
        .expect("session metadata")
        .to_string();
    assert!(
        stdout.contains(&format!(
            "To continue this session, run: deepanvil exec resume {session_id}"
        )),
        "headless exit must surface the exact resume command"
    );
}

#[test]
fn successful_text_mode_does_not_print_resume_hint() {
    let home = TempDir::new().expect("temporary DEEPANVIL_HOME");
    let output = Command::new(env!("CARGO_BIN_EXE_deepanvil"))
        .env("DEEPANVIL_HOME", home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .args(["exec", "--provider", "mock", "mock_usage"])
        .output()
        .expect("run deepanvil");

    assert_eq!(output.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        !stdout.contains("To continue this session, run:"),
        "successful runs do not print a resume hint"
    );
}

fn session_documents(home: &std::path::Path) -> Vec<(std::path::PathBuf, Vec<Value>)> {
    fn collect(path: &std::path::Path, files: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect(&path, files);
            } else if path.extension().and_then(|extension| extension.to_str()) == Some("jsonl") {
                files.push(path);
            }
        }
    }

    let mut files = Vec::new();
    collect(&home.join("sessions"), &mut files);
    files.sort();
    files
        .into_iter()
        .map(|path| {
            let records = std::fs::read_to_string(&path)
                .expect("read saved conversation")
                .lines()
                .map(|line| serde_json::from_str(line).expect("valid saved conversation record"))
                .collect();
            (path, records)
        })
        .collect()
}

fn find_event<'a>(events: &'a [Value], event_type: &str) -> &'a Value {
    events
        .iter()
        .find(|event| event["type"] == event_type)
        .unwrap_or_else(|| panic!("missing {event_type}"))
}

fn history_replay_command(
    home: &TempDir,
    cwd: &TempDir,
    id_override: Option<&str>,
) -> (Command, String) {
    let mut records = parse_jsonl(include_bytes!("../fixtures/session-history-replay.jsonl"));
    if let Some(id) = id_override {
        records[0]["session_id"] = id.into();
    }
    records[0]["cwd"] = serde_json::json!(cwd.path());
    records[0]["provider"] = "mock".into();
    records[0]["model"] = Value::Null;
    let id = records[0]["session_id"].as_str().unwrap().to_owned();
    let dir = home.path().join("sessions/2026/07/11");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join(format!("session-2026-07-11T00-00-00-{id}.jsonl")),
        records
            .iter()
            .map(|record| format!("{record}\n"))
            .collect::<String>(),
    )
    .unwrap();
    (isolated_history_command(home, cwd), id)
}

fn isolated_history_command(home: &TempDir, cwd: &TempDir) -> Command {
