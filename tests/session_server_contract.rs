use std::ffi::{OsStr, OsString};
use std::io::Write;
#[cfg(not(windows))]
use std::io::{BufRead, BufReader};
#[cfg(not(windows))]
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use deepanvil_runtime::history::SessionStore;
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

#[path = "support/restricted_shell.rs"]
mod restricted_shell;
#[path = "support/sandbox_test_parent.rs"]
mod sandbox_test_support;
#[path = "support/server_test_client.rs"]
mod server_test_client;
#[path = "support/server_test_client_tests.rs"]
mod server_test_client_tests;

use restricted_shell::host_refuses_restricted_shells;
use sandbox_test_support::sandbox_test_parent;
use server_test_client::ServerTestClient;

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct DeepAnvilCommand {
    command: Command,
    home: Option<TempDir>,
    trust_config_dir: PathBuf,
    trusted_folders: Vec<PathBuf>,
}

impl DeepAnvilCommand {
    fn args<I, S>(&mut self, args: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let args = args
            .into_iter()
            .map(|arg| arg.as_ref().to_os_string())
            .collect::<Vec<OsString>>();
        for pair in args.windows(2) {
            if pair[0] == OsStr::new("--cwd") {
                let folder = PathBuf::from(&pair[1]);
                trust_test_folder(&folder, &self.trust_config_dir);
                if !self.trusted_folders.contains(&folder) {
                    self.trusted_folders.push(folder);
                }
            }
        }
        self.command.args(&args);
        self
    }

    fn env<K, V>(&mut self, key: K, value: V) -> &mut Self
    where
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        if key.as_ref() == OsStr::new("DEEPANVIL_HOME") {
            self.home.take();
            self.trust_config_dir = PathBuf::from(value.as_ref());
            trust_all_test_folders(&self.trust_config_dir);
            for folder in &self.trusted_folders {
                trust_test_folder(folder, &self.trust_config_dir);
            }
        }
        self.command.env(key, value);
        self
    }

    fn stdin<T: Into<Stdio>>(&mut self, cfg: T) -> &mut Self {
        self.command.stdin(cfg);
        self
    }

    fn stdout<T: Into<Stdio>>(&mut self, cfg: T) -> &mut Self {
        self.command.stdout(cfg);
        self
    }

    fn stderr<T: Into<Stdio>>(&mut self, cfg: T) -> &mut Self {
        self.command.stderr(cfg);
        self
    }

    fn sandbox_workspace(&mut self, folder: &Path) -> &mut Self {
        trust_test_folder(folder, &self.trust_config_dir);
        if !self.trusted_folders.iter().any(|trusted| trusted == folder) {
            self.trusted_folders.push(folder.to_path_buf());
        }
        self
    }

    fn spawn(&mut self) -> std::io::Result<ServerTestClient> {
        #[cfg(windows)]
        {
            let capabilities = deepanvil_windows_sandbox::CapabilityStore::new(
                self.trust_config_dir.join("windows-capabilities"),
            );
            for folder in &self.trusted_folders {
                capabilities
                    .provision_setup(folder, deepanvil_windows_sandbox::SETUP_HELPER_VERSION)
                    .expect("provision Windows sandbox setup for server contract workspace");
            }
        }
        let command =
            std::mem::replace(&mut self.command, Command::new(env!("CARGO_BIN_EXE_deepanvil")));
        ServerTestClient::spawn(command, self.home.take())
    }

    fn get_envs(&self) -> std::process::CommandEnvs<'_> {
        self.command.get_envs()
    }
}

fn deepanvil_command() -> DeepAnvilCommand {
    let mut command = Command::new(env!("CARGO_BIN_EXE_deepanvil"));
    let home = tempfile::Builder::new()
        .prefix("deepanvil-server-contract-")
        .tempdir()
        .expect("create isolated DEEPANVIL_HOME");
    trust_all_test_folders(home.path());
    command
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .env("DEEPANVIL_HOME", home.path());
    let trust_config_dir = home.path().to_path_buf();
    let current_dir = std::env::current_dir().expect("current test directory");
    trust_test_folder(&current_dir, &trust_config_dir);
    DeepAnvilCommand {
        command,
        home: Some(home),
        trust_config_dir,
        trusted_folders: vec![current_dir],
    }
}

fn trust_all_test_folders(home: &Path) {
    trust_test_folder(Path::new("/"), home);
}

fn trust_test_folder(folder: &Path, home: &Path) {
    deepanvil_core::config::folder_trust::set_trust_with_config_dir(
        folder,
        home,
        deepanvil_core::config::folder_trust::TrustLevel::Trusted,
    )
    .expect("trust server contract workspaces");
}

fn platform_shell_script<'a>(unix: &'a str, windows: &'a str) -> &'a str {
    #[cfg(windows)]
    {
        let _ = unix;
        windows
    }
    #[cfg(not(windows))]
    {
        let _ = windows;
        unix
    }
}

fn platform_command(unix: &str, windows: &str) -> Vec<String> {
    #[cfg(windows)]
    {
        let _ = unix;
        vec![
            "pwsh.exe".to_string(),
            "-NoLogo".to_string(),
            "-NoProfile".to_string(),
            "-NonInteractive".to_string(),
            "-Command".to_string(),
            windows.to_string(),
        ]
    }
    #[cfg(not(windows))]
    {
        let _ = windows;
        // Not a login shell (`-lc`): that reads the host's profile, which on
        // a developer's machine can take seconds (nvm.sh alone took 2.6 s on
        // one) before the command runs, and these tests' waits are for the
        // command. Like `-NoProfile` above.
        vec!["sh".to_string(), "-c".to_string(), unix.to_string()]
    }
}

fn command_exec_request(id: &str, unix: &str, windows: &str, mut params: Value) -> Value {
    let params = params
        .as_object_mut()
        .expect("command/exec fixture params must be an object");
    assert!(
        params
            .insert(
                "command".to_string(),
                json!(platform_command(unix, windows))
            )
            .is_none(),
        "command/exec fixture command must be owned by the platform helper"
    );
    json!({"id": id, "method": "command/exec", "params": params})
}

fn command_exec_request_for_platform_script(id: &str, script: &str, params: Value) -> Value {
    #[cfg(windows)]
    {
        command_exec_request(id, "", script, params)
    }
    #[cfg(not(windows))]
    {
        command_exec_request(id, script, "", params)
    }
}

fn unix_command_exec_request(id: &str, unix: &str, params: Value) -> Value {
    command_exec_request(
        id,
        unix,
        "throw 'Unix command fixture reached Windows execution'",
        params,
    )
}

fn platform_fixture_command(unix: &str, windows_node: &str) -> Vec<String> {
    #[cfg(windows)]
    {
        let _ = unix;
        vec![
            "node".to_string(),
            "-e".to_string(),
            windows_node.to_string(),
        ]
    }
    #[cfg(not(windows))]
    {
        let _ = windows_node;
        platform_command(unix, "")
    }
}

fn platform_fixture_command_with_args(
    unix: &str,
    windows_node: &str,
    unix_args: &[&str],
) -> Vec<String> {
    #[cfg(windows)]
    {
        let _ = unix_args;
        platform_fixture_command(unix, windows_node)
    }
    #[cfg(not(windows))]
    {
        let _ = windows_node;
        platform_command_with_args(unix, "", unix_args)
    }
}

fn javascript_path(path: &Path) -> String {
    serde_json::to_string(&path.to_string_lossy()).expect("serialize JavaScript fixture path")
}

fn platform_command_with_args(unix: &str, windows: &str, unix_args: &[&str]) -> Vec<String> {
    #[cfg(windows)]
    {
        let _ = unix_args;
        platform_command(unix, windows)
    }
    #[cfg(not(windows))]
    {
        let mut command = platform_command(unix, windows);
        command.push("sh".to_string());
        command.extend(unix_args.iter().map(|arg| (*arg).to_string()));
        command
    }
}

fn powershell_path(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "''"))
}

fn unix_shell_path(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}

fn platform_write_file_command(path: &Path, content: &str) -> String {
    #[cfg(windows)]
    {
        format!(
            "Set-Content -NoNewline -LiteralPath {} -Value '{}'",
            powershell_path(path),
            content.replace('\'', "''")
        )
    }
    #[cfg(not(windows))]
    {
        format!(
            "printf '%s' '{}' > {}",
            content.replace('\'', "'\\''"),
            unix_shell_path(path)
        )
    }
}

#[test]
fn server_test_commands_isolate_deepanvil_home() {
    let command = deepanvil_command();
    let deepanvil_home = command
        .get_envs()
        .find_map(|(key, value)| (key == "DEEPANVIL_HOME").then_some(value).flatten())
        .map(PathBuf::from)
        .expect("isolated DEEPANVIL_HOME");

    assert!(deepanvil_home.exists(), "isolated DEEPANVIL_HOME must exist");
    drop(command);
    assert!(
        !deepanvil_home.exists(),
        "isolated DEEPANVIL_HOME must be removed when its command guard is dropped"
    );
}

#[test]
fn server_mode_accepts_submit_and_streams_protocol_events() {
    let mut child = deepanvil_command()
        .args(["--mode", "server", "--provider", "mock"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn deepanvil server");

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            r#"{{"id":1,"op":"submit","prompt":"hello from server"}}"#
        )
        .expect("write submit request");
    }

    let output = child.wait_with_output().expect("wait for server");
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());

    let events = parse_jsonl(&output.stdout);
    assert!(events.len() >= 4);
    assert!(events.iter().all(|event| event["id"] == 1));
    assert!(events.iter().all(|event| event.get("type").is_none()));

    assert!(has_event(&events, "turn_started"));
    assert!(has_event(&events, "reasoning_delta"));
    assert!(has_event(&events, "message_delta"));

    let completed = events
        .iter()
        .find(|event| event["event"] == "turn_completed")
        .expect("turn_completed event");
    assert_eq!(completed["status"], "success");
}

#[test]
fn server_mode_clean_eof_waits_for_slow_stateless_submit_terminal() {
    let workspace = tempdir().expect("workspace");
    let home = workspace.path().join("home");
    write_sleep_hook_config(&home, 2.5);
    let mut child = deepanvil_command()
        .args([
            "--mode",
            "server",
            "--provider",
            "mock",
            "--cwd",
            workspace.path().to_str().unwrap(),
        ])
        .env("DEEPANVIL_HOME", &home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn deepanvil server");

    writeln!(
        child.stdin_mut(),
        r#"{{"id":"slow-submit","op":"submit","prompt":"slow stateless submit"}}"#
    )
    .expect("write submit request");

    let output = child.wait_with_output().expect("wait for server");
    assert_eq!(output.status.code(), Some(0));
    assert!(
        output.stderr.is_empty(),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let events = parse_jsonl(&output.stdout);
    let completed = events
        .iter()
        .find(|event| event["id"] == "slow-submit" && event["event"] == "turn_completed")
        .expect("turn_completed event");
    assert_eq!(completed["status"], "success", "events={events:?}");
    assert!(has_event(&events, "message_delta"));
    assert!(
        events
            .iter()
            .all(|event| event["event"] != "thread_started"),
        "stateless submit exposed a recorded thread"
    );
}

#[test]
fn server_mode_clean_eof_terminalizes_stateless_submit_waiting_for_client_input() {
    let workspace = tempdir().expect("workspace");
    let mut child = deepanvil_command()
        .args([
            "--mode",
            "server",
            "--provider",
            "mock",
            "--cwd",
            workspace.path().to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn deepanvil server");

    writeln!(
        child.stdin_mut(),
        r#"{{"id":"input-submit","op":"submit","prompt":"ask Continue?"}}"#
    )
    .expect("write submit request");
    child.close_stdin();

    let output = wait_for_child_output_with_timeout(child, Duration::from_secs(5))
        .expect("server exited after unreachable stateless input waiter failed");
    assert_eq!(output.status.code(), Some(0));
    assert!(
        output.stderr.is_empty(),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let events = parse_jsonl(&output.stdout);
    let completed = events
        .iter()
        .filter(|event| event["id"] == "input-submit" && event["event"] == "turn_completed")
        .collect::<Vec<_>>();
    assert_eq!(completed.len(), 1, "events={events:?}");
    assert_eq!(completed[0]["status"], "cancelled", "events={events:?}");
}

#[test]
fn server_mode_accepts_turn_start_method_and_streams_protocol_events() {
    let mut child = deepanvil_command()
        .args(["--mode", "server", "--provider", "mock"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn deepanvil server");

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            r#"{{"id":"req-1","method":"turn/start","params":{{"input":[{{"type":"text","text":"hello from turn start"}}]}}}}"#
        )
        .expect("write turn/start request");
    }

    let output = child.wait_with_output().expect("wait for server");
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());

    let events = parse_jsonl(&output.stdout);
    assert!(events.len() >= 4);
    assert!(events.iter().all(|event| event["id"] == "req-1"));
    assert!(events.iter().all(|event| event.get("type").is_none()));
    assert!(has_event(&events, "turn_started"));
    assert!(has_event(&events, "reasoning_delta"));
    assert!(has_event(&events, "message_delta"));

    let completed = events
        .iter()
        .find(|event| event["event"] == "turn_completed")
        .expect("turn_completed event");
    assert_eq!(completed["status"], "success");
}

#[test]
fn server_mode_streams_multi_root_fuzzy_file_search_sessions() {
    let first = tempdir().expect("first root");
    let second = tempdir().expect("second root");
    std::fs::create_dir_all(first.path().join("src")).expect("first src");
    std::fs::create_dir_all(second.path().join("src")).expect("second src");
    std::fs::write(first.path().join("src/main.rs"), "first").expect("first file");
    std::fs::write(second.path().join("src/main.rs"), "second").expect("second file");

    let mut child = deepanvil_command()
        .args(["--mode", "server", "--provider", "mock"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn deepanvil server");

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            "{}",
            json!({
                "id": "search-start",
                "method": "fuzzyFileSearch/sessionStart",
                "params": {
                    "sessionId": "files-1",
                    "roots": [first.path(), second.path()],
                    "resultLimit": 32,
                }
            })
        )
        .expect("write search start");
        stdin.flush().expect("flush search start");
    }
    let started = child.expect_event("search-start", "fuzzy_file_search_session_started");
    assert_eq!(started["event"], "fuzzy_file_search_session_started");
    assert_eq!(started["sessionId"], "files-1");

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            "{}",
            json!({
                "id": "search-update",
                "method": "fuzzyFileSearch/sessionUpdate",
                "params": {"sessionId": "files-1", "query": "main"}
            })
        )
        .expect("write search update");
        stdin.flush().expect("flush search update");
    }

    let accepted = child.expect_event("search-update", "fuzzy_file_search_session_update_accepted");
    assert_eq!(
        accepted["event"],
        "fuzzy_file_search_session_update_accepted"
    );
    let final_update = child.expect_event_matching(
        "search-start",
        "fuzzy_file_search_session_updated",
        |event| event["query"] == "main" && event["phase"] == "complete",
    );
    assert_eq!(final_update["method"], "fuzzyFileSearch/sessionUpdated");
    let files = final_update["files"].as_array().expect("files");
    assert_eq!(
        files
            .iter()
            .filter(|file| file["path"] == "src/main.rs")
            .count(),
        2
    );
    let first_root = first.path().canonicalize().expect("canonical first root");
    let second_root = second.path().canonicalize().expect("canonical second root");
    assert!(
        files
            .iter()
            .any(|file| { file["root"].as_str() == Some(first_root.to_string_lossy().as_ref()) })
    );
    assert!(
        files
            .iter()
            .any(|file| { file["root"].as_str() == Some(second_root.to_string_lossy().as_ref()) })
    );

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            "{}",
            json!({
                "id": "search-stop",
                "method": "fuzzyFileSearch/sessionStop",
                "params": {"sessionId": "files-1"}
            })
        )
        .expect("write search stop");
        stdin.flush().expect("flush search stop");
    }
    let stopped = child.expect_event("search-stop", "fuzzy_file_search_session_stopped");
    assert_eq!(stopped["event"], "fuzzy_file_search_session_stopped");
    assert_eq!(stopped["sessionId"], "files-1");

    child.close_stdin();
    let output = child.wait_with_output().expect("wait for server");
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
}

#[test]
fn server_eof_joins_active_fuzzy_file_search_sessions() {
    let workspace = tempdir().expect("workspace");
    std::fs::create_dir_all(workspace.path().join("src")).expect("src directory");
    for index in 0..256 {
        std::fs::write(
            workspace
                .path()
                .join("src")
                .join(format!("file-{index}.rs")),
            "fn main() {}\n",
        )
        .expect("search fixture");
    }

    let mut child = deepanvil_command()
        .args(["--mode", "server", "--provider", "mock"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn deepanvil server");

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            "{}",
            json!({
                "id": "search-start",
                "method": "fuzzyFileSearch/sessionStart",
                "params": {
                    "sessionId": "files-eof",
                    "roots": [workspace.path()],
                    "resultLimit": 32,
                }
            })
        )
        .expect("write search start");
        stdin.flush().expect("flush search start");
    }
    child.expect_event("search-start", "fuzzy_file_search_session_started");

    child.close_stdin();
    let started = Instant::now();
    let output = child
        .wait_with_output_timeout(Duration::from_secs(3))
        .expect("server must join active search on EOF");

    assert!(
        started.elapsed() < Duration::from_secs(3),
        "active search shutdown exceeded deadline: {:?}",
        started.elapsed()
    );
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
}

#[test]
fn server_mode_streams_unified_file_skill_and_plugin_mention_candidates() {
    let workspace = tempdir().expect("workspace");
    std::fs::write(
        workspace.path().join("Cargo.toml"),
        "[package]\nname='mention-server-test'\nversion='0.1.0'\n",
    )
    .expect("workspace manifest");
    std::fs::write(workspace.path().join("review.md"), "review file").expect("review file");
    let skill_dir = workspace.path().join(".deepanvil/skills/review");
    std::fs::create_dir_all(&skill_dir).expect("skill directory");
    std::fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: Review\ndescription: Review changes safely\n---\n\nReview the diff.\n",
    )
    .expect("skill manifest");
    let plugin_dir = workspace.path().join(".deepanvil/plugins/review/.codex-plugin");
    std::fs::create_dir_all(&plugin_dir).expect("plugin directory");
    std::fs::write(
        plugin_dir.join("plugin.json"),
        r#"{"name":"review-plugin","description":"Review plugin","interface":{"displayName":"review"}}"#,
    )
    .expect("plugin manifest");

    let mut child = deepanvil_command()
        .args([
            "--mode",
            "server",
            "--provider",
            "mock",
            "--cwd",
            workspace.path().to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn deepanvil server");

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            "{}",
            json!({
                "id": "thread-start",
                "method": "thread/start",
                "params": {"runtimeWorkspaceRoots": [workspace.path()]}
            })
        )
        .expect("write thread start");
        stdin.flush().expect("flush thread start");
    }
    let thread_started = child.expect_event("thread-start", "thread_started");
    let thread_id = thread_started["threadId"]
        .as_str()
        .expect("thread id")
        .to_string();

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            "{}",
            json!({
                "id": "mention-start",
                "method": "mention/search/start",
                "params": {
                    "sessionId": "mentions-1",
                    "threadId": thread_id,
                    "resultLimit": 32
                }
            })
        )
        .expect("write mention search start");
        stdin.flush().expect("flush mention search start");
    }
    let started = child.expect_event("mention-start", "mention_search_session_started");
    assert_eq!(started["sessionId"], "mentions-1");
    assert_eq!(started["threadId"], thread_id);

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            "{}",
            json!({
                "id": "mention-update",
                "method": "mention/search/update",
                "params": {"sessionId": "mentions-1", "query": "review"}
            })
        )
        .expect("write mention search update");
        stdin.flush().expect("flush mention search update");
    }
    let accepted = child.expect_event("mention-update", "mention_search_session_update_accepted");
    assert_eq!(accepted["query"], "review");

    let completed =
        child.expect_event_matching("mention-start", "mention_search_session_updated", |event| {
            event["query"] == "review" && event["phase"] == "complete"
        });
    assert_eq!(completed["method"], "mention/search/updated");
    let candidates = completed["candidates"].as_array().expect("candidates");
    for kind in ["file", "skill", "plugin"] {
        assert!(
            candidates.iter().any(|candidate| candidate["kind"] == kind),
            "missing {kind} candidate: {candidates:?}"
        );
    }
    let review_ids = candidates
        .iter()
        .filter(|candidate| candidate["display"] == "review" || candidate["display"] == "review.md")
        .filter_map(|candidate| candidate["id"].as_str())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        review_ids.len(),
        3,
        "candidate identities must remain atomic"
    );

    {
        let stdin = child.stdin_mut();
        writeln!(
            stdin,
            "{}",
            json!({
                "id": "mention-stop",
                "method": "mention/search/stop",
                "params": {"sessionId": "mentions-1"}
            })
        )
        .expect("write mention search stop");
        stdin.flush().expect("flush mention search stop");
    }
    let stopped = child.expect_event("mention-stop", "mention_search_session_stopped");
    assert_eq!(stopped["sessionId"], "mentions-1");

    child.close_stdin();
    let output = child.wait_with_output().expect("wait for server");
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
}

#[cfg(unix)]
#[test]
fn server_mode_unified_mention_discovers_and_expands_mcp_resource() {
    let _guard = lock_env();
    let workspace = tempdir().expect("workspace");
    let home = workspace.path().join("home");
    let server = write_resource_mcp_server(workspace.path());
    std::fs::create_dir_all(&home).expect("create home");
    std::fs::write(
        home.join("config.toml"),
        format!(
            "[[mcp_servers]]\nname = \"resources\"\ntransport = \"stdio\"\ncommand = \"{}\"\n",
            server.display()
        ),
    )
    .expect("write config");

    let mut child = deepanvil_command()
        .args([
