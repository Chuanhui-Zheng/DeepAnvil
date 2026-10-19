use super::*;
use crate::thread_store::{SessionStore, ThreadStore};
use deepanvil_core::approval_rules::PermissionRules;
use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::config::{
    HistoryMode, OutputFormat, ProviderKind, RunConfig, ThemeName, ToolConfig, WorkflowConfig,
};
use deepanvil_core::conversation::Message;
use deepanvil_core::event_schema::{EventDraft, EventFactory};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::mcp_types::McpServerConfig;
use deepanvil_core::model::ModelSelection;
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::thread_identity::TurnId;
use deepanvil_core::thread_item_projection::{CompletedModelResponse, ModelResponseIdentity};
use std::io::{Cursor, Read};
use tempfile::{TempDir, tempdir};

const EOF_EVENT_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a test server waits for the command under test to connect.
#[cfg(not(windows))]
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(30);

/// Whether a test of what restricted commands do is skipped: where
/// bubblewrap cannot make its namespaces and only Landlock works, as in
/// a default Docker container, every restricted shell is refused (its
/// policy hides the DeepAnvil home from a global read, which Landlock cannot
/// enforce), and there is nothing to observe.
#[cfg(not(windows))]
fn host_refuses_restricted_shells() -> bool {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let hidden = scratch.path().join("hidden");
    std::fs::create_dir(&hidden).expect("hidden directory");
    let refusal = deepanvil_tools::sandbox::read_only_policy_refusal(
        &deepanvil_tools::sandbox::ReadOnlySandboxCommandContext {
            command: "true",
            cwd: scratch.path(),
            readable_roots: &[],
            additional_roots: &[],
            metadata_writable_roots: &[],
            denied_roots: std::slice::from_ref(&hidden),
            network_access: false,
            allow_global_read: true,
            allowed_unix_socket_roots: &[],
        },
        &deepanvil_tools::sandbox::enforcement_decision(),
    );
    if let Some(refusal) = &refusal {
        eprintln!(
            "skipped: this host runs no restricted shell: {}",
            refusal.detail
        );
    }
    refusal.is_some()
}

/// Accepts the one connection a test server expects. It fails the test
/// when the command never connects, where a plain `accept` would hang
/// it, and with it every test the harness runs beside it.
fn accept_within(listener: &std::net::TcpListener, timeout: Duration) -> std::net::TcpStream {
    listener
        .set_nonblocking(true)
        .expect("non-blocking listener");
    let deadline = std::time::Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                // macOS gives the accepted stream the listener's O_NONBLOCK.
                stream.set_nonblocking(false).expect("blocking stream");
                return stream;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the command never connected within {timeout:?}"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("accept request: {error}"),
        }
    }
}

#[test]
#[should_panic(expected = "never connected")]
fn a_test_server_gives_up_when_nothing_connects() {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind test server");
    accept_within(&listener, Duration::from_millis(100));
}

#[test]
fn command_sandbox_enforcement_reports_the_selected_backend() {
    let (danger_state, danger_backend) =
        command_sandbox_enforcement(&protocol::CommandSandboxPolicy::DangerFullAccess);
    assert_eq!(
        danger_state,
        deepanvil_core::capability::EnforcementState::Advisory
    );
    assert_eq!(danger_backend, "trusted-host");

    let (external_state, external_backend) =
        command_sandbox_enforcement(&protocol::CommandSandboxPolicy::ExternalSandbox {
            network_access: protocol::NetworkAccess::Restricted,
        });
    assert_eq!(
        external_state,
        deepanvil_core::capability::EnforcementState::Unavailable
    );
    assert_eq!(external_backend, "external-sandbox");

    let (restricted_state, restricted_backend) =
        command_sandbox_enforcement(&protocol::CommandSandboxPolicy::Default);
    #[cfg(windows)]
    {
        assert_eq!(
            restricted_state,
            deepanvil_core::capability::EnforcementState::Enforced
        );
        assert_eq!(restricted_backend, "windows-sandbox");
    }
    #[cfg(not(windows))]
    {
        let decision = deepanvil_tools::sandbox::enforcement_decision();
        assert_eq!(restricted_state, decision.state);
        assert_eq!(restricted_backend, decision.backend);
        assert_ne!(restricted_backend, "execution-broker");
    }
}

fn emit_runtime_event<W: Write>(writer: &mut W, event: EventDraft) {
    let mut sink = EventSink::new(writer, OutputFormat::Jsonl);
    sink.emit(event).expect("serialize runtime event");
}

#[derive(Clone, Default)]
struct SharedVecWriter(Arc<Mutex<Vec<u8>>>);

impl SharedVecWriter {
    fn bytes(&self) -> Vec<u8> {
        self.0.lock().unwrap().clone()
    }
}

impl Write for SharedVecWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn test_command_argv(script: &str) -> Vec<String> {
    if cfg!(windows) {
        // `-NoProfile` for the reason the Unix branch is not a login
        // shell; ssc's `platform_command` passes it too.
        vec![
            "pwsh.exe".to_string(),
            "-NoProfile".to_string(),
            "-Command".to_string(),
            script.to_string(),
        ]
    } else {
        // Not a login shell (`-lc`): that reads the host's profile, which
        // on a developer's machine can take seconds (nvm.sh alone took
        // 2.6 s on one) and ran into these tests' 5 s command timeouts.
        vec!["sh".to_string(), "-c".to_string(), script.to_string()]
    }
}

#[cfg(not(windows))]
fn test_command_exec_request(id: &str, script: &str, mut params: Value) -> String {
    let params = params
        .as_object_mut()
        .expect("command/exec fixture params must be an object");
    assert!(
        params
            .insert("command".to_string(), json!(test_command_argv(script)))
            .is_none(),
        "command/exec fixture command must be owned by the platform helper"
    );
    json!({"id": id, "method": "command/exec", "params": params}).to_string()
}

fn test_shell_script(unix: &str, windows: &str) -> String {
    if cfg!(windows) {
        windows.to_string()
    } else {
        unix.to_string()
    }
}

fn platform_slash_tmp_path() -> PathBuf {
    PathBuf::from("/tmp")
}

fn platform_unix_socket_path(name: &str) -> PathBuf {
    platform_slash_tmp_path().join(name)
}

struct DelayedTerminalWriter {
    output: SharedVecWriter,
    delay_started: Arc<std::sync::atomic::AtomicBool>,
    delay_finished: Arc<std::sync::atomic::AtomicBool>,
    delay: Duration,
}

impl Write for DelayedTerminalWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        use std::sync::atomic::Ordering;

        let written = self.output.write(buf)?;
        if self
            .output
            .bytes()
            .windows(b"turn_completed".len())
            .any(|window| window == b"turn_completed")
            && self
                .delay_started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            std::thread::sleep(self.delay);
            self.delay_finished.store(true, Ordering::Release);
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct ErrorAfterPendingUserInputReader {
    phase: u8,
    output: SharedVecWriter,
}

struct EofAfterEventReader {
    line: String,
    awaited_event: &'static str,
    output: SharedVecWriter,
    submitted: bool,
}

impl EofAfterEventReader {
    fn new(
        line: impl Into<String>,
        awaited_event: &'static str,
        output: SharedVecWriter,
    ) -> Self {
        Self {
            line: line.into(),
            awaited_event,
            output,
            submitted: false,
        }
    }
}

impl Read for EofAfterEventReader {
    fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
        Ok(0)
    }
}

impl BufRead for EofAfterEventReader {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        Ok(&[])
    }

    fn consume(&mut self, _amount: usize) {}

    fn read_line(&mut self, buffer: &mut String) -> io::Result<usize> {
        if !self.submitted {
            self.submitted = true;
            buffer.push_str(&self.line);
            buffer.push('\n');
            return Ok(self.line.len() + 1);
        }
        wait_for_event(&self.output.0, EOF_EVENT_WAIT_TIMEOUT, |event| {
            event["event"] == self.awaited_event
        })
        .ok_or_else(|| {
            io::Error::other(format!("{} was not emitted before EOF", self.awaited_event))
        })?;
        Ok(0)
    }
}

impl Read for ErrorAfterPendingUserInputReader {
    fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
        Ok(0)
    }
}

impl BufRead for ErrorAfterPendingUserInputReader {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        Ok(&[])
    }

    fn consume(&mut self, _amount: usize) {}

    fn read_line(&mut self, buffer: &mut String) -> io::Result<usize> {
        match self.phase {
            0 => {
                self.phase = 1;
                let line = r#"{"id":"thread","method":"thread/start","params":{}}"#;
                buffer.push_str(line);
                buffer.push('\n');
                Ok(line.len() + 1)
            }
            1 => {
                let started = wait_for_event(&self.output.0, Duration::from_secs(2), |event| {
                    event["event"] == "thread_started"
                })
                .ok_or_else(|| io::Error::other("thread did not start"))?;
                let thread_id = started["threadId"]
                    .as_str()
                    .ok_or_else(|| io::Error::other("missing thread id"))?;
                self.phase = 2;
                let line = format!(
                    r#"{{"id":"turn","method":"turn/start","params":{{"threadId":"{thread_id}","input":[{{"type":"text","text":"ask Continue?"}}]}}}}"#
                );
                buffer.push_str(&line);
                buffer.push('\n');
                Ok(line.len() + 1)
            }
            _ => {
                wait_for_event(&self.output.0, Duration::from_secs(2), |event| {
                    event["event"] == "user_input_request"
                })
                .ok_or_else(|| io::Error::other("user input request did not start"))?;
                Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "injected server input failure",
                ))
            }
        }
    }
}

#[test]
fn server_input_error_releases_pending_user_input_turn() {
    let temp = tempdir().expect("tempdir");
    let mut config = test_run_config();
    config.cwd = Some(temp.path().to_path_buf());
    let output = SharedVecWriter::default();
    let reader = ErrorAfterPendingUserInputReader {
        phase: 0,
        output: output.clone(),
    };

    let error = run_with_io(ServerConfig { run_config: config }, reader, output.clone())
        .expect_err("reader failure should be returned");

    assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while Arc::strong_count(&output.0) > 1 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        Arc::strong_count(&output.0),
        1,
        "server input failure must release the active turn writer"
    );
}

#[test]
fn run_with_io_waits_for_runtime_host_shutdown() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let temp = tempdir().expect("tempdir");
    let mut config = test_run_config();
    config.cwd = Some(temp.path().to_path_buf());
    let output = SharedVecWriter::default();
    let delay_started = Arc::new(AtomicBool::new(false));
    let delay_finished = Arc::new(AtomicBool::new(false));
    let reader = ErrorAfterPendingUserInputReader {
        phase: 0,
        output: output.clone(),
    };
    let writer = DelayedTerminalWriter {
        output,
        delay_started: Arc::clone(&delay_started),
        delay_finished: Arc::clone(&delay_finished),
        delay: Duration::from_secs(2),
    };

    let error = run_with_io(ServerConfig { run_config: config }, reader, writer)
        .expect_err("reader failure should be returned");

    assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    assert!(
        delay_started.load(Ordering::Acquire),
        "test must hold the active turn until runtime-host shutdown begins"
    );
    assert!(
        delay_finished.load(Ordering::Acquire),
        "run_with_io must wait for actor-owned generation cleanup before returning"
    );
}

#[test]
fn maps_runtime_tool_events_to_protocol_shape() {
    let mapped = protocol::map_runtime_event_line(
        r#"{"type":"tool.call.requested","payload":{"name":"read_file","target":"src/main.rs"}}"#,
    )
    .expect("mapped event");
    let mapped = protocol::legacy_json_event(Value::from(1), mapped);

    assert_eq!(mapped["event"], "tool_requested");
    assert_eq!(mapped["tool"], "read_file");
    assert_eq!(mapped["target"], "src/main.rs");
    assert!(mapped.get("type").is_none());
}

#[test]
fn maps_runtime_plan_updated_event_to_protocol_shape() {
    let mapped = protocol::map_runtime_event_line(
        r#"{"type":"plan.updated","payload":{"explanation":"ship it","plan":[{"step":"Inspect","status":"completed"},{"step":"Implement","status":"in_progress"}]}}"#,
    )
    .expect("mapped event");
    let mapped = protocol::legacy_json_event(Value::from(7), mapped);

    assert_eq!(mapped["event"], "turn_plan_updated");
    assert!(mapped["threadId"].is_null());
    assert!(mapped["turnId"].is_null());
    assert_eq!(mapped["explanation"], "ship it");
    assert_eq!(mapped["plan"][0]["step"], "Inspect");
    assert_eq!(mapped["plan"][0]["status"], "completed");
    assert_eq!(mapped["plan"][1]["step"], "Implement");
    assert_eq!(mapped["plan"][1]["status"], "in_progress");
}

#[test]
fn maps_runtime_workflow_events_to_protocol_shape() {
    let mapped = protocol::map_runtime_event_line(
        r#"{"type":"workflow.started","payload":{"taskId":"task-1","runId":"workflow-run-1","workflowName":"audit"}}"#,
    )
    .expect("mapped event");
    let mapped = protocol::legacy_json_event(Value::from(1), mapped);

    assert_eq!(mapped["event"], "workflow_started");
    assert_eq!(mapped["taskId"], "task-1");
    assert_eq!(mapped["runId"], "workflow-run-1");
    assert_eq!(mapped["workflowName"], "audit");
}

#[test]
fn maps_runtime_workflow_result_available_event_to_protocol_shape() {
    let mapped = protocol::map_runtime_event_line(
        r#"{"type":"workflow.result.available","payload":{"taskId":"task-1","runId":"workflow-run-1","result":"done"}}"#,
    )
    .expect("mapped event");
    let mapped = protocol::legacy_json_event(Value::from(1), mapped);

    assert_eq!(mapped["event"], "workflow_result_available");
    assert_eq!(mapped["taskId"], "task-1");
    assert_eq!(mapped["runId"], "workflow-run-1");
    assert_eq!(mapped["result"], "done");
}

#[test]
fn maps_runtime_workflow_completed_event_to_protocol_shape() {
    let mapped = protocol::map_runtime_event_line(
        r#"{"type":"workflow.completed","payload":{"taskId":"task-1","runId":"workflow-run-1","workflowName":"audit"}}"#,
    )
    .expect("mapped event");
    let mapped = protocol::legacy_json_event(Value::from(1), mapped);

    assert_eq!(mapped["event"], "workflow_completed");
    assert_eq!(mapped["taskId"], "task-1");
    assert_eq!(mapped["runId"], "workflow-run-1");
    assert_eq!(mapped["workflowName"], "audit");
}

#[test]
fn maps_runtime_workflow_failed_event_to_protocol_shape() {
    let mapped = protocol::map_runtime_event_line(
        r#"{"type":"workflow.failed","payload":{"taskId":"task-1","runId":"workflow-run-1","error":"boom"}}"#,
    )
    .expect("mapped event");
    let mapped = protocol::legacy_json_event(Value::from(1), mapped);

    assert_eq!(mapped["event"], "workflow_failed");
    assert_eq!(mapped["taskId"], "task-1");
    assert_eq!(mapped["runId"], "workflow-run-1");
    assert_eq!(mapped["error"], "boom");
}

#[test]
fn server_writer_streams_events_as_lines_arrive() {
    let mut output = Vec::new();
    let id = Value::from(42);
    let identity = ModelResponseIdentity::new(TurnId::new());
    let item_id = identity.item_ids.agent_message_item_id().to_string();
    let completed =
        CompletedModelResponse::new(identity.clone(), Some("hi".to_string()), None, Vec::new());
    let mut events = EventFactory::new("server-writer-stream".to_string());
    {
        let mut writer = ServerRequestWriter::new(id, &mut output);
        emit_runtime_event(&mut writer, events.assistant_message_delta(&identity, "hi"));
        emit_runtime_event(&mut writer, events.model_response_completed(&completed));
    }
    let events = parse_jsonl(&output);
    assert!(events.iter().all(|event| event["id"] == 42));
    assert!(events.iter().any(|event| {
        event["event"] == "item_started"
            && event["item"]["type"] == "agent_message"
            && event["item"]["id"] == item_id
    }));
    assert!(events.iter().any(|event| {
        event["event"] == "item_message_delta"
            && event["itemId"] == item_id
            && event["delta"] == "hi"
    }));
    assert!(
        events
            .iter()
            .any(|event| event["event"] == "message_delta" && event["text"] == "hi")
    );
}

#[test]
fn server_writer_streams_tool_call_item_lifecycle() {
    let mut output = Vec::new();
    {
        let mut writer = ServerRequestWriter::new(Value::from("turn"), &mut output);
        writer
            .write_all(
                br#"{"type":"tool.call.requested","payload":{"id":"tool-1","name":"bash","target":"cargo test"}}"#,
            )
            .unwrap();
        writer.write_all(b"\n").unwrap();
        writer
            .write_all(
                br#"{"type":"tool.call.completed","payload":{"id":"tool-1","name":"bash","status":"completed","output":"ok","exit_code":0}}"#,
            )
            .unwrap();
        writer.write_all(b"\n").unwrap();
    }

    let events = parse_jsonl(&output);
    let started = events
        .iter()
        .find(|event| {
            event["event"] == "item_started"
                && event["item"]["type"] == "commandExecution"
                && event["item"]["id"] == "tool-1"
        })
        .expect("tool item_started");
    assert_eq!(started["item"]["tool"], "bash");
    assert_eq!(started["item"]["command"], "cargo test");
    assert_eq!(started["item"]["status"], "in_progress");

    assert!(
        events
            .iter()
            .any(|event| event["event"] == "tool_requested" && event["tool"] == "bash")
    );

    let completed = events
        .iter()
        .find(|event| {
            event["event"] == "item_completed"
                && event["item"]["type"] == "commandExecution"
                && event["item"]["id"] == "tool-1"
        })
        .expect("tool item_completed");
    assert_eq!(completed["item"]["status"], "completed");
    assert_eq!(completed["item"]["aggregatedOutput"], "ok");
    assert!(completed["item"].get("output").is_none());
    assert_eq!(completed["item"]["exitCode"], 0);

    assert!(
        events
            .iter()
            .any(|event| event["event"] == "tool_completed" && event["status"] == "completed")
    );
    let legacy_completed = events
        .iter()
        .find(|event| event["event"] == "tool_completed" && event["tool"] == "bash")
        .expect("legacy tool_completed");
    assert_eq!(legacy_completed["exitCode"], 0);
}

#[test]
fn server_writer_preserves_failed_command_execution_output_for_diagnostics() {
    let mut output = Vec::new();
    {
        let mut writer = ServerRequestWriter::new(Value::from("turn"), &mut output);
        writer
            .write_all(
                br#"{"type":"tool.call.requested","payload":{"id":"tool-1","name":"bash","target":"cargo test"}}"#,
            )
            .unwrap();
        writer.write_all(b"\n").unwrap();
        writer
            .write_all(
                br#"{"type":"tool.call.completed","payload":{"id":"tool-1","name":"bash","status":"failed","output":"test failure details","error":"command failed","exit_code":101}}"#,
            )
            .unwrap();
        writer.write_all(b"\n").unwrap();
    }

    let events = parse_jsonl(&output);
    let completed = events
        .iter()
        .find(|event| {
            event["event"] == "item_completed"
                && event["item"]["type"] == "commandExecution"
                && event["item"]["id"] == "tool-1"
        })
        .expect("tool item_completed");
    assert_eq!(completed["item"]["status"], "failed");
    assert_eq!(
        completed["item"]["aggregatedOutput"],
        "test failure details"
    );
    assert!(completed["item"].get("output").is_none());
    assert_eq!(completed["item"]["error"], "command failed");
    assert_eq!(completed["item"]["exitCode"], 101);
}

#[test]
fn command_exec_manager_rejects_duplicate_active_process_id_until_removed() {
    let mut manager = CommandExecManager::default();
    let first = command_exec_process("shell-1");
    let duplicate = command_exec_process("shell-2");

    assert!(manager.insert("proc-1".to_string(), first).is_ok());
    let duplicate_error = manager
        .insert("proc-1".to_string(), duplicate)
        .expect_err("duplicate process id should be rejected");
    assert_eq!(
        duplicate_error,
        "duplicate active command/exec process id: \"proc-1\""
    );

    assert_eq!(
        manager
            .get("proc-1")
            .expect("registered process")
            .shell_id
            .as_deref(),
        Some("shell-1")
    );
    manager.remove("proc-1");
    assert!(
        manager
            .insert("proc-1".to_string(), command_exec_process("shell-3"))
            .is_ok()
    );
    assert_eq!(
        manager
            .get("proc-1")
            .expect("re-registered process")
            .shell_id
            .as_deref(),
        Some("shell-3")
    );
}

#[test]
fn shell_list_does_not_reap_command_exec_owned_shells() {
    // A home of its own: every server in a home shares the "server-shell"
    // task session, and a server opening it marks the running commands
    // of the others interrupted (one test's server failed another's
    // command: "cannot mark_running task in Failed state").
    with_deepanvil_home(|_home| {
        let cwd = tempdir().expect("tempdir");
        let mut state = ServerState::default();
        let handle = state
            .shells
            .spawn(
                cwd.path(),
                ShellSessionCommand {
                    command: test_shell_script(
                        "printf command-owned",
                        "[Console]::Out.Write('command-owned')",
                    ),
                    argv: None,
                    cwd: cwd.path().to_path_buf(),
                    additional_readable_directories: Vec::new(),
                    additional_working_directories: Vec::new(),
                    denied_working_directories: Vec::new(),
                    allowed_unix_socket_roots: Vec::new(),
                    metadata_read_only_paths: Vec::new(),
                    env: std::collections::BTreeMap::new(),
                    description: "command exec owned shell".to_string(),
                    terminal: crate::shell_session::ShellTerminalMode::pipe(),
                    sandbox: ShellSandboxMode::DangerFullAccess,
                },
                None,
            )
            .expect("spawn command exec shell");
        state
            .command_exec
            .insert(
                "proc-shell-list".to_string(),
                CommandExecProcess {
                    shell_id: Some(handle.id),
                    command_event_id: Value::from("cmd-shell-list"),
                    command: test_command_argv("true"),
                    cwd: cwd.path().to_path_buf(),
                    display_cwd: cwd.path().to_path_buf(),
                    stream_output: false,
                    output_bytes_cap: None,
                    output_offset: 0,
                    stdout_len: 0,
                    stderr_len: 0,
                    stdout_cap_reached: false,
                    stderr_cap_reached: false,
                    network_permission_blocks: None,
                    permission_request: None,
                    _network_proxy: None,
                },
            )
            .expect("insert command exec process");
        let mut output = Vec::new();
        run_shell_list(&mut state, Value::from("shell-list"), &mut output).expect("shell/list");
        drain_command_exec_processes_with_timeout(
            &mut state,
            &mut output,
            Duration::from_secs(4),
        )
        .expect("drain command exec");
        let events = parse_jsonl(&output);

        assert!(
            events
                .iter()
                .all(|event| event["event"] != "shell_completed"),
            "shell/list should not complete command/exec-owned shells: {events:?}"
        );
        let listed = events
            .iter()
            .find(|event| event["event"] == "shell_listed")
            .expect("shell/list response");
        assert_eq!(
            listed["shells"].as_array().expect("shell list").len(),
            0,
            "shell/list should hide command/exec-owned shells: {events:?}"
        );
        assert!(
            events.iter().any(|event| {
                event["event"] == "command_exec_completed"
                    && event["processId"] == "proc-shell-list"
                    && event["stdout"] == "command-owned"
            }),
            "command/exec owner should still emit completion after shell/list: {events:?}"
        );
    });
}

#[test]
fn command_exec_sandbox_resolves_custom_permission_profile_chain() {
    let mut config = test_run_config();
    config.permission_profiles.insert(
        "locked-down".to_string(),
        deepanvil_core::config::PermissionProfileConfig {
            extends: Some("read-base".to_string()),
            ..Default::default()
        },
    );
    config.permission_profiles.insert(
        "read-base".to_string(),
        deepanvil_core::config::PermissionProfileConfig {
            extends: Some(":read-only".to_string()),
            ..Default::default()
        },
    );
    let options = protocol::CommandExecOptions {
        permission_profile: Some("locked-down".to_string()),
        ..Default::default()
    };

    let sandbox =
        test_profile_sandbox(&config, &options).expect("custom permission profile sandbox");

    assert_eq!(
        sandbox.mode,
        ShellSandboxMode::ReadOnly {
            network_access: false,
            allow_global_read: false
        }
    );
}

#[test]
fn command_exec_finish_failure_answers_the_original_command_once() {
    use std::time::Instant;

    with_deepanvil_home(|home| {
        let cwd = tempdir().expect("tempdir");
        let mut state = ServerState::default();
        let handle = state
            .shells
            .spawn(
                cwd.path(),
                ShellSessionCommand {
                    command: test_shell_script("printf done", "[Console]::Out.Write('done')"),
                    argv: None,
                    cwd: cwd.path().to_path_buf(),
                    additional_readable_directories: Vec::new(),
                    additional_working_directories: Vec::new(),
                    denied_working_directories: Vec::new(),
                    allowed_unix_socket_roots: Vec::new(),
                    metadata_read_only_paths: Vec::new(),
                    env: Default::default(),
                    description: "command exec finish failure".to_string(),
                    terminal: crate::shell_session::ShellTerminalMode::pipe(),
                    sandbox: ShellSandboxMode::DangerFullAccess,
                },
