//! The stdio transport: an MCP server run as a child process of DeepAnvil's, which
//! it speaks JSON-RPC to over the child's stdin and stdout, a message a line.

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::mpsc;
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::process::CommandExt;

use serde_json::{Value, json};

use deepanvil_core::capability::{CapabilityReceipt, EnforcementState};
use deepanvil_core::execution_broker::ExecutionBroker;
use deepanvil_core::mcp_types::McpServerConfig;
use deepanvil_platform::process::ProcessJob;
use deepanvil_platform::shell::resolve_program;

use super::*;

const STDIO_RESPONSE_QUEUE_CAPACITY: usize = 8;

// The largest single MCP response either transport accepts: room for two
// 5 MiB tool images (base64 adds a third) plus text, and far below the 64 MiB
// session record limit a tool result is written under.
pub(crate) const MAX_STDIO_RESPONSE_LINE_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct StdioTransport {
    server_name: String,
    capability_receipt: CapabilityReceipt,
    /// The server's process, which `state` holds too. A request holds
    /// `state` until it is answered, so [`McpTransport::terminate`] stops
    /// the process through this one.
    child: Arc<Mutex<StdioChild>>,
    /// The server's stdin, which the reader thread answers the server's
    /// requests through too.
    writer: StdioWriter,
    /// Whether a request is waiting for its answer, and so can take a
    /// question from the server (see [`read_stdio_messages`]).
    in_flight: Arc<AtomicBool>,
    state: Mutex<StdioState>,
    startup_timeout: Duration,
    tool_timeout: Duration,
}

/// The server's stdin. Requests and the reader thread both write to it, each
/// holding the lock only while it writes one line, so lines never
/// interleave. A request takes it while it holds `state`, which the reader
/// thread never takes, so the two locks cannot deadlock.
#[derive(Clone)]
struct StdioWriter(Arc<Mutex<ChildStdin>>);

impl StdioWriter {
    fn write_line(&self, message: &Value) -> Result<(), String> {
        let mut stdin = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        write_json_line(&mut stdin, message)
    }
}

/// Marks a request as waiting for its answer until dropped.
struct InFlight<'a>(&'a AtomicBool);

impl<'a> InFlight<'a> {
    fn new(in_flight: &'a AtomicBool) -> Self {
        in_flight.store(true, Ordering::Release);
        Self(in_flight)
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct StdioState {
    child: Arc<Mutex<StdioChild>>,
    responses: Option<mpsc::Receiver<Result<Value, String>>>,
    reader_worker: Option<std::thread::JoinHandle<()>>,
    next_id: u64,
}

impl StdioState {
    fn terminate(&mut self) {
        self.responses.take();
        lock_child(&self.child).terminate();
        if let Some(worker) = self.reader_worker.take() {
            let _ = worker.join();
        }
    }

    fn terminal_error<T>(&mut self, error: String) -> Result<T, String> {
        self.terminate();
        Err(error)
    }
}

impl Drop for StdioState {
    fn drop(&mut self) {
        self.terminate();
    }
}

struct StdioChild {
    child: Option<Child>,
    process_job: ProcessJob,
}

impl StdioChild {
    fn new(child: Child, process_job: ProcessJob) -> Self {
        Self {
            child: Some(child),
            process_job,
        }
    }

    fn child_mut(&mut self) -> &mut Child {
        self.child.as_mut().expect("stdio child is available")
    }

    fn terminate(&mut self) {
        let _ = self.process_job.terminate(137);
        let Some(mut child) = self.child.take() else {
            return;
        };
        kill_child_tree(&mut child);
        let _ = child.wait();
    }
}

impl Drop for StdioChild {
    fn drop(&mut self) {
        self.terminate();
    }
}

fn lock_child(child: &Mutex<StdioChild>) -> MutexGuard<'_, StdioChild> {
    child.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Held while a stdio server is launched on macOS or iOS, so that launches
/// take turns: servers connect in parallel. There, the pipes of a new
/// process, and the one its launch reads an exec failure from, are created
/// before they are marked close-on-exec, so a server launched at that moment
/// on another thread would inherit them, and the first launch would then
/// wait until that server exits.
static STDIO_LAUNCH: Mutex<()> = Mutex::new(());

/// Waits for this stdio launch's turn, where launches must take turns, and
/// returns what holds it until dropped: on macOS and iOS (see
/// [`STDIO_LAUNCH`]). Elsewhere launches go at once, and a launch that hangs
/// holds up no other: Linux creates the pipes close-on-exec from the start
/// (`pipe2`), and Windows starts one process at a time on its own.
fn stdio_launch_turn() -> Option<MutexGuard<'static, ()>> {
    if cfg!(any(target_os = "macos", target_os = "ios")) {
        Some(STDIO_LAUNCH.lock().unwrap_or_else(PoisonError::into_inner))
    } else {
        None
    }
}

impl StdioTransport {
    pub(super) fn start(config: &McpServerConfig) -> Result<Self, String> {
        let command = config
            .command
            .as_deref()
            .ok_or_else(|| format!("MCP server '{}' is missing command", config.name))?;

        let program = resolve_program(command)
            .map_or_else(|| command.into(), std::path::PathBuf::into_os_string);
        let mut child_command = Command::new(program);
        child_command
            .env_clear()
            .args(&config.args)
            .envs(&config.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        #[cfg(windows)]
        {
            // Keep the platform loader/runtime contract after clearing the
            // inherited user environment. In particular, Node and cmd-based
            // integrations may require SystemRoot to initialize, while PATH
            // and user variables remain opt-in through config.env.
            for key in ["SystemRoot", "WINDIR", "ComSpec", "PATHEXT", "TEMP", "TMP"] {
                if let Some(value) = std::env::var_os(key) {
                    child_command.env(key, value);
                }
            }
        }
        #[cfg(unix)]
        {
            child_command.process_group(0);
        }
        let cwd = std::env::current_dir()
            .map_err(|error| format!("failed to resolve MCP server cwd: {error}"))?;
        let broker = ExecutionBroker::with_backend(
            EnforcementState::Advisory,
            "mcp-user-trusted-integration",
        );
        let launched = {
            let _turn = stdio_launch_turn();
            broker.launch_user_trusted(
                child_command,
                format!("mcp:{}", config.name),
                cwd,
                config.capabilities.clone(),
            )
        }
        .map_err(|error| format!("failed to start MCP server '{}': {error:?}", config.name))?;
        let receipt = launched.receipt;
        let (child, process_job) = (launched.child, launched.process_job);
        let mut child = StdioChild::new(child, process_job);

        let stdin = child
            .child_mut()
            .stdin
            .take()
            .ok_or_else(|| format!("failed to open stdin for MCP server '{}'", config.name))?;
        let stdout = child
            .child_mut()
            .stdout
            .take()
            .ok_or_else(|| format!("failed to open stdout for MCP server '{}'", config.name))?;
        let writer = StdioWriter(Arc::new(Mutex::new(stdin)));
        let in_flight = Arc::new(AtomicBool::new(false));
        let (response_tx, responses) = mpsc::sync_channel(STDIO_RESPONSE_QUEUE_CAPACITY);
        let reader_worker = std::thread::spawn({
            let writer = writer.clone();
            let in_flight = Arc::clone(&in_flight);
            move || read_stdio_messages(stdout, response_tx, writer, in_flight)
        });

        let child = Arc::new(Mutex::new(child));
        Ok(Self {
            server_name: config.name.clone(),
            capability_receipt: receipt,
            child: Arc::clone(&child),
            writer,
            in_flight,
            state: Mutex::new(StdioState {
                child,
                responses: Some(responses),
                reader_worker: Some(reader_worker),
                next_id: 1,
            }),
            startup_timeout: timeout_from_ms(config.startup_timeout_ms),
            tool_timeout: timeout_from_ms(config.tool_timeout_ms),
        })
    }
}

impl McpTransport for StdioTransport {
    fn capability_receipt(&self) -> Option<CapabilityReceipt> {
        Some(self.capability_receipt.clone())
    }

    fn initialize(&self) -> Result<Value, String> {
        self.handshake(None)
    }

    fn initialize_or_cancel(&self, should_cancel: &dyn Fn() -> bool) -> Result<Value, String> {
        self.handshake(Some(should_cancel))
    }

    fn list_tools(&self, cursor: Option<&str>) -> Result<Value, String> {
        self.request_with_timeout(
            "tools/list",
            list_params(cursor),
            self.startup_timeout,
            None,
            None,
        )
    }

    fn list_tools_or_cancel(
        &self,
        cursor: Option<&str>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        self.request_with_timeout(
            "tools/list",
            list_params(cursor),
            self.startup_timeout,
            None,
            Some(should_cancel),
        )
    }

    fn call_tool(&self, name: &str, arguments: Value) -> Result<Value, String> {
        self.call_tool_with_elicitation_handler(name, arguments, None)
    }

    fn call_tool_with_elicitation_handler(
        &self,
        name: &str,
        arguments: Value,
        handler: Option<&dyn McpElicitationHandler>,
    ) -> Result<Value, String> {
        self.request_with_timeout(
            "tools/call",
            json!({
                "name": name,
                "arguments": arguments
            }),
            self.tool_timeout,
            handler,
            None,
        )
    }

    fn call_tool_with_elicitation_handler_or_cancel(
        &self,
        name: &str,
        arguments: Value,
        handler: Option<&dyn McpElicitationHandler>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        self.request_with_timeout(
            "tools/call",
            json!({
                "name": name,
                "arguments": arguments
            }),
            self.tool_timeout,
            handler,
            Some(should_cancel),
        )
    }

    fn list_resources(&self, cursor: Option<&str>) -> Result<Value, String> {
        self.request_with_timeout(
            "resources/list",
            list_params(cursor),
            self.startup_timeout,
            None,
            None,
        )
    }

    fn list_resources_or_cancel(
        &self,
        cursor: Option<&str>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        self.request_with_timeout(
            "resources/list",
            list_params(cursor),
            self.startup_timeout,
            None,
            Some(should_cancel),
        )
    }

    fn list_resource_templates(&self, cursor: Option<&str>) -> Result<Value, String> {
        self.request_with_timeout(
            "resources/templates/list",
            list_params(cursor),
            self.startup_timeout,
            None,
            None,
        )
    }

    fn list_resource_templates_or_cancel(
        &self,
        cursor: Option<&str>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        self.request_with_timeout(
            "resources/templates/list",
            list_params(cursor),
            self.startup_timeout,
            None,
            Some(should_cancel),
        )
    }

    fn read_resource(&self, uri: &str) -> Result<Value, String> {
        self.request_with_timeout(
            "resources/read",
            json!({
                "uri": uri
            }),
            self.tool_timeout,
            None,
            None,
        )
    }

    fn read_resource_or_cancel(
        &self,
        uri: &str,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        self.request_with_timeout(
            "resources/read",
            json!({
                "uri": uri
            }),
            self.tool_timeout,
            None,
            Some(should_cancel),
        )
    }

    fn list_prompts(&self, cursor: Option<&str>) -> Result<Value, String> {
        self.request_with_timeout(
            "prompts/list",
            list_params(cursor),
            self.startup_timeout,
            None,
            None,
        )
    }

    fn get_prompt(&self, name: &str, arguments: Value) -> Result<Value, String> {
        self.request_with_timeout(
            "prompts/get",
            json!({
                "name": name,
                "arguments": arguments
            }),
            self.tool_timeout,
            None,
            None,
        )
    }

    fn is_closed(&self) -> bool {
        // A terminated server's responses are gone for good.
        self.state
            .lock()
            .map_or(true, |state| state.responses.is_none())
    }

    fn terminate(&self) {
        // A request under way then reads the end of the server's output.
        lock_child(&self.child).terminate();
    }
}

impl StdioTransport {
    /// Sends `initialize` and then `notifications/initialized`. A cancel
    /// stops the server.
    fn handshake(&self, should_cancel: Option<&dyn Fn() -> bool>) -> Result<Value, String> {
        let result = self.request_with_timeout(
            "initialize",
            initialize_params(),
            self.startup_timeout,
            None,
            should_cancel,
        )?;
        negotiated_protocol_version(&self.server_name, &result)?;
        self.notify("notifications/initialized", json!({}))?;
        Ok(result)
    }

    fn request_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        elicitation_handler: Option<&dyn McpElicitationHandler>,
        should_cancel: Option<&dyn Fn() -> bool>,
    ) -> Result<Value, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "MCP stdio transport lock poisoned".to_string())?;
        let id = state.next_id;
        state.next_id += 1;

        let message = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        });
        // The server may ask its question as soon as it reads the request.
        let _in_flight = InFlight::new(&self.in_flight);
        if let Err(error) = self.writer.write_line(&message) {
            return state.terminal_error(error);
        }

        let deadline = std::time::Instant::now() + timeout;
        let mut iterations = 0u32;
        loop {
            let mut response = match state.responses.as_ref() {
                Some(responses) => match try_recv_stdio_response(responses) {
                    Ok(response) => response,
                    Err(error) => return state.terminal_error(error),
                },
                None => return state.terminal_error("MCP stdio reader is unavailable".to_string()),
            };
            if response.is_none() && should_cancel.is_some_and(|should_cancel| should_cancel()) {
                response = match state.responses.as_ref() {
                    Some(responses) => match try_recv_stdio_response(responses) {
                        Ok(response) => response,
                        Err(error) => return state.terminal_error(error),
                    },
                    None => {
                        return state.terminal_error("MCP stdio reader is unavailable".to_string());
                    }
                };
                if response.is_none() {
                    return state.terminal_error("MCP tool call cancelled".to_string());
                }
            }
            if iterations >= 1000 {
                return state.terminal_error(format!(
                    "MCP request '{method}' exceeded max notification count"
                ));
            }
            if std::time::Instant::now() >= deadline {
                return state.terminal_error(format!(
                    "MCP request '{method}' timed out after {}",
                    format_duration(timeout)
                ));
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            let wait = match should_cancel {
                Some(_) => remaining.min(Duration::from_millis(25)),
                None => remaining,
            };
            let response = match response {
                Some(response) => response,
                None => match state
                    .responses
                    .as_ref()
                    .map(|responses| responses.recv_timeout(wait))
                {
                    None => {
                        return state.terminal_error("MCP stdio reader is unavailable".to_string());
                    }
                    Some(Ok(Ok(response))) => response,
                    Some(Ok(Err(error))) => return state.terminal_error(error),
                    Some(Err(mpsc::RecvTimeoutError::Timeout)) => {
                        if should_cancel.is_some() {
                            continue;
                        }
                        return state.terminal_error(format!(
                            "MCP request '{method}' timed out after {}",
                            format_duration(timeout)
                        ));
                    }
                    Some(Err(mpsc::RecvTimeoutError::Disconnected)) => {
                        return state.terminal_error(
                            "MCP stdio reader stopped before returning".to_string(),
                        );
                    }
                },
            };
            iterations += 1;
            // The reader answers every request from the server but a
            // question.
            if is_server_request(&response) {
                if is_elicitation_create_request(&response) {
                    // The server waits for the answer, so one that cannot
                    // reach it ends the request.
                    if let Err(error) = handle_elicitation_create_request(
                        &self.server_name,
                        &self.writer,
                        &response,
                        elicitation_handler,
                    ) {
                        return state.terminal_error(error);
                    }
                }
                continue;
            }
            // A notification, or the response to another request.
            if !is_response_to(&response, id) {
                continue;
            }
            if let Some(error) = response.get("error") {
                let error = deepanvil_core::history_redaction::redact_sensitive_text(&error.to_string());
                return Err(format!("MCP request '{method}' failed: {error}"));
            }
            return match response.get("result").cloned() {
                Some(result) => Ok(result),
                None => state.terminal_error(format!("MCP request '{method}' missing result")),
            };
        }
    }

    fn notify(&self, method: &str, params: Value) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "MCP stdio transport lock poisoned".to_string())?;
        if let Err(error) = self.writer.write_line(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params
        })) {
            return state.terminal_error(error);
        }
        Ok(())
    }
}

/// Reads the server's messages until its stdout ends, or until no one takes
/// them any more. A request from the server is answered here at once, best
/// effort, whether or not a request of DeepAnvil's is under way, as
/// [`server_request_reply`] says. A question (`elicitation/create`) is the
/// exception: it goes to the request under way, which may put it to the
/// user, and is turned down when none is. A notification that comes while
/// no request is under way is dropped: a request only skips notifications,
/// and these would fill `responses`, which no one empties until the next
/// request, and stop the reader before the server's next request. The rest,
/// responses and the notifications of a request under way, goes to
/// `responses`.
fn read_stdio_messages(
    stdout: ChildStdout,
    responses: mpsc::SyncSender<Result<Value, String>>,
    writer: StdioWriter,
    in_flight: Arc<AtomicBool>,
) {
    let mut stdout = BufReader::new(stdout);
    loop {
        let message = match read_json_line(&mut stdout) {
            Ok(message) => message,
            Err(error) => {
                let _ = responses.send(Err(error));
                return;
            }
        };
        if is_server_request(&message) {
            // A reply that does not reach the server fails no request of
            // DeepAnvil's, which may be answered all the same.
            if !is_elicitation_create_request(&message) {
                let _ = writer.write_line(&server_request_reply(&message));
                continue;
            }
            if !in_flight.load(Ordering::Acquire) {
                let _ = writer.write_line(&elicitation_not_supported(&message));
                continue;
            }
        } else if message.get("method").is_some() && !in_flight.load(Ordering::Acquire) {
            // A notification, with no request under way to skip it.
            continue;
        }
        if responses.send(Ok(message)).is_err() {
            return;
        }
    }
}

fn try_recv_stdio_response(
    responses: &mpsc::Receiver<Result<Value, String>>,
) -> Result<Option<Value>, String> {
    match responses.try_recv() {
        Ok(Ok(response)) => Ok(Some(response)),
        Ok(Err(error)) => Err(error),
        Err(mpsc::TryRecvError::Empty) => Ok(None),
        Err(mpsc::TryRecvError::Disconnected) => {
            Err("MCP stdio reader stopped before returning".to_string())
        }
    }
}

fn handle_elicitation_create_request(
    server_name: &str,
    writer: &StdioWriter,
    message: &Value,
    handler: Option<&dyn McpElicitationHandler>,
) -> Result<(), String> {
    let id = message
        .get("id")
        .cloned()
        .ok_or_else(|| "MCP elicitation request missing id".to_string())?;
    let request = mcp_elicitation_request_from_json(server_name, message)?;
    let response = match handler {
        Some(handler) => handler.handle_elicitation(request),
        None => Ok(McpElicitationResponse::decline()),
    };

    let message = match response {
        Ok(response) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": mcp_elicitation_response_to_json(response)
        }),
        Err(error) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": -32000,
                "message": error
            }
        }),
    };
    writer.write_line(&message)
}

fn write_json_line(stdin: &mut ChildStdin, message: &Value) -> Result<(), String> {
    let mut line = serde_json::to_vec(message).map_err(|error| error.to_string())?;
    line.push(b'\n');
    stdin
        .write_all(&line)
        .and_then(|_| stdin.flush())
        .map_err(|error| format!("failed to write MCP request: {error}"))
}

fn read_json_line<R: BufRead>(stdout: &mut R) -> Result<Value, String> {
    let mut line = Vec::new();
    loop {
        let buffer = stdout
            .fill_buf()
            .map_err(|error| format!("failed to read MCP response: {error}"))?;
        if buffer.is_empty() {
            if line.is_empty() {
                return Err("MCP server closed stdout".to_string());
            }
            break;
        }

        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let data_len = newline.unwrap_or(buffer.len());
        if data_len > MAX_STDIO_RESPONSE_LINE_BYTES.saturating_sub(line.len()) {
            return Err(format!(
                "MCP response exceeded maximum line size of {MAX_STDIO_RESPONSE_LINE_BYTES} bytes"
            ));
        }
        line.extend_from_slice(&buffer[..data_len]);
        stdout.consume(data_len + usize::from(newline.is_some()));
        if newline.is_some() {
            break;
        }
    }

    let start = line
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(line.len());
    let end = line
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(start, |index| index + 1);
    serde_json::from_slice(&line[start..end])
        .map_err(|error| format!("invalid MCP response JSON: {error}"))
}

fn kill_child_tree(child: &mut Child) {
    #[cfg(unix)]
    kill_process_group(child.id());
    let _ = child.kill();
}

#[cfg(unix)]
fn kill_process_group(pid: u32) {
    unsafe extern "C" {
        fn kill(pid: i32, signal: i32) -> i32;
    }

    const SIGKILL: i32 = 9;
    let Ok(pid) = i32::try_from(pid) else {
        return;
    };
    unsafe {
        let _ = kill(-pid, SIGKILL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use crate::transport::test_support::*;
    #[cfg(unix)]
    use std::collections::HashMap;
    #[cfg(unix)]
    use std::fs;
    #[cfg(unix)]
    use std::time::{Duration, Instant};

    #[cfg(unix)]
    const STDIO_TEST_STARTUP_TIMEOUT_MS: u64 = 15_000;

    #[test]
    fn stdio_json_line_limit_is_enforced_across_small_read_buffers() {
        let mut at_limit = vec![b' '; MAX_STDIO_RESPONSE_LINE_BYTES - 2];
        at_limit.extend_from_slice(b"{}\n");
        let mut reader = BufReader::with_capacity(7, std::io::Cursor::new(at_limit));
        assert_eq!(
            read_json_line(&mut reader).expect("JSON response at byte limit"),
            json!({})
        );

        let mut over_limit = vec![b' '; MAX_STDIO_RESPONSE_LINE_BYTES - 1];
        over_limit.extend_from_slice(b"{}\n");
        let mut reader = BufReader::with_capacity(7, std::io::Cursor::new(over_limit));
        assert!(
            read_json_line(&mut reader)
                .unwrap_err()
                .contains("MCP response exceeded maximum line size")
        );
    }

    #[cfg(unix)]
    #[test]
    fn stdio_keeps_only_explicit_launch_markers() {
        const CHILD: &str = "DEEPANVIL_TEST_STDIO_LAUNCH_MARKERS";
        if std::env::var_os(CHILD).is_none() {
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "transport::stdio::tests::stdio_keeps_only_explicit_launch_markers",
                ])
                .env(CHILD, "1")
                .env("DEEPANVIL_INVOKED_AS", "inherited")
                .env("DEEPANVIL_NPM_BRIDGE", "inherited")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        let fixture = tempfile::tempdir().unwrap();
        let server = fixture.path().join("server.sh");
        fs::write(&server, r#"
read -r line
printf '{"jsonrpc":"2.0","id":1,"result":{"invokedAs":"%s","bridge":"%s"}}\n' "${DEEPANVIL_INVOKED_AS-unset}" "${DEEPANVIL_NPM_BRIDGE-unset}"
while read -r line; do :; done
"#).unwrap();
        let mut config =
            stdio_test_config("markers", &server, vec![], STDIO_TEST_STARTUP_TIMEOUT_MS);
        for explicit in [false, true] {
            if explicit {
                config.env.insert("DEEPANVIL_INVOKED_AS".into(), "deepanvil".into());
            }
            let transport = StdioTransport::start(&config).unwrap();
            let result = transport.initialize().unwrap();
            assert_eq!(result["invokedAs"], if explicit { "deepanvil" } else { "unset" });
            assert_eq!(result["bridge"], "unset");
        }
    }

    #[cfg(unix)]
    #[test]
    fn stdio_reader_backpressures_unsolicited_response_floods() {
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let server = temp_dir.path().join("flooding_mcp_server.sh");
        let flood = temp_dir.path().join("responses.jsonl");
        let completed = temp_dir.path().join("flood-completed");
        // Responses to no request of DeepAnvil's: the reader queues them even with
        // no request under way, unlike notifications, which it then drops.
        let response = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":999,\"result\":{{\"message\":\"{}\"}}}}\n",
            "x".repeat(1024)
        );
        fs::write(&flood, response.repeat(2048)).expect("write MCP response flood");
        write_executable_stdio_fixture(
            &server,
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"flood","version":"1"}}}\n'
      ;;
    *'"method":"notifications/initialized"'*)
      cat "$1"
      : > "$2"
      sleep 5
      ;;
  esac
done
"#,
        );
        let transport = StdioTransport::start(&stdio_test_config(
            "flood",
            &server,
            vec![
                flood.to_string_lossy().into_owned(),
                completed.to_string_lossy().into_owned(),
            ],
            5_000,
        ))
        .expect("connect stdio MCP");

        transport.initialize().expect("initialize MCP");
        std::thread::sleep(Duration::from_millis(500));

        assert!(
            !completed.exists(),
            "MCP reader drained an unsolicited flood into memory instead of applying backpressure"
        );
    }

    #[cfg(unix)]
    #[test]
    fn stdio_oversized_json_line_is_rejected_and_reaps_descendants() {
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let server = temp_dir.path().join("oversized_mcp_server.sh");
        let response_file = temp_dir.path().join("oversized-response.jsonl");
        let survivor_marker = temp_dir.path().join("oversized-survivor");
        let response = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "payload": "x".repeat(MAX_STDIO_RESPONSE_LINE_BYTES) }
        });
        fs::write(
            &response_file,
            format!(
                "{}\n",
                serde_json::to_string(&response).expect("serialize response")
            ),
        )
        .expect("write oversized response");
        write_executable_stdio_fixture(
            &server,
            r#"#!/bin/sh
IFS= read -r line
(sleep 0.4 && : > "$2") &
cat "$1"
wait
"#,
        );
        let transport = StdioTransport::start(&stdio_test_config(
            "oversized",
            &server,
            vec![
                response_file.to_string_lossy().into_owned(),
                survivor_marker.to_string_lossy().into_owned(),
            ],
            5_000,
        ))
        .expect("connect stdio MCP");

        let error = transport
            .initialize()
            .expect_err("oversized response must fail");

        assert!(
            error.contains("MCP response exceeded maximum line size"),
            "unexpected oversized response error: {error}"
        );
        assert_descendant_did_not_survive(&survivor_marker);
    }

    #[cfg(unix)]
    #[test]
    fn stdio_reader_eof_reaps_descendant_processes() {
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let server = temp_dir.path().join("closed_stdout_mcp_server.sh");
        let survivor_marker = temp_dir.path().join("reader-eof-survivor");
        write_executable_stdio_fixture(
            &server,
            r#"#!/bin/sh
IFS= read -r line
(sleep 0.4 && : > "$1") >/dev/null 2>&1 &
exec 1>&-
wait
"#,
        );
        let transport = StdioTransport::start(&stdio_test_config(
            "closed-stdout",
            &server,
            vec![survivor_marker.to_string_lossy().into_owned()],
            5_000,
        ))
        .expect("connect stdio MCP");

        let error = transport
            .initialize()
            .expect_err("closed MCP stdout must fail");

        assert_eq!(error, "MCP server closed stdout");
