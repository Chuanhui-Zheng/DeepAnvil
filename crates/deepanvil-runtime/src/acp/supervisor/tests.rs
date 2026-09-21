use std::collections::BTreeSet;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use agent_client_protocol::schema::v1::RequestPermissionOutcome;
use agent_client_protocol::schema::v1::{
    CancelNotification, ClientCapabilities, ContentBlock, FileSystemCapabilities,
    Implementation, InitializeRequest, NewSessionRequest, PromptRequest,
    RequestPermissionRequest, RequestPermissionResponse, ToolCallId, ToolCallUpdate,
    ToolCallUpdateFields,
};
use deepanvil_core::approval_types::{ActionKind, ApprovalDecision, ApprovalRequest};
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{
    HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind, RunConfig, ThemeName,
    ToolConfig, WorkflowConfig,
};
use deepanvil_core::conversation::RawToolCall;
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::model::ModelSelection;
use deepanvil_core::provider_types::{ProviderResponse, ProviderStep};
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::tool_types::{ToolName, ToolRequest, ToolResult};
use deepanvil_mcp::{McpElicitationMode, McpElicitationRequest, McpElicitationResponse};
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};

use super::*;
use crate::lifecycle::RuntimeUserInputRequest;
use crate::model_response::RuntimeModelResponse;
use crate::protocol::{
    PermissionResponseDecision, RequestFileSystemPermissions, RequestPermissionProfile,
};
use crate::runtime_host::{
    GenerationContext, HostedTurnRequest, RuntimeHost, ThreadOperationExecutor,
    ThreadOperationOutcome,
};
use crate::runtime_permission::RuntimePermissionRequest;
use crate::thread::RuntimeThread;
use agent_client_protocol::schema::ProtocolVersion;

// Host paths and sandbox warnings differ on Windows; the wire shapes do not.
#[cfg(unix)]
mod wire_baseline;

// Liveness backstop for in-process ACP frame reads, connection joins,
// and cancel arrival — NOT a latency assertion. Under full-suite
// parallelism the in-process server can legitimately take more than a
// few seconds to deliver a frame on a loaded machine; a short deadline
// here flakes (`ACP frame timeout: Elapsed(())`) while genuine failures
// still surface immediately via EOF/read errors. Hung tests are bounded
// by nextest's slow-timeout instead. Windows keeps its reviewed 10s
// boundary (validated by scripts/test-validate-windows-platform-
// boundaries.mjs for the slow ARM64 runner); non-Windows needs a
// larger backstop because plain `cargo test` runs many more tests in
// parallel on local developer machines.
#[cfg(windows)]
const TEST_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg(not(windows))]
const TEST_TIMEOUT: Duration = Duration::from_secs(60);

fn test_absolute_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(name)
}

#[test]
fn acp_queue_mutation_requires_expected_revision_bits_spec_ut() {
    let params = decode::<AcpPromptQueueParams>(json!({
        "sessionId": "session-1",
        "queueId": uuid::Uuid::now_v7().to_string(),
    }))
    .expect("decode queue params");

    let error = required_queue_revision(params.expected_revision)
        .expect_err("missing expectedRevision must be rejected");
    assert!(format!("{error:?}").contains("expectedRevision"));
}

fn pending_permission_route(
    session_id: &str,
    request_id: i64,
) -> (
    Arc<AcpClientBridge>,
    InteractionRoutes,
    std::thread::JoinHandle<Result<RequestPermissionResponse, AcpInteractionWaitError>>,
    oneshot::Receiver<()>,
) {
    let (bridge, mut requests) = AcpClientBridge::new();
    let waiter_bridge = Arc::clone(&bridge);
    let request = RequestPermissionRequest::new(
        SessionId::new(session_id),
        ToolCallUpdate::new(
            ToolCallId::new("route-cleanup"),
            ToolCallUpdateFields::new(),
        ),
        Vec::new(),
    );
    let waiter = std::thread::spawn(move || waiter_bridge.request_permission(request));
    let request = requests
        .blocking_recv()
        .expect("permission request registered");
    let response_kind = request.request.response_kind();
    let (completed, completion) = oneshot::channel();
    let routes = InteractionRoutes::default();
    routes
        .pending
        .lock()
        .expect("ACP interaction route mutex is not poisoned")
        .insert(
            request_id,
            PendingInteractionRoute {
                session_id: SessionId::new(session_id),
                key: request.key,
                response_kind,
                completed,
            },
        );
    (bridge, routes, waiter, completion)
}

#[test]
fn interaction_routes_are_retired_on_error_timeout_and_cancel() {
    let (bridge, routes, waiter, completion) = pending_permission_route("remote-error", 41);
    handle_interaction_response(
        &bridge,
        &routes,
        &json!({
            "jsonrpc": "2.0",
            "id": 41,
            "error": { "code": -32000, "message": "remote denied" },
        }),
    );
    assert!(routes.pending.lock().unwrap().is_empty());
    completion
        .blocking_recv()
        .expect("remote error retires completion route");
    assert_eq!(
        waiter.join().unwrap(),
        Err(AcpInteractionWaitError::Client("remote denied".to_string()))
    );

    let (bridge, routes, waiter, completion) = pending_permission_route("timeout", 42);
    fail_interaction_route(
        &bridge,
        &routes,
        42,
        AcpInteractionWaitError::Client("ACP interaction response timed out".to_string()),
    );
    assert!(routes.pending.lock().unwrap().is_empty());
    completion
        .blocking_recv()
        .expect("timeout retires completion route");
    assert_eq!(
        waiter.join().unwrap(),
        Err(AcpInteractionWaitError::Client(
            "ACP interaction response timed out".to_string()
        ))
    );

    let (bridge, routes, waiter, completion) = pending_permission_route("cancelled", 43);
    retire_session_interaction_routes(&bridge, &routes, &SessionId::new("cancelled"));
    assert!(routes.pending.lock().unwrap().is_empty());
    completion
        .blocking_recv()
        .expect("cancellation retires completion route");
    assert_eq!(
        waiter.join().unwrap(),
        Err(AcpInteractionWaitError::Cancelled)
    );
}

struct WaitForCancelExecutor;

struct CompleteWithMessageExecutor;

struct ReadTextFileExecutor {
    content_tx: std::sync::mpsc::SyncSender<String>,
}

struct WriteTextFileExecutor {
    outcome_tx: std::sync::mpsc::SyncSender<Result<(), io::ErrorKind>>,
}

struct TerminalCreateExecutor {
    outcome_tx: std::sync::mpsc::SyncSender<Result<String, io::ErrorKind>>,
    created_tx: Option<std::sync::mpsc::SyncSender<()>>,
    continue_rx: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
}

struct TerminalObserveExecutor {
    outcome_tx:
        std::sync::mpsc::SyncSender<Result<(String, bool, Option<u32>, u32), io::ErrorKind>>,
}

struct TerminalWaitBoundaryExecutor {
    outcome_tx: std::sync::mpsc::SyncSender<Result<usize, io::ErrorKind>>,
}

struct StandardInteractionExecutor {
    behaviors: Mutex<Vec<StandardInteractionBehavior>>,
    outcome_tx: std::sync::mpsc::SyncSender<StandardInteractionOutcome>,
}

#[derive(Clone, Copy)]
enum StandardInteractionBehavior {
    ToolApproval,
    PermissionRequest,
    UserInput,
    McpElicitation,
}

#[derive(Debug, PartialEq)]
enum StandardInteractionOutcome {
    ToolApproval(ApprovalDecision),
    PermissionRequest(PermissionResponseDecision),
    UserInput(Option<String>),
    /// No attached client could answer, so the request was refused.
    UserInputRefused,
    McpElicitation(McpElicitationResponse),
}

fn user_input_text(response: crate::lifecycle::RuntimeUserInputResponse) -> Option<String> {
    match response {
        crate::lifecycle::RuntimeUserInputResponse::Chat { message } => Some(message),
        crate::lifecycle::RuntimeUserInputResponse::Submitted { answers } => {
            answers.into_iter().flat_map(|answer| answer.answers).next()
        }
    }
}

struct TerminalOutputCancelExecutor;

struct MultiTerminalCreateExecutor {
    outcome_tx: std::sync::mpsc::SyncSender<Result<Vec<String>, io::ErrorKind>>,
    created_tx: Option<std::sync::mpsc::SyncSender<()>>,
    continue_rx: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
}

#[derive(Default)]
struct FlushFailureSignal {
    fail: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl FlushFailureSignal {
    fn fail(&self) {
        self.fail.store(true, Ordering::Release);
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }
}

struct FailWriteTextFileFlush<W> {
    inner: W,
    signal: Arc<FlushFailureSignal>,
    method: &'static [u8],
    fail_current_flush: bool,
}

impl<W> FailWriteTextFileFlush<W> {
    fn new(inner: W, signal: Arc<FlushFailureSignal>) -> Self {
        Self {
            inner,
            signal,
            method: b"fs/write_text_file",
            fail_current_flush: false,
        }
    }

    fn for_terminal_cleanup(inner: W, signal: Arc<FlushFailureSignal>) -> Self {
        Self {
            inner,
            signal,
            method: b"terminal/kill",
            fail_current_flush: false,
        }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for FailWriteTextFileFlush<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if bytes
            .windows(self.method.len())
            .any(|window| window == self.method)
        {
            self.fail_current_flush = true;
        }
        Pin::new(&mut self.inner).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.fail_current_flush {
            if self.signal.fail.load(Ordering::Acquire) {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "injected write-text-file flush failure",
                )));
            }
            *self.signal.waker.lock().unwrap() = Some(cx.waker().clone());
            return Poll::Pending;
        }
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl ThreadOperationExecutor for CompleteWithMessageExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed ACP operation provides response ingress");
        ingress.commit_response(&mut RuntimeModelResponse::new(
            ProviderResponse {
                steps: Vec::new(),
                assistant_content: Some("typed update".to_string()),
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            },
            request.turn_id().clone(),
        ))?;
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for ReadTextFileExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let path = test_absolute_path("deepanvil-acp-notes.txt");
        let tool = ToolRequest {
            id: "read-capability-1".to_string(),
            name: ToolName::ReadFile,
            action: deepanvil_core::approval_types::ActionKind::Read,
            target: Some(path.display().to_string()),
            raw_arguments: Some(json!({ "path": path, "line": 2, "limit": 3 }).to_string()),
        };
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed ACP operation provides response ingress");
        ingress.commit_response(&mut RuntimeModelResponse::new(
            ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool.clone())],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![RawToolCall {
                    id: tool.id.clone(),
                    function_name: tool.name.as_str().to_string(),
                    arguments: tool.raw_arguments.clone().unwrap(),
                }],
                usage: None,
            },
            request.turn_id().clone(),
        ))?;
        let content =
            match generation.read_text_file_from_acp_client(&tool, path, Some(2), Some(3)) {
                Ok(content) => content,
                Err(_) if cancel.is_cancelled() => return Ok(RunStatus::Cancelled.into()),
                Err(error) => return Err(error),
            };
        self.content_tx.send(content).unwrap();
        ingress.commit_tool_result(&ToolResult::completed(
            &tool,
            "read through ACP client".to_string(),
            false,
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for WriteTextFileExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let path = test_absolute_path("deepanvil-acp-output.txt");
        let tool = ToolRequest {
            id: "write-capability-1".to_string(),
            name: ToolName::WriteFile,
            action: deepanvil_core::approval_types::ActionKind::Write,
            target: Some(path.display().to_string()),
            raw_arguments: Some(
                json!({ "path": path, "content": "written by DeepAnvil\n" }).to_string(),
            ),
        };
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed ACP operation provides response ingress");
        ingress.commit_response(&mut RuntimeModelResponse::new(
            ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool.clone())],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![RawToolCall {
                    id: tool.id.clone(),
                    function_name: tool.name.as_str().to_string(),
                    arguments: tool.raw_arguments.clone().unwrap(),
                }],
                usage: None,
            },
            request.turn_id().clone(),
        ))?;
        let outcome = generation.write_text_file_to_acp_client(
            &tool,
            path,
            "written by DeepAnvil\n".to_string(),
        );
        self.outcome_tx
            .send(outcome.as_ref().map(|_| ()).map_err(io::Error::kind))
            .unwrap();
        outcome?;
        ingress.commit_tool_result(&ToolResult::completed(
            &tool,
            "wrote through ACP client".to_string(),
            false,
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for TerminalCreateExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let tool = ToolRequest {
            id: "terminal-create-1".to_string(),
            name: ToolName::Bash,
            action: deepanvil_core::approval_types::ActionKind::Shell,
            target: Some("printf".to_string()),
            raw_arguments: Some(r#"{"command":"printf","args":["hello"]}"#.to_string()),
        };
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed ACP operation provides response ingress");
        ingress.commit_response(&mut RuntimeModelResponse::new(
            ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool.clone())],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![RawToolCall {
                    id: tool.id.clone(),
                    function_name: tool.name.as_str().to_string(),
                    arguments: tool.raw_arguments.clone().unwrap(),
                }],
                usage: None,
            },
            request.turn_id().clone(),
        ))?;
        let outcome = generation.create_terminal_on_acp_client(
            &tool,
            "printf".to_string(),
            vec!["hello".to_string()],
            vec![("LANG".to_string(), "C".to_string())],
            Some(test_absolute_path("deepanvil-acp-workspace")),
            Some(4096),
        );
        let terminal = match outcome {
            Ok(terminal) => terminal,
            Err(error) => {
                self.outcome_tx.send(Err(error.kind())).unwrap();
                return Err(error);
            }
        };
        let terminal_id = terminal.terminal_id().to_string();
        if let Some(created_tx) = &self.created_tx {
            created_tx.send(()).unwrap();
        }
        if let Some(continue_rx) = &self.continue_rx {
            continue_rx.lock().unwrap().recv().unwrap();
        }
        let cleanup = terminal.close();
        self.outcome_tx
            .send(
                cleanup
                    .as_ref()
                    .map(|_| terminal_id.clone())
                    .map_err(io::Error::kind),
            )
            .unwrap();
        cleanup?;
        ingress.commit_tool_result(&ToolResult::completed(
            &tool,
            format!("created terminal {terminal_id}"),
            false,
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for TerminalObserveExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let tool = ToolRequest {
            id: "terminal-observe-1".to_string(),
            name: ToolName::Bash,
            action: deepanvil_core::approval_types::ActionKind::Shell,
            target: Some("printf".to_string()),
            raw_arguments: Some(r#"{"command":"printf","args":["hello"]}"#.to_string()),
        };
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed ACP operation provides response ingress");
        ingress.commit_response(&mut RuntimeModelResponse::new(
            ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool.clone())],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![RawToolCall {
                    id: tool.id.clone(),
                    function_name: tool.name.as_str().to_string(),
                    arguments: tool.raw_arguments.clone().unwrap(),
                }],
                usage: None,
            },
            request.turn_id().clone(),
        ))?;
        let terminal = generation.create_terminal_on_acp_client(
            &tool,
            "printf".to_string(),
            vec!["hello".to_string()],
            Vec::new(),
            Some(test_absolute_path("deepanvil-acp-workspace")),
            Some(4096),
        )?;
        let output = terminal.output()?;
        let exit = terminal.wait_for_exit()?;
        let observed = (
            output.output().to_string(),
            output.truncated(),
            output.exit_status().and_then(|status| status.exit_code()),
            exit.exit_code().expect("test terminal exits with a code"),
        );
        terminal.close()?;
        self.outcome_tx.send(Ok(observed)).unwrap();
        ingress.commit_tool_result(&ToolResult::completed(
            &tool,
            "observed terminal through ACP client".to_string(),
            false,
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for TerminalWaitBoundaryExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let tool = ToolRequest {
            id: "terminal-wait-boundary".to_string(),
            name: ToolName::Bash,
            action: deepanvil_core::approval_types::ActionKind::Shell,
            target: Some("wait".to_string()),
            raw_arguments: Some(r#"{"command":"wait"}"#.to_string()),
        };
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed ACP operation provides response ingress");
        ingress.commit_response(&mut RuntimeModelResponse::new(
            ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool.clone())],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![RawToolCall {
                    id: tool.id.clone(),
                    function_name: tool.name.as_str().to_string(),
                    arguments: tool.raw_arguments.clone().unwrap(),
                }],
                usage: None,
            },
            request.turn_id().clone(),
        ))?;
        let terminal = generation.create_terminal_on_acp_client(
            &tool,
            "wait".to_string(),
            Vec::new(),
            Vec::new(),
            Some(test_absolute_path("deepanvil-acp-workspace")),
            None,
        )?;
        let wait = terminal
            .wait_for_exit()
            .map(|status| status.signal().map(str::len).unwrap_or_default());
        let cleanup = terminal.close();
        self.outcome_tx
            .send(wait.as_ref().copied().map_err(io::Error::kind))
            .unwrap();
        let signal_len = wait?;
        cleanup?;
        ingress.commit_tool_result(&ToolResult::completed(
            &tool,
            format!("observed terminal signal with {signal_len} bytes"),
            false,
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for StandardInteractionExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let behavior = self.behaviors.lock().unwrap().remove(0);
        let tool = ToolRequest {
            id: "standard-interaction-tool".to_string(),
            name: ToolName::Bash,
            action: ActionKind::Shell,
            target: Some("printf".to_string()),
            raw_arguments: Some(r#"{"command":"printf","args":["hello"]}"#.to_string()),
        };
        let turn_request = request.thread_turn_request(generation);
        let outcome = match behavior {
            StandardInteractionBehavior::ToolApproval
            | StandardInteractionBehavior::PermissionRequest => {
                turn_request
                    .provider_response_ingress()
                    .expect("typed ACP operation provides response ingress")
                    .commit_response(&mut RuntimeModelResponse::new(
                        ProviderResponse {
                            steps: vec![ProviderStep::ToolCall(tool.clone())],
                            assistant_content: None,
                            assistant_reasoning: None,
                            tool_calls: vec![RawToolCall {
                                id: tool.id.clone(),
                                function_name: tool.name.as_str().to_string(),
                                arguments: tool.raw_arguments.clone().unwrap(),
                            }],
                            usage: None,
                        },
                        request.turn_id().clone(),
                    ))?;
                match behavior {
                    StandardInteractionBehavior::ToolApproval => {
                        let approval = turn_request
                            .approval_handler()
                            .expect("typed ACP operation provides approval broker")
                            .resolve_interactive(
                                &ApprovalRequest {
                                    id: "standard-tool-approval".to_string(),
                                    action: ActionKind::Shell,
                                    description: "run exact standard tool".to_string(),
                                    tool: Some(tool.name.as_str().to_string()),
                                    target: tool.target.clone(),
                                    preview: None,
                                },
                                &tool,
                            )?;
                        StandardInteractionOutcome::ToolApproval(approval.decision)
                    }
                    StandardInteractionBehavior::PermissionRequest => {
                        let permission = turn_request
                            .permission_handler()
                            .expect("typed ACP operation provides permission broker")
                            .request_permissions(&RuntimePermissionRequest {
                                id: tool.id.clone(),
                                reason: Some("write generated output".to_string()),
                                permissions: RequestPermissionProfile {
                                    file_system: Some(RequestFileSystemPermissions {
                                        read: None,
                                        write: Some(vec![test_absolute_path(
                                            "deepanvil-acp-output",
                                        )]),
                                        entries: None,
                                    }),
                                    network: None,
                                },
                                context: crate::runtime_permission::RuntimePermissionContext::foreground(
                                    crate::surface::SurfacePermissionOrigin::Unknown,
                                ),
                            })?;
                        StandardInteractionOutcome::PermissionRequest(permission.decision)
                    }
                    _ => unreachable!(),
                }
            }
            StandardInteractionBehavior::UserInput => match generation
                .user_input_handler()
                .expect("typed ACP operation provides user-input broker")
                .request_user_input(&RuntimeUserInputRequest::single(
                    "standard-user-input",
                    "Continue?",
                    vec!["yes".to_string(), "no".to_string()],
                )) {
                Ok(answer) => {
                    StandardInteractionOutcome::UserInput(answer.and_then(user_input_text))
                }
                Err(error) if error.kind() == io::ErrorKind::NotConnected => {
                    StandardInteractionOutcome::UserInputRefused
                }
                Err(error) => return Err(error),
            },
            StandardInteractionBehavior::McpElicitation => {
                StandardInteractionOutcome::McpElicitation(
                    generation
                        .mcp_elicitation_handler()
                        .expect("typed ACP operation provides MCP elicitation broker")
                        .handle_elicitation(McpElicitationRequest {
                            server_name: "docs".to_string(),
                            id: "standard-mcp-elicitation".to_string(),
                            mode: McpElicitationMode::Url,
                            message: "Open sign-in?".to_string(),
                            url: Some("https://example.com/sign-in".to_string()),
                            requested_schema: None,
                        })
                        .map_err(io::Error::other)?,
                )
