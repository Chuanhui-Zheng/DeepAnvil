use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::RunConfig;
use deepanvil_core::external_config::ExternalToolConfig;
use deepanvil_core::tool_types::{
    InterruptSemantics, ReplaySemantics, ToolControlSemantics, ToolOutputTruncation, ToolRequest,
    ToolResult,
};
use deepanvil_mcp::{McpElicitationHandler, McpElicitationRequest, McpElicitationResponse, McpRegistry};
use tokio::runtime::Handle;
use tokio::sync::Semaphore;

use crate::runtime_normal_tool::execute_runtime_normal_tool;
use crate::runtime_permission::{
    RuntimePermissionRequest, RuntimePermissionRequestHandler, RuntimePermissionResponse,
    TurnPermissionOverlay, TurnPermissionOverlayDelta,
};
#[cfg(test)]
#[cfg(test)]
use crate::runtime_state::PermissionRuntimeState;
use crate::tasks::TaskRegistry;
use crate::terminal_service::TerminalService;

pub(crate) const READONLY_TOOL_TIMEOUT_SECS: u64 = 120;
/// A configured shell timeout of zero means "use the built-in cap", never
/// "run forever": a command blocked in an uninterruptible network syscall must
/// still expire. Ten minutes mirrors the long-but-bounded default used by the
/// Codex exec path.
pub(crate) const DEFAULT_SHELL_TIMEOUT_HARD_CAP_SECS: u64 = 10 * 60;
const CANCELLATION_POLL_INTERVAL: Duration = Duration::from_millis(10);
const NORMAL_TOOL_MESSAGE_CAPACITY: usize = 32;
const NORMAL_TOOL_ADMISSION_PENDING: u8 = 0;
const NORMAL_TOOL_ADMISSION_STARTED: u8 = 1;
const NORMAL_TOOL_ADMISSION_CANCELLED: u8 = 2;

pub(crate) struct RuntimeReadonlyToolInvocation {
    pub(crate) spill_directory: Option<PathBuf>,
    pub(crate) request: ToolRequest,
    pub(crate) cwd: PathBuf,
    pub(crate) workspace_read_root: Option<PathBuf>,
    pub(crate) mcp_registry: McpRegistry,
    pub(crate) output_truncation: ToolOutputTruncation,
    pub(crate) network_read: Option<Box<RuntimeNormalToolInvocation>>,
}

pub(crate) type TaskStartedHook = Arc<dyn Fn(&str) + Send + Sync>;

pub(crate) struct RuntimeNormalToolInvocation {
    pub(crate) request: ToolRequest,
    pub(crate) prepared_patch: Option<Arc<deepanvil_tools::apply_patch::PreparedPatch>>,
    pub(crate) config: RunConfig,
    pub(crate) cwd: PathBuf,
    pub(crate) additional_roots: Vec<PathBuf>,
    pub(crate) mcp_registry: McpRegistry,
    pub(crate) external_tools: Vec<ExternalToolConfig>,
    pub(crate) output_truncation: ToolOutputTruncation,
    pub(crate) shell_timeout_secs: u64,
    /// The runtime-owned task registry, so a task tool can serve work the
    /// terminal service does not own (child agents and other task kinds).
    pub(crate) task_registry: Option<TaskRegistry>,
    pub(crate) terminal_service: Option<Arc<TerminalService>>,
    pub(crate) on_task_started: Option<TaskStartedHook>,
    /// Whether this session lets git writes run without asking (bash only).
    pub(crate) git_metadata_write_session:
        Option<Arc<crate::git_write_command::GitMetadataWriteSession>>,
    pub(crate) owner_task_id: Option<String>,
    pub(crate) steer_handle: Option<crate::lifecycle::ThreadSteerHandle>,
    pub(crate) alarms: Option<Arc<crate::alarms::AlarmStore>>,
    pub(crate) permission_overlay: TurnPermissionOverlay,
    pub(crate) control: ToolControlSemantics,
}

impl RuntimeNormalToolInvocation {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn snapshot(
        config: &RunConfig,
        request: &ToolRequest,
        cwd: &std::path::Path,
        additional_roots: &[PathBuf],
        mcp_registry: &McpRegistry,
        external_tools: &[ExternalToolConfig],
        output_truncation: ToolOutputTruncation,
        shell_timeout_secs: u64,
        task_registry: Option<&TaskRegistry>,
        permission_overlay: TurnPermissionOverlay,
    ) -> Self {
        let registry = deepanvil_tools::registry::tool_registry_for_session(
            Some(mcp_registry),
            external_tools,
            config.tools.apply_patch,
            config.alarms,
        );
        let control = registry
            .control_semantics(&request.name)
            .unwrap_or(ToolControlSemantics {
                interrupt: InterruptSemantics::WaitForTerminal,
                replay: ReplaySemantics::IndeterminateAfterStart,
            });
        Self {
            request: request.clone(),
            prepared_patch: None,
            config: config.clone(),
            cwd: cwd.to_path_buf(),
            additional_roots: additional_roots.to_vec(),
            mcp_registry: mcp_registry.clone(),
            external_tools: external_tools.to_vec(),
            output_truncation,
            shell_timeout_secs,
            task_registry: task_registry.cloned(),
            terminal_service: None,
            on_task_started: None,
            git_metadata_write_session: None,
            owner_task_id: None,
            steer_handle: None,
            alarms: None,
            permission_overlay,
            control,
        }
    }

    /// Test helper: a copy of this invocation carrying a different request.
    #[cfg(test)]
    pub(crate) fn clone_for_request(&self, request: &ToolRequest) -> RuntimeNormalToolInvocation {
        let mut clone = RuntimeNormalToolInvocation {
            request: request.clone(),
            prepared_patch: None,
            config: self.config.clone(),
            cwd: self.cwd.clone(),
            additional_roots: self.additional_roots.clone(),
            mcp_registry: self.mcp_registry.clone(),
            external_tools: self.external_tools.clone(),
            output_truncation: self.output_truncation,
            shell_timeout_secs: self.shell_timeout_secs,
            task_registry: self.task_registry.clone(),
            terminal_service: self.terminal_service.clone(),
            on_task_started: self.on_task_started.clone(),
            git_metadata_write_session: self.git_metadata_write_session.clone(),
            owner_task_id: self.owner_task_id.clone(),
            steer_handle: self.steer_handle.clone(),
            alarms: self.alarms.clone(),
            permission_overlay: self.permission_overlay.clone(),
            control: self.control,
        };
        clone.request = request.clone();
        clone
    }

    /// The shell timeout actually applied to commands. Zero is normalized to
    /// the hard cap so no command path can wait forever by default.
    pub(crate) fn effective_shell_timeout_secs(&self) -> u64 {
        if self.shell_timeout_secs == 0 {
            DEFAULT_SHELL_TIMEOUT_HARD_CAP_SECS
        } else {
            self.shell_timeout_secs
        }
    }

    pub(crate) fn with_git_metadata_write_session(
        mut self,
        session: Option<Arc<crate::git_write_command::GitMetadataWriteSession>>,
    ) -> Self {
        self.git_metadata_write_session = session;
        self
    }

    pub(crate) fn with_owner(mut self, owner: Option<&str>) -> Self {
        self.owner_task_id = owner.map(str::to_owned);
        self
    }

    pub(crate) fn with_terminal_service(
        mut self,
        terminal_service: Option<Arc<TerminalService>>,
    ) -> Self {
        self.terminal_service = terminal_service;
        self
    }
}

pub(crate) type RuntimeNormalToolOutputHandler<'a> = dyn FnMut(&str) -> io::Result<()> + 'a;

#[derive(Default)]
pub(crate) struct RuntimeNormalToolInteractions<'a> {
    pub(crate) output_handler: Option<&'a mut RuntimeNormalToolOutputHandler<'a>>,
    /// Called each time the running tool has sent nothing for one poll
    /// interval, so a caller that holds output back can let it go.
    pub(crate) output_idle: Option<&'a mut (dyn FnMut() + 'a)>,
    pub(crate) permission_handler: Option<&'a dyn RuntimePermissionRequestHandler>,
    pub(crate) mcp_elicitation_handler: Option<&'a dyn McpElicitationHandler>,
}

pub(crate) struct RuntimeNormalToolCallOutput {
    pub(crate) result: ToolResult,
    pub(crate) permission_delta: TurnPermissionOverlayDelta,
    pub(crate) event_error: Option<io::Error>,
}

/// Per-invocation context handed to a normal tool while it runs on its worker.
///
/// `permission_handler`, `output_handler`, and `permission_overlay` are the
/// worker bridge used by tools that report observed output or escalate
/// permissions mid-call. Most command approval is decided at the tool layer
/// before dispatch; bash's git-write approval (`git_metadata_approval`) is the
/// mid-call exception that exercises `permission_handler` outside tests.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct RuntimeNormalToolWorkerContext<'a> {
    pub(crate) cancel: &'a CancelToken,
    pub(crate) permission_handler: Option<&'a dyn RuntimePermissionRequestHandler>,
    pub(crate) mcp_elicitation_handler: Option<&'a dyn McpElicitationHandler>,
    pub(crate) output_handler: Option<&'a mut dyn FnMut(&str)>,
    pub(crate) permission_overlay: &'a mut TurnPermissionOverlay,
}

impl RuntimeNormalToolWorkerContext<'_> {
    /// Reports output the running tool observed, so clients can render
    /// progress before the call terminates.
    #[cfg(test)]
    pub(crate) fn emit_output(&mut self, chunk: &str) {
        if let Some(handler) = self.output_handler.as_deref_mut() {
            handler(chunk);
        }
    }

    #[cfg(test)]
    pub(crate) fn request_permissions(
        &mut self,
        request: RuntimePermissionRequest,
    ) -> io::Result<RuntimePermissionResponse> {
        let handler = self.permission_handler.ok_or_else(|| {
            io::Error::other("normal tool requested permissions without a runtime handler")
        })?;
        PermissionRuntimeState.request_permission(self.permission_overlay, handler, request)
    }
}

pub(crate) trait RuntimeNormalToolHandler: Send + Sync {
    fn execute(
        &self,
        invocation: &RuntimeNormalToolInvocation,
        context: &mut RuntimeNormalToolWorkerContext<'_>,
    ) -> ToolResult;
}

struct DefaultRuntimeNormalToolHandler;

impl RuntimeNormalToolHandler for DefaultRuntimeNormalToolHandler {
    fn execute(
        &self,
        invocation: &RuntimeNormalToolInvocation,
        context: &mut RuntimeNormalToolWorkerContext<'_>,
    ) -> ToolResult {
        execute_runtime_normal_tool(invocation, context)
    }
}

/// The handler the dispatch path's per-call runtime uses: the real one, or in
/// tests the one [`with_test_normal_handler`] installed on this thread.
fn default_normal_handler() -> Arc<dyn RuntimeNormalToolHandler> {
    #[cfg(test)]
    if let Some(handler) = TEST_NORMAL_HANDLER.with(|slot| slot.borrow().clone()) {
        return handler;
    }
    Arc::new(DefaultRuntimeNormalToolHandler)
}

#[cfg(test)]
thread_local! {
    static TEST_NORMAL_HANDLER: std::cell::RefCell<Option<Arc<dyn RuntimeNormalToolHandler>>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs `test` with `handler` executing the normal tools this thread
/// dispatches, so a test can drive the full tool turn with a tool result it
/// chooses, such as one a paid service billed.
#[cfg(test)]
pub(crate) fn with_test_normal_handler<T>(
    handler: Arc<dyn RuntimeNormalToolHandler>,
    test: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            TEST_NORMAL_HANDLER.with(|slot| *slot.borrow_mut() = None);
        }
    }
    TEST_NORMAL_HANDLER.with(|slot| *slot.borrow_mut() = Some(handler));
    let _reset = Reset;
    test()
}

#[derive(Clone)]
struct RuntimeNormalToolWorkerBridge {
    sender: SyncSender<RuntimeNormalToolMessage>,
    cancel: CancelToken,
}

impl RuntimeNormalToolWorkerBridge {
    fn emit_output(&self, chunk: &str) {
        if self
            .sender
            .send(RuntimeNormalToolMessage::Output(chunk.to_string()))
            .is_err()
        {
            self.cancel.cancel();
        }
    }
}

impl RuntimePermissionRequestHandler for RuntimeNormalToolWorkerBridge {
    fn request_permissions(
        &self,
        request: &RuntimePermissionRequest,
    ) -> io::Result<RuntimePermissionResponse> {
        let (response_sender, response_receiver) = mpsc::sync_channel(1);
        self.sender
            .send(RuntimeNormalToolMessage::Permission {
                request: request.clone(),
                response: response_sender,
            })
            .map_err(|_| io::Error::other("normal tool permission bridge closed"))?;
        response_receiver
            .recv()
            .map_err(|_| io::Error::other("normal tool permission response bridge closed"))?
    }
}

impl McpElicitationHandler for RuntimeNormalToolWorkerBridge {
    fn handle_elicitation(
        &self,
        request: McpElicitationRequest,
    ) -> Result<McpElicitationResponse, String> {
        let (response_sender, response_receiver) = mpsc::sync_channel(1);
        self.sender
            .send(RuntimeNormalToolMessage::McpElicitation {
                request,
                response: response_sender,
            })
            .map_err(|_| "normal tool MCP elicitation bridge closed".to_string())?;
        response_receiver
            .recv()
            .map_err(|_| "normal tool MCP elicitation response bridge closed".to_string())?
    }
}

enum RuntimeNormalToolMessage {
    Output(String),
    Permission {
        request: RuntimePermissionRequest,
        response: SyncSender<io::Result<RuntimePermissionResponse>>,
    },
    McpElicitation {
        request: McpElicitationRequest,
        response: SyncSender<Result<McpElicitationResponse, String>>,
    },
}

struct RuntimeNormalToolWorkerOutput {
    result: ToolResult,
    permission_overlay: TurnPermissionOverlay,
}

trait RuntimeReadonlyToolExecutor: Send + Sync {
    fn execute(
        &self,
        invocation: &RuntimeReadonlyToolInvocation,
        cancel: &CancelToken,
    ) -> ToolResult;
}

struct DefaultRuntimeReadonlyToolExecutor {
    normal_handler: Arc<dyn RuntimeNormalToolHandler>,
}

impl RuntimeReadonlyToolExecutor for DefaultRuntimeReadonlyToolExecutor {
    fn execute(
        &self,
        invocation: &RuntimeReadonlyToolInvocation,
        cancel: &CancelToken,
    ) -> ToolResult {
        if let Some(network_read) = &invocation.network_read {
            return self.normal_handler.execute(
                network_read,
                &mut RuntimeNormalToolWorkerContext {
                    cancel,
                    permission_handler: None,
                    mcp_elicitation_handler: None,
                    output_handler: None,
                    permission_overlay: &mut network_read.permission_overlay.clone(),
                },
            );
        }
        let cancelled = || cancel.is_cancelled();
        let ctx = deepanvil_tools::ToolContext::new(&invocation.cwd)
            .with_workspace_read_root(invocation.workspace_read_root.as_deref())
            .with_output_truncation(invocation.output_truncation)
            .with_shell_timeout(Some(Duration::from_secs(READONLY_TOOL_TIMEOUT_SECS)))
            .with_execution_profile(deepanvil_core::capability::ExecutionProfile::ReadOnly)
            .with_spill_directory(invocation.spill_directory.as_deref())
            .with_cancel(&cancelled);
        deepanvil_tools::execute_in_context(&invocation.request, &invocation.mcp_registry, &[], ctx)
    }
}

struct RuntimeToolTerminal {
    result: Mutex<Option<ToolResult>>,
}

impl RuntimeToolTerminal {
    fn new() -> Self {
        Self {
            result: Mutex::new(None),
        }
    }

    fn complete(&self, result: ToolResult) -> bool {
        let mut slot = self
            .result
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.is_some() {
            return false;
        }
        *slot = Some(result);
        true
    }

    fn take(&self) -> Option<ToolResult> {
        self.result
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }
}

pub(crate) struct RuntimeToolCallRuntime {
    handle: Option<Handle>,
    executor: Arc<dyn RuntimeReadonlyToolExecutor>,
    normal_handler: Arc<dyn RuntimeNormalToolHandler>,
    _owned_runtime: Option<Arc<tokio::runtime::Runtime>>,
}

impl RuntimeToolCallRuntime {
    pub(crate) fn for_current_execution() -> io::Result<Self> {
        let normal_handler = default_normal_handler();
        let executor = Arc::new(DefaultRuntimeReadonlyToolExecutor {
            normal_handler: Arc::clone(&normal_handler),
        });
        match Handle::try_current() {
            Ok(handle) => Ok(Self {
                handle: Some(handle),
                executor,
                normal_handler,
                _owned_runtime: None,
            }),
            Err(_) => {
                let runtime = Arc::new(
                    tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(2)
                        .enable_all()
                        .thread_name("deepanvil-tool-call")
                        .build()
                        .map_err(|error| {
                            io::Error::other(format!("failed to start tool-call runtime: {error}"))
                        })?,
                );
                Ok(Self {
                    handle: Some(runtime.handle().clone()),
                    executor,
                    normal_handler,
                    _owned_runtime: Some(runtime),
                })
            }
        }
    }

    pub(crate) fn for_normal_execution() -> Self {
        let normal_handler = default_normal_handler();
        Self {
            handle: None,
            executor: Arc::new(DefaultRuntimeReadonlyToolExecutor {
                normal_handler: Arc::clone(&normal_handler),
            }),
            normal_handler,
            _owned_runtime: None,
        }
    }

    #[cfg(test)]
    fn with_executor(executor: Arc<dyn RuntimeReadonlyToolExecutor>) -> io::Result<Self> {
        let mut runtime = Self::for_current_execution()?;
        runtime.executor = executor;
        Ok(runtime)
    }

    #[cfg(test)]
    pub(crate) fn with_normal_handler(
        handler: Arc<dyn RuntimeNormalToolHandler>,
    ) -> io::Result<Self> {
        let mut runtime = Self::for_normal_execution();
        runtime.normal_handler = handler;
        Ok(runtime)
    }

    pub(crate) fn execute_normal(
        &self,
        invocation: RuntimeNormalToolInvocation,
        parent_cancel: &CancelToken,
        mut interactions: RuntimeNormalToolInteractions<'_>,
    ) -> io::Result<RuntimeNormalToolCallOutput> {
        let request = invocation.request.clone();
        let baseline_overlay = invocation.permission_overlay.clone();
        let interrupt = invocation.control.interrupt;
        if interrupt == InterruptSemantics::DetachAndObserve {
            return Ok(RuntimeNormalToolCallOutput {
                result: ToolResult::failed_before_start(
                    &request,
                    "detach-and-observe requires a durable runtime observer owner",
                    None,
                ),
                permission_delta: TurnPermissionOverlayDelta::default(),
                event_error: None,
            });
        }
        if parent_cancel.is_cancelled() {
            return Ok(RuntimeNormalToolCallOutput {
                result: ToolResult::cancelled_before_start(
                    &request,
                    "the normal invocation was cancelled before dispatch",
                ),
                permission_delta: TurnPermissionOverlayDelta::default(),
                event_error: None,
            });
        }

        let admission = Arc::new(AtomicU8::new(NORMAL_TOOL_ADMISSION_PENDING));
        let child_cancel = CancelToken::new();
        let (message_sender, message_receiver) = mpsc::sync_channel(NORMAL_TOOL_MESSAGE_CAPACITY);
        let worker_bridge = RuntimeNormalToolWorkerBridge {
            sender: message_sender,
            cancel: child_cancel.clone(),
        };
        let handler = Arc::clone(&self.normal_handler);
        let worker_admission = Arc::clone(&admission);
        let worker_cancel = child_cancel.clone();
        let enable_output = interactions.output_handler.is_some();
        let enable_mcp_elicitation = interactions.mcp_elicitation_handler.is_some();
        let enable_permissions = interactions.permission_handler.is_some();
        let worker_request = request.clone();
        let join = match thread::Builder::new()
            .name("deepanvil-normal-tool".to_string())
            .spawn(move || {
                let mut permission_overlay = invocation.permission_overlay.clone();
                if worker_admission
                    .compare_exchange(
                        NORMAL_TOOL_ADMISSION_PENDING,
                        NORMAL_TOOL_ADMISSION_STARTED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_err()
                {
                    return RuntimeNormalToolWorkerOutput {
                        result: ToolResult::cancelled_before_start(
                            &worker_request,
                            "the normal invocation was cancelled before dispatch",
                        ),
                        permission_overlay,
                    };
                }

                let execution = panic::catch_unwind(AssertUnwindSafe(|| {
                    let mut output_handler = |chunk: &str| worker_bridge.emit_output(chunk);
                    let mut context = RuntimeNormalToolWorkerContext {
                        cancel: &worker_cancel,
                        permission_handler: enable_permissions
                            .then_some(&worker_bridge as &dyn RuntimePermissionRequestHandler),
                        mcp_elicitation_handler: enable_mcp_elicitation
                            .then_some(&worker_bridge as &dyn McpElicitationHandler),
                        output_handler: enable_output
                            .then_some(&mut output_handler as &mut dyn FnMut(&str)),
                        permission_overlay: &mut permission_overlay,
                    };
                    handler.execute(&invocation, &mut context)
                }));
                let result = match execution {
                    Ok(result) => result,
                    Err(payload) => ToolResult::indeterminate_after_start(
                        &worker_request,
                        format!(
                            "Normal tool worker panicked after execution started: {}. Inspect external state before retrying.",
                            panic_payload_message(payload)
                        ),
                    ),
                };
                RuntimeNormalToolWorkerOutput {
                    result,
                    permission_overlay,
                }
            })
        {
            Ok(join) => join,
            Err(error) => {
                return Ok(RuntimeNormalToolCallOutput {
                    result: ToolResult::failed_before_start(
                        &request,
                        format!("failed to start normal tool worker: {error}"),
                        None,
                    ),
                    permission_delta: TurnPermissionOverlayDelta::default(),
                    event_error: None,
                });
            }
        };

        let mut event_error = None;
        let mut parent_cancellation_observed = false;
        loop {
            if !parent_cancellation_observed && parent_cancel.is_cancelled() {
                parent_cancellation_observed = true;
                signal_normal_tool_cancellation(&admission, interrupt, &child_cancel);
            }
            match message_receiver.recv_timeout(CANCELLATION_POLL_INTERVAL) {
                Ok(message) => handle_normal_tool_message(
                    message,
                    &mut interactions,
                    interrupt,
                    &child_cancel,
                    &mut event_error,
                ),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Some(idle) = interactions.output_idle.as_deref_mut() {
                        idle();
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    if join.is_finished() {
                        break;
                    }
                }
            }
            if join.is_finished() {
                drain_normal_tool_messages(
                    &message_receiver,
                    &mut interactions,
                    interrupt,
                    &child_cancel,
                    &mut event_error,
                );
                break;
            }
        }

        let worker_output = match join.join() {
            Ok(output) => output,
            Err(payload) => RuntimeNormalToolWorkerOutput {
                result: if admission.load(Ordering::Acquire) == NORMAL_TOOL_ADMISSION_STARTED {
                    ToolResult::indeterminate_after_start(
                        &request,
                        format!(
                            "Normal tool task stopped after execution started: {}. Inspect external state before retrying.",
                            panic_payload_message(payload)
                        ),
                    )
                } else {
                    ToolResult::failed_before_start(
                        &request,
                        "normal tool task stopped before dispatch",
                        None,
                    )
                },
                permission_overlay: baseline_overlay.clone(),
            },
        };
        let terminal = RuntimeToolTerminal::new();
        let completed = terminal.complete(worker_output.result);
        debug_assert!(completed, "normal tool terminal must complete once");
        Ok(RuntimeNormalToolCallOutput {
            result: terminal.take().unwrap_or_else(|| {
                ToolResult::indeterminate(
                    &request,
                    "Normal tool task ended without a terminal result. Inspect external state before retrying.",
                )
            }),
            permission_delta: worker_output.permission_overlay.delta_from(&baseline_overlay),
            event_error,
        })
    }

    pub(crate) fn execute_readonly_batch(
        &self,
        invocations: Vec<RuntimeReadonlyToolInvocation>,
        max_parallel: usize,
        cancel: &CancelToken,
    ) -> Vec<ToolResult> {
        let executor = Arc::clone(&self.executor);
        let handle = self
            .handle
            .as_ref()
            .expect("read-only tool runtime handle")
            .clone();
        let cancel = cancel.clone();
        handle.block_on(async move {
            let permits = Arc::new(Semaphore::new(max_parallel.max(1)));
            let mut tasks = Vec::with_capacity(invocations.len());

            for invocation in invocations {
                let request = invocation.request.clone();
                let task_request = request.clone();
                let task_cancel = cancel.clone();
                let task_executor = Arc::clone(&executor);
                let task_permits = Arc::clone(&permits);
                let started = Arc::new(AtomicBool::new(false));
                let task_started = Arc::clone(&started);
                let terminal = Arc::new(RuntimeToolTerminal::new());
                let task_terminal = Arc::clone(&terminal);
                let join = tokio::spawn(async move {
                    let acquire = Arc::clone(&task_permits).acquire_owned();
                    tokio::pin!(acquire);
                    let permit = loop {
                        if task_cancel.is_cancelled() {
                            let completed = task_terminal.complete(
                                ToolResult::cancelled_before_start(
                                    &task_request,
                                    "the read-only invocation was cancelled before dispatch",
                                ),
                            );
                            debug_assert!(completed, "tool terminal must complete once");
                            return;
                        }
                        tokio::select! {
                            permit = &mut acquire => {
                                match permit {
                                    Ok(permit) => break permit,
                                    Err(_) => {
                                        let completed = task_terminal.complete(
                                            ToolResult::failed_before_start(
                                                &task_request,
                                                "read-only tool concurrency gate closed",
                                                None,
                                            ),
                                        );
                                        debug_assert!(completed, "tool terminal must complete once");
                                        return;
                                    }
                                }
                            }
                            _ = tokio::time::sleep(CANCELLATION_POLL_INTERVAL) => {}
                        }
                    };

                    if task_cancel.is_cancelled() {
                        drop(permit);
                        let completed = task_terminal.complete(
                            ToolResult::cancelled_before_start(
                                &task_request,
                                "the read-only invocation was cancelled before dispatch",
                            ),
                        );
                        debug_assert!(completed, "tool terminal must complete once");
                        return;
                    }
                    task_started.store(true, Ordering::Release);
                    let blocking_cancel = task_cancel.clone();
                    let blocking = tokio::task::spawn_blocking(move || {
                        task_executor.execute(&invocation, &blocking_cancel)
                    })
                    .await;
                    drop(permit);

                    let result = match blocking {
                        Ok(result) => result,
                        Err(error) => ToolResult::indeterminate_after_start(
                            &task_request,
                            format!(
                                "Read-only tool worker panicked after execution started: {error}. Inspect external state before retrying."
                            ),
                        ),
                    };
                    let completed = task_terminal.complete(result);
                    debug_assert!(completed, "tool terminal must complete once");
                });
                tasks.push((request, started, terminal, join));
            }

            let mut results = Vec::with_capacity(tasks.len());
            for (request, started, terminal, join) in tasks {
                if let Err(error) = join.await {
                    let result = if started.load(Ordering::Acquire) {
                        ToolResult::indeterminate_after_start(
                            &request,
                            format!(
                                "Read-only tool task stopped after execution started: {error}. Inspect external state before retrying."
                            ),
                        )
                    } else {
                        ToolResult::failed_before_start(
                            &request,
                            format!("read-only tool task stopped before dispatch: {error}"),
                            None,
                        )
                    };
                    let _ = terminal.complete(result);
                }
                results.push(terminal.take().unwrap_or_else(|| {
                    ToolResult::indeterminate(
                        &request,
                        "Read-only tool task ended without a terminal result. Inspect external state before retrying.",
                    )
                }));
            }
            results
        })
    }
}

fn signal_normal_tool_cancellation(
    admission: &AtomicU8,
    interrupt: InterruptSemantics,
    child_cancel: &CancelToken,
) {
    if admission
        .compare_exchange(
            NORMAL_TOOL_ADMISSION_PENDING,
            NORMAL_TOOL_ADMISSION_CANCELLED,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .is_ok()
    {
        child_cancel.cancel();
        return;
    }
    if admission.load(Ordering::Acquire) == NORMAL_TOOL_ADMISSION_STARTED
        && interrupt == InterruptSemantics::CooperativeCancel
    {
        child_cancel.cancel();
    }
}

fn handle_normal_tool_message(
    message: RuntimeNormalToolMessage,
    interactions: &mut RuntimeNormalToolInteractions<'_>,
    interrupt: InterruptSemantics,
    child_cancel: &CancelToken,
    event_error: &mut Option<io::Error>,
) {
    match message {
        RuntimeNormalToolMessage::Output(chunk) => {
            let Some(handler) = interactions.output_handler.as_deref_mut() else {
                return;
            };
            let result = panic::catch_unwind(AssertUnwindSafe(|| handler(&chunk))).unwrap_or_else(
                |payload| {
                    Err(io::Error::other(format!(
                        "normal tool output handler panicked: {}",
                        panic_payload_message(payload)
                    )))
                },
            );
            if let Err(error) = result {
                if event_error.is_none() {
                    *event_error = Some(error);
                }
                if interrupt == InterruptSemantics::CooperativeCancel {
                    child_cancel.cancel();
                }
            }
        }
        RuntimeNormalToolMessage::Permission { request, response } => {
            let result = match interactions.permission_handler {
                Some(handler) => {
                    panic::catch_unwind(AssertUnwindSafe(|| handler.request_permissions(&request)))
                        .unwrap_or_else(|payload| {
                            Err(io::Error::other(format!(
                                "normal tool permission handler panicked: {}",
                                panic_payload_message(payload)
                            )))
                        })
