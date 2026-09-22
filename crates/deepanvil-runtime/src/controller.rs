use std::collections::HashSet;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError,
    atomic::{AtomicBool, AtomicI32, Ordering},
    mpsc,
};
use std::time::Duration;

use deepanvil_core::brand::launched_command_name;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{HistoryMode, OutputFormat, RunConfig};
use deepanvil_core::conversation::{Message, UserOrigin};
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::{EventObserver, EventSink};
use deepanvil_core::subagent_types::SubagentType;
use deepanvil_core::thread_identity::TurnId;
#[cfg(test)]
use deepanvil_core::tool_types;
use deepanvil_mcp::McpElicitationHandler;
#[cfg(test)]
use deepanvil_mcp::McpRegistry;
#[cfg(test)]
use deepanvil_tools;

use crate::agent_common;
use crate::agent_loop::run_agent_loop;
use crate::background_turn::RuntimeTurnContinuation;
#[cfg(test)]
use crate::cost::CostTracker;
use crate::extension::ExtensionData;
#[cfg(test)]
use crate::hooks::HookRunner;
#[cfg(test)]
use crate::instructions::ProjectInstructions;
#[cfg(test)]
use crate::lifecycle::RuntimeTaskKind;
use crate::lifecycle::{
    AgentLoopContext, AgentLoopOutcome, RuntimeApprovalHandler, RuntimePermissionRequestHandler,
    RuntimeSessionLifecycle, RuntimeUserInputHandler, ThreadSteerHandle,
};
use crate::provider_stream::{RuntimeProviderSuspension, RuntimeProviderSuspensionControl};
use crate::runtime_conversation_bootstrap::AgentConversationContext;
use crate::runtime_execution_policy::RuntimeExecutionPolicyHandle;
use crate::runtime_host::{
    HeadlessInteractionCheckpoint, HeadlessOperationHandle, HeadlessSurfaceSession,
    HostedOperationWriter, RuntimeHost, RuntimeHostError, RuntimeThreadHandle,
    RuntimeThreadMutation, RuntimeThreadStartRequest,
};
use crate::runtime_surface::{
    FailureClass as SurfaceFailureClass, OperationTerminal as SurfaceOperationTerminal,
    SurfaceAllowDeny, SurfaceClientInteractionAnswer, SurfaceInteractionRequest,
    SurfaceMcpElicitationDecision, SurfacePermissionClientDecision, SurfaceUserInputDecision,
};
use crate::runtime_surface::{RuntimeProviderResponseIngress, RuntimeWorkflowLifecycleIngress};
use crate::session::{InteractiveSession, InteractiveSessionRuntimeParts};
use crate::tasks::{MainSessionTerminalUpdate, TaskRegistry};
use crate::terminal_service::TerminalService;
use crate::termination_signals::{
    TerminationSignal, TerminationSignalGuard, handle_termination_signals,
};
#[cfg(test)]
use crate::thread::RuntimeThread;
use crate::tool_invocation::AgentToolPolicyContext;
use crate::workflow_execution::{BackgroundWorkflowRun, observe_background_workflows};

const HOSTED_EVENT_RELAY_CAPACITY: usize = 1;
const HOSTED_EVENT_RELAY_POLL: Duration = Duration::from_millis(10);
const DEFAULT_HEADLESS_INTERACTION_TIMEOUT: Duration = Duration::from_secs(30);

pub trait HeadlessInteractionHandler: Send + Sync + 'static {
    fn handle(
        &self,
        checkpoint: &HeadlessInteractionCheckpoint,
    ) -> io::Result<SurfaceClientInteractionAnswer>;
}

impl<F> HeadlessInteractionHandler for F
where
    F: Fn(&HeadlessInteractionCheckpoint) -> io::Result<SurfaceClientInteractionAnswer>
        + Send
        + Sync
        + 'static,
{
    fn handle(
        &self,
        checkpoint: &HeadlessInteractionCheckpoint,
    ) -> io::Result<SurfaceClientInteractionAnswer> {
        self(checkpoint)
    }
}

#[derive(Clone)]
pub struct HeadlessInteractionTransport {
    handler: Arc<dyn HeadlessInteractionHandler>,
    timeout: Duration,
    callback_in_flight: Arc<AtomicBool>,
    callback_unavailable: Arc<AtomicBool>,
}

impl HeadlessInteractionTransport {
    /// Register the typed Headless callback. The runtime passes the complete
    /// request plus exact private selector and accepts only a typed answer.
    pub fn new(handler: impl HeadlessInteractionHandler) -> Self {
        Self {
            handler: Arc::new(handler),
            timeout: DEFAULT_HEADLESS_INTERACTION_TIMEOUT,
            callback_in_flight: Arc::new(AtomicBool::new(false)),
            callback_unavailable: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

struct HostedEventRelayWriter {
    tx: mpsc::SyncSender<HostedEventChunk>,
    buffer: Vec<u8>,
    coalesce_jsonl_deltas: bool,
}

struct HostedEventChunk {
    bytes: Vec<u8>,
    ack: mpsc::SyncSender<Result<(), HostedEventRelayError>>,
}

struct PendingHeadlessInteraction {
    checkpoint: HeadlessInteractionCheckpoint,
    answer_rx: mpsc::Receiver<io::Result<SurfaceClientInteractionAnswer>>,
    deadline: std::time::Instant,
}

#[derive(Clone, Debug)]
struct HostedEventRelayError {
    kind: io::ErrorKind,
    message: String,
}

impl HostedEventRelayError {
    fn from_io(error: &io::Error) -> Self {
        Self {
            kind: error.kind(),
            message: error.to_string(),
        }
    }

    fn into_io(self) -> io::Error {
        io::Error::new(self.kind, self.message)
    }
}

impl io::Write for HostedEventRelayWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.buffer.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.tx
            .send(HostedEventChunk {
                bytes: std::mem::take(&mut self.buffer),
                ack: ack_tx,
            })
            .map_err(|_| {
                io::Error::new(io::ErrorKind::BrokenPipe, "hosted event relay disconnected")
            })?;
        ack_rx
            .recv()
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "hosted event relay acknowledgement closed",
                )
            })?
            .map_err(HostedEventRelayError::into_io)
    }
}

impl HostedOperationWriter for HostedEventRelayWriter {
    fn coalesce_jsonl_deltas(&self) -> bool {
        self.coalesce_jsonl_deltas
    }

    fn finish_generation(&mut self, _commit_terminal: bool) -> io::Result<()> {
        self.flush()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ControllerRunOptions {
    pub wait_for_background_workflows: bool,
}

impl Default for ControllerRunOptions {
    fn default() -> Self {
        Self {
            wait_for_background_workflows: true,
        }
    }
}

impl ControllerRunOptions {
    fn for_run_config(config: &RunConfig) -> Self {
        Self {
            wait_for_background_workflows: config.output_format == OutputFormat::Jsonl
                || !config.budget.to_spec().is_unlimited(),
        }
    }
}

pub struct ThreadTurnExecutor<'a> {
    config: &'a RunConfig,
    session: &'a mut InteractiveSession,
    lifecycle: &'a mut RuntimeSessionLifecycle,
    thread_extensions: Option<Arc<ExtensionData>>,
    turn_extension_id: Option<String>,
}

pub struct ThreadTurnContext<'a> {
    cwd: PathBuf,
    prompt: String,
    memory_start: usize,
    file_write_baseline: std::collections::HashMap<String, u64>,
    workspace_baseline: crate::workspace_observation::Snapshot,
    parts: InteractiveSessionRuntimeParts<'a>,
}

pub struct ThreadTurnExecution<W: io::Write> {
    events: EventFactory,
    sink: EventSink<W>,
    cancel: CancelToken,
    background_workflows: Vec<BackgroundWorkflowRun>,
}

struct ThreadTurnMainSessionTask {
    registry: TaskRegistry,
    id: String,
    usage_before: UsageTotals,
    task_usage_before: UsageTotals,
}

struct PreparedThreadTurn<'a, 'session, W: io::Write> {
    config: &'a RunConfig,
    lifecycle: &'a mut RuntimeSessionLifecycle,
    request: &'a ThreadTurnRequest,
    context: ThreadTurnContext<'session>,
    cancel: &'a CancelToken,
    events: &'a mut EventFactory,
    sink: &'a mut EventSink<W>,
    background_workflows: &'a mut Vec<BackgroundWorkflowRun>,
    thread_extensions: Option<Arc<ExtensionData>>,
    turn_extension_id: Option<String>,
}

struct ThreadTurnCompletion {
    cwd: PathBuf,
    workspace_observation: serde_json::Value,
    memory_start: usize,
    status: RunStatus,
    end_reason: crate::lifecycle::TurnEndReason,
    error: Option<String>,
    usage: UsageTotals,
    main_session_task: Option<ThreadTurnMainSessionTask>,
    background_workflows: RuntimeBackgroundWorkflows,
    /// Typed operation terminal; the authoritative fact when present (budget
    /// stops carry `OperationTerminal::Stopped`).
    terminal: Option<deepanvil_core::budget::OperationTerminal>,
    verification: Option<deepanvil_core::verification::VerificationResult>,
    /// True when at least one successful file write (`edit`/`write_file`)
    /// was recorded during the turn.
    writes_applied: bool,
}

enum PreparedThreadTurnOutcome {
    Completed(ThreadTurnCompletion),
    ProviderSuspended {
        suspension: Box<RuntimeProviderSuspension>,
        background_workflows: RuntimeBackgroundWorkflows,
    },
}

pub enum ThreadTurnOutcome {
    Completed {
        status: RunStatus,
        end_reason: crate::lifecycle::TurnEndReason,
        background_workflows: RuntimeBackgroundWorkflows,
        /// Typed operation terminal; the authoritative fact when present.
        terminal: Option<deepanvil_core::budget::OperationTerminal>,
        verification: Option<deepanvil_core::verification::VerificationResult>,
        /// True when at least one successful file write was recorded.
        writes_applied: bool,
    },
    ProviderSuspended {
        suspension: Box<RuntimeProviderSuspension>,
        background_workflows: RuntimeBackgroundWorkflows,
    },
}

#[derive(Default)]
pub struct RuntimeBackgroundWorkflows(Vec<BackgroundWorkflowRun>);

impl RuntimeBackgroundWorkflows {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn from_vec(workflows: Vec<BackgroundWorkflowRun>) -> Self {
        Self(workflows)
    }

    pub(crate) fn into_inner(self) -> Vec<BackgroundWorkflowRun> {
        self.0
    }

    fn join_silently(self) {
        for workflow in self.0 {
            workflow.join_silently();
        }
    }
}

#[derive(Clone)]
pub struct ThreadTurnRequest {
    turn_id: TurnId,
    prompt: String,
    typed_parts: Option<deepanvil_core::conversation::TypedParts>,
    images: Vec<deepanvil_core::conversation::ImageInput>,
    prompt_placement: ThreadTurnPromptPlacement,
    tool_mode: ThreadTurnToolMode,
    goal_turn_origin: Option<deepanvil_core::goal_runtime::GoalTurnOrigin>,
    main_session_task_id: Option<String>,
    root_task_id: Option<String>,
    options: ControllerRunOptions,
    emit_session_completed: bool,
    collect_completion_evidence: bool,
    steer_handle: Option<ThreadSteerHandle>,
    execution_policy: Option<RuntimeExecutionPolicyHandle>,
    approval_handler: Option<Arc<dyn RuntimeApprovalHandler + Send + Sync>>,
    permission_handler: Option<Arc<dyn RuntimePermissionRequestHandler + Send + Sync>>,
    user_input_handler: Option<Arc<dyn RuntimeUserInputHandler>>,
    mcp_elicitation_handler: Option<Arc<dyn McpElicitationHandler + Send + Sync>>,
    event_observer: Option<Arc<dyn EventObserver>>,
    continuation: Option<RuntimeTurnContinuation>,
    provider_suspension_control: Option<Arc<dyn RuntimeProviderSuspensionControl>>,
    provider_response_ingress: Option<Arc<dyn RuntimeProviderResponseIngress>>,
    workflow_lifecycle_ingress: Option<Arc<dyn RuntimeWorkflowLifecycleIngress>>,
    defer_cancel_terminal: bool,
    coalesce_jsonl_deltas: bool,
    started_by_person: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ThreadTurnPromptPlacement {
    BacktrackableUser,
    PinnedUser,
    PinnedSystem,
    ExistingTurn,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ThreadTurnToolMode {
    Standard,
    Headless,
    Goal,
}

impl<'a> ThreadTurnExecutor<'a> {
    pub fn new(
        config: &'a RunConfig,
        session: &'a mut InteractiveSession,
        lifecycle: &'a mut RuntimeSessionLifecycle,
    ) -> Self {
        let thread_extensions = session.runtime_extensions(lifecycle.run_id());
        Self {
            config,
            session,
            lifecycle,
            thread_extensions: Some(thread_extensions),
            turn_extension_id: None,
        }
    }

    pub(crate) fn new_with_thread_extensions(
        config: &'a RunConfig,
        session: &'a mut InteractiveSession,
        lifecycle: &'a mut RuntimeSessionLifecycle,
        thread_extensions: Arc<ExtensionData>,
        turn_extension_id: impl Into<String>,
    ) -> Self {
        Self {
            config,
            session,
            lifecycle,
            thread_extensions: Some(thread_extensions),
            turn_extension_id: Some(turn_extension_id.into()),
        }
    }

    pub fn run<W: io::Write>(&mut self, prompt: &str, writer: W) -> io::Result<RunStatus> {
        self.run_request(&ThreadTurnRequest::new(prompt), writer)
    }

    pub fn run_request<W: io::Write>(
        &mut self,
        request: &ThreadTurnRequest,
        writer: W,
    ) -> io::Result<RunStatus> {
        self.run_request_with_cancel(request, writer, CancelToken::new())
    }

    pub fn run_request_with_cancel<W: io::Write>(
        &mut self,
        request: &ThreadTurnRequest,
        writer: W,
        cancel: CancelToken,
    ) -> io::Result<RunStatus> {
        run_thread_turn_inner(
            self.config,
            self.session,
            self.lifecycle,
            request,
            writer,
            cancel,
            self.thread_extensions.clone(),
            self.turn_extension_id.clone(),
        )
    }

    pub fn run_request_with_event_factory<W: io::Write>(
        &mut self,
        request: &ThreadTurnRequest,
        writer: W,
        events: &mut EventFactory,
    ) -> io::Result<RunStatus> {
        self.run_request_with_event_factory_and_cancel(request, writer, events, CancelToken::new())
    }

    pub fn run_request_with_event_factory_and_cancel<W: io::Write>(
        &mut self,
        request: &ThreadTurnRequest,
        writer: W,
        events: &mut EventFactory,
        cancel: CancelToken,
    ) -> io::Result<RunStatus> {
        run_thread_turn_inner_with_events(
            self.config,
            self.session,
            self.lifecycle,
            request,
            writer,
            cancel,
            Some(events),
            self.thread_extensions.clone(),
            self.turn_extension_id.clone(),
        )
    }

    pub fn run_request_with_event_factory_and_cancel_outcome<W: io::Write>(
        &mut self,
        request: &ThreadTurnRequest,
        writer: W,
        events: &mut EventFactory,
        cancel: CancelToken,
    ) -> io::Result<ThreadTurnOutcome> {
        run_thread_turn_inner_with_events_outcome(
            self.config,
            self.session,
            self.lifecycle,
            request,
            writer,
            cancel,
            Some(events),
            self.thread_extensions.clone(),
            self.turn_extension_id.clone(),
        )
    }
}

impl<'a> ThreadTurnContext<'a> {
    pub fn prepare(
        config: &RunConfig,
        session: &'a mut InteractiveSession,
        request: &ThreadTurnRequest,
    ) -> io::Result<Self> {
        let cwd = config.cwd.clone().unwrap_or(std::env::current_dir()?);
        let prompt = request.prompt().to_string();
        let images = request.images().to_vec();
        if request.prompt_placement() != ThreadTurnPromptPlacement::ExistingTurn {
            session.wait_for_automatic_memory_snapshot();
        }
        let turn_start = session.begin_runtime_turn(
            request.turn_id().as_str(),
            request.prompt_placement() == ThreadTurnPromptPlacement::ExistingTurn,
            &cwd,
            request.collects_completion_evidence() && config.output_format == OutputFormat::Jsonl,
        )?;
        let mut parts = session.runtime_parts();
        if let Some(writer) = parts.writer.as_deref_mut() {
            writer.enter_turn(request.turn_id().clone());
        }
        parts
            .conversation
            .replace_mode_context(agent_common::mode_context(config.approval_mode));
        crate::memory::refresh_project_memory_context(
            parts.conversation,
            &cwd,
            &prompt,
            config.auto_memory && !matches!(config.history_mode, HistoryMode::Disabled),
            request.prompt_placement() == ThreadTurnPromptPlacement::ExistingTurn,
        );
        crate::skill_context::refresh_catalog(parts.conversation, &cwd);
        if request.prompt_placement() == ThreadTurnPromptPlacement::ExistingTurn {
            parts.conversation.continue_turn_external_reads();
        } else {
            parts.conversation.replace_skill_context(None);
            // A turn a person starts reads only the notices delivered since
            // the last one. A turn DeepAnvil starts (an alarm, a wake for finished
            // agents, a goal's next step, a finished workflow's result) keeps
            // what the last one read.
            let origin =
                if request.started_by_person() && !crate::runtime_host::written_by_deepanvil(&prompt) {
                    parts.conversation.start_turn_external_reads();
                    UserOrigin::Prompt
                } else {
                    parts.conversation.continue_turn_external_reads();
                    UserOrigin::DeepAnvil
                };
            // An MCP resource a person mentioned is read by this turn.
            parts
                .conversation
                .note_external_reads(&crate::mentions::mentioned_resource_reads(&prompt));
            if let Some(note) =
                agent_common::plan_mode_switch_note(parts.conversation, config.approval_mode)
            {
                let note = Message::pinned_system(note);
                if let Some(writer) = parts.writer.as_deref_mut() {
                    writer.append_message(&note)?;
                }
                parts.conversation.messages.push(note);
            }
            // Saved with the prompt, so a reload can tell where a person
            // started a turn.
            let typed = request.typed_parts().cloned();
            let message = match request.prompt_placement() {
                ThreadTurnPromptPlacement::BacktrackableUser => {
                    Message::user_with_images(prompt.clone(), images)
                        .with_user_origin(origin)
                        .with_typed_parts(typed)
                }
                ThreadTurnPromptPlacement::PinnedUser => {
                    Message::pinned_user_with_images(prompt.clone(), images)
                        .with_user_origin(origin)
                        .with_typed_parts(typed)
                }
                ThreadTurnPromptPlacement::PinnedSystem => Message::pinned_system(prompt.clone()),
                ThreadTurnPromptPlacement::ExistingTurn => unreachable!(),
            };
            if let Some(writer) = parts.writer.as_deref_mut() {
                writer.append_message(&message)?;
            }
            parts.conversation.messages.push(message);
            crate::skill_context::append_mentions(
                parts.conversation,
                parts.writer.as_deref_mut(),
                &cwd,
                &prompt,
                request.typed_parts(),
            )?;
        }

        Ok(Self {
            cwd,
            prompt,
            memory_start: turn_start.message_index,
            file_write_baseline: turn_start.file_write_baseline,
            workspace_baseline: turn_start.workspace_baseline,
            parts,
        })
    }

    pub fn cwd(&self) -> &Path {
        &self.cwd
    }

    pub fn prompt(&self) -> &str {
        &self.prompt
    }
}

impl<W: io::Write> ThreadTurnExecution<W> {
    pub fn new(
        lifecycle: &RuntimeSessionLifecycle,
        writer: W,
        output_format: OutputFormat,
    ) -> Self {
        Self::new_with_cancel(lifecycle, writer, output_format, CancelToken::new())
    }

    pub fn new_with_cancel(
        lifecycle: &RuntimeSessionLifecycle,
        writer: W,
        output_format: OutputFormat,
        cancel: CancelToken,
    ) -> Self {
        Self::new_with_cancel_and_observer(lifecycle, writer, output_format, cancel, None)
    }

    fn new_with_cancel_and_observer(
        lifecycle: &RuntimeSessionLifecycle,
        writer: W,
        output_format: OutputFormat,
        cancel: CancelToken,
        event_observer: Option<Arc<dyn EventObserver>>,
    ) -> Self {
        Self::new_with_events(
            EventFactory::new(lifecycle.run_id().to_string()),
            writer,
            output_format,
            cancel,
            event_observer,
        )
    }

    fn new_with_events(
        events: EventFactory,
        writer: W,
        output_format: OutputFormat,
        cancel: CancelToken,
        event_observer: Option<Arc<dyn EventObserver>>,
    ) -> Self {
        Self {
            events,
            sink: EventSink::new(writer, output_format).with_optional_observer(event_observer),
            cancel,
            background_workflows: Vec::new(),
        }
    }

    pub fn run_id(&self) -> &str {
        self.events.run_id()
    }

    pub fn background_workflow_count(&self) -> usize {
        self.background_workflows.len()
    }
}

impl ThreadTurnMainSessionTask {
    fn from_request(
        request: &ThreadTurnRequest,
        registry: &TaskRegistry,
        usage_before: UsageTotals,
    ) -> Option<Self> {
        request.main_session_task_id().map(|id| Self {
            registry: registry.clone(),
            id: id.to_string(),
            usage_before,
            task_usage_before: registry
                .get(id)
                .and_then(|task| task.usage)
                .unwrap_or_default(),
        })
    }

    fn emit_current<W: io::Write>(
        &self,
        events: &mut EventFactory,
        sink: &mut EventSink<W>,
    ) -> io::Result<()> {
        let task = self
            .registry
            .list()
            .into_iter()
            .find(|task| task.id == self.id)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("main-session task '{}' not found", self.id),
                )
            })?;
        sink.emit(events.task_status_updated(&task))
    }

    fn emit_all<W: io::Write>(
        &self,
        events: &mut EventFactory,
        sink: &mut EventSink<W>,
    ) -> io::Result<()> {
        sink.emit(events.workflow_tasks_updated(&self.registry.list()))
    }

    fn finish(&self, status: RunStatus, error: Option<&str>, usage: UsageTotals) -> io::Result<()> {
        let usage = add_task_usage(
            self.task_usage_before,
            task_usage_delta(self.usage_before, usage),
        );
        let result = match status {
            RunStatus::Success => self
                .registry
                .apply_main_session_terminal_update(
                    &self.id,
                    MainSessionTerminalUpdate::Completed {
                        result: status.as_str().to_string(),
                    },
                    Some(usage),
                )
                .map(|_| ()),
            RunStatus::Cancelled => {
                self.registry
                    .stop_with_usage(&self.id, status.as_str().to_string(), Some(usage))
            }
            RunStatus::Failed
            | RunStatus::ApprovalRequired
            | RunStatus::VerificationFailed
            | RunStatus::Blocked { .. } => self
                .registry
                .apply_main_session_terminal_update(
                    &self.id,
                    MainSessionTerminalUpdate::Failed {
                        error: error.unwrap_or(status.as_str()).to_string(),
                    },
                    Some(usage),
                )
                .map(|_| ()),
        };
        result.map_err(io::Error::other)
    }

    fn finish_and_emit<W: io::Write>(
        &self,
        status: RunStatus,
        error: Option<&str>,
        usage: UsageTotals,
        events: &mut EventFactory,
        sink: &mut EventSink<W>,
    ) -> io::Result<()> {
        self.finish(status, error, usage)?;
        self.emit_current(events, sink)
    }
}

fn task_usage_delta(before: UsageTotals, after: UsageTotals) -> UsageTotals {
    after.minus(before)
}

fn add_task_usage(base: UsageTotals, delta: UsageTotals) -> UsageTotals {
    base.plus(delta)
}

impl<'a, 'session, W: io::Write> PreparedThreadTurn<'a, 'session, W> {
    fn execute(self) -> io::Result<PreparedThreadTurnOutcome> {
        let Self {
            config,
            lifecycle,
            request,
            context,
            cancel,
            events,
            sink,
            background_workflows,
            thread_extensions,
            turn_extension_id,
        } = self;
        let ThreadTurnContext {
            cwd,
            prompt,
            memory_start,
            file_write_baseline,
            workspace_baseline,
            parts,
        } = context;
        let main_session_task = ThreadTurnMainSessionTask::from_request(
            request,
            parts.task_registry,
            parts.cost_tracker.totals(),
        );
        if let Some(task) = main_session_task.as_ref()
            && let Err(error) = task.emit_current(events, sink)
        {
            task.finish(
                RunStatus::Failed,
                Some(&error.to_string()),
                parts.cost_tracker.totals(),
            )?;
            return Err(error);
        }

        let agent_policy = thread_extensions
            .as_ref()
            .and_then(|extensions| extensions.get::<crate::agent_controller::AgentThreadPolicy>());
        let default_subagent_type = SubagentType::General;
        let subagent_type = agent_policy
            .as_ref()
            .map(|policy| &policy.subagent_type)
            .unwrap_or(&default_subagent_type);
        let subagent_depth = agent_policy.as_ref().map_or(0, |policy| policy.depth);
        let role_tools = agent_policy
            .as_ref()
            .map(|policy| crate::child_agent_entrypoints::role_tool_ceiling(&policy.subagent_type));
        let role_label = format!("role '{}' tool policy", subagent_type.identifier());
        let tool_policy = request
            .tool_mode()
            .policy()
            .replace_allowed_tools(role_tools.as_deref(), &role_label)
            .with_delegation(
                config
                    .subagents
                    .delegation
                    .for_child(subagent_depth, config.subagents.max_depth),
            );
        let agent_usage_before = parts.cost_tracker.totals();
        let mut agent_admission = agent_policy
            .as_ref()
            .map(|policy| {
                crate::agent_controller::AgentTurnAdmission::acquire(
                    policy,
                    parts.task_registry,
                    config.subagents.limits,
                    &prompt,
                    request.root_task_id(),
                    cancel,
                )
            })
            .transpose()?;
        let loop_context =
            AgentLoopContext::new(&cwd, &prompt, subagent_depth, true, subagent_type)
                .with_turn_id(request.turn_id().clone())
                .with_task_id(
                    agent_admission
                        .as_ref()
                        .map(|admission| admission.task_id.as_str()),
                )
                .with_deferred_cancel_terminal(request.defer_cancel_terminal())
                .with_root_task_id(request.root_task_id())
                .with_services(
                    parts.instructions,
                    parts.memory,
                    parts.mcp_registry,
                    parts.hooks,
                );
        let loop_context = if let (Some(thread_extensions), Some(turn_extension_id)) =
            (thread_extensions, turn_extension_id)
        {
            loop_context.with_runtime_thread_extensions(
                parts.cost_tracker,
                cancel,
                parts.task_registry,
                thread_extensions,
                turn_extension_id,
            )
        } else {
            loop_context.with_runtime(parts.cost_tracker, cancel, parts.task_registry)
        };
        let loop_context = if let Some(continuation) = request.continuation().cloned() {
            loop_context.with_turn_continuation(continuation)
        } else {
            loop_context
        }
        .with_owned_permission_handler(request.permission_handler_arc())
        .with_execution_policy(request.execution_policy())
        .with_provider_suspension_control(request.provider_suspension_control())
        .with_provider_response_ingress(request.provider_response_ingress())
        .with_workflow_lifecycle_ingress(request.workflow_lifecycle_ingress())
        .with_wait_for_background_workflows(request.options().wait_for_background_workflows);
        let turn_result = (|| -> io::Result<AgentLoopOutcome> {
            run_agent_loop(
                config,
                loop_context
                    .with_execution(background_workflows, None, Some(lifecycle))
                    .with_steer_handle(request.steer_handle())
                    .with_approval_handler(request.approval_handler())
                    .with_permission_handler(request.permission_handler())
                    .with_user_input_handler(request.user_input_handler())
                    .with_mcp_elicitation_handler(request.mcp_elicitation_handler()),
                events,
                sink,
                AgentConversationContext::borrowed(
                    parts.conversation,
                    parts.writer,
                    parts.recorded,
                ),
                tool_policy,
            )
        })();
        let usage = parts.cost_tracker.totals();
        let result = match turn_result {
            Ok(AgentLoopOutcome::ProviderSuspended(suspension)) => {
                if let Some(admission) = agent_admission.as_mut() {
                    admission.suspend();
                }
                return Ok(PreparedThreadTurnOutcome::ProviderSuspended {
                    suspension: Box::new(suspension),
                    background_workflows: RuntimeBackgroundWorkflows::from_vec(std::mem::take(
                        background_workflows,
                    )),
                });
            }
            Ok(AgentLoopOutcome::Completed(result)) => result,
            Err(error) => {
                if let Some(task) = main_session_task.as_ref() {
                    task.finish_and_emit(
                        RunStatus::Failed,
                        Some(&error.to_string()),
                        usage,
                        events,
                        sink,
                    )?;
                }
                return Err(error);
            }
        };
        if let Some(admission) = agent_admission.as_mut() {
            admission.finish(&result, task_usage_delta(agent_usage_before, usage))?;
        }
        let completion =
            (|| -> io::Result<(
                RunStatus,
                crate::lifecycle::TurnEndReason,
                Option<String>,
                Option<deepanvil_core::verification::VerificationResult>,
            )> {
                let status = result.status.clone();
                let mut end_reason = result.reason;
                lifecycle.finish_task(status.clone());
                if request.options().wait_for_background_workflows {
                    observe_background_workflows(
                        true,
                        events,
                        sink,
                        background_workflows,
                        parts.task_registry,
                        cancel,
                        request.workflow_lifecycle_ingress(),
                    )?;
                }
                let (status, verification) = run_verifier_if_needed(
                    status,
                    config.verifier.as_deref(),
                    &cwd,
                    events,
                    sink,
                )?;
                if status != result.status {
                    // Verifier (or another post-loop step) changed the terminal
                    // status; the original end reason no longer describes it.
                    end_reason = crate::lifecycle::TurnEndReason::Unclassified;
                }
                Ok((status, end_reason, result.error, verification))
            })();
        let (status, end_reason, error, verification) = match completion {
            Ok(completion) => completion,
            Err(error) => {
                if let Some(task) = main_session_task.as_ref() {
                    task.finish_and_emit(
                        RunStatus::Failed,
                        Some(&error.to_string()),
                        usage,
                        events,
                        sink,
                    )?;
                }
                return Err(error);
            }
        };

        let background_workflows =
            RuntimeBackgroundWorkflows::from_vec(std::mem::take(background_workflows));
        Ok(PreparedThreadTurnOutcome::Completed(ThreadTurnCompletion {
            workspace_observation: workspace_baseline.compare(&if request
                .collects_completion_evidence()
                && config.output_format == OutputFormat::Jsonl
            {
                crate::workspace_observation::Snapshot::capture(&cwd)
            } else {
                Default::default()
            }),
            cwd,
            memory_start,
            status,
            end_reason,
            error,
            usage,
            main_session_task,
            background_workflows,
            terminal: Some(result.terminal),
            verification,
            writes_applied: request
                .root_task_id()
                .map(|root| {
                    parts
                        .task_registry
                        .task_tree_writes_applied(root, &file_write_baseline)
                })
                .transpose()
                .map_err(io::Error::other)?
                .unwrap_or(false)
                || turn_writes_applied(
                    parts
                        .conversation
                        .messages
                        .get(memory_start..)
                        .unwrap_or_default(),
                ),
        }))
    }
}

/// A successful file-writing tool result is the transcript's durable signal
/// that a write landed. The live task receipt also covers partial patches.
fn turn_writes_applied(messages: &[Message]) -> bool {
    let write_tool_call_ids = messages
        .iter()
        .filter_map(|message| match message {
            Message::Assistant { tool_calls, .. } => Some(tool_calls),
            _ => None,
        })
        .flatten()
        .filter(|call| {
            matches!(
                deepanvil_core::tool_types::ToolName::from_str(call.function_name.as_str()),
                Some(
                    deepanvil_core::tool_types::ToolName::Edit
                        | deepanvil_core::tool_types::ToolName::WriteFile
                        | deepanvil_core::tool_types::ToolName::ApplyPatch
                )
            )
        })
        .map(|call| call.id.as_str())
        .collect::<HashSet<_>>();
    !write_tool_call_ids.is_empty()
        && messages.iter().any(|message| {
            matches!(
                message,
                Message::Tool {
                    tool_call_id,
                    terminal: Some(terminal),
                    ..
                } if terminal.kind == deepanvil_core::tool_types::ToolResultKind::Success
                    && write_tool_call_ids.contains(tool_call_id.as_str())
            )
        })
}

fn exec_resume_command() -> String {
    format!("{} exec resume", launched_command_name())
}

impl ThreadTurnCompletion {
    fn add_completion_context(
        &self,
        draft: &mut deepanvil_core::event_schema::EventDraft,
        session: &InteractiveSession,
        request: &ThreadTurnRequest,
        transcript_committed: bool,
    ) -> io::Result<()> {
        let resumable = transcript_committed && session.session_id().is_some();
        draft.payload["resumable"] = serde_json::json!(resumable);
        if resumable {
            draft
                .payload
                .as_object_mut()
                .unwrap()
                .remove("resume_unavailable_reason");
            draft.payload["resume"] = serde_json::json!({
                "session_id": session.session_id(), "command": exec_resume_command(),
            });
        } else {
            draft.payload["resume_unavailable_reason"] =
                serde_json::json!(if session.history_requested() {
                    "history_write_failed"
                } else {
                    "history_disabled"
                });
        }
        draft.payload["workspace_observation"] = self.workspace_observation.clone();
        let blockers = request
            .root_task_id()
            .or_else(|| self.main_session_task.as_ref().map(|task| task.id.as_str()))
            .map(|root| session.task_registry().task_tree_blockers(root))
            .transpose()
            .map_err(io::Error::other)?
            .unwrap_or_default();
        let mut blockers = blockers;
        if let Some(deepanvil_core::budget::OperationTerminal::Blocked { blocker, .. }) =
            self.terminal.as_ref()
        {
            if let Some(root) = request
                .root_task_id()
                .or_else(|| self.main_session_task.as_ref().map(|t| t.id.as_str()))
            {
                blockers.retain(|b| b["task_id"].as_str() != Some(root));
                let mut value = serde_json::to_value(blocker).map_err(io::Error::other)?;
                value["task_id"] = serde_json::json!(root);
                value["parent_task_id"] = serde_json::Value::Null;
                value["resolution"] = serde_json::json!("unresolved");
                blockers.push(value);
            }
        }
        draft.payload["blockers"] = serde_json::json!(blockers);
        Ok(())
    }

    fn commit<W: io::Write>(
        self,
        config: &RunConfig,
        session: &mut InteractiveSession,
        request: &ThreadTurnRequest,
        cancel: &CancelToken,
        events: &mut EventFactory,
        sink: &mut EventSink<W>,
    ) -> io::Result<RunStatus> {
        // Legacy statuses that predate typed terminals keep their transcript
        // status: ApprovalRequired and VerificationFailed are distinct
        // outcomes with their own exit codes, not generic runtime failures.
        // Budget stops (and every other terminal) use the typed terminal.
        if let Some(terminal) = self.terminal.as_ref()
            && matches!(
                self.status,
                RunStatus::ApprovalRequired | RunStatus::VerificationFailed
            )
            && !matches!(
                terminal,
                deepanvil_core::budget::OperationTerminal::Stopped { .. }
            )
        {
            let transcript_committed =
                session.complete_with_error_durable(self.status.as_str(), self.error.as_deref());
            if let Some(task) = self.main_session_task.as_ref() {
                task.finish_and_emit(
                    self.status.clone(),
                    self.error.as_deref(),
                    self.usage,
                    events,
                    sink,
                )?;
                task.emit_all(events, sink)?;
            }
            let mut draft = events.session_completed_with_verification(
                self.status.clone(),
                session.session_id(),
                self.verification.as_ref(),
                self.writes_applied,
            );
            self.add_completion_context(&mut draft, session, request, transcript_committed)?;
            session.record_completion_context(&draft.payload);
            if request.emit_session_completed() {
                sink.emit(draft)?;
            }
            return Ok(self.status);
        }
        let transcript_committed = if let Some(terminal) = self.terminal.as_ref() {
            session.complete_with_terminal_durable(terminal)
        } else {
            session.complete_with_error_durable(self.status.as_str(), self.error.as_deref())
        };
        if let Some(task) = self.main_session_task.as_ref() {
            task.finish_and_emit(
                self.status.clone(),
                self.error.as_deref(),
                self.usage,
                events,
                sink,
            )?;
            task.emit_all(events, sink)?;
        }
        let mut draft = if let Some(terminal) = self.terminal.as_ref() {
            events.session_completed_terminal_with_verification(
                terminal,
                session.session_id(),
                self.verification.as_ref(),
                self.writes_applied,
            )
        } else {
            events.session_completed(
                self.status.clone(),
                session.session_id(),
                self.writes_applied,
            )
        };
        self.add_completion_context(&mut draft, session, request, transcript_committed)?;
        session.record_completion_context(&draft.payload);
        if request.emit_session_completed() {
            sink.emit(draft)?;
        }
        if crate::memory::automatic_memory_capture_is_eligible(
            config,
            self.status.clone(),
            transcript_committed,
            request.emit_session_completed(),
            !session.conversation().external_reads().is_empty(),
        ) {
            if let Err(error) = session.enqueue_automatic_memory_turn(
                config,
                &self.cwd,
                self.memory_start,
                request.turn_id().as_str(),
                cancel,
            ) {
                eprintln!("deepanvil: warning: automatic memory extraction failed: {error}");
            }
        }
        Ok(self.status)
    }
}

impl PreparedThreadTurnOutcome {
    fn commit<W: io::Write>(
        self,
        config: &RunConfig,
        session: &mut InteractiveSession,
        request: &ThreadTurnRequest,
        cancel: &CancelToken,
        events: &mut EventFactory,
        sink: &mut EventSink<W>,
    ) -> io::Result<ThreadTurnOutcome> {
        match self {
            Self::Completed(mut completion) => {
                let background_workflows = std::mem::take(&mut completion.background_workflows);
                let end_reason = completion.end_reason;
                let terminal = completion.terminal.clone();
                let verification = completion.verification.clone();
                let writes_applied = completion.writes_applied;
                completion
                    .commit(config, session, request, cancel, events, sink)
                    .map(|status| ThreadTurnOutcome::Completed {
                        status,
                        end_reason,
                        background_workflows,
                        terminal,
                        verification,
                        writes_applied,
                    })
            }
            Self::ProviderSuspended {
                suspension,
                background_workflows,
            } => Ok(ThreadTurnOutcome::ProviderSuspended {
                suspension,
                background_workflows,
            }),
        }
    }
}

impl ThreadTurnOutcome {
    fn into_completed(self) -> io::Result<RunStatus> {
        match self {
            Self::Completed {
                status,
                end_reason: _,
                background_workflows,
                terminal,
                ..
            } => {
                background_workflows.join_silently();
                // The typed terminal's exit code is authoritative for budget
                // stops (4); plain statuses keep the legacy mapping.
                Ok(terminal
                    .map(|terminal| terminal.exit_code())
                    .map_or(status.clone(), |_| status))
            }
            Self::ProviderSuspended {
                suspension,
                background_workflows,
            } => {
                background_workflows.join_silently();
                drop(suspension);
                Err(io::Error::other(
                    "provider turn suspended without a suspension-aware caller",
                ))
            }
        }
    }
}

impl ThreadTurnRequest {
    pub fn new(prompt: impl Into<String>) -> Self {
        Self {
            turn_id: TurnId::new(),
            prompt: prompt.into(),
            typed_parts: None,
            images: Vec::new(),
            prompt_placement: ThreadTurnPromptPlacement::BacktrackableUser,
            tool_mode: ThreadTurnToolMode::Standard,
            goal_turn_origin: None,
            main_session_task_id: None,
            root_task_id: None,
            options: ControllerRunOptions::default(),
            emit_session_completed: true,
            collect_completion_evidence: false,
            steer_handle: None,
            execution_policy: None,
            approval_handler: None,
            permission_handler: None,
            user_input_handler: None,
            mcp_elicitation_handler: None,
            event_observer: None,
            continuation: None,
            provider_suspension_control: None,
            provider_response_ingress: None,
            workflow_lifecycle_ingress: None,
            defer_cancel_terminal: false,
            coalesce_jsonl_deltas: false,
            started_by_person: true,
        }
    }

    /// Whether a person started the turn, rather than DeepAnvil (an alarm, a
    /// wake for finished agents, a goal's next step).
    pub fn with_started_by_person(mut self, started: bool) -> Self {
        self.started_by_person = started;
        self
    }

    pub fn started_by_person(&self) -> bool {
        use deepanvil_core::goal_runtime::GoalTurnOrigin;
        self.started_by_person
            && !matches!(
                self.goal_turn_origin,
                Some(GoalTurnOrigin::Continuation | GoalTurnOrigin::WorkflowNotification)
            )
    }

    pub(crate) fn with_jsonl_delta_coalescing(mut self, enabled: bool) -> Self {
        self.coalesce_jsonl_deltas = enabled;
        self
    }

    fn event_sink<W: io::Write>(&self, writer: W, format: OutputFormat) -> EventSink<W> {
        let sink =
            EventSink::new(writer, format).with_optional_observer(self.event_observer().cloned());
        if self.coalesce_jsonl_deltas {
            sink.with_jsonl_delta_coalescing()
        } else {
            sink
        }
    }

    pub fn prompt(&self) -> &str {
        &self.prompt
    }

    /// What of the prompt a person typed, when not all of it. It is saved
    /// with the prompt, and only it may invoke a skill.
    pub fn with_typed_parts(mut self, typed: Option<deepanvil_core::conversation::TypedParts>) -> Self {
        self.typed_parts = typed;
        self
    }

    pub fn typed_parts(&self) -> Option<&deepanvil_core::conversation::TypedParts> {
        self.typed_parts.as_ref()
    }

    pub fn with_images(mut self, images: Vec<deepanvil_core::conversation::ImageInput>) -> Self {
        self.images = images;
        self
    }

    pub fn images(&self) -> &[deepanvil_core::conversation::ImageInput] {
        &self.images
    }

    pub fn turn_id(&self) -> &TurnId {
        &self.turn_id
    }

    pub fn with_turn_id(mut self, turn_id: TurnId) -> Self {
        self.turn_id = turn_id;
        self
    }

    pub fn options(&self) -> ControllerRunOptions {
        self.options
    }

    pub fn with_options(mut self, options: ControllerRunOptions) -> Self {
        self.options = options;
        self
    }

    pub fn with_prompt_placement(mut self, placement: ThreadTurnPromptPlacement) -> Self {
        self.prompt_placement = placement;
        self
    }

    pub fn prompt_placement(&self) -> ThreadTurnPromptPlacement {
        self.prompt_placement
    }

    pub fn with_tool_mode(mut self, tool_mode: ThreadTurnToolMode) -> Self {
        self.tool_mode = tool_mode;
        self
    }

    pub fn tool_mode(&self) -> ThreadTurnToolMode {
        self.tool_mode
    }

    pub fn with_goal_turn_origin(
        mut self,
        origin: deepanvil_core::goal_runtime::GoalTurnOrigin,
    ) -> Self {
        self.goal_turn_origin = Some(origin);
        self
    }

    pub fn goal_turn_origin(&self) -> Option<deepanvil_core::goal_runtime::GoalTurnOrigin> {
        self.goal_turn_origin
    }

    pub fn with_main_session_task_id(mut self, task_id: impl Into<String>) -> Self {
        self.main_session_task_id = Some(task_id.into());
        self
    }

    pub fn main_session_task_id(&self) -> Option<&str> {
        self.main_session_task_id.as_deref()
    }

    pub(crate) fn with_root_task_id(mut self, root_task_id: impl Into<String>) -> Self {
        self.root_task_id = Some(root_task_id.into());
        self
    }

    pub(crate) fn root_task_id(&self) -> Option<&str> {
        self.root_task_id.as_deref()
    }

    pub fn with_wait_for_background_workflows(mut self, wait: bool) -> Self {
        self.options.wait_for_background_workflows = wait;
        self
    }

    pub fn with_session_completed_event(mut self, emit: bool) -> Self {
        self.emit_session_completed = emit;
        self
    }

    pub(crate) fn with_completion_evidence(mut self, collect: bool) -> Self {
        self.collect_completion_evidence = collect;
        self
    }

    fn collects_completion_evidence(&self) -> bool {
        self.emit_session_completed || self.collect_completion_evidence
    }

    pub fn emit_session_completed(&self) -> bool {
        self.emit_session_completed
    }

    pub fn with_steer_handle(mut self, handle: ThreadSteerHandle) -> Self {
        self.steer_handle = Some(handle);
        self
    }

    pub(crate) fn with_execution_policy(mut self, policy: RuntimeExecutionPolicyHandle) -> Self {
        self.execution_policy = Some(policy);
        self
    }

    pub(crate) fn execution_policy(&self) -> Option<&RuntimeExecutionPolicyHandle> {
        self.execution_policy.as_ref()
    }

    pub fn with_permission_handler(
        mut self,
        handler: Arc<dyn RuntimePermissionRequestHandler + Send + Sync>,
    ) -> Self {
        self.permission_handler = Some(handler);
        self
    }

    pub fn with_approval_handler(
        mut self,
        handler: Arc<dyn RuntimeApprovalHandler + Send + Sync>,
    ) -> Self {
        self.approval_handler = Some(handler);
        self
    }

    pub fn with_user_input_handler(mut self, handler: Arc<dyn RuntimeUserInputHandler>) -> Self {
        self.user_input_handler = Some(handler);
        self
    }

    pub fn with_threaded_user_input_handler(
        mut self,
        handler: Arc<dyn RuntimeUserInputHandler + Send + Sync>,
    ) -> Self {
        self.user_input_handler = Some(handler);
        self
    }

    pub fn with_mcp_elicitation_handler(
        mut self,
        handler: Arc<dyn McpElicitationHandler + Send + Sync>,
    ) -> Self {
        self.mcp_elicitation_handler = Some(handler);
        self
    }

    pub fn with_event_observer(mut self, observer: Arc<dyn EventObserver>) -> Self {
        self.event_observer = Some(observer);
        self
    }

    pub fn with_provider_suspension_control(
        mut self,
        control: Arc<dyn RuntimeProviderSuspensionControl>,
    ) -> Self {
        self.provider_suspension_control = Some(control);
        self
    }

    pub fn with_provider_response_ingress(
        mut self,
        ingress: Arc<dyn RuntimeProviderResponseIngress>,
    ) -> Self {
        self.provider_response_ingress = Some(ingress);
        self
    }

    pub fn with_workflow_lifecycle_ingress(
        mut self,
        ingress: Arc<dyn RuntimeWorkflowLifecycleIngress>,
    ) -> Self {
        self.workflow_lifecycle_ingress = Some(ingress);
        self
    }

    pub fn with_continuation(mut self, continuation: RuntimeTurnContinuation) -> Self {
        self.continuation = Some(continuation);
        self.prompt_placement = ThreadTurnPromptPlacement::ExistingTurn;
        self
    }

    pub fn with_existing_turn_prompt(mut self) -> Self {
        self.prompt_placement = ThreadTurnPromptPlacement::ExistingTurn;
        self
    }

    pub(crate) fn with_deferred_cancel_terminal(mut self, defer: bool) -> Self {
        self.defer_cancel_terminal = defer;
        self
    }

    fn defer_cancel_terminal(&self) -> bool {
        self.defer_cancel_terminal
    }

    pub fn steer_handle(&self) -> Option<&ThreadSteerHandle> {
        self.steer_handle.as_ref()
    }

    pub fn permission_handler(
        &self,
    ) -> Option<&(dyn RuntimePermissionRequestHandler + Send + Sync)> {
        self.permission_handler.as_deref()
    }

    pub(crate) fn permission_handler_arc(
        &self,
    ) -> Option<Arc<dyn RuntimePermissionRequestHandler + Send + Sync>> {
        self.permission_handler.clone()
    }

    pub fn approval_handler(&self) -> Option<&(dyn RuntimeApprovalHandler + Send + Sync)> {
        self.approval_handler.as_deref()
    }

    pub fn user_input_handler(&self) -> Option<&dyn RuntimeUserInputHandler> {
        self.user_input_handler.as_deref()
    }

    pub fn mcp_elicitation_handler(&self) -> Option<&(dyn McpElicitationHandler + Send + Sync)> {
        self.mcp_elicitation_handler.as_deref()
    }

    pub fn event_observer(&self) -> Option<&Arc<dyn EventObserver>> {
        self.event_observer.as_ref()
    }

    pub fn provider_response_ingress(&self) -> Option<&dyn RuntimeProviderResponseIngress> {
        self.provider_response_ingress.as_deref()
    }

    pub fn workflow_lifecycle_ingress(&self) -> Option<&dyn RuntimeWorkflowLifecycleIngress> {
        self.workflow_lifecycle_ingress.as_deref()
    }

    pub fn continuation(&self) -> Option<&RuntimeTurnContinuation> {
        self.continuation.as_ref()
    }

    pub fn provider_suspension_control(&self) -> Option<&dyn RuntimeProviderSuspensionControl> {
        self.provider_suspension_control.as_deref()
    }
}

impl ThreadTurnToolMode {
    fn policy(self) -> AgentToolPolicyContext<'static> {
        match self {
            Self::Standard => AgentToolPolicyContext::unrestricted(),
            Self::Headless => AgentToolPolicyContext::headless(),
            Self::Goal => AgentToolPolicyContext::goal_mode(),
        }
    }
}

/// SIGINT/SIGTERM handling for one headless run, in effect before the runtime
/// starts.
///
/// The headless entry point used to keep the default disposition: SIGINT (Ctrl-C
/// in a wrapper script) and SIGTERM (CI cancel, job timeout) killed the process
/// outright, so task-owned child commands survived the agent and the session
/// stream ended without a terminal record. The runtime already stops those
/// commands and commits a terminal when an operation is interrupted — the path
/// `task_stop`, budget deadlines and ordinary session end all use — so a signal
/// now trips that cancellation instead of the default handler. The handler is
/// in effect before the run starts anything: a signal that comes while the
/// runtime starts, before there is a thread to interrupt, is recorded, and
/// stops the run once the run hands over what stops it.
struct TerminationSignalHandler {
    interrupt: Arc<Mutex<RunInterrupt>>,
    _signals: Option<TerminationSignalGuard>,
}

/// Where a run stands with its signal handler.
enum RunInterrupt {
    /// No signal yet, and nothing handed over to stop the run.
    Waiting,
    /// What stops the run, called when a signal comes.
    Attached(Box<dyn FnOnce() + Send>),
    /// A signal came: what is handed over from now on is called at once.
    Signalled,
}

impl TerminationSignalHandler {
    /// Registers the handlers on a thread of its own and returns once they are in
    /// effect, or once registering failed, leaving no handler.
    ///
    /// `interrupted` records the signal that arrived so the run reports the
    /// conventional exit code, and `finished` is set once the terminal record and
    /// the output are committed, which retires the grace period. A second signal
    /// always exits immediately (see [`handle_termination_signals`]).
    fn install(interrupted: Arc<AtomicI32>, finished: Arc<AtomicBool>) -> Self {
        let interrupt = Arc::new(Mutex::new(RunInterrupt::Waiting));
        let on_signal = {
            let interrupt = Arc::clone(&interrupt);
            move |signal: TerminationSignal| {
                interrupted.store(signal.number(), Ordering::SeqCst);
                let _ = writeln!(
                    io::stderr(),
                    "deepanvil: received {}; stopping the running operation",
                    signal.name()
                );
                let attached = std::mem::replace(
                    &mut *lock_run_interrupt(&interrupt),
                    RunInterrupt::Signalled,
                );
                if let RunInterrupt::Attached(stop) = attached {
                    stop();
                }
            }
        };
        let signals = handle_termination_signals(
            &[TerminationSignal::Interrupt, TerminationSignal::Terminate],
            finished,
            on_signal,
            || {},
        );
        Self {
            interrupt,
            _signals: signals,
        }
    }

    /// Hands over what stops the run: called at once if a signal already came,
