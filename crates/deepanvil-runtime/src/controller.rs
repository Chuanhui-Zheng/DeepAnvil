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
