use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use deepanvil_approval::ApprovalPolicy;
use deepanvil_core::approval_types::ApprovalDecision;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::RunConfig;
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::tool_types;
use deepanvil_mcp::{McpDefinitionConfirmation, McpElicitationHandler, McpRegistry};

use crate::agent_child::ChildAgentExecutor;
use crate::agent_common;
use crate::cost::CostTracker;
use crate::extension::{
    ExtensionRegistry, RuntimeExtensionStores, ToolCallOutcome, ToolFinishInput, ToolStartInput,
};
use crate::goal_actor::{GoalRuntimeBinding, GoalRuntimeHandle, GoalTurnContext};
use crate::hooks::{HookOutcome, HookRunner};
use crate::instructions::ProjectInstructions;
use crate::lifecycle::{
    NeedsPerson, RuntimeApprovalDecision, RuntimeApprovalHandler, RuntimeConfigApprovalHandler,
    RuntimePermissionRequestHandler, RuntimeTaskActor, RuntimeToolActorContext,
    RuntimeToolApprovalPolicy, RuntimeUserInputHandler, TurnPermissionOverlay,
    run_status_from_tool_status,
};
use crate::memory::MemoryBlock;
use crate::runtime_surface::{
    PermissionRetryCheckpoint, PermissionRetryIntent, RuntimeProviderResponseIngress,
    RuntimeWorkflowLifecycleIngress, Sha256Digest, SurfaceInteractionKind,
    SurfaceInteractionResolutionReceipt, SurfaceInteractionSafeProjection, SurfaceOperationFence,
    SurfaceToolRequest, ToolInvocationCheckpoint, ToolInvocationIntent,
    ToolInvocationStartedReceiptV1,
};
use crate::tasks::TaskRegistry;
use crate::tool_invocation::{
    ToolInvocation, apply_pre_tool_outcome, approval_request_for_invocation,
    prepare_tool_invocation, validate_tool_invocation,
};
use crate::tool_router::{
    RuntimeToolDispatchOutput, RuntimeToolInvocationContext, RuntimeToolRouter,
    RuntimeToolTurnDisposition,
};
use crate::workflow::ipc::WorkflowIpcContext;
use crate::workflow::runner::SharedEventBuffer;
use crate::workflow_execution::BackgroundWorkflowRun;

#[derive(Debug)]
struct RuntimeSemanticCommitFailure {
    message: String,
}

impl std::fmt::Display for RuntimeSemanticCommitFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for RuntimeSemanticCommitFailure {}

pub(crate) fn semantic_commit_failure(error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        RuntimeSemanticCommitFailure {
            message: error.to_string(),
        },
    )
}

pub(crate) fn is_semantic_commit_failure(error: &io::Error) -> bool {
    error
        .get_ref()
        .and_then(|source| source.downcast_ref::<RuntimeSemanticCommitFailure>())
        .is_some()
}

pub(crate) struct ToolExecutionContext<'a> {
    cwd: &'a Path,
    parent_conversation: Option<&'a deepanvil_core::conversation::Conversation>,
    subagent_depth: u32,
    emit_deltas: bool,
    goal_mode: bool,
    headless: bool,
    policy: &'a ApprovalPolicy,
    instructions: Option<&'a ProjectInstructions>,
    memory: Option<&'a MemoryBlock>,
    mcp_registry: Option<&'a McpRegistry>,
    hooks: Option<&'a HookRunner>,
    cost_tracker: Option<&'a mut CostTracker>,
    cancel: Option<&'a CancelToken>,
    steer_handle: Option<&'a crate::lifecycle::ThreadSteerHandle>,
    task_registry: Option<&'a TaskRegistry>,
    background_workflows: Option<&'a mut Vec<BackgroundWorkflowRun>>,
    workflow_ipc: Option<&'a WorkflowIpcContext>,
    permission_overlay: Option<&'a mut TurnPermissionOverlay>,
    approval_handler: Option<&'a (dyn RuntimeApprovalHandler + Send + Sync)>,
    resolved_computer_approval: Option<&'a deepanvil_core::approval_types::ApprovalRequest>,
    permission_handler: Option<&'a (dyn RuntimePermissionRequestHandler + Send + Sync)>,
    permission_handler_owned: Option<Arc<dyn RuntimePermissionRequestHandler + Send + Sync>>,
    user_input_handler: Option<&'a dyn RuntimeUserInputHandler>,
    mcp_elicitation_handler: Option<&'a (dyn McpElicitationHandler + Send + Sync)>,
    provider_response_ingress: Option<&'a dyn RuntimeProviderResponseIngress>,
    workflow_lifecycle_ingress: Option<&'a dyn RuntimeWorkflowLifecycleIngress>,
    wait_for_background_workflows: bool,
    extension_registry: Option<&'a ExtensionRegistry>,
    extension_stores: Option<RuntimeExtensionStores<'a>>,
    goal_runtime: Option<GoalRuntimeHandle>,
    goal_turn: Option<GoalTurnContext>,
    root_task_id: Option<&'a str>,
    task_id: Option<&'a str>,
    /// Lease-derived budget bound for subagent children of this tool call
    /// (parent remaining minus outstanding reservations).
    child_budget: Option<deepanvil_core::budget::BudgetSpec>,
}

/// Thread-owned and operation-owned dependencies required to rebuild the
/// normal tool execution context for one recovered invocation.
pub(crate) struct RecoveredToolExecutionDependencies<'a> {
    pub(crate) cwd: &'a Path,
    pub(crate) subagent_depth: u32,
    pub(crate) goal_mode: bool,
    pub(crate) policy: &'a ApprovalPolicy,
    pub(crate) instructions: &'a ProjectInstructions,
    pub(crate) memory: &'a MemoryBlock,
    pub(crate) mcp_registry: &'a McpRegistry,
    pub(crate) hooks: &'a HookRunner,
    pub(crate) cost_tracker: &'a mut CostTracker,
    pub(crate) cancel: &'a CancelToken,
    pub(crate) task_registry: &'a TaskRegistry,
    pub(crate) background_workflows: &'a mut Vec<BackgroundWorkflowRun>,
    pub(crate) workflow_ipc: Option<&'a WorkflowIpcContext>,
    pub(crate) permission_overlay: &'a mut TurnPermissionOverlay,
    pub(crate) permission_handler: Option<&'a (dyn RuntimePermissionRequestHandler + Send + Sync)>,
    pub(crate) user_input_handler: Option<&'a dyn RuntimeUserInputHandler>,
    pub(crate) mcp_elicitation_handler: Option<&'a (dyn McpElicitationHandler + Send + Sync)>,
    pub(crate) workflow_lifecycle_ingress: Option<&'a dyn RuntimeWorkflowLifecycleIngress>,
    pub(crate) wait_for_background_workflows: bool,
    pub(crate) extension_registry: Option<&'a ExtensionRegistry>,
    pub(crate) extension_stores: Option<RuntimeExtensionStores<'a>>,
    pub(crate) goal_runtime_binding: Option<GoalRuntimeBinding>,
    pub(crate) root_task_id: Option<&'a str>,
    pub(crate) child_budget: Option<deepanvil_core::budget::BudgetSpec>,
}

impl<'a> RecoveredToolExecutionDependencies<'a> {
    fn into_context(self) -> ToolExecutionContext<'a> {
        let permission_handler = self.permission_handler;
        self.into_context_with_permission_handler(permission_handler)
    }

    /// Reborrow the thread-owned recovered dependencies to the shorter
    /// lifetime of an owned, invocation-scoped permission handler. This keeps
    /// the live `ToolExecutionContext` lifetime model unchanged.
    fn into_context_with_permission_handler<'context>(
        self,
        permission_handler: Option<&'context (dyn RuntimePermissionRequestHandler + Send + Sync)>,
    ) -> ToolExecutionContext<'context>
    where
        'a: 'context,
    {
        let mut context =
            ToolExecutionContext::new(self.cwd, self.subagent_depth, false, self.policy)
                .with_goal_mode(self.goal_mode)
                .with_root_task_id(self.root_task_id)
                .with_child_budget(self.child_budget)
                .with_services(
                    self.instructions,
                    self.memory,
                    self.mcp_registry,
                    self.hooks,
                )
                .with_runtime(
                    self.cost_tracker,
                    self.cancel,
                    self.task_registry,
                    self.background_workflows,
                    self.workflow_ipc,
                )
                .with_workflow_lifecycle(
                    self.workflow_lifecycle_ingress,
                    self.wait_for_background_workflows,
                )
                .with_permission_overlay(self.permission_overlay)
                .with_permission_handler(permission_handler)
                .with_user_input_handler(self.user_input_handler)
                .with_mcp_elicitation_handler(self.mcp_elicitation_handler)
                .with_provider_response_ingress(None);
        if let (Some(registry), Some(stores)) = (self.extension_registry, self.extension_stores) {
            context = context.with_extensions(registry, stores);
        }
        if let Some(binding) = self.goal_runtime_binding {
            context = context.with_goal_runtime_binding(binding);
        }
        context
    }
}

pub(crate) struct RecoveredToolInvocationAuthorization<'a> {
    pub(crate) fence: &'a SurfaceOperationFence,
    pub(crate) expected_execution_context_fingerprint: &'a Sha256Digest,
    pub(crate) observed_execution_context_fingerprint: &'a Sha256Digest,
    pub(crate) approval_receipt: &'a SurfaceInteractionResolutionReceipt,
    pub(crate) existing_started_receipt: Option<&'a ToolInvocationStartedReceiptV1>,
}

pub(crate) struct RecoveredPermissionRetryAuthorization<'a> {
    pub(crate) fence: &'a SurfaceOperationFence,
    pub(crate) expected_execution_context_fingerprint: &'a Sha256Digest,
    pub(crate) observed_execution_context_fingerprint: &'a Sha256Digest,
    pub(crate) permission_receipt: &'a SurfaceInteractionResolutionReceipt,
    pub(crate) permission_response: &'a crate::runtime_permission::RuntimePermissionResponse,
    pub(crate) existing_started_receipt: Option<&'a ToolInvocationStartedReceiptV1>,
}

pub(crate) trait RecoveredToolInvocationCommitter {
    type HistoricalCommitAuthority;

    fn commit_tool_invocation_started(
        &mut self,
        fence: &SurfaceOperationFence,
        intent: &ToolInvocationIntent,
    ) -> io::Result<Self::HistoricalCommitAuthority>;

    fn commit_historical_tool_result(
        &mut self,
        authority: &Self::HistoricalCommitAuthority,
        result: &tool_types::ToolResult,
    ) -> io::Result<()>;
}

pub(crate) struct ToolApprovalGateContext<'a, W: io::Write> {
    pub(crate) config: &'a RunConfig,
    /// Where the tool runs, so an edit's approval can show its diff.
    pub(crate) cwd: &'a Path,
    pub(crate) events: &'a mut EventFactory,
    pub(crate) sink: &'a mut EventSink<W>,
    pub(crate) tool_request: &'a tool_types::ToolRequest,
    pub(crate) invocation: &'a ToolInvocation,
    pub(crate) prepared_patch: Option<&'a deepanvil_tools::apply_patch::PreparedPatch>,
    pub(crate) turn_store: Option<&'a crate::extension::ExtensionData>,
    pub(crate) policy: &'a ApprovalPolicy,
    pub(crate) permission_overlay: &'a mut TurnPermissionOverlay,
    pub(crate) approval_handler: Option<&'a (dyn RuntimeApprovalHandler + Send + Sync)>,
    /// The MCP tools the call may name: one whose definition changed since
    /// the person last confirmed it asks first, and an approval confirms
    /// the new definition.
    pub(crate) mcp_registry: Option<&'a McpRegistry>,
    pub(crate) cancel: &'a CancelToken,
    pub(crate) emit_deltas: bool,
    pub(crate) provider_response_ingress: Option<&'a dyn RuntimeProviderResponseIngress>,
    /// The parts of a bash call that cannot be undone
    /// (`irreversible_command::check_shell_call`).
    pub(crate) irreversible: &'a [crate::irreversible_command::Irreversible],
}

struct PreToolHookExecution {
    outcome: Result<ToolInvocation, (RunStatus, tool_types::ToolResult)>,
    event_error: Option<io::Error>,
}

#[derive(Default)]
pub(crate) struct ApprovalGateExecution {
    pub(crate) outcome: Option<(RunStatus, tool_types::ToolResult)>,
    pub(crate) event_error: Option<io::Error>,
}

pub(crate) struct ToolExecutionActor {
    runtime: RuntimeToolActorContext,
}

pub(crate) struct ToolExecutionCompletion {
    pub(crate) status: RunStatus,
    pub(crate) result: tool_types::ToolResult,
    pub(crate) disposition: RuntimeToolTurnDisposition,
    pub(crate) event_error: Option<io::Error>,
    /// The subagent child's consumed budget receipt, when this tool ran a
    /// child agent that reported one.
    pub(crate) child_budget_usage: Option<deepanvil_core::budget::BudgetUsage>,
}

impl ToolExecutionCompletion {
    fn from_pair((status, result): (RunStatus, tool_types::ToolResult)) -> Self {
        Self {
            status,
            result,
            disposition: RuntimeToolTurnDisposition::ContinueModel,
            event_error: None,
            child_budget_usage: None,
        }
    }

    fn from_pair_with_event_error(
        pair: (RunStatus, tool_types::ToolResult),
        event_error: Option<io::Error>,
    ) -> Self {
        let mut completion = Self::from_pair(pair);
        completion.event_error = event_error;
        completion
    }
}

/// The diff an edit or write would make, for its approval to show.
fn file_change_preview_text(request: &tool_types::ToolRequest, cwd: &Path) -> Option<String> {
    let preview = match request.name {
        tool_types::ToolName::Edit => deepanvil_tools::edit::preview(request, cwd),
        tool_types::ToolName::WriteFile => deepanvil_tools::write_file::preview(request, cwd),
        _ => None,
    }?;
    match preview {
        tool_types::FileChangePreview::UnifiedDiff { text, .. } => Some(text),
        tool_types::FileChangePreview::Omitted { .. }
        | tool_types::FileChangePreview::Patch { .. } => None,
    }
}

pub(crate) fn policy_for_tool_execution(config: &RunConfig) -> ApprovalPolicy {
    ApprovalPolicy::new(config.approval_mode).with_permission_rules(config.permission_rules.clone())
}

impl<'a> ToolExecutionContext<'a> {
    pub(crate) fn new(
        cwd: &'a Path,
        subagent_depth: u32,
        emit_deltas: bool,
        policy: &'a ApprovalPolicy,
    ) -> Self {
        Self {
            cwd,
            subagent_depth,
            emit_deltas,
            goal_mode: false,
            headless: false,
            policy,
            instructions: None,
            memory: None,
            mcp_registry: None,
            hooks: None,
            cost_tracker: None,
            cancel: None,
            steer_handle: None,
            task_registry: None,
            background_workflows: None,
            workflow_ipc: None,
            permission_overlay: None,
            approval_handler: None,
            resolved_computer_approval: None,
            permission_handler: None,
            permission_handler_owned: None,
            user_input_handler: None,
            mcp_elicitation_handler: None,
            provider_response_ingress: None,
            workflow_lifecycle_ingress: None,
            wait_for_background_workflows: true,
            extension_registry: None,
            extension_stores: None,
            goal_runtime: None,
            goal_turn: None,
            root_task_id: None,
            task_id: None,
            child_budget: None,
            parent_conversation: None,
        }
    }

    pub(crate) fn with_child_budget(
        mut self,
        child_budget: Option<deepanvil_core::budget::BudgetSpec>,
    ) -> Self {
        self.child_budget = child_budget;
        self
    }

    pub(crate) fn with_parent_conversation(
        mut self,
        conversation: &'a deepanvil_core::conversation::Conversation,
    ) -> Self {
        self.parent_conversation = Some(conversation);
        self
    }

    pub(crate) fn with_steer_handle(
        mut self,
        steer_handle: Option<&'a crate::lifecycle::ThreadSteerHandle>,
    ) -> Self {
        self.steer_handle = steer_handle;
        self
    }

    pub(crate) fn with_headless(mut self, headless: bool) -> Self {
        self.headless = headless;
        self
    }

    pub(crate) fn with_goal_mode(mut self, goal_mode: bool) -> Self {
        self.goal_mode = goal_mode;
        self
    }

    pub(crate) fn with_task_id(mut self, task_id: Option<&'a str>) -> Self {
        self.task_id = task_id;
        self
    }

    pub(crate) fn with_root_task_id(mut self, root_task_id: Option<&'a str>) -> Self {
        self.root_task_id = root_task_id;
        self
    }

    pub(crate) fn with_services(
        mut self,
        instructions: &'a ProjectInstructions,
        memory: &'a MemoryBlock,
        mcp_registry: &'a McpRegistry,
        hooks: &'a HookRunner,
    ) -> Self {
        self.instructions = Some(instructions);
        self.memory = Some(memory);
        self.mcp_registry = Some(mcp_registry);
        self.hooks = Some(hooks);
        self
    }

    pub(crate) fn with_permission_overlay(
        mut self,
        permission_overlay: &'a mut TurnPermissionOverlay,
    ) -> Self {
        self.permission_overlay = Some(permission_overlay);
        self
    }

    pub(crate) fn with_permission_handler(
        mut self,
        permission_handler: Option<&'a (dyn RuntimePermissionRequestHandler + Send + Sync)>,
    ) -> Self {
        self.permission_handler = permission_handler;
        self
    }

    pub(crate) fn with_owned_permission_handler(
        mut self,
        permission_handler: Option<Arc<dyn RuntimePermissionRequestHandler + Send + Sync>>,
    ) -> Self {
        self.permission_handler_owned = permission_handler;
        self
    }

    pub(crate) fn with_approval_handler(
        mut self,
        approval_handler: Option<&'a (dyn RuntimeApprovalHandler + Send + Sync)>,
    ) -> Self {
        self.approval_handler = approval_handler;
        self
    }

    pub(crate) fn with_user_input_handler(
        mut self,
        user_input_handler: Option<&'a dyn RuntimeUserInputHandler>,
    ) -> Self {
        self.user_input_handler = user_input_handler;
        self
    }

    pub(crate) fn with_mcp_elicitation_handler(
        mut self,
        mcp_elicitation_handler: Option<&'a (dyn McpElicitationHandler + Send + Sync)>,
    ) -> Self {
        self.mcp_elicitation_handler = mcp_elicitation_handler;
        self
    }

    pub(crate) fn with_provider_response_ingress(
        mut self,
        provider_response_ingress: Option<&'a dyn RuntimeProviderResponseIngress>,
    ) -> Self {
        self.provider_response_ingress = provider_response_ingress;
        self
    }

    pub(crate) fn with_workflow_lifecycle(
        mut self,
        ingress: Option<&'a dyn RuntimeWorkflowLifecycleIngress>,
        wait_for_background_workflows: bool,
    ) -> Self {
        self.workflow_lifecycle_ingress = ingress;
        self.wait_for_background_workflows = wait_for_background_workflows;
        self
    }

    pub(crate) fn with_extensions(
        mut self,
        extension_registry: &'a ExtensionRegistry,
        extension_stores: RuntimeExtensionStores<'a>,
    ) -> Self {
        self.extension_registry = Some(extension_registry);
        self.extension_stores = Some(extension_stores);
        self
    }

    pub(crate) fn with_goal_runtime_binding(mut self, binding: GoalRuntimeBinding) -> Self {
        self.goal_runtime = Some(binding.handle);
        self.goal_turn = binding.turn;
        self
    }

    pub(crate) fn with_runtime(
        mut self,
        cost_tracker: &'a mut CostTracker,
        cancel: &'a CancelToken,
        task_registry: &'a TaskRegistry,
        background_workflows: &'a mut Vec<BackgroundWorkflowRun>,
        workflow_ipc: Option<&'a WorkflowIpcContext>,
    ) -> Self {
        self.cost_tracker = Some(cost_tracker);
        self.cancel = Some(cancel);
        self.task_registry = Some(task_registry);
        self.background_workflows = Some(background_workflows);
        self.workflow_ipc = workflow_ipc;
        self
    }

    #[cfg(test)]
    pub(crate) fn cwd(&self) -> &'a Path {
        self.cwd
    }

    #[cfg(test)]
    pub(crate) fn subagent_depth(&self) -> u32 {
        self.subagent_depth
    }

    #[cfg(test)]
    pub(crate) fn emit_deltas(&self) -> bool {
        self.emit_deltas
    }

    #[cfg(test)]
    pub(crate) fn policy(&self) -> &'a ApprovalPolicy {
        self.policy
    }

    #[cfg(test)]
    pub(crate) fn instructions(&self) -> &'a ProjectInstructions {
        self.instructions.expect("tool execution instructions")
    }

    #[cfg(test)]
    pub(crate) fn memory(&self) -> &'a MemoryBlock {
        self.memory.expect("tool execution memory")
    }

    #[cfg(test)]
    pub(crate) fn mcp_registry(&self) -> &'a McpRegistry {
        self.mcp_registry.expect("tool execution mcp registry")
    }

    #[cfg(test)]
    pub(crate) fn hooks(&self) -> &'a HookRunner {
        self.hooks.expect("tool execution hooks")
    }

    #[cfg(test)]
    pub(crate) fn cost_tracker(&self) -> &CostTracker {
        self.cost_tracker
            .as_deref()
            .expect("tool execution cost tracker")
    }

    #[cfg(test)]
    pub(crate) fn cancel(&self) -> &'a CancelToken {
        self.cancel.expect("tool execution cancel token")
    }

    #[cfg(test)]
    pub(crate) fn task_registry(&self) -> &'a TaskRegistry {
        self.task_registry.expect("tool execution task registry")
    }

    #[cfg(test)]
    pub(crate) fn background_workflow_count(&self) -> usize {
        self.background_workflows
            .as_deref()
            .expect("tool execution background workflows")
            .len()
    }

    #[cfg(test)]
    pub(crate) fn workflow_ipc(&self) -> Option<&'a WorkflowIpcContext> {
        self.workflow_ipc
    }
}

pub(crate) fn execute_tool_with_approval<W: io::Write>(
    config: &RunConfig,
    events: &mut EventFactory,
    sink: &mut EventSink<W>,
    tool_request: &tool_types::ToolRequest,
    context: ToolExecutionContext<'_>,
    subagent_child_executor: ChildAgentExecutor<io::Sink>,
    workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
) -> io::Result<ToolExecutionCompletion> {
    let mut actor = ToolExecutionActor::new(events.run_id().to_string());
    actor.execute_with_event_error(
        config,
        events,
        sink,
        tool_request,
        context,
        subagent_child_executor,
        workflow_child_executor,
        false,
        None,
        false,
    )
}

/// Function intent contract:
///
/// - Input: one validated durable `BeforeInvocation` intent, the matching
///   recovered execution fingerprint, an approved interaction receipt, and
///   complete thread/runtime dependencies.
/// - Output: executes through the normal hooks, router, permission handling,
///   lifecycle, and tool backends without repeating approval, then settles the
///   result through the supplied historical committer.
/// - Errors: fails closed for fingerprint/checkpoint/receipt mismatches, an
///   existing durable start receipt, start-commit failure, or historical
///   result-commit failure.
/// - State changes and external calls: no hook or router dispatch occurs until
///   the committer returns authority derived from durable
///   `commit_tool_invocation_started`; this function creates no live operation.
pub(crate) fn execute_recovered_tool_intent<W, C>(
    config: &RunConfig,
    events: &mut EventFactory,
    sink: &mut EventSink<W>,
    intent: &ToolInvocationIntent,
    authorization: RecoveredToolInvocationAuthorization<'_>,
    dependencies: RecoveredToolExecutionDependencies<'_>,
    subagent_child_executor: ChildAgentExecutor<io::Sink>,
    workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
    committer: &mut C,
) -> io::Result<ToolExecutionCompletion>
where
    W: io::Write,
    C: RecoveredToolInvocationCommitter,
{
    validate_recovered_tool_authorization(intent, &authorization)?;
    let tool_request = runtime_tool_request_from_intent(intent)?;
    let mut historical_authority = None;
    let mut commit_started = |execution_request: &tool_types::ToolRequest| {
        if execution_request.id != intent.invocation_id().as_str() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "recovered tool dispatch changed its stable invocation identity",
            ));
        }
        historical_authority =
            Some(committer.commit_tool_invocation_started(authorization.fence, intent)?);
        Ok(())
    };
    let mut actor = ToolExecutionActor::new(events.run_id().to_string());
    let mut context = dependencies.into_context();
    context.resolved_computer_approval = intent.computer_approval();
    let mut completion = actor.execute_with_event_error(
        config,
        events,
        sink,
        &tool_request,
        context,
        subagent_child_executor,
        workflow_child_executor,
        true,
        Some(&mut commit_started),
        true,
    )?;
    let authority = historical_authority.as_ref().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            completion
                .result
                .error
                .as_deref()
                .unwrap_or("recovered tool dispatch completed without durable start authority"),
        )
    })?;
    completion.result.record_invocation_started();
    committer.commit_historical_tool_result(authority, &completion.result)?;
    Ok(completion)
}

struct RecoveredPermissionResponseHandler {
    invocation_id: String,
    requested_permissions: crate::protocol::RequestPermissionProfile,
    response: crate::runtime_permission::RuntimePermissionResponse,
    consumed: AtomicBool,
}

impl RuntimePermissionRequestHandler for RecoveredPermissionResponseHandler {
    fn request_permissions(
        &self,
        request: &crate::runtime_permission::RuntimePermissionRequest,
    ) -> io::Result<crate::runtime_permission::RuntimePermissionResponse> {
        if request.id != self.invocation_id || request.permissions != self.requested_permissions {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "recovered tool requested permissions outside its durable retry intent",
            ));
        }
        if self
            .consumed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "recovered tool already consumed its durable permission response",
            ));
        }
        Ok(self.response.clone())
    }
}

/// Function intent contract:
///
/// - Input: one validated durable `PreSideEffect` permission intent, the
///   matching recovered execution fingerprint, an allowed permission receipt
///   and response, and complete thread/runtime dependencies.
/// - Output: restores the captured permission overlay and re-dispatches the
///   exact stable tool once, consuming only the durable permission answer.
/// - Errors: fails closed for checkpoint, fingerprint, permission, receipt,
///   identity, existing-start, start-commit, or historical-result mismatch.
/// - State changes and external calls: the durable `InvocationStarted` commit
///   completes before hooks/router/tool execution; the recovered permission
///   handler cannot authorize a different request or a second permission set.
pub(crate) fn execute_recovered_permission_retry_intent<W, C>(
    config: &RunConfig,
    events: &mut EventFactory,
    sink: &mut EventSink<W>,
    intent: &PermissionRetryIntent,
    authorization: RecoveredPermissionRetryAuthorization<'_>,
    dependencies: RecoveredToolExecutionDependencies<'_>,
    subagent_child_executor: ChildAgentExecutor<io::Sink>,
    workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
    committer: &mut C,
) -> io::Result<ToolExecutionCompletion>
where
    W: io::Write,
    C: RecoveredToolInvocationCommitter,
{
    validate_recovered_permission_retry_authorization(intent, &authorization)?;
    let permission_handler = RecoveredPermissionResponseHandler {
        invocation_id: intent.invocation_id().as_str().to_string(),
        requested_permissions: runtime_permission_profile_from_surface(
            intent.requested_permissions(),
        ),
        response: authorization.permission_response.clone(),
        consumed: AtomicBool::new(false),
    };
    let tool_intent =
        ToolInvocationIntent::before_invocation(intent.tool().clone(), intent.authority().clone());
    let tool_request = runtime_tool_request_from_surface(intent.tool(), intent.invocation_id())?;
    let mut historical_authority = None;
    let mut commit_started = |execution_request: &tool_types::ToolRequest| {
        if execution_request.id != intent.invocation_id().as_str() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "recovered permission retry changed its stable invocation identity",
            ));
        }
        historical_authority =
            Some(committer.commit_tool_invocation_started(authorization.fence, &tool_intent)?);
        Ok(())
    };
    let mut actor = ToolExecutionActor::new(events.run_id().to_string());
    let mut completion = actor.execute_with_event_error(
        config,
        events,
        sink,
        &tool_request,
        dependencies.into_context_with_permission_handler(Some(&permission_handler)),
        subagent_child_executor,
        workflow_child_executor,
        true,
        Some(&mut commit_started),
        true,
    )?;
    let authority = historical_authority.as_ref().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "recovered permission retry completed without durable start authority",
        )
    })?;
    completion.result.record_invocation_started();
    committer.commit_historical_tool_result(authority, &completion.result)?;
    Ok(completion)
}

fn validate_recovered_permission_retry_authorization(
    intent: &PermissionRetryIntent,
    authorization: &RecoveredPermissionRetryAuthorization<'_>,
) -> io::Result<()> {
    if authorization.expected_execution_context_fingerprint
        != authorization.observed_execution_context_fingerprint
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "recovered permission execution-context fingerprint does not match",
        ));
    }
    if intent.checkpoint() != PermissionRetryCheckpoint::PreSideEffect {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "recovered permission intent is not at PreSideEffect",
        ));
    }
    if authorization.existing_started_receipt.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "recovered permission retry already has a durable start receipt",
        ));
    }
    if authorization.permission_response.decision
        != crate::protocol::PermissionResponseDecision::Allow
        || authorization.permission_receipt.kind != SurfaceInteractionKind::PermissionRequest
        || !matches!(
            authorization.permission_receipt.safe_projection,
            SurfaceInteractionSafeProjection::PermissionRequest {
                decision: crate::runtime_surface::SurfaceAllowDeny::Allow,
                ..
            }
        )
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "recovered permission retry lacks a durable allow receipt",
        ));
    }
    Ok(())
}

fn runtime_permission_profile_from_surface(
    profile: &crate::runtime_surface::SurfacePermissionProfile,
) -> crate::protocol::RequestPermissionProfile {
    let file_system = profile.file_system.as_ref().map(|permissions| {
        crate::protocol::RequestFileSystemPermissions {
            read: permissions.read.as_ref().map(|paths| {
                paths
                    .iter()
                    .map(|path| std::path::PathBuf::from(path.0.as_str()))
                    .collect()
            }),
            write: permissions.write.as_ref().map(|paths| {
                paths
                    .iter()
                    .map(|path| std::path::PathBuf::from(path.0.as_str()))
                    .collect()
            }),
            entries: None,
        }
    });
    let network =
        profile
            .network
            .as_ref()
            .map(|permissions| crate::protocol::RequestNetworkPermissions {
                enabled: permissions.enabled,
                domains: permissions
                    .domains
                    .iter()
                    .map(|(domain, access)| {
                        (
                            domain.0.as_str().to_string(),
                            match access {
                                crate::runtime_surface::SurfaceAllowDeny::Allow => {
                                    deepanvil_core::config::PermissionProfileNetworkAccess::Allow
                                }
                                crate::runtime_surface::SurfaceAllowDeny::Deny => {
                                    deepanvil_core::config::PermissionProfileNetworkAccess::Deny
                                }
                            },
                        )
                    })
                    .collect(),
            });
    crate::protocol::RequestPermissionProfile {
        file_system,
        network,
    }
}

fn validate_recovered_tool_authorization(
    intent: &ToolInvocationIntent,
    authorization: &RecoveredToolInvocationAuthorization<'_>,
) -> io::Result<()> {
    if authorization.expected_execution_context_fingerprint
        != authorization.observed_execution_context_fingerprint
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "recovered tool execution-context fingerprint does not match",
        ));
    }
    if intent.checkpoint() != ToolInvocationCheckpoint::BeforeInvocation {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "recovered tool intent is not at BeforeInvocation",
        ));
    }
    if authorization.existing_started_receipt.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "recovered tool invocation already has a durable start receipt",
        ));
    }
    if authorization.approval_receipt.kind != SurfaceInteractionKind::ToolApproval
        || !matches!(
            authorization.approval_receipt.safe_projection,
            SurfaceInteractionSafeProjection::ToolApproval { allowed: true }
        )
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "recovered tool invocation lacks an approved tool-interaction receipt",
        ));
    }
    Ok(())
}

fn runtime_tool_request_from_intent(
    intent: &ToolInvocationIntent,
) -> io::Result<tool_types::ToolRequest> {
    runtime_tool_request_from_surface(intent.request(), intent.invocation_id())
}

fn runtime_tool_request_from_surface(
    request: &SurfaceToolRequest,
    invocation_id: &crate::runtime_surface::SurfaceToolCallId,
) -> io::Result<tool_types::ToolRequest> {
    if invocation_id != &request.tool_call_id
        || request.arguments_digest != Sha256Digest::digest(request.raw_arguments.as_str())
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "recovered tool intent identity or arguments digest is invalid",
        ));
    }
    let action = match request.action {
        crate::runtime_surface::SurfaceToolAction::Read => {
            deepanvil_core::approval_types::ActionKind::Read
        }
        crate::runtime_surface::SurfaceToolAction::Write => {
            deepanvil_core::approval_types::ActionKind::Write
        }
        crate::runtime_surface::SurfaceToolAction::Network => {
            deepanvil_core::approval_types::ActionKind::Network
        }
        crate::runtime_surface::SurfaceToolAction::Agent => {
            deepanvil_core::approval_types::ActionKind::Agent
        }
        crate::runtime_surface::SurfaceToolAction::Shell => {
            deepanvil_core::approval_types::ActionKind::Shell
        }
        crate::runtime_surface::SurfaceToolAction::Computer => {
            deepanvil_core::approval_types::ActionKind::Computer
        }
    };
    Ok(tool_types::ToolRequest {
        id: request.tool_call_id.as_str().to_string(),
        name: tool_types::ToolName::plain(request.name.as_str()),
        action,
        target: request
            .target
            .as_ref()
            .map(|target| target.as_str().to_string()),
        raw_arguments: Some(request.raw_arguments.as_str().to_string()),
    })
}

impl ToolExecutionActor {
    pub(crate) fn new(run_id: impl Into<String>) -> Self {
        Self {
            runtime: RuntimeToolActorContext::new(run_id),
        }
    }

    #[cfg(test)]
    pub(crate) fn active_task(&self) -> Option<&crate::lifecycle::RuntimeTaskLifecycle> {
        self.runtime.active_task()
    }

    fn run_pre_tool_hook(
        &mut self,
        hooks: &HookRunner,
        cwd: &str,
        request: &tool_types::ToolRequest,
        cancel: Option<&CancelToken>,
    ) -> Result<HookOutcome, tool_types::ToolResult> {
        self.runtime
            .run_pre_tool_hook_with_cancel(hooks, cwd, request, cancel)
    }

    fn run_post_tool_hook(
        &mut self,
        hooks: &HookRunner,
        cwd: &str,
        request: &tool_types::ToolRequest,
        result: &tool_types::ToolResult,
        cancel: Option<&CancelToken>,
    ) -> Option<String> {
        self.runtime
            .run_post_tool_hook_with_cancel(hooks, cwd, request, result, cancel)
    }

    #[cfg(test)]
    pub(crate) fn execute<W: io::Write>(
        &mut self,
        config: &RunConfig,
        events: &mut EventFactory,
        sink: &mut EventSink<W>,
        tool_request: &tool_types::ToolRequest,
        context: ToolExecutionContext<'_>,
        subagent_child_executor: ChildAgentExecutor<io::Sink>,
        workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
    ) -> io::Result<(RunStatus, tool_types::ToolResult)> {
        let completion = self.execute_with_event_error(
            config,
            events,
            sink,
            tool_request,
            context,
            subagent_child_executor,
            workflow_child_executor,
            false,
            None,
            false,
        )?;
        match completion.event_error {
            Some(error) => Err(error),
            None => Ok((completion.status, completion.result)),
        }
    }

    fn execute_with_event_error<W: io::Write>(
        &mut self,
        config: &RunConfig,
        events: &mut EventFactory,
        sink: &mut EventSink<W>,
        tool_request: &tool_types::ToolRequest,
        context: ToolExecutionContext<'_>,
        subagent_child_executor: ChildAgentExecutor<io::Sink>,
        workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
        approval_already_resolved: bool,
        mut before_dispatch: Option<&mut dyn FnMut(&tool_types::ToolRequest) -> io::Result<()>>,
        run_post_hook_without_deltas: bool,
    ) -> io::Result<ToolExecutionCompletion> {
        let ToolExecutionContext {
            cwd,
            subagent_depth,
            emit_deltas,
            goal_mode,
            headless,
            policy,
            instructions,
            memory,
            mcp_registry,
            hooks,
            cost_tracker,
            cancel,
            steer_handle,
            task_registry,
            background_workflows,
            workflow_ipc,
            permission_overlay,
            approval_handler,
            resolved_computer_approval,
            permission_handler,
            permission_handler_owned,
            user_input_handler,
            mcp_elicitation_handler,
            provider_response_ingress,
            workflow_lifecycle_ingress,
            wait_for_background_workflows,
            extension_registry,
            extension_stores,
            goal_runtime,
            goal_turn,
            root_task_id,
            task_id,
            child_budget,
            parent_conversation,
        } = context;
        let instructions = instructions.expect("tool execution instructions");
        let memory = memory.expect("tool execution memory");
        let mcp_registry = mcp_registry.expect("tool execution mcp registry");
        let hooks = hooks.expect("tool execution hooks");
        let cost_tracker = cost_tracker.expect("tool execution cost tracker");
        let cancel = cancel.expect("tool execution cancel token");
        let task_registry = task_registry.expect("tool execution task registry");
        let background_workflows =
            background_workflows.expect("tool execution background workflows");
        let permission_overlay = permission_overlay.expect("tool execution permission overlay");
        let mut invocation =
            prepare_tool_invocation(tool_request, subagent_depth, mcp_registry, config);
        let mut prepared_patch = None;
        let rewind_turn = extension_stores
            .and_then(|stores| stores.thread_store().get::<crate::rewind::RewindTurn>());
        let failure = match validate_tool_invocation(&invocation, mcp_registry, config) {
            Err(error) => {
                let mut result = error.into_result();
                if invocation.effective.name == tool_types::ToolName::Computer
                    && let Some(stores) = extension_stores
                {
                    crate::computer_use::budget::FailureBudget::for_turn(stores.turn_store())
                        .note_invalid_call(
                            invocation.effective.raw_arguments.as_deref(),
                            &mut result,
                        );
                }
                Some(result)
            }
            Ok(()) if invocation.effective.name == tool_types::ToolName::Computer => {
                let thread_store = extension_stores
                    .map(|stores| stores.thread_store())
                    .unwrap_or(&self.runtime.thread_extensions);
                let existing_service =
                    thread_store.get::<crate::computer_use::ComputerUseService>();
                crate::computer_use::prepare::ensure_visible(
                    config,
                    subagent_depth,
                    existing_service.as_deref(),
                )
                .and_then(|()| crate::computer_use::service(thread_store, cwd, config))
                .and_then(|service| {
                    // The same turn store execution uses, so prepare and
                    // execution share the turn's budget and window snapshot.
                    let turn_store = extension_stores
                        .map(|stores| stores.turn_store())
                        .unwrap_or(&self.runtime.turn_extensions);
                    crate::computer_use::prepare::prepare_invocation_in_turn(
                        &mut invocation,
                        config,
                        &service,
                        Some(&crate::computer_use::turn::TurnScope::for_turn(turn_store)),
                    )
                })
                .and_then(|()| {
                    if approval_already_resolved
                        && !resolved_computer_approval.is_some_and(|approved| {
                            Some(approved.action) == invocation.action
                                && approved.target == invocation.effective.target
                        })
                    {
                        return Err("The computer app or field changed since approval; try again to request a new approval.".into());
                    }
                    Ok(())
                })
                .err()
                .map(|error| tool_types::ToolResult::failed_before_start(tool_request, error, None))
            }
            Ok(()) if invocation.effective.name == tool_types::ToolName::ApplyPatch => {
                let prepare = || -> Result<_, String> {
                    if approval_already_resolved {
                        return Err("the prepared patch is no longer available; submit the patch again for approval".into());
                    }
                    let patch =
                        deepanvil_tools::apply_patch::prepare(&invocation.effective, cwd, || {
                            cancel.is_cancelled()
                        })
                        .map_err(|error| format!("patch preflight failed: {error}"))?;
                    if !matches!(
                        config.history_mode,
                        deepanvil_core::config::HistoryMode::Disabled
                    ) {
                        crate::rewind::validate_patch_paths(&patch)?;
                    }
                    Ok(patch)
                };
                match prepare() {
                    Ok(patch) => {
                        invocation.effective.target =
                            Some(patch.approval_targets().collect::<Vec<_>>().join(", "));
                        prepared_patch = Some(std::sync::Arc::new(patch));
                        None
                    }
                    Err(error) => Some(tool_types::ToolResult::failed_before_start(
                        tool_request,
                        error,
                        None,
                    )),
                }
            }
            Ok(()) => None,
        };
        let event_request = tool_types::ToolRequest {
            target: invocation.effective.target.clone(),
            ..tool_request.clone()
        };
        if let Some(result) = failure {
            let mut event_error = None;
            if emit_deltas {
                retain_first_io_error(
                    &mut event_error,
                    emit_tool_call_requested(
                        events,
                        sink,
                        &event_request,
                        Some(mcp_registry),
                        config,
                    ),
                );
            }
            retain_first_io_error(
                &mut event_error,
                publish_tool_call_completed(
                    events,
                    sink,
                    tool_request,
                    &result,
                    emit_deltas,
                    provider_response_ingress,
                ),
            );
            return Ok(ToolExecutionCompletion::from_pair_with_event_error(
                (RunStatus::Failed, result),
                event_error,
            ));
        }

        // What a bash call does that cannot be undone, and the files it
        // deletes inside the workspace, checked before it is approved.
        let shell_check = crate::irreversible_command::check_shell_call(
            config,
            cwd,
            &invocation.effective,
            rewind_turn
                .as_deref()
                .map(crate::rewind::RewindTurn::root)
                .as_deref(),
        )
        .unwrap_or_default();

        let approval_bound_request = if approval_already_resolved {
            Some(invocation.effective.clone())
        } else {
            approval_request_for_invocation(&invocation)
                .filter(|approval| {
                    agent_common::requires_approval(approval.action)
                        || mcp_definition_change(Some(mcp_registry), &invocation).is_some()
                })
                .map(|_| invocation.effective.clone())
        };

        if !approval_already_resolved {
            let approval_execution = self.handle_approval(ToolApprovalGateContext {
                config,
                cwd,
                events,
                sink,
                tool_request,
                invocation: &invocation,
                prepared_patch: prepared_patch.as_deref(),
                turn_store: extension_stores.map(|stores| stores.turn_store()),
                policy,
                permission_overlay,
                approval_handler,
                mcp_registry: Some(mcp_registry),
                cancel,
                emit_deltas,
                provider_response_ingress,
                irreversible: &shell_check.irreversible,
            });
            match (approval_execution.outcome, approval_execution.event_error) {
                (Some(outcome), event_error) => {
                    return Ok(ToolExecutionCompletion::from_pair_with_event_error(
                        outcome,
                        event_error,
                    ));
                }
                (None, Some(error)) => {
                    let result = tool_types::ToolResult::failed_before_start(
                        tool_request,
                        format!(
                            "tool dispatch stopped because approval event delivery failed: {error}"
                        ),
                        None,
                    );
                    let mut event_error = Some(error);
                    if emit_deltas {
                        retain_first_io_error(
                            &mut event_error,
                            emit_tool_call_requested(
                                events,
                                sink,
                                &event_request,
                                Some(mcp_registry),
                                config,
                            ),
                        );
                    }
                    retain_first_io_error(
                        &mut event_error,
                        publish_tool_call_completed(
                            events,
                            sink,
                            tool_request,
                            &result,
                            emit_deltas,
                            provider_response_ingress,
                        ),
                    );
                    return Ok(ToolExecutionCompletion::from_pair_with_event_error(
                        (RunStatus::Failed, result),
                        event_error,
                    ));
                }
                (None, None) => {}
            }
        }

        if emit_deltas {
            let mut event_error = None;
            retain_first_io_error(
                &mut event_error,
                emit_tool_call_requested(events, sink, &event_request, Some(mcp_registry), config),
            );
            if event_error.is_some() {
                let result = tool_types::ToolResult::failed_before_start(
                    tool_request,
                    format!(
                        "tool dispatch stopped because its requested event could not be delivered: {}",
                        event_error.as_ref().expect("requested event error")
                    ),
                    None,
                );
                retain_first_io_error(
                    &mut event_error,
                    publish_tool_call_completed(
                        events,
                        sink,
                        tool_request,
                        &result,
                        emit_deltas,
                        provider_response_ingress,
                    ),
                );
                return Ok(ToolExecutionCompletion::from_pair_with_event_error(
                    (RunStatus::Failed, result),
                    event_error,
                ));
            }
        }
        if let Some(commit_started) = before_dispatch.as_mut() {
            commit_started(tool_request)?;
        }
        let cwd_display = cwd.display().to_string();
        let hook_execution = self.apply_pre_tool_hook(
            config,
            events,
            sink,
            tool_request,
            invocation,
            hooks,
            &cwd_display,
            mcp_registry,
            emit_deltas,
            provider_response_ingress,
            Some(cancel),
        );
        let mut invocation = match hook_execution.outcome {
            Ok(invocation) => invocation,
            Err(outcome) => {
                return Ok(ToolExecutionCompletion::from_pair_with_event_error(
                    outcome,
                    hook_execution.event_error,
                ));
            }
        };
        if prepared_patch.is_some()
            && invocation.effective.name == tool_types::ToolName::ApplyPatch
            && approval_bound_request.as_ref().is_some_and(|approved| {
                approved.raw_arguments == invocation.effective.raw_arguments
            })
        {
            invocation.effective.target = approval_bound_request
                .as_ref()
                .and_then(|approved| approved.target.clone());
        }
        if approval_bound_request.as_ref().is_some_and(|approved| {
            approved.id != invocation.effective.id
                || approved.name.as_str() != invocation.effective.name.as_str()
                || approved.action != invocation.effective.action
                || approved.target != invocation.effective.target
                || approved.raw_arguments != invocation.effective.raw_arguments
        }) {
            let result = tool_types::ToolResult::failed_before_start(
                tool_request,
                "pre-tool hook changed an approval-relevant request after its authority was evaluated",
                None,
            );
            let mut event_error = hook_execution.event_error;
            retain_first_io_error(
                &mut event_error,
                publish_tool_call_completed(
                    events,
                    sink,
                    tool_request,
                    &result,
                    emit_deltas,
                    provider_response_ingress,
                ),
            );
            return Ok(ToolExecutionCompletion::from_pair_with_event_error(
                (RunStatus::Failed, result),
                event_error,
            ));
        }
        let execution_request = &invocation.effective;
        let patch_capture = match (rewind_turn.as_deref(), prepared_patch.as_deref()) {
            (Some(turn), Some(patch)) => match turn.prepare_patch_capture(patch) {
                Ok(capture) => Some(capture),
                Err(error) => {
                    let result = tool_types::ToolResult::failed_before_start(
                        execution_request,
                        format!("could not capture patch for rewind: {error}"),
                        None,
                    );
                    let event_error = publish_tool_call_completed(
                        events,
                        sink,
                        execution_request,
                        &result,
                        emit_deltas,
                        provider_response_ingress,
                    )
                    .err();
                    return Ok(ToolExecutionCompletion::from_pair_with_event_error(
                        (RunStatus::Failed, result),
                        event_error,
                    ));
                }
            },
            _ => None,
        };
        // An approved deletion inside the workspace: keep a copy of what it
        // removes in this turn's checkpoint first.
        if let (Some(turn), Some(copy)) = (rewind_turn.as_deref(), &shell_check.deletion_copy)
            && let Err(error) = turn.keep_deletion_copy(copy)
        {
            let result = tool_types::ToolResult::failed_before_start(
                execution_request,
                format!("could not keep a copy of the deleted files for rewind: {error}"),
                None,
            );
            let event_error = publish_tool_call_completed(
                events,
                sink,
                execution_request,
                &result,
                emit_deltas,
                provider_response_ingress,
            )
            .err();
            return Ok(ToolExecutionCompletion::from_pair_with_event_error(
                (RunStatus::Failed, result),
                event_error,
            ));
        }
        if let (Some(registry), Some(extension_stores)) = (extension_registry, extension_stores) {
            registry.on_tool_start(ToolStartInput {
                thread_store: extension_stores.thread_store(),
                turn_store: extension_stores.turn_store(),
                tool_name: execution_request.name.as_str(),
                call_id: &execution_request.id,
            });
        }
        // Capture file pre-images before dispatch. The turn records capture
        // failures as limitations while the tool continues.
        if prepared_patch.is_none()
            && let Some(turn) = rewind_turn.as_deref()
        {
            turn.capture_pre_image(cwd, execution_request);
        }
        let mut dispatch_event_error = None;
        let dispatch = match RuntimeToolRouter::new(&mut self.runtime).dispatch(
            RuntimeToolInvocationContext {
                schedule_approval: approval_handler.map(|handler| (tool_request, handler)),
                config,
                cwd,
                events,
                sink,
                execution_request,
                parent_conversation,
                prepared_patch,
                goal_mode,
                headless,
                subagent_depth,
                instructions,
                memory,
                mcp_registry,
                hooks,
                emit_deltas,
                cost_tracker,
                cancel,
                steer_handle,
                task_registry,
                background_workflows,
                workflow_ipc,
                permission_overlay,
                permission_handler,
                permission_handler_owned,
                user_input_handler,
                mcp_elicitation_handler,
                extension_stores,
                goal_runtime,
                goal_turn,
                event_error: &mut dispatch_event_error,
                subagent_child_executor,
                workflow_child_executor,
                workflow_lifecycle_ingress,
                tool_output_ingress: provider_response_ingress,
                wait_for_background_workflows,
                root_task_id,
                task_id,
                child_budget,
            },
        ) {
            Ok(output) => output,
            Err(error) => RuntimeToolDispatchOutput {
                result: tool_types::ToolResult::indeterminate(
                    execution_request,
                    format!(
                        "Tool invocation outcome is indeterminate after an execution I/O error: {error}. Inspect external state before retrying."
                    ),
                ),
                disposition: RuntimeToolTurnDisposition::ContinueModel,
                status: None,
                child_budget_usage: None,
            },
        };
        let result = dispatch.result;
        if let (Some(turn), Some(capture)) = (rewind_turn.as_deref(), patch_capture) {
            turn.record_patch_effects(capture, &result.file_effects);
        }
        let write_applied = match execution_request.name {
            tool_types::ToolName::Edit | tool_types::ToolName::WriteFile => {
                result.kind == tool_types::ToolResultKind::Success
            }
            tool_types::ToolName::ApplyPatch => !result.file_effects.is_empty(),
            _ => false,
        };
        if write_applied
            && let Some(task_id) = root_task_id
            && let Err(error) = task_registry.record_applied_write(task_id)
        {
            retain_first_io_error(&mut dispatch_event_error, Err(io::Error::other(error)));
        }
        let status = dispatch.status;
        // The subagent child's budget receipt rides to the turn settlement
        // point so the parent operation merges exactly what the child spent.
        let child_budget_usage = dispatch.child_budget_usage;
        if let (Some(registry), Some(extension_stores)) = (extension_registry, extension_stores) {
            registry.on_tool_finish(ToolFinishInput {
                thread_store: extension_stores.thread_store(),
                turn_store: extension_stores.turn_store(),
                tool_name: execution_request.name.as_str(),
                call_id: &execution_request.id,
                outcome: tool_call_outcome_for_result(&result),
            });
        }
        let mut completion = self.finish_tool_result(
            events,
            sink,
            execution_request,
            &result,
            hooks,
            &cwd_display,
            emit_deltas,
            provider_response_ingress,
            Some(cancel),
            child_budget_usage,
            run_post_hook_without_deltas,
        );
        if !completion
            .event_error
            .as_ref()
            .is_some_and(is_semantic_commit_failure)
            && dispatch_event_error.is_some()
        {
            completion.event_error = dispatch_event_error;
        }
        completion.disposition = dispatch.disposition;
        if let Some(status) = status {
            completion.status = status;
        }
        Ok(completion)
    }

    pub(crate) fn handle_approval<W: io::Write>(
        &mut self,
        context: ToolApprovalGateContext<'_, W>,
    ) -> ApprovalGateExecution {
        let ToolApprovalGateContext {
            config,
            cwd,
            events,
            sink,
            tool_request,
            invocation,
            prepared_patch,
            turn_store,
            policy,
            permission_overlay,
            approval_handler,
            mcp_registry,
            cancel,
            emit_deltas,
            provider_response_ingress,
            irreversible,
        } = context;

        let event_request = tool_types::ToolRequest {
            action: invocation.action.unwrap_or(invocation.effective.action),
            target: invocation.effective.target.clone(),
            ..tool_request.clone()
        };

        // A deny rule holds for a call the mode is not asked about, a read
        // included: the call is denied as a bash call a rule denies is.
        if let Some(approval) = approval_request_for_invocation(invocation)
            && !crate::deny_rules::gate_asks_the_policy(&invocation.effective.name, approval.action)
            && mcp_definition_change(mcp_registry, invocation).is_none()
            && let Some(resolution) = crate::deny_rules::deny_rule_refusal(
                policy,
                config,
                cwd,
                &approval,
                &invocation.effective,
            )
        {
            let mut event_error = None;
            if emit_deltas {
                retain_first_io_error(
                    &mut event_error,
                    sink.emit(events.approval_requested(&approval)),
                );
                retain_first_io_error(
                    &mut event_error,
                    sink.emit(events.approval_resolved(&resolution)),
                );
            }
            let result = tool_types::ToolResult::denied(&invocation.effective, resolution.reason);
            return finish_approval_gate_terminal(
                events,
                sink,
                &event_request,
                emit_deltas,
                provider_response_ingress,
                event_error,
                RunStatus::ApprovalRequired,
                result,
            );
        }
        if tool_request.name == tool_types::ToolName::RequestPermissions
            || invocation.effective.name == tool_types::ToolName::Schedule
        {
            return ApprovalGateExecution::default();
        }

        if let Some(parked) = permission_overlay.preapproved_kind_of(&invocation.effective.id)
            && !parked_call_is_still_the_call_allowed(
                mcp_registry,
                invocation.effective.name.as_str(),
                parked,
            )
        {
            permission_overlay.withhold_preapproval();
        }
        let mut definition_change = mcp_definition_change(mcp_registry, invocation);
        if let Some(mut approval) = approval_request_for_invocation(invocation)
            && (agent_common::requires_approval(approval.action) || definition_change.is_some())
        {
            let described = approval.description.clone();
            if let Some(change) = &definition_change {
                show_mcp_definition_change(&mut approval, &described, change);
            }
            let targets: Vec<_> = prepared_patch
                .into_iter()
