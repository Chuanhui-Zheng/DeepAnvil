use super::hub::{
    AcpReadTextFileDispatchReceiver, AcpReadTextFileSettlement, AcpTerminalCleanupDispatchReceiver,
    AcpTerminalCleanupSettlement, AcpTerminalCreateDispatchReceiver, AcpTerminalCreateSettlement,
    AcpTerminalObservationDispatchReceiver, AcpTerminalObservationSettlement,
    AcpWriteTextFileDispatchReceiver, AcpWriteTextFileSettlement, SurfaceHub,
    SurfaceSubscriptionReceiver,
};
use super::identity::{
    BootstrapCredentialRevision, CanonicalPath, CanonicalUri, CapabilityRevision, CommitClass,
    ContextRevision, DisplayText, DurableRevision, DurationMillis, GoalCatalogRevision,
    GoalObjectiveRevision, GoalOwnerEpoch, GoalRevision, HostIncarnation, HostLifecycleRevision,
    HostRevisionWitness, InputCatalogRevision, InteractionRevision, McpCatalogRevision,
    MemoryRevision, NonEmptySet, NonEmptyText, NonEmptyVec, OpaqueToken,
    OptionalProcessLocalCancel, PinnedContextRevision, PlanRevision, PolicyEpoch,
    ProjectRootMemoryRevision, ResponseRouteEpoch, Rfc3339Timestamp, SequenceNumber,
    SessionCatalogRevision, SessionMetadataRevision, Set, SettingsRevision, Sha256Digest,
    SurfaceAdmissionLeaseId, SurfaceAttachmentGrant, SurfaceAttachmentId, SurfaceAttachmentRole,
    SurfaceBackgroundFence, SurfaceBoundCaller, SurfaceCapability, SurfaceCapabilityCallId,
    SurfaceCatalogEntryId, SurfaceCommitId, SurfaceConnectionId, SurfaceCursor, SurfaceEventId,
    SurfaceFinalizeIntentId, SurfaceGenerationId, SurfaceGoalFence, SurfaceGoalId,
    SurfaceHostBoundCaller, SurfaceIncarnation, SurfaceInteractionId, SurfaceItemId,
    SurfaceOperationFence, SurfaceOperationId, SurfaceRequestId, SurfaceResponseGrantToken,
    SurfaceResponseId, SurfaceResponseToken, SurfaceScope, SurfaceSettlementId, SurfaceTaskFence,
    SurfaceTaskId, SurfaceThreadId, SurfaceUnavailableReason, SurfaceValueError,
    SurfaceWorkflowFence, SurfaceWorkflowRunId, TaskRevision, ThreadOwnerEpoch, TrustRevision,
    UnixMillis, UsageRevision, UuidV7, WorkflowCatalogRevision, WorkflowRevision,
    ZeroizingProcessLocalSecret,
};
use super::interaction::{
    BoundInteractionResponse, BrokerInteractionAnswerPolicy, InteractionPatch,
    SurfaceClientInteractionAnswer, SurfaceDataValue, SurfaceInteractionKind,
    SurfaceInteractionResolutionReceipt, SurfaceInteractionView,
};
use super::operation::{
    FinalizationStartedAtCursor, GenerationPhase, InterruptSettlement, LastUserTurn, LegacyTurnId,
    OperationFinalizationCause, OperationKind, OperationPhase, OperationRecord,
    OperationRequestIntent, OperationTerminal, Replayability, ReservationLease,
    RuntimeSettingsPatch, SurfaceActivePermissionProfile, SurfaceAdditionalWorkingDirectory,
    SurfaceApprovalMode, SurfaceInputBindingKind, SurfaceInputRequest, SurfaceNetworkPermissions,
    SurfacePermissionRuleSet, SurfaceRuntimeSettings,
};
use super::projection::{
    AssistantPatch, FirstOperationCompletionPolicy, GoalPatchEnvelope, ItemPatch, McpCatalogPatch,
    OperationPatch, PinnedContextPatch, SessionPatch, SettingsPatch, SubagentPatch,
    SurfaceAssistantStream, SurfaceBackgroundOperation, SurfaceContextSnapshot, SurfaceFactFamily,
    SurfaceGoal, SurfaceGoalStoreReceipt, SurfaceItem, SurfaceMcpCatalogSnapshot,
    SurfaceMcpResource, SurfaceMcpResourceTemplate, SurfaceMcpServerStatus, SurfaceMcpTool,
    SurfacePinnedContextEntry, SurfacePinnedContextSnapshot, SurfacePlanSnapshot,
    SurfaceSessionHealth, SurfaceSettingsSnapshot, SurfaceSubagent, SurfaceTask,
    SurfaceThreadSnapshot, SurfaceToolView, SurfaceUsageSnapshot, SurfaceWorkflow, TaskPatch,
    ThreadPersistence, ToolInvocationStarted, ToolPatch, ToolTerminalSource, WorkflowPatch,
};
use super::reducer::canonical_replayability_digest;
use deepanvil_core::budget::BudgetUsage;
use deepanvil_core::conversation::ImageInput;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

pub const SURFACE_COMMIT_BATCH_EVENT_LIMIT: u64 = 1_024;
pub const SURFACE_COMMIT_BATCH_BYTE_LIMIT: u64 = 8_388_608;
pub const SURFACE_RETAINED_EVENT_LIMIT: u64 = 8_192;
pub const SURFACE_RETAINED_BYTE_LIMIT: u64 = 33_554_432;
pub const SURFACE_SUBSCRIBER_EVENT_LIMIT: u64 = 1_024;
pub const SURFACE_SUBSCRIBER_BYTE_LIMIT: u64 = 8_388_608;
pub const ACP_MAX_INBOUND_LINE_BYTES: u64 = 8_388_608;
pub const ACP_MAX_OUTBOUND_FRAME_BYTES: u64 = 8_388_608;
pub const ACP_INGRESS_MESSAGE_LIMIT: u64 = 64;
pub const ACP_INGRESS_BYTE_LIMIT: u64 = 16_777_216;
pub const ACP_OUTGOING_MESSAGE_LIMIT: u64 = 256;
pub const ACP_OUTGOING_BYTE_LIMIT: u64 = 33_554_432;
pub const ACP_LOAD_GATE_MESSAGE_LIMIT: u64 = 4_096;
pub const ACP_LOAD_GATE_BYTE_LIMIT: u64 = 67_108_864;
pub const ACP_PROMPT_GATE_MESSAGE_LIMIT: u64 = 1_024;
pub const ACP_PROMPT_GATE_BYTE_LIMIT: u64 = 16_777_216;
pub const ACP_WRITE_FLUSH_DEADLINE_MS: u64 = 30_000;
pub const ACP_REVERSE_REQUEST_DEADLINE_MS: u64 = 120_000;
pub const ACP_CAPABILITY_CALL_DEADLINE_MS: u64 = 60_000;
pub const ACP_CAPABILITY_RESULT_CANONICAL_BYTE_LIMIT: u64 = 4_194_304;
pub const ACP_TERMINAL_KILL_DEADLINE_MS: u64 = 10_000;
pub const ACP_TERMINAL_RELEASE_DEADLINE_MS: u64 = 10_000;
pub const ACP_SUPERVISOR_JOIN_DEADLINE_MS: u64 = 5_000;
pub const ACP_TOMBSTONE_TTL_MS: u64 = 300_000;
pub const ACP_TOMBSTONE_LIMIT: u64 = 4_096;
pub const JSONL_REQUEST_TOMBSTONE_TTL_MS: u64 = 300_000;
pub const JSONL_REQUEST_TOMBSTONE_LIMIT: u64 = 4_096;
pub const JSONL_LIVE_REQUEST_LIMIT: u64 = 1_024;
pub const JSONL_REPAIR_AUTHORITY_LIMIT: u64 = 1_024;
pub const JSONL_COMMITTED_REPAIR_DRAIN_DEADLINE_MS: u64 = 5_000;
pub const JSONL_SUPERVISOR_JOIN_DEADLINE_MS: u64 = 5_000;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AcpStandardCapabilitySet {
    pub session_usage: bool,
    pub session_model: bool,
    pub session_modes: bool,
    pub session_info: bool,
    pub file_read: bool,
    pub file_write: bool,
    pub terminal: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AcpAttachmentCapabilityProfile {
    pub(crate) revision: CapabilityRevision,
    pub(crate) standard: AcpStandardCapabilitySet,
}

#[derive(Clone, PartialEq)]
pub enum SurfaceEvent {
    Operation(OperationPatch),
    Item(ItemPatch),
    Assistant(AssistantPatch),
    Tool(ToolPatch),
    Plan(SurfacePlanSnapshot),
    Usage(SurfaceUsageSnapshot),
    Context(SurfaceContextSnapshot),
    Interaction(InteractionPatch),
    Task(TaskPatch),
    Workflow(WorkflowPatch),
    Subagent(SubagentPatch),
    Goal(GoalPatchEnvelope),
    Settings(SettingsPatch),
    McpCatalog(McpCatalogPatch),
    PinnedContext(PinnedContextPatch),
    Session(SessionPatch),
}

#[derive(Clone, PartialEq)]
pub struct SurfaceEventEnvelope {
    pub ordinal: u32,
    pub event_id: SurfaceEventId,
    pub commit_class: CommitClass,
    pub scope: SurfaceScope,
    pub event: SurfaceEvent,
}

#[derive(Clone, PartialEq)]
pub struct SurfaceCommitBatch {
    pub cursor_before: SurfaceCursor,
    pub cursor_after: SurfaceCursor,
    pub commit_class: CommitClass,
    pub event_count: u32,
    pub batch_digest: Sha256Digest,
    pub events: NonEmptyVec<SurfaceEventEnvelope>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SurfaceCommitBatchPreflightResult {
    Ready {
        event_count: u32,
        canonical_encoded_bytes: u64,
        batch_digest: Sha256Digest,
    },
    Rejected {
        code: SurfaceCommitBatchPreflightErrorCode,
        observed_event_count: u64,
        observed_canonical_encoded_bytes: u64,
        event_limit: u64,
        byte_limit: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SurfaceCommitBatchPreflightErrorCode {
    CommitBatchTooLarge,
}

#[derive(Clone, PartialEq)]
pub struct SurfaceSnapshot {
    pub cursor: SurfaceCursor,
    pub thread: SurfaceThreadSnapshot,
    pub foreground_operation: Option<OperationRecord>,
    pub queued_operations: Vec<OperationRecord>,
    pub background_operations: Vec<SurfaceBackgroundOperation>,
    pub operation_history: Vec<OperationRecord>,
    pub items: Vec<SurfaceItem>,
    /// Main-ledger event positions keyed by `item:<id>`, `start:<subagent-id>`,
    /// or `end:<subagent-id>`. Items emitted by one response share its position.
    pub transcript_positions: Arc<BTreeMap<String, SequenceNumber>>,
    /// Items committed by a text-only response while its main-session task
    /// was in the background. Reconstructed from the response's event scope.
    pub background_reply_items: Arc<BTreeSet<SurfaceItemId>>,
    pub assistant_streams: Vec<SurfaceAssistantStream>,
    pub tools: Vec<SurfaceToolView>,
    pub plan: SurfacePlanSnapshot,
    pub usage: SurfaceUsageSnapshot,
    pub context: SurfaceContextSnapshot,
    pub interactions: Vec<SurfaceInteractionView>,
    pub tasks: Vec<SurfaceTask>,
    pub workflows: Vec<SurfaceWorkflow>,
    pub subagents: Vec<SurfaceSubagent>,
    pub goal: Option<SurfaceGoal>,
    pub settings: SurfaceSettingsSnapshot,
    pub mcp_catalog: SurfaceMcpCatalogSnapshot,
    pub pinned_context: SurfacePinnedContextSnapshot,
    pub session_health: SurfaceSessionHealth,
}

impl SurfaceSnapshot {
    pub fn recoverable_user_operation(&self) -> Option<SurfaceRecoverableOperation> {
        let operation = self.foreground_operation.as_ref()?;
        if !matches!(operation.phase, OperationPhase::Suspended { .. })
            || operation.pending_control.is_some()
            || operation.finalization.is_some()
            || operation.terminal.is_some()
            || !matches!(
                operation.intent.kind,
                OperationKind::UserTurn | OperationKind::GoalRun { .. }
            )
        {
            return None;
        }
        let generation = operation.generations.last()?;
        if generation.phase != GenerationPhase::Stopped {
            return None;
        }
        let resume_source = match &generation.replayability {
            Replayability::Replayable { .. } => ResumeSourceWitness::DurableReplay {
                replayability_digest: canonical_replayability_digest(&generation.replayability),
            },
            Replayability::NonReplayable { .. } => return None,
        };
        Some(SurfaceRecoverableOperation {
            operation_id: operation.operation_id.clone(),
            expected_last_generation: generation.fence.generation_id,
            resume_source,
        })
    }
}

#[derive(Clone, PartialEq)]
pub struct SnapshotAtCursor {
    pub snapshot: Arc<SurfaceSnapshot>,
    pub cursor: SurfaceCursor,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SurfaceAttachmentCapabilities {
    pub grant: SurfaceAttachmentGrant,
    pub interaction_kinds: Set<SurfaceInteractionKind>,
    pub acp_capability_revision: Option<CapabilityRevision>,
}

#[allow(dead_code)]
#[derive(Clone, Eq, PartialEq)]
pub struct SurfaceAttachAuthority {
    host_incarnation: HostIncarnation,
    thread_id: SurfaceThreadId,
    role: SurfaceAttachmentRole,
    maximum_capabilities: NonEmptySet<SurfaceCapability>,
    required_capabilities: NonEmptySet<SurfaceCapability>,
    maximum_interaction_kinds: Set<SurfaceInteractionKind>,
    connection_id: Option<SurfaceConnectionId>,
}

#[allow(dead_code)]
impl SurfaceAttachAuthority {
    pub(crate) fn new(
        host_incarnation: HostIncarnation,
        thread_id: SurfaceThreadId,
        role: SurfaceAttachmentRole,
        maximum_capabilities: NonEmptySet<SurfaceCapability>,
        required_capabilities: NonEmptySet<SurfaceCapability>,
        maximum_interaction_kinds: Set<SurfaceInteractionKind>,
    ) -> Self {
        Self {
            host_incarnation,
            thread_id,
            role,
            maximum_capabilities,
            required_capabilities,
            maximum_interaction_kinds,
            connection_id: None,
        }
    }

    pub(crate) fn host_incarnation(&self) -> &HostIncarnation {
        &self.host_incarnation
    }

    pub(crate) fn thread_id(&self) -> &SurfaceThreadId {
        &self.thread_id
    }

    pub(crate) fn role(&self) -> SurfaceAttachmentRole {
        self.role
    }

    pub(crate) fn maximum_capabilities(&self) -> &NonEmptySet<SurfaceCapability> {
        &self.maximum_capabilities
    }

    pub(crate) fn required_capabilities(&self) -> &NonEmptySet<SurfaceCapability> {
        &self.required_capabilities
    }

    pub(crate) fn maximum_interaction_kinds(&self) -> &Set<SurfaceInteractionKind> {
        &self.maximum_interaction_kinds
    }

    pub(crate) fn connection_id(&self) -> Option<&SurfaceConnectionId> {
        self.connection_id.as_ref()
    }

    pub(crate) fn with_connection_id(mut self, connection_id: SurfaceConnectionId) -> Self {
        self.connection_id = Some(connection_id);
        self
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttachDeniedReason {
    RoleMismatch,
    MissingRequiredCapability,
}

#[allow(dead_code)]
#[derive(Clone)]
pub struct SurfaceSubscriptionHandle(Arc<SurfaceSubscriptionLease>);

struct SurfaceSubscriptionLease {
    attachment_id: SurfaceAttachmentId,
    reclaim: Box<dyn Fn(&SurfaceAttachmentId) + Send + Sync>,
}

impl Drop for SurfaceSubscriptionLease {
    fn drop(&mut self) {
        (self.reclaim)(&self.attachment_id);
    }
}

#[allow(dead_code)]
impl SurfaceSubscriptionHandle {
    pub(crate) fn new(
        attachment_id: SurfaceAttachmentId,
        reclaim: impl Fn(&SurfaceAttachmentId) + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(SurfaceSubscriptionLease {
            attachment_id,
            reclaim: Box::new(reclaim),
        }))
    }

    pub(crate) fn attachment_id(&self) -> &SurfaceAttachmentId {
        &self.0.attachment_id
    }
}

#[allow(dead_code)]
#[derive(Clone)]
pub struct RuntimeSurfaceClientHandle {
    attachment_id: SurfaceAttachmentId,
    thread_id: SurfaceThreadId,
    host_incarnation: HostIncarnation,
    capabilities: SurfaceAttachmentGrant,
    connection_id: Option<SurfaceConnectionId>,
    hub_scope: Arc<()>,
    detached_receipt: Arc<Mutex<Option<DetachRevocationReceipt>>>,
    dispatcher: Option<Arc<dyn RuntimeSurfaceCommandDispatcher>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SurfaceClientCommandError {
    RuntimeUnavailable,
    Unauthorized,
}

pub(crate) trait RuntimeSurfaceCommandDispatcher: Send + Sync {
    fn notify_interaction_capability_changed(&self);

    fn prompt_queue(
        &self,
        client: RuntimeSurfaceClientHandle,
        action: crate::prompt_queue::PromptQueueAction,
    ) -> Result<
        crate::prompt_queue::PromptQueueSnapshot,
        crate::prompt_queue::PromptQueueMutationError,
    >;

    fn claim_acp_read_text_file_write(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError>;

    fn mark_acp_read_text_file_written(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError>;

    fn settle_acp_read_text_file(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
        settlement: AcpReadTextFileSettlement,
    ) -> Result<(), SurfaceClientCommandError>;

    fn permit_acp_write_text_file_delivery(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError>;

    fn mark_acp_write_text_file_written(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError>;

    fn settle_acp_write_text_file(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
        settlement: AcpWriteTextFileSettlement,
    ) -> Result<(), SurfaceClientCommandError>;

    fn permit_acp_terminal_create_delivery(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError>;

    fn mark_acp_terminal_create_written(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError>;

    fn settle_acp_terminal_create(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
        settlement: AcpTerminalCreateSettlement,
    ) -> Result<(), SurfaceClientCommandError>;

    fn claim_acp_terminal_observation_write(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError>;

    fn mark_acp_terminal_observation_written(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError>;

    fn settle_acp_terminal_observation(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
        settlement: AcpTerminalObservationSettlement,
    ) -> Result<(), SurfaceClientCommandError>;

    fn mark_acp_terminal_cleanup_written(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError>;

    fn settle_acp_terminal_cleanup(
        &self,
        client: RuntimeSurfaceClientHandle,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
        settlement: AcpTerminalCleanupSettlement,
    ) -> Result<(), SurfaceClientCommandError>;

    fn detach(&self, client: RuntimeSurfaceClientHandle, request: DetachRequest) -> DetachResult;

    fn reserve_operation(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        intent: OperationRequestIntent,
    ) -> Result<MutationReply<ReservedOperationOutput>, SurfaceClientCommandError>;

    fn admit_reserved(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        operation_id: SurfaceOperationId,
        admission_lease_id: SurfaceAdmissionLeaseId,
    ) -> Result<MutationReply<AdmissionOutput>, SurfaceClientCommandError>;

    fn admit_reserved_with_output(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        operation_id: SurfaceOperationId,
        admission_lease_id: SurfaceAdmissionLeaseId,
        writer: Box<dyn crate::runtime_host::HostedOperationWriter>,
    ) -> Result<MutationReply<AdmissionOutput>, SurfaceClientCommandError>;

    fn cancel_operation(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        operation_id: SurfaceOperationId,
    ) -> Result<MutationReply<CancelOperationOutput>, SurfaceClientCommandError>;

    fn cancel_acp_prompt_binding(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        session_id: NonEmptyText,
        inbound_seq: SequenceNumber,
    ) -> Result<CancelSessionCurrentResult, SurfaceClientCommandError>;

    fn transfer_background(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        target: BackgroundTarget,
    ) -> Result<MutationReply<TransferBackgroundOutput>, SurfaceClientCommandError>;

    fn pause_goal_operation(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        goal_fence: SurfaceGoalFence,
    ) -> Result<MutationReply<PauseGoalOutput>, SurfaceClientCommandError>;

    fn resume_operation(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        operation_id: SurfaceOperationId,
        expected_last_generation: SurfaceGenerationId,
        resume_source: ResumeSourceWitness,
    ) -> Result<MutationReply<ResumeOperationOutput>, SurfaceClientCommandError>;

    fn wait_operation_terminal_with_cancel(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        operation_id: SurfaceOperationId,
        caller_cancel: OptionalProcessLocalCancel,
    ) -> Result<WaitOperationTerminalResult, SurfaceClientCommandError>;

    fn manual_compact(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        expected_context_revision: ContextRevision,
    ) -> Result<MutationReply<MaintenanceOperationOutput>, SurfaceClientCommandError>;

    fn update_settings(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        expected_thread_revision: SettingsRevision,
        patch: NonEmptyVec<RuntimeSettingsPatch>,
    ) -> Result<MutationReply<SettingsMutationOutput>, SurfaceClientCommandError>;

    fn update_session_metadata(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        precondition: SessionMetadataPrecondition,
        patch: SessionMetadataPatch,
    ) -> Result<MutationReply<()>, SurfaceClientCommandError>;

    fn pinned_context_mutation(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        action: PinnedContextAction,
    ) -> Result<MutationReply<PinnedContextMutationOutput>, SurfaceClientCommandError>;

    fn goal_mutation(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        action: GoalMutationAction,
    ) -> Result<MutationReply<GoalMutationOutput>, SurfaceClientCommandError>;

    fn workflow_control(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        action: WorkflowControlAction,
    ) -> Result<MutationReply<WorkflowControlOutput>, SurfaceClientCommandError>;

    fn task_control(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        action: TaskControlAction,
    ) -> Result<MutationReply<TaskControlOutput>, SurfaceClientCommandError>;

    fn read_task_transcript(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        task_id: SurfaceTaskId,
        expected_revision: TaskRevision,
    ) -> Result<SurfaceReadResult<TaskTranscriptSnapshot>, SurfaceClientCommandError>;

    fn mcp_server_control(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        server: NonEmptyText,
        action: SurfaceMcpServerAction,
    ) -> Result<SurfaceMcpServerStatus, SurfaceClientCommandError>;

    fn expand_mcp_prompt(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        server: NonEmptyText,
        prompt: NonEmptyText,
        arguments: Vec<(String, String)>,
    ) -> Result<Result<SurfaceMcpPromptExpansion, DisplayText>, SurfaceClientCommandError>;

    fn respond_interaction_by_id(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        interaction_id: SurfaceInteractionId,
        answer: SurfaceClientInteractionAnswer,
    ) -> Result<MutationReply<RespondInteractionOutput>, SurfaceClientCommandError>;

    fn respond_interaction_by_id_with_policy(
        &self,
        client: RuntimeSurfaceClientHandle,
        request_id: SurfaceRequestId,
        interaction_id: SurfaceInteractionId,
        answer: SurfaceClientInteractionAnswer,
        policy: BrokerInteractionAnswerPolicy,
    ) -> Result<MutationReply<RespondInteractionOutput>, SurfaceClientCommandError>;

    fn retry_finalization(
        &self,
        client: RuntimeSurfaceClientHandle,
        token: RetryFinalizationToken,
    ) -> Result<MutationReply<OperationTerminalAtCursor>, SurfaceClientCommandError>;
}

#[allow(dead_code)]
impl RuntimeSurfaceClientHandle {
    pub fn prompt_queue(
        &self,
        action: crate::prompt_queue::PromptQueueAction,
    ) -> Result<
        crate::prompt_queue::PromptQueueSnapshot,
        crate::prompt_queue::PromptQueueMutationError,
    > {
        self.dispatcher
            .as_ref()
            .ok_or(crate::prompt_queue::PromptQueueMutationError::RuntimeUnavailable)?
            .prompt_queue(self.clone(), action)
    }

    pub(crate) fn claim_acp_read_text_file_write(
        &self,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError> {
        self.dispatcher
            .as_ref()
            .ok_or(SurfaceClientCommandError::RuntimeUnavailable)?
            .claim_acp_read_text_file_write(self.clone(), call_id, capability_revision)
    }

    pub(crate) fn new(
        attachment_id: SurfaceAttachmentId,
        thread_id: SurfaceThreadId,
        host_incarnation: HostIncarnation,
        capabilities: SurfaceAttachmentGrant,
        connection_id: Option<SurfaceConnectionId>,
        hub_scope: Arc<()>,
    ) -> Self {
        Self {
            attachment_id,
            thread_id,
            host_incarnation,
            capabilities,
            connection_id,
            hub_scope,
            detached_receipt: Arc::new(Mutex::new(None)),
            dispatcher: None,
        }
    }

    pub(crate) fn with_dispatcher(
        mut self,
        dispatcher: Option<Arc<dyn RuntimeSurfaceCommandDispatcher>>,
    ) -> Self {
        self.dispatcher = dispatcher;
        self
    }

    pub(crate) fn mark_acp_read_text_file_written(
        &self,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError> {
        self.dispatcher
            .as_ref()
            .ok_or(SurfaceClientCommandError::RuntimeUnavailable)?
            .mark_acp_read_text_file_written(self.clone(), call_id, capability_revision)
    }

    pub(crate) fn settle_acp_read_text_file(
        &self,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
        settlement: AcpReadTextFileSettlement,
    ) -> Result<(), SurfaceClientCommandError> {
        self.dispatcher
            .as_ref()
            .ok_or(SurfaceClientCommandError::RuntimeUnavailable)?
            .settle_acp_read_text_file(self.clone(), call_id, capability_revision, settlement)
    }

    pub(crate) fn permit_acp_write_text_file_delivery(
        &self,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError> {
        self.dispatcher
            .as_ref()
            .ok_or(SurfaceClientCommandError::RuntimeUnavailable)?
            .permit_acp_write_text_file_delivery(self.clone(), call_id, capability_revision)
    }

    pub(crate) fn mark_acp_write_text_file_written(
        &self,
        call_id: SurfaceCapabilityCallId,
        capability_revision: CapabilityRevision,
    ) -> Result<(), SurfaceClientCommandError> {
        self.dispatcher
            .as_ref()
            .ok_or(SurfaceClientCommandError::RuntimeUnavailable)?
            .mark_acp_write_text_file_written(self.clone(), call_id, capability_revision)
    }

    pub(crate) fn settle_acp_write_text_file(
        &self,
        call_id: SurfaceCapabilityCallId,
