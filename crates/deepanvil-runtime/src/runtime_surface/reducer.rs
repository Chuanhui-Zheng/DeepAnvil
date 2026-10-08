use super::commands::{
    MutationCommitAck, SURFACE_COMMIT_BATCH_BYTE_LIMIT, SURFACE_COMMIT_BATCH_EVENT_LIMIT,
    SurfaceCommitBatch, SurfaceCommitBatchPreflightErrorCode, SurfaceCommitBatchPreflightResult,
    SurfaceEvent, SurfaceEventEnvelope, SurfaceSnapshot,
};
use super::identity::{
    ByteCount, ByteOffset, CanonicalBackgroundFenceV1, CanonicalSurfaceScopeV1, CommitClass,
    ContextWindowId, CursorSourceRevision, DisplayText, InteractionRevision, NonEmptyText,
    PinnedContextSourceRevision, ResponseRouteEpoch, SafeDiagnosticText, SequenceNumber,
    Sha256Digest, SurfaceCommitId, SurfaceCursor, SurfaceEventId, SurfaceFinalizeIntentId,
    SurfaceGenerationId, SurfaceGoalId, SurfaceGoalIntentId, SurfaceGoalOuterTurnId,
    SurfaceGoalRunId, SurfaceInteractionId, SurfaceItemId, SurfaceOperationFence,
    SurfaceOperationId, SurfaceRequestId, SurfaceScope, SurfaceSettlementId, SurfaceSubagentId,
    SurfaceTaskFence, SurfaceTaskId, SurfaceTaskOwnerRef, SurfaceToolCallId, SurfaceTurnId,
    SurfaceWorkflowFence, SurfaceWorkflowRunId, TaskRevision, ThreadOwnerEpoch, UnixMillis,
    UsageRevision, UuidV7, WorkflowRevision, canonical_background_fence_v1,
    canonical_surface_scope_v1,
};
use super::interaction::{
    AuthorityFingerprint, CanonicalInteractionPatchV1,
    DurableInteractionContinuationOperationIdentity, InteractionCancelReason,
    InteractionExpiryAuthorityFailure, InteractionPatch, InteractionUnavailableDisposition,
    SurfaceInteractionKind, SurfaceInteractionLifecycle, SurfaceInteractionRequest,
    SurfaceInteractionResolutionReceipt, SurfaceInteractionRoute, SurfaceInteractionSafeProjection,
    SurfaceInteractionView, SurfacePermissionContext, SurfacePermissionOwnerRef, SurfaceToolAction,
    SurfaceToolRequest, canonical_interaction_patch_v1,
};
use super::operation::{
    AdmissionRejectionReason, AdmittedInput, CancelReason, FailureClass, FinalizationDegradedCause,
    FinalizationStartedAtCursor, GenerationAttempt, GenerationCompletionStatus,
    GenerationExecutionFailureClass, GenerationInputState, GenerationPhase, GenerationRecord,
    GenerationStartedWitness, GenerationStopReason, GoalOuterTurnOrigin, InputResolutionErrorCode,
    LiveOperationCapsule, NonReplayableReason, NotAdmittedReason, NotStartedReason,
    OperationBudget, OperationFinalizationCause, OperationFinalizationRecord, OperationKind,
    OperationPhase, OperationRecord, OperationTerminal, OperationTerminalRecord,
    PendingControlIntent, Replayability, ReservationFinalizerReason, SurfaceAgentLoopTurn,
    SurfaceGoalGenerationIdentity, SurfaceResolvedInputFact, SurfaceSettlementReceipt,
    SurfaceShutdownReason, SuspendedFinalizationCause, SuspensionCause, TerminalizationCause,
    TurnRequestBudgetScope, UsageTotals,
};
use super::projection::{
    AssistantChannel, AssistantPatch, CapabilityCallResult, CompactionReason, CompactionState,
    ExternalEffectKind, GoalContinuationDecision, GoalContinuationStopReason, GoalPatch,
    GoalPatchEnvelope, GoalUsage, ItemPatch, ItemRemovalReason, McpCatalogPatch, OperationPatch,
    PinnedContextPatch, SessionPatch, SettingsPatch, SubagentPatch, SurfaceAssistantStreamState,
    SurfaceBackgroundOperation, SurfaceCapabilityCall, SurfaceCapabilityCallKind,
    SurfaceCapabilityCallState, SurfaceCompletedModelResponse, SurfaceCompletionVerification,
    SurfaceContextSnapshot, SurfaceFactFamily, SurfaceGoal, SurfaceGoalCloseReason,
    SurfaceGoalClosedRunReceipt, SurfaceGoalIntent, SurfaceGoalIntentAck,
    SurfaceGoalOuterTurnReceipt, SurfaceGoalOuterTurnReceiptOrigin, SurfaceGoalPauseReason,
    SurfaceGoalReceiptState, SurfaceGoalRun, SurfaceGoalRunOrigin, SurfaceGoalRunPhase,
    SurfaceGoalState, SurfaceGoalStoreReceipt, SurfaceHealthIssue, SurfaceHealthIssueId,
    SurfaceItem, SurfaceItemOrigin, SurfaceMcpServer, SurfacePinnedContextEntry,
    SurfacePinnedContextKind, SurfacePlanSnapshot, SurfaceRemoteTerminalLease,
    SurfaceRemoteTerminalLeaseState, SurfaceSubagent, SurfaceSubagentOwner, SurfaceSubagentSource,
    SurfaceSubagentStatus, SurfaceSubagentTerminalStatus, SurfaceTask, SurfaceTaskStatus,
    SurfaceTaskType, SurfaceToolResultKind, SurfaceToolView, SurfaceToolViewState,
    SurfaceUsageSnapshot, SurfaceUserInputState, SurfaceVerificationResult, SurfaceWorkflow,
    SurfaceWorkflowAgent, SurfaceWorkflowAgentStatus, SurfaceWorkflowStatus, TaskPatch,
    ToolInvocationStarted, ToolPatch, WorkflowPatch,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

#[derive(Serialize)]
enum CanonicalOperationPatchV1<'a> {
    Requested {
        operation: std::borrow::Cow<'a, OperationRecord>,
    },
    ReservationQueueChanged {
        operation_id: &'a SurfaceOperationId,
        reservation_sequence: SequenceNumber,
        ready_for_admission: bool,
        queue_position: u32,
    },
    Admitted {
        operation_id: &'a SurfaceOperationId,
        logical_turn_id: &'a SurfaceTurnId,
        input: &'a AdmittedInput,
        first_generation: std::borrow::Cow<'a, GenerationRecord>,
    },
    InputBindingsResolved {
        fence: &'a SurfaceOperationFence,
        input_item_id: &'a SurfaceItemId,
        fact: std::borrow::Cow<'a, SurfaceResolvedInputFact>,
    },
    InputBindingsFailed {
        fence: &'a SurfaceOperationFence,
        input_item_id: &'a SurfaceItemId,
        code: InputResolutionErrorCode,
        message: &'a SafeDiagnosticText,
    },
    ControlIntentCommitted {
        operation_id: &'a SurfaceOperationId,
        request_id: &'a SurfaceRequestId,
        intent: &'a PendingControlIntent,
    },
    GenerationReserved {
        generation: std::borrow::Cow<'a, GenerationRecord>,
    },
    GenerationStarted {
        fence: &'a SurfaceOperationFence,
        witness: &'a GenerationStartedWitness,
    },
    AgentLoopTurnStarted {
        turn: &'a SurfaceAgentLoopTurn,
    },
    ModelRouteSelected {
        fence: &'a SurfaceOperationFence,
        requested_model: &'a NonEmptyText,
        actual_model: &'a NonEmptyText,
        reason: &'a NonEmptyText,
    },
    VerificationStarted {
        fence: &'a SurfaceOperationFence,
        verification_id: &'a UuidV7,
        command: &'a NonEmptyText,
    },
    VerificationCompleted {
        fence: &'a SurfaceOperationFence,
        verification_id: &'a UuidV7,
        result: &'a SurfaceVerificationResult,
    },
    GenerationStopped {
        fence: &'a SurfaceOperationFence,
        reason: &'a GenerationStopReason,
        usage_delta: &'a UsageTotals,
    },
    GenerationTransferred {
        fence: &'a SurfaceOperationFence,
        background_fence: CanonicalBackgroundFenceV1<'a>,
        task_id: &'a Option<SurfaceTaskId>,
    },
    Suspended {
        operation_id: &'a SurfaceOperationId,
        cause: &'a SuspensionCause,
    },
    SuspensionRebasedAfterUnstartedResume {
        operation_id: &'a SurfaceOperationId,
        previous_cause: &'a SuspensionCause,
        replacement_fence: &'a SurfaceOperationFence,
        rebased_cause: &'a SuspensionCause,
    },
    RecoveryRequired {
        operation_id: &'a SurfaceOperationId,
        last_generation: SurfaceGenerationId,
    },
    FinalizationStarted {
        operation_id: &'a SurfaceOperationId,
        finalize_intent_id: &'a SurfaceFinalizeIntentId,
        terminal_commit_id: &'a SurfaceCommitId,
        selected_cause: &'a OperationFinalizationCause,
        suspended_cause: &'a Option<SuspendedFinalizationCause>,
        expected_settlements: &'a Vec<SurfaceSettlementId>,
    },
    FinalizationSettlementRecorded {
        operation_id: &'a SurfaceOperationId,
        finalize_intent_id: &'a SurfaceFinalizeIntentId,
        receipt: &'a SurfaceSettlementReceipt,
    },
    FinalizationDegraded {
        operation_id: &'a SurfaceOperationId,
        finalize_intent_id: &'a SurfaceFinalizeIntentId,
        cause: &'a FinalizationDegradedCause,
        last_error: &'a DisplayText,
    },
    Terminal {
        record: &'a OperationTerminalRecord,
    },
}

fn canonical_operation_patch_v1(patch: &OperationPatch) -> CanonicalOperationPatchV1<'_> {
    match patch {
        OperationPatch::Requested { operation } => CanonicalOperationPatchV1::Requested {
            operation: operation.for_v1_event(),
        },
        OperationPatch::ReservationQueueChanged {
            operation_id,
            reservation_sequence,
            ready_for_admission,
            queue_position,
        } => CanonicalOperationPatchV1::ReservationQueueChanged {
            operation_id,
            reservation_sequence: *reservation_sequence,
            ready_for_admission: *ready_for_admission,
            queue_position: *queue_position,
        },
        OperationPatch::Admitted {
            operation_id,
            logical_turn_id,
            input,
            first_generation,
        } => CanonicalOperationPatchV1::Admitted {
            operation_id,
            logical_turn_id,
            input,
            first_generation: first_generation.for_v1_event(),
        },
        OperationPatch::InputBindingsResolved {
            fence,
            input_item_id,
            fact,
        } => CanonicalOperationPatchV1::InputBindingsResolved {
            fence,
            input_item_id,
            fact: fact.for_v1_event(),
        },
        OperationPatch::InputBindingsFailed {
            fence,
            input_item_id,
            code,
            message,
        } => CanonicalOperationPatchV1::InputBindingsFailed {
            fence,
            input_item_id,
            code: *code,
            message,
        },
        OperationPatch::ControlIntentCommitted {
            operation_id,
            request_id,
            intent,
        } => CanonicalOperationPatchV1::ControlIntentCommitted {
            operation_id,
            request_id,
            intent,
        },
        OperationPatch::GenerationReserved { generation } => {
            CanonicalOperationPatchV1::GenerationReserved {
                generation: generation.for_v1_event(),
            }
        }
        OperationPatch::GenerationStarted { fence, witness } => {
            CanonicalOperationPatchV1::GenerationStarted { fence, witness }
        }
        OperationPatch::AgentLoopTurnStarted { turn } => {
            CanonicalOperationPatchV1::AgentLoopTurnStarted { turn }
        }
        OperationPatch::ModelRouteSelected {
            fence,
            requested_model,
            actual_model,
            reason,
        } => CanonicalOperationPatchV1::ModelRouteSelected {
            fence,
            requested_model,
            actual_model,
            reason,
        },
        OperationPatch::VerificationStarted {
            fence,
            verification_id,
            command,
        } => CanonicalOperationPatchV1::VerificationStarted {
            fence,
            verification_id,
            command,
        },
        OperationPatch::VerificationCompleted {
            fence,
            verification_id,
            result,
        } => CanonicalOperationPatchV1::VerificationCompleted {
            fence,
            verification_id,
            result,
        },
        OperationPatch::GenerationStopped {
            fence,
            reason,
            usage_delta,
        } => CanonicalOperationPatchV1::GenerationStopped {
            fence,
            reason,
            usage_delta,
        },
        OperationPatch::GenerationTransferred {
            fence,
            background_fence,
            task_id,
        } => CanonicalOperationPatchV1::GenerationTransferred {
            fence,
            background_fence: canonical_background_fence_v1(background_fence),
            task_id,
        },
        OperationPatch::Suspended {
            operation_id,
            cause,
        } => CanonicalOperationPatchV1::Suspended {
            operation_id,
            cause,
        },
        OperationPatch::SuspensionRebasedAfterUnstartedResume {
            operation_id,
            previous_cause,
            replacement_fence,
            rebased_cause,
        } => CanonicalOperationPatchV1::SuspensionRebasedAfterUnstartedResume {
            operation_id,
            previous_cause,
            replacement_fence,
            rebased_cause,
        },
        OperationPatch::RecoveryRequired {
            operation_id,
            last_generation,
        } => CanonicalOperationPatchV1::RecoveryRequired {
            operation_id,
            last_generation: *last_generation,
        },
        OperationPatch::FinalizationStarted {
            operation_id,
            finalize_intent_id,
            terminal_commit_id,
            selected_cause,
            suspended_cause,
            expected_settlements,
        } => CanonicalOperationPatchV1::FinalizationStarted {
            operation_id,
            finalize_intent_id,
            terminal_commit_id,
            selected_cause,
            suspended_cause,
            expected_settlements,
        },
        OperationPatch::FinalizationSettlementRecorded {
            operation_id,
            finalize_intent_id,
            receipt,
        } => CanonicalOperationPatchV1::FinalizationSettlementRecorded {
            operation_id,
            finalize_intent_id,
            receipt,
        },
        OperationPatch::FinalizationDegraded {
            operation_id,
            finalize_intent_id,
            cause,
            last_error,
        } => CanonicalOperationPatchV1::FinalizationDegraded {
            operation_id,
            finalize_intent_id,
            cause,
            last_error,
        },
        OperationPatch::Terminal { record } => CanonicalOperationPatchV1::Terminal { record },
    }
}

#[derive(Serialize)]
struct CanonicalTaskV1<'a> {
    task_id: &'a SurfaceTaskId,
    revision: TaskRevision,
    task_type: SurfaceTaskType,
    status: SurfaceTaskStatus,
    backgrounded: bool,
    description: &'a DisplayText,
    created_at: UnixMillis,
    started_at: &'a Option<UnixMillis>,
    completed_at: &'a Option<UnixMillis>,
    parent_operation: &'a Option<SurfaceOperationId>,
    parent_task_id: &'a Option<SurfaceTaskId>,
    background_fence: Option<CanonicalBackgroundFenceV1<'a>>,
    workflow_run_id: &'a Option<SurfaceWorkflowRunId>,
    subagent_id: &'a Option<SurfaceSubagentId>,
    pending_interaction_id: &'a Option<SurfaceInteractionId>,
    usage: &'a Option<UsageTotals>,
    result: &'a Option<DisplayText>,
    error: &'a Option<DisplayText>,
}

fn canonical_task_v1(task: &SurfaceTask) -> CanonicalTaskV1<'_> {
    CanonicalTaskV1 {
        task_id: &task.task_id,
        revision: task.revision,
        task_type: task.task_type,
        status: task.status,
        backgrounded: task.backgrounded,
        description: &task.description,
        created_at: task.created_at,
        started_at: &task.started_at,
        completed_at: &task.completed_at,
        parent_operation: &task.parent_operation,
        parent_task_id: &task.parent_task_id,
        background_fence: task
            .background_fence
            .as_ref()
            .map(canonical_background_fence_v1),
        workflow_run_id: &task.workflow_run_id,
        subagent_id: &task.subagent_id,
        pending_interaction_id: &task.pending_interaction_id,
        usage: &task.usage,
        result: &task.result,
        error: &task.error,
    }
}

#[derive(Serialize)]
enum CanonicalTaskPatchV1<'a> {
    Upserted {
        expected_revision: &'a Option<TaskRevision>,
        task: CanonicalTaskV1<'a>,
    },
    StatusChanged {
        task_id: &'a SurfaceTaskId,
        expected_revision: TaskRevision,
        next_revision: TaskRevision,
        status: SurfaceTaskStatus,
        completed_at: &'a Option<UnixMillis>,
        result: &'a Option<DisplayText>,
        error: &'a Option<DisplayText>,
    },
    InteractionChanged {
        task_id: &'a SurfaceTaskId,
        expected_revision: TaskRevision,
        next_revision: TaskRevision,
        status: SurfaceTaskStatus,
        pending_interaction_id: &'a Option<SurfaceInteractionId>,
    },
    OwnershipChanged {
        task_id: &'a SurfaceTaskId,
        expected_revision: TaskRevision,
        next_revision: TaskRevision,
        backgrounded: bool,
        background_fence: Option<CanonicalBackgroundFenceV1<'a>>,
    },
    Reconciled {
        source_revision: TaskRevision,
        tasks: Vec<CanonicalTaskV1<'a>>,
    },
}

fn canonical_task_patch_v1(patch: &TaskPatch) -> CanonicalTaskPatchV1<'_> {
    match patch {
        TaskPatch::Upserted {
            expected_revision,
            task,
        } => CanonicalTaskPatchV1::Upserted {
            expected_revision,
            task: canonical_task_v1(task),
        },
        TaskPatch::StatusChanged {
            task_id,
            expected_revision,
            next_revision,
            status,
            completed_at,
            result,
            error,
        } => CanonicalTaskPatchV1::StatusChanged {
            task_id,
            expected_revision: *expected_revision,
            next_revision: *next_revision,
            status: *status,
            completed_at,
            result,
            error,
        },
        TaskPatch::InteractionChanged {
            task_id,
            expected_revision,
            next_revision,
            status,
            pending_interaction_id,
        } => CanonicalTaskPatchV1::InteractionChanged {
            task_id,
            expected_revision: *expected_revision,
            next_revision: *next_revision,
            status: *status,
            pending_interaction_id,
        },
        TaskPatch::OwnershipChanged {
            task_id,
            expected_revision,
            next_revision,
            backgrounded,
            background_fence,
        } => CanonicalTaskPatchV1::OwnershipChanged {
            task_id,
            expected_revision: *expected_revision,
            next_revision: *next_revision,
            backgrounded: *backgrounded,
            background_fence: background_fence.as_ref().map(canonical_background_fence_v1),
        },
        TaskPatch::Reconciled {
            source_revision,
            tasks,
        } => CanonicalTaskPatchV1::Reconciled {
            source_revision: *source_revision,
            tasks: tasks.iter().map(canonical_task_v1).collect(),
        },
    }
}

#[derive(Serialize)]
enum CanonicalEventV1<'a> {
    Operation(CanonicalOperationPatchV1<'a>),
    Item(&'a ItemPatch),
    Assistant(std::borrow::Cow<'a, AssistantPatch>),
    Tool(&'a ToolPatch),
    Plan(&'a SurfacePlanSnapshot),
    Usage(&'a SurfaceUsageSnapshot),
    Context(&'a SurfaceContextSnapshot),
    Interaction(CanonicalInteractionPatchV1<'a>),
    Task(CanonicalTaskPatchV1<'a>),
    Workflow(&'a WorkflowPatch),
    Subagent(&'a SubagentPatch),
    Goal(&'a GoalPatchEnvelope),
    Settings(&'a SettingsPatch),
    McpCatalog(std::borrow::Cow<'a, McpCatalogPatch>),
    PinnedContext(&'a PinnedContextPatch),
    Session(&'a SessionPatch),
}

fn canonical_event_v1(event: &SurfaceEvent) -> CanonicalEventV1<'_> {
    match event {
        SurfaceEvent::Operation(patch) => {
            CanonicalEventV1::Operation(canonical_operation_patch_v1(patch))
        }
        SurfaceEvent::Item(patch) => CanonicalEventV1::Item(patch),
        SurfaceEvent::Assistant(patch) => CanonicalEventV1::Assistant(patch.for_v1_event()),
        SurfaceEvent::Tool(patch) => CanonicalEventV1::Tool(patch),
        SurfaceEvent::Plan(snapshot) => CanonicalEventV1::Plan(snapshot),
        SurfaceEvent::Usage(snapshot) => CanonicalEventV1::Usage(snapshot),
        SurfaceEvent::Context(snapshot) => CanonicalEventV1::Context(snapshot),
        SurfaceEvent::Interaction(patch) => {
            CanonicalEventV1::Interaction(canonical_interaction_patch_v1(patch))
        }
        SurfaceEvent::Task(patch) => CanonicalEventV1::Task(canonical_task_patch_v1(patch)),
        SurfaceEvent::Workflow(patch) => CanonicalEventV1::Workflow(patch),
        SurfaceEvent::Subagent(patch) => CanonicalEventV1::Subagent(patch),
        SurfaceEvent::Goal(patch) => CanonicalEventV1::Goal(patch),
        SurfaceEvent::Settings(patch) => CanonicalEventV1::Settings(patch),
        SurfaceEvent::McpCatalog(patch) => CanonicalEventV1::McpCatalog(patch.for_v1_event()),
        SurfaceEvent::PinnedContext(patch) => CanonicalEventV1::PinnedContext(patch),
        SurfaceEvent::Session(patch) => CanonicalEventV1::Session(patch),
    }
}

#[derive(Serialize)]
struct CanonicalEventDigestV1<'a> {
    version: u8,
    scope: CanonicalSurfaceScopeV1<'a>,
    event: CanonicalEventV1<'a>,
}

#[derive(Serialize)]
struct CanonicalEnvelopeV1<'a> {
    ordinal: u32,
    event_id: &'a SurfaceEventId,
    commit_class: &'a CommitClass,
    scope: CanonicalSurfaceScopeV1<'a>,
    event: CanonicalEventV1<'a>,
}

fn sha256(value: &[u8]) -> Sha256Digest {
    let digest: [u8; 32] = Sha256::digest(value).into();
    Sha256Digest::new(digest)
}

#[derive(Serialize)]
enum CanonicalDurableReplayabilityV1<'a> {
    Replayable { capsule_digest: &'a Sha256Digest },
    NonReplayable { reason: NonReplayableReason },
}

#[derive(Serialize)]
struct CanonicalReplayabilityDigestV1<'a> {
    version: u8,
    replayability: CanonicalDurableReplayabilityV1<'a>,
}

pub fn canonical_replayability_digest(replayability: &Replayability) -> Sha256Digest {
    let replayability = match replayability {
        Replayability::Replayable { capsule_digest, .. } => {
            CanonicalDurableReplayabilityV1::Replayable { capsule_digest }
        }
        Replayability::NonReplayable { reason, .. } => {
            CanonicalDurableReplayabilityV1::NonReplayable { reason: *reason }
        }
    };
    sha256(
        &serde_json::to_vec(&CanonicalReplayabilityDigestV1 {
            version: 1,
            replayability,
        })
        .expect("canonical replayability is serializable"),
    )
}

pub fn canonical_event_digest(envelope: &SurfaceEventEnvelope) -> Sha256Digest {
    let canonical = CanonicalEventDigestV1 {
        version: 1,
        scope: canonical_surface_scope_v1(&envelope.scope),
        event: canonical_event_v1(&envelope.event),
    };
    sha256(&serde_json::to_vec(&canonical).expect("canonical surface event is serializable"))
}

#[derive(Serialize)]
struct CanonicalBatchDigestV1<'a> {
    version: u8,
    event_digests: &'a [Sha256Digest],
    event_count: u32,
    commit_class: &'a CommitClass,
}

pub fn canonical_batch_digest(batch: &SurfaceCommitBatch) -> Sha256Digest {
    let event_digests = batch
        .events
        .as_slice()
        .iter()
        .map(canonical_event_digest)
        .collect::<Vec<_>>();
    let canonical = CanonicalBatchDigestV1 {
        version: 1,
        event_digests: &event_digests,
        event_count: batch.event_count,
        commit_class: &batch.commit_class,
    };
    sha256(&serde_json::to_vec(&canonical).expect("canonical batch digest is serializable"))
}

#[derive(Serialize)]
struct CanonicalBatchV1<'a> {
    version: u8,
    cursor_before: &'a SurfaceCursor,
    cursor_after: &'a SurfaceCursor,
    commit_class: &'a CommitClass,
    event_count: u32,
    batch_digest: &'a Sha256Digest,
    events: Vec<CanonicalEnvelopeV1<'a>>,
}

fn canonical_batch_bytes(batch: &SurfaceCommitBatch) -> Vec<u8> {
    let events = batch
        .events
        .as_slice()
        .iter()
        .map(|envelope| CanonicalEnvelopeV1 {
            ordinal: envelope.ordinal,
            event_id: &envelope.event_id,
            commit_class: &envelope.commit_class,
            scope: canonical_surface_scope_v1(&envelope.scope),
            event: canonical_event_v1(&envelope.event),
        })
        .collect();
    serde_json::to_vec(&CanonicalBatchV1 {
        version: 1,
        cursor_before: &batch.cursor_before,
        cursor_after: &batch.cursor_after,
        commit_class: &batch.commit_class,
        event_count: batch.event_count,
        batch_digest: &batch.batch_digest,
        events,
    })
    .expect("canonical surface batch is serializable")
}

pub fn canonical_batch_encoded_bytes(batch: &SurfaceCommitBatch) -> u64 {
    canonical_batch_bytes(batch).len() as u64
}

#[derive(Clone, PartialEq)]
struct AppliedTransitionRecord {
    event_id: SurfaceEventId,
    commit_id: SurfaceCommitId,
    event_digest: Sha256Digest,
    ordinal: u32,
    batch_cursor_after: SurfaceCursor,
}

#[derive(Clone, PartialEq)]
struct AppliedBatchRecord {
    commit_class: CommitClass,
    event_count: u32,
    batch_digest: Sha256Digest,
    cursor_before: SurfaceCursor,
    cursor_after: SurfaceCursor,
    ordered_events: Vec<(SurfaceEventId, Sha256Digest)>,
}

#[derive(Clone, PartialEq)]
struct AppliedControlIntentRecord {
    operation_id: SurfaceOperationId,
    intent: PendingControlIntent,
    event_id: SurfaceEventId,
    cursor: SurfaceCursor,
    commit_class: CommitClass,
}

#[derive(Clone, PartialEq)]
struct AppliedGoalRecoveryRecord {
    goal_id: SurfaceGoalId,
    stale_run: SurfaceGoalClosedRunReceipt,
    goal_receipt_digest: Sha256Digest,
}

#[derive(Clone, PartialEq)]
struct AppliedGoalSuccessorAuthorization {
    predecessor: SurfaceOperationFence,
}

#[derive(Clone, PartialEq)]
struct AppliedFinalizationDegradedProof {
    finalize_intent_id: SurfaceFinalizeIntentId,
    selected_cause: OperationFinalizationCause,
    cause: FinalizationDegradedCause,
}

#[derive(Clone, PartialEq)]
struct SessionCloseWitness {
    reason: SurfaceShutdownReason,
    barrier_id: SurfaceSettlementId,
    closing_commit_id: SurfaceCommitId,
    plan_digest: Sha256Digest,
}

#[derive(Clone, PartialEq)]
struct LiveToolArgumentProgress {
    fence: SurfaceOperationFence,
    arguments_bytes: ByteCount,
}

const APPLIED_HISTORY_SHARD_COUNT: usize = 64;

#[derive(Clone, PartialEq)]
struct CowShardedBTreeMap<K, V> {
    shards: Vec<Arc<BTreeMap<K, V>>>,
}

impl<K, V> Default for CowShardedBTreeMap<K, V>
where
    K: Ord,
{
    fn default() -> Self {
        Self {
            shards: vec![Arc::new(BTreeMap::new()); APPLIED_HISTORY_SHARD_COUNT],
        }
    }
}

impl<K, V> CowShardedBTreeMap<K, V>
where
    K: Clone + Hash + Ord,
    V: Clone,
{
    fn shard_index(key: &K) -> usize {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        hasher.finish() as usize % APPLIED_HISTORY_SHARD_COUNT
    }

    fn get(&self, key: &K) -> Option<&V> {
        self.shards[Self::shard_index(key)].get(key)
    }

    fn insert(&mut self, key: K, value: V) -> Option<V> {
        let shard = Self::shard_index(&key);
        Arc::make_mut(&mut self.shards[shard]).insert(key, value)
    }

    fn remove(&mut self, key: &K) -> Option<V> {
        let shard = Self::shard_index(key);
        Arc::make_mut(&mut self.shards[shard]).remove(key)
    }

    fn any_key(&self, predicate: impl Fn(&K) -> bool) -> bool {
        self.shards.iter().any(|shard| shard.keys().any(&predicate))
    }

    fn is_empty(&self) -> bool {
        self.shards.iter().all(|shard| shard.is_empty())
    }

    #[cfg(test)]
    fn shared_shard_count(&self, other: &Self) -> usize {
        self.shards
            .iter()
            .zip(&other.shards)
            .filter(|(left, right)| Arc::ptr_eq(left, right))
            .count()
    }
}

#[derive(Clone, PartialEq)]
pub struct SurfaceReducerState {
    snapshot: SurfaceSnapshot,
    applied: CowShardedBTreeMap<(SurfaceEventId, SurfaceCommitId), AppliedTransitionRecord>,
    applied_batches: CowShardedBTreeMap<SurfaceCommitId, AppliedBatchRecord>,
    applied_control_intents: Vec<AppliedControlIntentRecord>,
    applied_goal_receipts: HashSet<(SurfaceCommitId, Sha256Digest)>,
    goal_recoveries: Vec<AppliedGoalRecoveryRecord>,
    goal_successor_authorizations: Vec<AppliedGoalSuccessorAuthorization>,
    degraded_finalizations: BTreeMap<SurfaceOperationId, AppliedFinalizationDegradedProof>,
    session_close: Option<SessionCloseWitness>,
    live_tool_argument_progress: BTreeMap<SurfaceToolCallId, LiveToolArgumentProgress>,
}

impl SurfaceReducerState {
    pub fn new(snapshot: SurfaceSnapshot) -> Self {
        Self {
            snapshot,
            applied: CowShardedBTreeMap::default(),
            applied_batches: CowShardedBTreeMap::default(),
            applied_control_intents: Vec::new(),
            applied_goal_receipts: HashSet::new(),
            goal_recoveries: Vec::new(),
            goal_successor_authorizations: Vec::new(),
            degraded_finalizations: BTreeMap::new(),
            session_close: None,
            live_tool_argument_progress: BTreeMap::new(),
        }
    }

    pub fn snapshot(&self) -> &SurfaceSnapshot {
        &self.snapshot
    }

    pub(crate) fn control_intent_acknowledgement(
        &self,
        operation_id: &SurfaceOperationId,
        intent: &PendingControlIntent,
    ) -> Option<MutationCommitAck> {
        self.applied_control_intents
            .iter()
            .rev()
            .find(|record| &record.operation_id == operation_id && &record.intent == intent)
            .map(|record| MutationCommitAck::ThreadLocalCursor {
                cursor: record.cursor.clone(),
                family: SurfaceFactFamily::Operation,
                event_id: record.event_id.clone(),
                commit_class: record.commit_class.clone(),
            })
    }

    pub(crate) fn align_rematerialization_baseline(
        &mut self,
        cursor: SurfaceCursor,
        owner_epoch: ThreadOwnerEpoch,
    ) {
        debug_assert!(self.applied.is_empty());
        debug_assert!(self.applied_batches.is_empty());
        debug_assert_eq!(cursor.next_seq.get(), 0);
        self.snapshot.cursor = cursor;
        self.snapshot.thread.owner_epoch = owner_epoch;
    }

    pub(crate) fn finalization_degraded_cause(
        &self,
        operation_id: &SurfaceOperationId,
    ) -> Option<&FinalizationDegradedCause> {
        self.degraded_finalizations
            .get(operation_id)
            .map(|proof| &proof.cause)
    }

    pub(crate) fn has_goal_store_receipt(
        &self,
        store_commit_id: &SurfaceCommitId,
        receipt_digest: &Sha256Digest,
    ) -> bool {
        self.applied_goal_receipts
            .contains(&(store_commit_id.clone(), receipt_digest.clone()))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SurfaceReduceMode {
    Live,
    Rematerialization,
}

#[derive(Clone, PartialEq)]
pub enum SurfaceReduceResult {
    Applied {
        state: SurfaceReducerState,
    },
    AlreadyApplied {
        cursor: SurfaceCursor,
        commit_id: SurfaceCommitId,
    },
    Rejected {
        error: SurfaceReducerError,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SurfaceReducerErrorCode {
    CursorMismatch,
    ScopeMismatch,
    CommitClassMismatch,
    StaleRevision,
    IllegalTransition,
    MissingIdentity,
    DuplicateTransition,
    InvalidOrdering,
    PartialBatchReplay,
    GoalReceiptMismatch,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SurfaceReducerErrorLocation {
    Batch {
        commit_id: SurfaceCommitId,
    },
    Event {
        event_id: SurfaceEventId,
        ordinal: u32,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SurfaceReducerError {
    pub code: SurfaceReducerErrorCode,
    pub location: SurfaceReducerErrorLocation,
    pub message: DisplayText,
}

pub fn preflight_batch(batch: &SurfaceCommitBatch) -> SurfaceCommitBatchPreflightResult {
    let observed_event_count = batch.events.as_slice().len() as u64;
    let observed_canonical_encoded_bytes = canonical_batch_encoded_bytes(batch);
    if observed_event_count > SURFACE_COMMIT_BATCH_EVENT_LIMIT
        || observed_canonical_encoded_bytes > SURFACE_COMMIT_BATCH_BYTE_LIMIT
    {
        return SurfaceCommitBatchPreflightResult::Rejected {
            code: SurfaceCommitBatchPreflightErrorCode::CommitBatchTooLarge,
            observed_event_count,
            observed_canonical_encoded_bytes,
            event_limit: SURFACE_COMMIT_BATCH_EVENT_LIMIT,
            byte_limit: SURFACE_COMMIT_BATCH_BYTE_LIMIT,
        };
    }
    SurfaceCommitBatchPreflightResult::Ready {
        event_count: observed_event_count as u32,
        canonical_encoded_bytes: observed_canonical_encoded_bytes,
        batch_digest: canonical_batch_digest(batch),
    }
}

fn commit_id(commit_class: &CommitClass) -> &SurfaceCommitId {
    match commit_class {
        CommitClass::Recorded { commit_id, .. } | CommitClass::Ephemeral { commit_id, .. } => {
            commit_id
        }
    }
}

fn batch_error(
    batch: &SurfaceCommitBatch,
    code: SurfaceReducerErrorCode,
    message: &'static str,
) -> SurfaceReduceResult {
    SurfaceReduceResult::Rejected {
        error: SurfaceReducerError {
            code,
            location: SurfaceReducerErrorLocation::Batch {
                commit_id: commit_id(&batch.commit_class).clone(),
            },
            message: DisplayText::new(message),
        },
    }
}

fn event_error(
    envelope: &SurfaceEventEnvelope,
    code: SurfaceReducerErrorCode,
    message: impl Into<String>,
) -> SurfaceReducerError {
    SurfaceReducerError {
        code,
        location: SurfaceReducerErrorLocation::Event {
            event_id: envelope.event_id.clone(),
            ordinal: envelope.ordinal,
        },
        message: DisplayText::new(message),
    }
}

fn duplicate_result(
    mode: SurfaceReduceMode,
    state: &SurfaceReducerState,
    batch: &SurfaceCommitBatch,
) -> Option<SurfaceReduceResult> {
    let id = commit_id(&batch.commit_class);
    if let Some(record) = state.applied_batches.get(id) {
        if record.commit_class != batch.commit_class {
            return Some(batch_error(
                batch,
                SurfaceReducerErrorCode::CommitClassMismatch,
                "commit class differs from applied batch",
            ));
        }
        let ordered_events = batch
            .events
            .as_slice()
            .iter()
            .map(|event| (event.event_id.clone(), canonical_event_digest(event)))
            .collect::<Vec<_>>();
        if record.event_count != batch.event_count
            || record.batch_digest != batch.batch_digest
            || record.cursor_before != batch.cursor_before
            || record.cursor_after != batch.cursor_after
            || record.ordered_events != ordered_events
        {
            return Some(batch_error(
                batch,
                SurfaceReducerErrorCode::DuplicateTransition,
                "applied batch identity differs",
            ));
        }
        let complete = ordered_events
            .iter()
            .enumerate()
            .all(|(ordinal, (event_id, digest))| {
                state
                    .applied
                    .get(&(event_id.clone(), id.clone()))
                    .is_some_and(|event| {
                        event.event_id == *event_id
                            && event.commit_id == *id
                            && event.event_digest == *digest
                            && event.ordinal == ordinal as u32
                            && event.batch_cursor_after == batch.cursor_after
                    })
            });
        if !complete {
            return Some(batch_error(
                batch,
                SurfaceReducerErrorCode::PartialBatchReplay,
                "applied batch index is incomplete",
            ));
        }
        return Some(match mode {
            SurfaceReduceMode::Rematerialization => SurfaceReduceResult::AlreadyApplied {
                cursor: record.cursor_after.clone(),
                commit_id: id.clone(),
            },
            SurfaceReduceMode::Live => batch_error(
                batch,
                SurfaceReducerErrorCode::DuplicateTransition,
                "live application cannot repeat an applied batch",
            ),
        });
    }

    if state
        .applied
        .any_key(|(_, applied_commit_id)| applied_commit_id == id)
    {
        return Some(batch_error(
            batch,
            SurfaceReducerErrorCode::PartialBatchReplay,
            "event records exist without an applied batch record",
        ));
    }
    None
}

fn validate_cursor_and_commit(
    state: &SurfaceReducerState,
    batch: &SurfaceCommitBatch,
) -> Result<(), SurfaceReduceResult> {
    let before = &batch.cursor_before;
    let after = &batch.cursor_after;
    let cold_owner_takeover = matches!(
        (
            &batch.commit_class,
            batch.events.as_slice(),
        ),
        (
            CommitClass::Recorded {
                thread_owner_epoch,
                ..
            },
            [SurfaceEventEnvelope {
                scope: SurfaceScope::Thread,
                event: SurfaceEvent::Session(SessionPatch::OwnerEpochChanged { previous, next }),
                ..
            }]
        ) if *previous == state.snapshot.thread.owner_epoch
            && previous < next
            && next == thread_owner_epoch
            && after.incarnation != before.incarnation
    );
    if state.snapshot.cursor != *before
        || before.thread_id != state.snapshot.thread.thread_id
        || after.thread_id != before.thread_id
        || (after.incarnation != before.incarnation && !cold_owner_takeover)
        || after.next_seq.get()
            != before
                .next_seq
                .get()
                .checked_add(batch.event_count as u64)
                .unwrap_or(u64::MAX)
    {
        return Err(batch_error(
            batch,
            SurfaceReducerErrorCode::CursorMismatch,
            "batch cursor boundary is not continuous",
        ));
    }
    let source_matches = match (&batch.commit_class, &after.source_revision) {
        (
            CommitClass::Recorded {
                thread_owner_epoch,
                durable_revision,
                ..
            },
            CursorSourceRevision::Recorded {
                durable_revision: cursor_revision,
            },
        ) => {
            (*thread_owner_epoch == state.snapshot.thread.owner_epoch || cold_owner_takeover)
                && durable_revision == cursor_revision
        }
        (
            CommitClass::Ephemeral {
                incarnation,
                live_revision,
                ..
            },
            CursorSourceRevision::Ephemeral {
                live_revision: cursor_revision,
            },
        ) => incarnation == &before.incarnation && live_revision == cursor_revision,
        _ => false,
    };
    if !source_matches {
        return Err(batch_error(
            batch,
            SurfaceReducerErrorCode::StaleRevision,
            "commit source revision is stale",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ChildPermissionOwnerScope {
    Generation,
    Detached,
}

/// Return the interaction view addressed by a non-request patch.  A request
/// and its immediate capability-unavailable cancellation may be committed in
/// one batch, so the lookup also considers an earlier Requested event in that
/// same batch.  The caller still validates the full owner tuple below.
fn interaction_view_for_patch<'a>(
    snapshot: &'a SurfaceSnapshot,
    batch: &'a SurfaceCommitBatch,
    patch: &InteractionPatch,
) -> Option<&'a SurfaceInteractionView> {
    let interaction_id = match patch {
        InteractionPatch::Requested { .. } => return None,
        InteractionPatch::RouteChanged { interaction_id, .. }
        | InteractionPatch::Resolved { interaction_id, .. }
        | InteractionPatch::ContinuationDispatchStarted { interaction_id, .. }
        | InteractionPatch::ContinuationDispatchConsumed { interaction_id, .. }
        | InteractionPatch::Cancelled { interaction_id, .. }
        | InteractionPatch::Expired { interaction_id, .. }
        | InteractionPatch::Transferred { interaction_id, .. } => interaction_id,
    };
    snapshot
        .interactions
        .iter()
        .find(|interaction| interaction.interaction_id == *interaction_id)
        .or_else(|| {
            batch.events.as_slice().iter().find_map(|envelope| {
                let SurfaceEvent::Interaction(InteractionPatch::Requested { interaction }) =
                    &envelope.event
                else {
                    return None;
                };
                (interaction.interaction_id == *interaction_id).then_some(interaction)
            })
        })
}

fn child_permission_request(
    interaction: &SurfaceInteractionView,
) -> Option<(
    &SurfacePermissionContext,
    &SurfacePermissionOwnerRef,
    &SurfaceToolCallId,
    &AuthorityFingerprint,
)> {
    let SurfaceInteractionRequest::PermissionRequest {
        tool_call_id,
        context,
        authority,
        ..
    } = &interaction.request
    else {
        return None;
    };
    let SurfacePermissionOwnerRef::Child { .. } = &context.owner else {
        return None;
    };
    Some((context, &context.owner, tool_call_id, authority))
}

/// Rebuild the deterministic, non-provider tool identity used when the actor
/// fingerprints a child capability request.  Child tools intentionally do not
/// enter `snapshot.tools`, but the authority still commits to the requested
/// capability shape so a caller cannot copy a valid generation fingerprint
/// onto a different child request.
fn child_permission_tool_authority_matches(
    context: &SurfacePermissionContext,
    reason: Option<&DisplayText>,
    permissions: &super::interaction::SurfacePermissionProfile,
    authority: &AuthorityFingerprint,
) -> bool {
    let SurfacePermissionOwnerRef::Child {
        turn_id,
        tool_call_id,
        activity_id,
        ..
    } = &context.owner
    else {
        return false;
    };
    let action = if permissions.network.is_some() {
        SurfaceToolAction::Network
    } else if permissions.file_system.as_ref().is_some_and(|profile| {
        profile
            .write
            .as_ref()
            .is_some_and(|paths| !paths.is_empty())
    }) {
        SurfaceToolAction::Write
    } else if permissions
        .file_system
        .as_ref()
        .is_some_and(|profile| profile.read.as_ref().is_some_and(|paths| !paths.is_empty()))
    {
        SurfaceToolAction::Read
    } else {
        SurfaceToolAction::Shell
    };
    let raw_arguments = DisplayText::new("{}");
    let tool = SurfaceToolRequest {
        tool_call_id: tool_call_id.clone(),
        source_response_id: None,
        turn_id: turn_id.clone(),
        name: NonEmptyText::try_new("child-permission")
            .expect("child permission display name is non-empty"),
        action,
        target: reason.cloned(),
        raw_arguments: raw_arguments.clone(),
        arguments_digest: sha256(raw_arguments.as_str().as_bytes()),
    };
    context.validates_tool(&tool)
        && activity_id.as_str() == tool_call_id.as_str()
        && interaction_tool_authority_matches(&tool, authority)
}

/// Validate a child PermissionRequest against the durable task/subagent
/// projection and return which scope is allowed to publish its interaction.
///
/// `task_revision` in the public child owner is deliberately an owner floor,
/// not a CAS value: the actor may advance the task revision while the child
/// request is crossing the relay.  Agent revision, turn, activity, and tool
/// identity remain exact, and a detached owner is additionally fenced to its
/// durable attempt.  `allow_running_without_pending` is reserved for the
/// immediate Requested+Cancelled capability-unavailable batch; an already
/// persisted interaction must have the exact ApprovalRequired task marker.
/// No provider `snapshot.tools` entry is consulted here; child tools are
/// emitted by the child activity stream.
fn child_permission_owner_scope_matches(
    snapshot: &SurfaceSnapshot,
    interaction: &SurfaceInteractionView,
    allow_pending_task: bool,
    allow_running_without_pending: bool,
) -> Option<ChildPermissionOwnerScope> {
    let (context, owner, tool_call_id, authority) = child_permission_request(interaction)?;
    let SurfaceInteractionRequest::PermissionRequest {
        reason,
        permissions,
        ..
    } = &interaction.request
    else {
        return None;
    };
    let SurfacePermissionOwnerRef::Child {
        task_id,
        task_revision,
        agent_id,
        agent_revision,
        activity_id,
        turn_id,
        tool_call_id: owner_tool_call_id,
    } = owner
    else {
        return None;
    };
    if context.origin != super::interaction::SurfacePermissionOrigin::ChildAgent
        || owner_tool_call_id != tool_call_id
        || activity_id.as_str() != tool_call_id.as_str()
        || !child_permission_tool_authority_matches(
            context,
            reason.as_ref(),
            permissions,
            authority,
        )
    {
        return None;
    }
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.task_id == *task_id)?;
    let subagent = snapshot
        .subagents
        .iter()
        .find(|subagent| subagent.subagent_id == *agent_id)?;
    if task.task_type != SurfaceTaskType::Subagent
        || task.subagent_id.as_ref() != Some(agent_id)
        || task_revision > &task.revision
        || subagent.task_id != *task_id
        // The activity relay and a permission mailbox are independent durable
        // streams. The mailbox may refer to an earlier activity revision by
        // the time the actor admits it, but it must never refer to a revision
        // that the surface has not observed yet.
        || subagent.revision < *agent_revision
        || subagent.source.source_sequence < agent_revision.get()
        || agent_revision.get() == 0
        || subagent.status != SurfaceSubagentStatus::Running
        || subagent.source.turn_id != *turn_id
    {
        return None;
    }
    let task_state_matches = if allow_pending_task {
        (task.status == SurfaceTaskStatus::ApprovalRequired
            && task.pending_interaction_id.as_ref() == Some(&interaction.interaction_id))
            || (allow_running_without_pending
                && task.status == SurfaceTaskStatus::Running
                && task.pending_interaction_id.is_none())
    } else {
        task.status == SurfaceTaskStatus::Running && task.pending_interaction_id.is_none()
    };
    if !task_state_matches
        || !interaction_authority_matches(snapshot, &interaction.fence, authority)
    {
        return None;
    }
    match &subagent.owner {
        SurfaceSubagentOwner::Generation { fence } => {
            if fence != &interaction.fence
                || task.parent_operation.as_ref() != Some(&interaction.fence.operation_id)
            {
                return None;
            }
            Some(ChildPermissionOwnerScope::Generation)
        }
        SurfaceSubagentOwner::DetachedTask { owner } => {
            if owner.task_id != *task_id
                || owner.task_revision > *task_revision
                || subagent.source.attempt_id != owner.attempt_id
                || task.parent_operation.as_ref() != Some(&interaction.fence.operation_id)
            {
                return None;
            }
            Some(ChildPermissionOwnerScope::Detached)
        }
    }
}

/// Commit/recovery authorization needs the same owner validation as reducer
/// scope checking, but must not depend on a caller being able to construct a
/// `ChildPermissionOwnerScope`. Keep this narrow predicate private to the
/// surface crate so actor/recovery code cannot accidentally broaden Thread
/// scope to arbitrary child interactions.
pub(crate) fn detached_child_permission_interaction_matches(
    snapshot: &SurfaceSnapshot,
    interaction: &SurfaceInteractionView,
    allow_pending_task: bool,
    allow_running_without_pending: bool,
) -> bool {
    matches!(
        child_permission_owner_scope_matches(
            snapshot,
            interaction,
            allow_pending_task,
            allow_running_without_pending,
        ),
        Some(ChildPermissionOwnerScope::Detached)
    )
}

/// Match a detached child permission interaction whose child task has already
/// terminalized.  Terminal activity clears `pending_interaction_id` as part of
/// the same durable projection, so the normal running/approval predicate can
/// no longer classify the orphaned Requested interaction.  Cleanup still must
/// prove the complete owner tuple before allowing a Thread-scoped cancellation.
pub(crate) fn detached_child_permission_interaction_terminal_matches(
    snapshot: &SurfaceSnapshot,
    interaction: &SurfaceInteractionView,
) -> bool {
    if !matches!(
        interaction.lifecycle,
        SurfaceInteractionLifecycle::Requested
    ) {
        return false;
    }
    let (context, owner, tool_call_id, authority) = match child_permission_request(interaction) {
        Some(parts) => parts,
        None => return false,
    };
    let SurfaceInteractionRequest::PermissionRequest {
        reason,
        permissions,
        ..
    } = &interaction.request
    else {
        return false;
    };
    let SurfacePermissionOwnerRef::Child {
        task_id,
        task_revision,
        agent_id,
        agent_revision,
        activity_id,
        turn_id,
        tool_call_id: owner_tool_call_id,
    } = owner
    else {
        return false;
    };
    if context.origin != super::interaction::SurfacePermissionOrigin::ChildAgent
        || owner_tool_call_id != tool_call_id
        || activity_id.as_str() != tool_call_id.as_str()
        || !child_permission_tool_authority_matches(
            context,
            reason.as_ref(),
            permissions,
            authority,
        )
        || !interaction_authority_matches(snapshot, &interaction.fence, authority)
        || agent_revision.get() == 0
    {
        return false;
    }
    let Some(task) = snapshot.tasks.iter().find(|task| task.task_id == *task_id) else {
        return false;
    };
    let Some(subagent) = snapshot
        .subagents
        .iter()
        .find(|subagent| subagent.subagent_id == *agent_id)
    else {
        return false;
    };
    if task.task_type != SurfaceTaskType::Subagent
        || task.subagent_id.as_ref() != Some(agent_id)
        || task_revision > &task.revision
        || task.pending_interaction_id.is_some()
        || !matches!(
            task.status,
            SurfaceTaskStatus::Stopped
                | SurfaceTaskStatus::Completed
                | SurfaceTaskStatus::Failed
                | SurfaceTaskStatus::Blocked
                | SurfaceTaskStatus::Cancelled
        )
        || task.completed_at.is_none()
        || subagent.task_id != *task_id
        || subagent.source.source_sequence < agent_revision.get()
        || subagent.source.turn_id != *turn_id
        || !matches!(
            subagent.status,
            SurfaceSubagentStatus::Completed
                | SurfaceSubagentStatus::Failed
                | SurfaceSubagentStatus::Blocked
                | SurfaceSubagentStatus::Cancelled
        )
    {
        return false;
    }
    let SurfaceSubagentOwner::DetachedTask { owner } = &subagent.owner else {
        return false;
    };
    owner.task_id == *task_id
        && owner.task_revision <= *task_revision
        && subagent.source.attempt_id == owner.attempt_id
        && task.parent_operation.as_ref() == Some(&interaction.fence.operation_id)
}

/// Counterpart to [`detached_child_permission_interaction_matches`] for the
/// historical generation scope. Keeping both predicates beside the reducer's
/// owner classifier prevents commit authorization from treating a malformed
/// or detached child permission as an ordinary foreground interaction.
pub(crate) fn generation_child_permission_interaction_matches(
    snapshot: &SurfaceSnapshot,
    interaction: &SurfaceInteractionView,
    allow_pending_task: bool,
    allow_running_without_pending: bool,
) -> bool {
    matches!(
        child_permission_owner_scope_matches(
            snapshot,
            interaction,
            allow_pending_task,
            allow_running_without_pending,
        ),
        Some(ChildPermissionOwnerScope::Generation)
    )
}

fn interaction_is_child_permission(interaction: &SurfaceInteractionView) -> bool {
    matches!(
        &interaction.request,
        SurfaceInteractionRequest::PermissionRequest { context, .. }
            if context.origin == super::interaction::SurfacePermissionOrigin::ChildAgent
                || matches!(&context.owner, SurfacePermissionOwnerRef::Child { .. })
    )
}

fn interaction_generation_scope_matches(
    snapshot: &SurfaceSnapshot,
    scope: &SurfaceScope,
    fence: &SurfaceOperationFence,
) -> bool {
    matches!(scope, SurfaceScope::Generation { .. })
        && interaction_scope_owns_generation(snapshot, scope, fence)
}

fn interaction_scope_owns_generation(
    snapshot: &SurfaceSnapshot,
    scope: &SurfaceScope,
    fence: &SurfaceOperationFence,
) -> bool {
    if snapshot_generation(snapshot, fence).is_none() {
        return false;
    }
    match scope {
        SurfaceScope::Generation { fence: scoped } => {
            scoped == fence
                && !snapshot
                    .background_operations
                    .iter()
                    .any(|operation| operation.operation_id == fence.operation_id)
        }
        SurfaceScope::Background { fence: scoped } => {
            scoped.operation_fence == *fence
                && snapshot
                    .background_operations
                    .iter()
                    .any(|operation| operation.fence == *scoped)
        }
        _ => false,
    }
}

fn interaction_scope_matches_event(
    snapshot: &SurfaceSnapshot,
    batch: &SurfaceCommitBatch,
    scope: &SurfaceScope,
    patch: &InteractionPatch,
) -> bool {
    match patch {
        InteractionPatch::Requested { interaction } => {
            if interaction_is_child_permission(interaction) {
                return match child_permission_owner_scope_matches(
                    snapshot,
                    interaction,
                    false,
                    false,
                ) {
                    Some(ChildPermissionOwnerScope::Generation) => {
                        interaction_generation_scope_matches(snapshot, scope, &interaction.fence)
                    }
                    Some(ChildPermissionOwnerScope::Detached) => {
                        matches!(scope, SurfaceScope::Thread)
                    }
                    None => false,
                };
            }
            interaction_scope_owns_generation(snapshot, scope, &interaction.fence)
        }
        InteractionPatch::Transferred {
            interaction_id,
            background_fence,
            ..
        } => {
            let child = snapshot
                .interactions
                .iter()
                .find(|interaction| interaction.interaction_id == *interaction_id)
                .is_some_and(interaction_is_child_permission);
            !child
                && matches!(
                    scope,
                    SurfaceScope::Background { fence } if fence == background_fence
                )
        }
        InteractionPatch::ContinuationDispatchStarted { .. }
        | InteractionPatch::ContinuationDispatchConsumed { .. } => {
            matches!(scope, SurfaceScope::Thread)
        }
        _ => {
            let Some(interaction) = interaction_view_for_patch(snapshot, batch, patch) else {
                // Preserve the reducer's historical error classification for
                // a missing interaction: scope validation should only narrow
                // child-owned events, while `apply_interaction_patch` still
