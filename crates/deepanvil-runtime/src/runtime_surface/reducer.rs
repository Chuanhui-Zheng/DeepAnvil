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
