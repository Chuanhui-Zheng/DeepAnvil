use super::commands::{
    ClosedThreadReceipt, EphemeralThreadPersistence, HostReceiptAckRequirement,
    HostReceiptIdentityPair, HostReceiptRequirementIdentity, MutationCommitAck,
    OperationTerminalAckRequirement, OperationTerminalAtCursor, RetainedShutdownOutput,
    ShutdownBarrierPlan, ShutdownBarrierRecord, ShutdownBarrierState, ShutdownHostOutput,
    ShutdownOperationPlan, ShutdownOperationSourcePhase, ShutdownRequestCause,
    ShutdownSelectedCause, ShutdownThreadPlan, SurfaceCommitBatch,
    SurfaceCommitBatchPreflightResult, SurfaceEvent, SurfaceEventEnvelope,
    SurfaceHostShutdownReceipt, SurfaceHostShutdownStage, SurfaceSessionCatalogAction,
    SurfaceSessionCatalogReceipt, ThreadCursorAckRequirement,
};
use super::commit::ImmutableShutdownLedger;
use super::identity::{
    CanonicalPath, CommitClass, CursorSourceRevision, DisplayText, DurableRevision,
    HostIncarnation, HostLifecycleRevision, InteractionRevision, LiveRevision, NonEmptyText,
    NonEmptyVec, PolicyEpoch, SafeDiagnosticText, SequenceNumber, SessionCatalogRevision,
    Sha256Digest, SurfaceBackgroundFence, SurfaceBackgroundOwnerToken, SurfaceCommitId,
    SurfaceCursor, SurfaceEventId, SurfaceFinalizeIntentId, SurfaceGenerationId, SurfaceGoalId,
    SurfaceInteractionId, SurfaceItemId, SurfaceOperationFence, SurfaceOperationId,
    SurfaceRequestId, SurfaceScope, SurfaceSettlementId, SurfaceSubagentId, SurfaceTaskFence,
    SurfaceTaskId, SurfaceThreadId, SurfaceToolCallId, SurfaceTurnId, SurfaceWorkflowRunId,
    TaskRevision, ThreadOwnerEpoch, UnixMillis, UuidV7, canonical_background_fence_v1,
};
use super::interaction::{
    AuthorityFingerprint, DurableInteractionContinuationAnswer, InteractionCancelReason,
    InteractionExpiryDeadline, InteractionPatch, InteractionUnavailableDisposition,
    SurfaceInteractionKind, SurfaceInteractionLifecycle, SurfaceInteractionRequest,
    SurfaceInteractionResolutionReceipt, SurfaceInteractionRoute, SurfaceInteractionView,
    SurfaceMcpElicitationRequest, SurfacePermissionContext, SurfacePermissionProfile,
    SurfaceToolRequest, SurfaceUserInputQuestionnaire,
};
#[cfg(test)]
use super::operation::GenerationExecutionFailureClass;
use super::operation::{
    AdmittedInput, FinalizationDegradedCause, GenerationRecord, GenerationStartedWitness,
    GenerationStopReason, InputResolutionErrorCode, OperationFinalizationCause, OperationRecord,
    OperationTerminal, OperationTerminalRecord, PendingControlIntent, SurfaceAgentLoopTurn,
    SurfaceResolvedInputFact, SurfaceSettlementReceipt, SuspendedFinalizationCause,
    SuspensionCause, UsageTotals,
};
use super::projection::{
    AssistantPatch, FirstOperationCompletionPolicy, GoalPatchEnvelope, ItemPatch, McpCatalogPatch,
    OperationPatch, PinnedContextPatch, SessionPatch, SettingsPatch, SubagentPatch,
    SurfaceContextSnapshot, SurfaceFactFamily, SurfacePlanSnapshot, SurfaceTask, SurfaceTaskStatus,
    SurfaceTaskType, SurfaceUsageSnapshot, SurfaceVerificationResult, TaskPatch, ToolPatch,
    WorkflowPatch,
};
#[cfg(test)]
use super::projection::{
    CompactionReason, CompactionState, SurfaceCapabilityCall, SurfaceCapabilityCallKind,
    SurfaceCapabilityCallState,
};
use super::reducer::{canonical_batch_digest, preflight_batch};
use crate::thread_store::JsonlThreadStore;
use deepanvil_core::external_content::ExternalSource;
use deepanvil_core::tool_types::ToolResult;
use deepanvil_platform::PlatformError;
use deepanvil_platform::fs::ExclusiveFileLock;
use deepanvil_platform::fs::{AtomicWritePolicy, atomic_write};
use serde::{Deserialize, Serialize};
#[cfg(any(test, feature = "test-utils"))]
use std::collections::HashMap;
#[cfg(test)]
use std::collections::HashSet;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::Read;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, OnceLock};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SurfaceLedgerError {
    AppendFailed,
    PartialAppend,
    CheckpointFailed,
    CheckpointIo(String),
    CommitIdentityConflict,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DurableBatchReceipt {
    pub commit_id: SurfaceCommitId,
    pub durable_revision: DurableRevision,
    pub event_count: u32,
    pub batch_digest: Sha256Digest,
    pub cursor_after: SurfaceCursor,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EphemeralBatchReceipt {
    pub commit_id: SurfaceCommitId,
    pub live_revision: LiveRevision,
    pub event_count: u32,
    pub batch_digest: Sha256Digest,
    pub cursor_after: SurfaceCursor,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SurfaceBatchReceipt {
    Recorded(DurableBatchReceipt),
    Ephemeral(EphemeralBatchReceipt),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedSurfaceCommit {
    pub commit_id: SurfaceCommitId,
    pub event_count: u32,
    pub batch_digest: Sha256Digest,
    pub cursor_before: SurfaceCursor,
    pub cursor_after: SurfaceCursor,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CommitProbe {
    Absent,
    Prepared(PreparedSurfaceCommit),
    Present(SurfaceBatchReceipt),
    Conflict,
}

pub trait SurfaceCommitLedger {
    fn append_complete_batch(
        &mut self,
        batch: &SurfaceCommitBatch,
    ) -> Result<SurfaceBatchReceipt, SurfaceLedgerError>;

    fn checkpoint(&mut self, receipt: &SurfaceBatchReceipt) -> Result<(), SurfaceLedgerError>;

    fn probe_commit(&self, commit_id: &SurfaceCommitId, digest: &Sha256Digest) -> CommitProbe;

    /// Returns the durable receipt for a commit id without requiring the
    /// caller to know the batch digest. This is used to make command retries
    /// idempotent after a lost actor reply; implementations that cannot
    /// provide an index may conservatively return `None`.
    fn lookup_commit(&self, _commit_id: &SurfaceCommitId) -> Option<SurfaceBatchReceipt> {
        None
    }

    /// Returns the source digest persisted by a committed subagent event.
    /// Keeping this lookup on the ledger makes retry identity survive actor
    /// restart instead of relying on a process-local dedupe cache.
    fn lookup_subagent_source_digest(&self, _commit_id: &SurfaceCommitId) -> Option<Sha256Digest> {
        None
    }
}

fn subagent_source_digest(batch: &SurfaceCommitBatch) -> Option<Sha256Digest> {
    batch
        .events
        .as_slice()
        .iter()
        .find_map(|event| match &event.event {
            SurfaceEvent::Subagent(SubagentPatch::Started { subagent, .. }) => {
                Some(subagent.as_subagent().source.source_digest)
            }
            SurfaceEvent::Subagent(SubagentPatch::Progress { source, .. })
            | SurfaceEvent::Subagent(SubagentPatch::ChildThreadBound { source, .. })
            | SurfaceEvent::Subagent(SubagentPatch::Completed { source, .. }) => {
                Some(source.source_digest)
            }
            SurfaceEvent::Subagent(SubagentPatch::Stopped { .. })
            | SurfaceEvent::Subagent(SubagentPatch::Settled { .. }) => None,
            _ => None,
        })
}

pub struct InMemorySurfaceCommitLedger {
    cursor: SurfaceCursor,
    receipts: BTreeMap<SurfaceCommitId, EphemeralBatchReceipt>,
    committed: Vec<SurfaceCommitBatch>,
}

impl InMemorySurfaceCommitLedger {
    pub fn new(cursor: SurfaceCursor) -> Self {
        Self {
            cursor,
            receipts: BTreeMap::new(),
            committed: Vec::new(),
        }
    }

    pub fn recover_batches(&self) -> RecoveredSurfaceBatches {
        RecoveredSurfaceBatches {
            committed: self.committed.clone(),
            prepared: None,
        }
    }

    fn receipt_for(
        &self,
        commit_id: &SurfaceCommitId,
        digest: &Sha256Digest,
    ) -> Result<Option<EphemeralBatchReceipt>, SurfaceLedgerError> {
        let Some(receipt) = self.receipts.get(commit_id) else {
            return Ok(None);
        };
        if &receipt.batch_digest != digest {
            return Err(SurfaceLedgerError::CommitIdentityConflict);
        }
        Ok(Some(receipt.clone()))
    }
}

impl SurfaceCommitLedger for InMemorySurfaceCommitLedger {
    fn append_complete_batch(
        &mut self,
        batch: &SurfaceCommitBatch,
    ) -> Result<SurfaceBatchReceipt, SurfaceLedgerError> {
        let (incarnation, live_revision, commit_id) = match &batch.commit_class {
            CommitClass::Ephemeral {
                incarnation,
                live_revision,
                commit_id,
            } => (incarnation, *live_revision, commit_id),
            CommitClass::Recorded { .. } => {
                return Err(SurfaceLedgerError::CommitIdentityConflict);
            }
        };
        if let Some(receipt) = self.receipt_for(commit_id, &batch.batch_digest)? {
            return (receipt.cursor_after == batch.cursor_after
                && receipt.event_count == batch.event_count)
                .then_some(SurfaceBatchReceipt::Ephemeral(receipt))
                .ok_or(SurfaceLedgerError::CommitIdentityConflict);
        }
        let next_live_revision = match self.cursor.source_revision {
            CursorSourceRevision::Ephemeral { live_revision } => LiveRevision::try_new(
                live_revision
                    .get()
                    .checked_add(1)
                    .ok_or(SurfaceLedgerError::CommitIdentityConflict)?,
            )
            .map_err(|_| SurfaceLedgerError::CommitIdentityConflict)?,
            CursorSourceRevision::Recorded { .. } => {
                return Err(SurfaceLedgerError::CommitIdentityConflict);
            }
        };
        let cursor_revision_matches = matches!(
            batch.cursor_after.source_revision,
            CursorSourceRevision::Ephemeral { live_revision: cursor_revision }
                if cursor_revision == live_revision
        );
        let envelopes_match = batch.events.as_slice().iter().all(|event| {
            event.commit_class == batch.commit_class && event.ordinal < batch.event_count
        });
        if batch.cursor_before != self.cursor
            || batch.cursor_after.thread_id != self.cursor.thread_id
            || batch.cursor_after.incarnation != self.cursor.incarnation
            || incarnation != &self.cursor.incarnation
            || live_revision != next_live_revision
            || !cursor_revision_matches
            || batch.cursor_after.next_seq.get()
                != self
                    .cursor
                    .next_seq
                    .get()
                    .checked_add(u64::from(batch.event_count))
                    .ok_or(SurfaceLedgerError::CommitIdentityConflict)?
            || batch.event_count != batch.events.as_slice().len() as u32
            || !envelopes_match
            || canonical_batch_digest(batch) != batch.batch_digest
        {
            return Err(SurfaceLedgerError::CommitIdentityConflict);
        }
        let receipt = EphemeralBatchReceipt {
            commit_id: commit_id.clone(),
            live_revision,
            event_count: batch.event_count,
            batch_digest: batch.batch_digest.clone(),
            cursor_after: batch.cursor_after.clone(),
        };
        self.cursor = batch.cursor_after.clone();
        self.receipts.insert(commit_id.clone(), receipt.clone());
        self.committed.push(batch.clone());
        Ok(SurfaceBatchReceipt::Ephemeral(receipt))
    }

    fn checkpoint(&mut self, receipt: &SurfaceBatchReceipt) -> Result<(), SurfaceLedgerError> {
        let SurfaceBatchReceipt::Ephemeral(receipt) = receipt else {
            return Err(SurfaceLedgerError::CommitIdentityConflict);
        };
        self.receipt_for(&receipt.commit_id, &receipt.batch_digest)?
            .filter(|stored| stored == receipt)
            .map(|_| ())
            .ok_or(SurfaceLedgerError::CommitIdentityConflict)
    }

    fn probe_commit(&self, commit_id: &SurfaceCommitId, digest: &Sha256Digest) -> CommitProbe {
        match self.receipt_for(commit_id, digest) {
            Ok(Some(receipt)) => CommitProbe::Present(SurfaceBatchReceipt::Ephemeral(receipt)),
            Ok(None) => CommitProbe::Absent,
            Err(_) => CommitProbe::Conflict,
        }
    }

    fn lookup_commit(&self, commit_id: &SurfaceCommitId) -> Option<SurfaceBatchReceipt> {
        self.receipts
            .get(commit_id)
            .cloned()
            .map(SurfaceBatchReceipt::Ephemeral)
    }

    fn lookup_subagent_source_digest(&self, commit_id: &SurfaceCommitId) -> Option<Sha256Digest> {
        self.committed
            .iter()
            .find(|batch| SurfaceCommitIndex::commit_id(batch) == commit_id)
            .and_then(subagent_source_digest)
    }
}

pub(crate) enum RuntimeSurfaceCommitLedger {
    Recorded(JsonlSurfaceCommitLedger),
    Ephemeral(InMemorySurfaceCommitLedger),
}

type SurfaceBatchReplay<'a> =
    Box<dyn Iterator<Item = Result<(bool, SurfaceCommitBatch), SurfaceLedgerError>> + 'a>;

impl RuntimeSurfaceCommitLedger {
    pub(crate) fn set_prepared_tool_history(
        &mut self,
        batch: &SurfaceCommitBatch,
        history: Vec<(SurfaceToolCallId, StoredExternalToolHistory)>,
    ) {
        if let Self::Recorded(ledger) = self {
            ledger.prepared_tool_history = (!history.is_empty()).then(|| PreparedToolHistory {
                commit_id: SurfaceCommitIndex::commit_id(batch).clone(),
                results: history,
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn recover_batches(&self) -> Result<RecoveredSurfaceBatches, SurfaceLedgerError> {
        match self {
            Self::Recorded(ledger) => ledger.recover_batches(),
            Self::Ephemeral(ledger) => Ok(ledger.recover_batches()),
        }
    }

    pub(crate) fn replay_batches(&self) -> Result<SurfaceBatchReplay<'_>, SurfaceLedgerError> {
        match self {
            Self::Recorded(ledger) => Ok(Box::new(ledger.replay_batches()?)),
            Self::Ephemeral(ledger) => Ok(Box::new(
                ledger
                    .committed
                    .iter()
                    .cloned()
                    .map(|batch| Ok((true, batch))),
            )),
        }
    }

    pub(crate) fn find_committed_batch(
        &self,
        predicate: impl Fn(&SurfaceCommitBatch) -> bool,
    ) -> Result<Option<SurfaceCommitBatch>, SurfaceLedgerError> {
        let mut found = None;
        for entry in self.replay_batches()? {
            let (committed, batch) = entry?;
            if committed && found.is_none() && predicate(&batch) {
                found = Some(batch);
            }
        }
        Ok(found)
    }
}

impl SurfaceCommitLedger for RuntimeSurfaceCommitLedger {
    fn append_complete_batch(
        &mut self,
        batch: &SurfaceCommitBatch,
    ) -> Result<SurfaceBatchReceipt, SurfaceLedgerError> {
        match self {
            Self::Recorded(ledger) => ledger.append_complete_batch(batch),
            Self::Ephemeral(ledger) => ledger.append_complete_batch(batch),
        }
    }

    fn checkpoint(&mut self, receipt: &SurfaceBatchReceipt) -> Result<(), SurfaceLedgerError> {
        match self {
            Self::Recorded(ledger) => ledger.checkpoint(receipt),
            Self::Ephemeral(ledger) => ledger.checkpoint(receipt),
        }
    }

    fn probe_commit(&self, commit_id: &SurfaceCommitId, digest: &Sha256Digest) -> CommitProbe {
        match self {
            Self::Recorded(ledger) => ledger.probe_commit(commit_id, digest),
            Self::Ephemeral(ledger) => ledger.probe_commit(commit_id, digest),
        }
    }

    fn lookup_commit(&self, commit_id: &SurfaceCommitId) -> Option<SurfaceBatchReceipt> {
        match self {
            Self::Recorded(ledger) => ledger.lookup_commit(commit_id),
            Self::Ephemeral(ledger) => ledger.lookup_commit(commit_id),
        }
    }

    fn lookup_subagent_source_digest(&self, commit_id: &SurfaceCommitId) -> Option<Sha256Digest> {
        match self {
            Self::Recorded(ledger) => ledger.lookup_subagent_source_digest(commit_id),
            Self::Ephemeral(ledger) => ledger.lookup_subagent_source_digest(commit_id),
        }
    }
}

#[derive(Clone, PartialEq)]
pub struct RecoveredSurfaceBatches {
    pub committed: Vec<SurfaceCommitBatch>,
    pub prepared: Option<SurfaceCommitBatch>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredBackgroundFenceV1 {
    operation_fence: SurfaceOperationFence,
    background_owner_token: [u8; 32],
}

impl StoredBackgroundFenceV1 {
    fn from_live(fence: &SurfaceBackgroundFence) -> Result<Self, SurfaceLedgerError> {
        let value = serde_json::to_value(canonical_background_fence_v1(fence))
            .map_err(|_| SurfaceLedgerError::AppendFailed)?;
        serde_json::from_value(value).map_err(|_| SurfaceLedgerError::AppendFailed)
    }

    fn into_live(self) -> SurfaceBackgroundFence {
        SurfaceBackgroundFence {
            operation_fence: self.operation_fence,
            background_owner_token: SurfaceBackgroundOwnerToken::new(self.background_owner_token),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum StoredScopeV1 {
    Thread,
    Operation {
        operation_id: SurfaceOperationId,
    },
    Generation {
        fence: SurfaceOperationFence,
    },
    Background {
        fence: StoredBackgroundFenceV1,
    },
    Goal {
        goal_id: SurfaceGoalId,
        causative_generation: Option<SurfaceOperationFence>,
    },
}

impl StoredScopeV1 {
    fn from_live(scope: &SurfaceScope) -> Result<Self, SurfaceLedgerError> {
        Ok(match scope {
            SurfaceScope::Thread => Self::Thread,
            SurfaceScope::Operation { operation_id } => Self::Operation {
                operation_id: operation_id.clone(),
            },
            SurfaceScope::Generation { fence } => Self::Generation {
                fence: fence.clone(),
            },
            SurfaceScope::Background { fence } => Self::Background {
                fence: StoredBackgroundFenceV1::from_live(fence)?,
            },
            SurfaceScope::Goal {
                goal_id,
                causative_generation,
            } => Self::Goal {
                goal_id: goal_id.clone(),
                causative_generation: causative_generation.clone(),
            },
        })
    }

    fn into_live(self) -> SurfaceScope {
        match self {
            Self::Thread => SurfaceScope::Thread,
            Self::Operation { operation_id } => SurfaceScope::Operation { operation_id },
            Self::Generation { fence } => SurfaceScope::Generation { fence },
            Self::Background { fence } => SurfaceScope::Background {
                fence: fence.into_live(),
            },
            Self::Goal {
                goal_id,
                causative_generation,
            } => SurfaceScope::Goal {
                goal_id,
                causative_generation,
            },
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum StoredOperationPatchV1 {
    Requested {
        operation: OperationRecord,
    },
    ReservationQueueChanged {
        operation_id: SurfaceOperationId,
        reservation_sequence: SequenceNumber,
        ready_for_admission: bool,
        queue_position: u32,
    },
    Admitted {
        operation_id: SurfaceOperationId,
        logical_turn_id: SurfaceTurnId,
        input: AdmittedInput,
        first_generation: GenerationRecord,
    },
    InputBindingsResolved {
        fence: SurfaceOperationFence,
        input_item_id: SurfaceItemId,
        fact: SurfaceResolvedInputFact,
    },
    InputBindingsFailed {
        fence: SurfaceOperationFence,
        input_item_id: SurfaceItemId,
        code: InputResolutionErrorCode,
        message: SafeDiagnosticText,
    },
    ControlIntentCommitted {
        operation_id: SurfaceOperationId,
        request_id: SurfaceRequestId,
        intent: PendingControlIntent,
    },
    GenerationReserved {
        generation: GenerationRecord,
    },
    GenerationStarted {
        fence: SurfaceOperationFence,
        witness: GenerationStartedWitness,
    },
    AgentLoopTurnStarted {
        turn: SurfaceAgentLoopTurn,
    },
    ModelRouteSelected {
        fence: SurfaceOperationFence,
        requested_model: NonEmptyText,
        actual_model: NonEmptyText,
        reason: NonEmptyText,
    },
    VerificationStarted {
        fence: SurfaceOperationFence,
        verification_id: UuidV7,
        command: NonEmptyText,
    },
    VerificationCompleted {
        fence: SurfaceOperationFence,
        verification_id: UuidV7,
        result: SurfaceVerificationResult,
    },
    GenerationStopped {
        fence: SurfaceOperationFence,
        reason: GenerationStopReason,
        usage_delta: UsageTotals,
    },
    GenerationTransferred {
        fence: SurfaceOperationFence,
        background_fence: StoredBackgroundFenceV1,
        task_id: Option<SurfaceTaskId>,
    },
    Suspended {
        operation_id: SurfaceOperationId,
        cause: SuspensionCause,
    },
    SuspensionRebasedAfterUnstartedResume {
        operation_id: SurfaceOperationId,
        previous_cause: SuspensionCause,
        replacement_fence: SurfaceOperationFence,
        rebased_cause: SuspensionCause,
    },
    RecoveryRequired {
        operation_id: SurfaceOperationId,
        last_generation: SurfaceGenerationId,
    },
    FinalizationStarted {
        operation_id: SurfaceOperationId,
        finalize_intent_id: SurfaceFinalizeIntentId,
        terminal_commit_id: SurfaceCommitId,
        selected_cause: OperationFinalizationCause,
        suspended_cause: Option<SuspendedFinalizationCause>,
        expected_settlements: Vec<SurfaceSettlementId>,
    },
    FinalizationSettlementRecorded {
        operation_id: SurfaceOperationId,
        finalize_intent_id: SurfaceFinalizeIntentId,
        receipt: SurfaceSettlementReceipt,
    },
    FinalizationDegraded {
        operation_id: SurfaceOperationId,
        finalize_intent_id: SurfaceFinalizeIntentId,
        cause: FinalizationDegradedCause,
        last_error: DisplayText,
    },
    Terminal {
        record: OperationTerminalRecord,
    },
}

impl StoredOperationPatchV1 {
    fn from_live(patch: &OperationPatch) -> Result<Self, SurfaceLedgerError> {
        Ok(match patch {
            OperationPatch::Requested { operation } => Self::Requested {
                operation: operation.clone(),
            },
            OperationPatch::ReservationQueueChanged {
                operation_id,
                reservation_sequence,
                ready_for_admission,
                queue_position,
            } => Self::ReservationQueueChanged {
                operation_id: operation_id.clone(),
                reservation_sequence: *reservation_sequence,
                ready_for_admission: *ready_for_admission,
                queue_position: *queue_position,
            },
            OperationPatch::Admitted {
                operation_id,
                logical_turn_id,
                input,
                first_generation,
            } => Self::Admitted {
                operation_id: operation_id.clone(),
                logical_turn_id: logical_turn_id.clone(),
                input: input.clone(),
                first_generation: first_generation.clone(),
            },
            OperationPatch::InputBindingsResolved {
                fence,
                input_item_id,
                fact,
            } => Self::InputBindingsResolved {
                fence: fence.clone(),
                input_item_id: input_item_id.clone(),
                fact: fact.clone(),
            },
            OperationPatch::InputBindingsFailed {
                fence,
                input_item_id,
                code,
                message,
            } => Self::InputBindingsFailed {
                fence: fence.clone(),
                input_item_id: input_item_id.clone(),
                code: *code,
                message: message.clone(),
            },
            OperationPatch::ControlIntentCommitted {
                operation_id,
                request_id,
                intent,
            } => Self::ControlIntentCommitted {
                operation_id: operation_id.clone(),
                request_id: request_id.clone(),
                intent: intent.clone(),
            },
            OperationPatch::GenerationReserved { generation } => Self::GenerationReserved {
                generation: generation.clone(),
            },
            OperationPatch::GenerationStarted { fence, witness } => Self::GenerationStarted {
                fence: fence.clone(),
                witness: witness.clone(),
            },
            OperationPatch::AgentLoopTurnStarted { turn } => {
                Self::AgentLoopTurnStarted { turn: turn.clone() }
            }
            OperationPatch::ModelRouteSelected {
                fence,
                requested_model,
                actual_model,
                reason,
            } => Self::ModelRouteSelected {
                fence: fence.clone(),
                requested_model: requested_model.clone(),
                actual_model: actual_model.clone(),
                reason: reason.clone(),
            },
            OperationPatch::VerificationStarted {
                fence,
                verification_id,
                command,
            } => Self::VerificationStarted {
                fence: fence.clone(),
                verification_id: verification_id.clone(),
                command: command.clone(),
            },
            OperationPatch::VerificationCompleted {
                fence,
                verification_id,
                result,
            } => Self::VerificationCompleted {
                fence: fence.clone(),
                verification_id: verification_id.clone(),
                result: result.clone(),
            },
            OperationPatch::GenerationStopped {
                fence,
                reason,
                usage_delta,
            } => Self::GenerationStopped {
                fence: fence.clone(),
                reason: reason.clone(),
                usage_delta: usage_delta.clone(),
            },
            OperationPatch::GenerationTransferred {
                fence,
                background_fence,
                task_id,
            } => Self::GenerationTransferred {
                fence: fence.clone(),
                background_fence: StoredBackgroundFenceV1::from_live(background_fence)?,
                task_id: task_id.clone(),
            },
            OperationPatch::Suspended {
                operation_id,
                cause,
            } => Self::Suspended {
                operation_id: operation_id.clone(),
                cause: cause.clone(),
            },
            OperationPatch::SuspensionRebasedAfterUnstartedResume {
                operation_id,
                previous_cause,
                replacement_fence,
                rebased_cause,
            } => Self::SuspensionRebasedAfterUnstartedResume {
                operation_id: operation_id.clone(),
                previous_cause: previous_cause.clone(),
                replacement_fence: replacement_fence.clone(),
                rebased_cause: rebased_cause.clone(),
            },
            OperationPatch::RecoveryRequired {
                operation_id,
                last_generation,
            } => Self::RecoveryRequired {
                operation_id: operation_id.clone(),
                last_generation: *last_generation,
            },
            OperationPatch::FinalizationStarted {
                operation_id,
                finalize_intent_id,
                terminal_commit_id,
                selected_cause,
                suspended_cause,
                expected_settlements,
            } => Self::FinalizationStarted {
                operation_id: operation_id.clone(),
                finalize_intent_id: finalize_intent_id.clone(),
                terminal_commit_id: terminal_commit_id.clone(),
                selected_cause: selected_cause.clone(),
                suspended_cause: suspended_cause.clone(),
                expected_settlements: expected_settlements.clone(),
            },
            OperationPatch::FinalizationSettlementRecorded {
                operation_id,
                finalize_intent_id,
                receipt,
            } => Self::FinalizationSettlementRecorded {
                operation_id: operation_id.clone(),
                finalize_intent_id: finalize_intent_id.clone(),
                receipt: receipt.clone(),
            },
            OperationPatch::FinalizationDegraded {
                operation_id,
                finalize_intent_id,
                cause,
                last_error,
            } => Self::FinalizationDegraded {
                operation_id: operation_id.clone(),
                finalize_intent_id: finalize_intent_id.clone(),
                cause: cause.clone(),
                last_error: last_error.clone(),
            },
            OperationPatch::Terminal { record } => Self::Terminal {
                record: record.clone(),
            },
        })
    }

    fn into_live(self) -> OperationPatch {
        match self {
            Self::Requested { operation } => OperationPatch::Requested { operation },
            Self::ReservationQueueChanged {
                operation_id,
                reservation_sequence,
                ready_for_admission,
                queue_position,
            } => OperationPatch::ReservationQueueChanged {
                operation_id,
                reservation_sequence,
                ready_for_admission,
                queue_position,
            },
            Self::Admitted {
                operation_id,
                logical_turn_id,
                input,
                first_generation,
            } => OperationPatch::Admitted {
                operation_id,
                logical_turn_id,
                input,
                first_generation,
            },
            Self::InputBindingsResolved {
                fence,
                input_item_id,
                fact,
            } => OperationPatch::InputBindingsResolved {
                fence,
                input_item_id,
                fact,
            },
            Self::InputBindingsFailed {
                fence,
                input_item_id,
                code,
                message,
            } => OperationPatch::InputBindingsFailed {
                fence,
                input_item_id,
                code,
                message,
            },
            Self::ControlIntentCommitted {
                operation_id,
                request_id,
                intent,
            } => OperationPatch::ControlIntentCommitted {
                operation_id,
                request_id,
                intent,
            },
            Self::GenerationReserved { generation } => {
                OperationPatch::GenerationReserved { generation }
            }
            Self::GenerationStarted { fence, witness } => {
                OperationPatch::GenerationStarted { fence, witness }
            }
            Self::AgentLoopTurnStarted { turn } => OperationPatch::AgentLoopTurnStarted { turn },
            Self::ModelRouteSelected {
                fence,
                requested_model,
                actual_model,
                reason,
            } => OperationPatch::ModelRouteSelected {
                fence,
                requested_model,
                actual_model,
                reason,
            },
            Self::VerificationStarted {
                fence,
                verification_id,
                command,
            } => OperationPatch::VerificationStarted {
                fence,
                verification_id,
                command,
            },
            Self::VerificationCompleted {
                fence,
                verification_id,
                result,
            } => OperationPatch::VerificationCompleted {
                fence,
                verification_id,
                result,
            },
            Self::GenerationStopped {
                fence,
                reason,
                usage_delta,
            } => OperationPatch::GenerationStopped {
                fence,
                reason,
                usage_delta,
            },
            Self::GenerationTransferred {
                fence,
                background_fence,
                task_id,
            } => OperationPatch::GenerationTransferred {
                fence,
                background_fence: background_fence.into_live(),
                task_id,
            },
            Self::Suspended {
                operation_id,
                cause,
            } => OperationPatch::Suspended {
                operation_id,
                cause,
            },
            Self::SuspensionRebasedAfterUnstartedResume {
                operation_id,
                previous_cause,
                replacement_fence,
                rebased_cause,
            } => OperationPatch::SuspensionRebasedAfterUnstartedResume {
                operation_id,
                previous_cause,
                replacement_fence,
                rebased_cause,
            },
            Self::RecoveryRequired {
                operation_id,
                last_generation,
            } => OperationPatch::RecoveryRequired {
                operation_id,
                last_generation,
            },
            Self::FinalizationStarted {
                operation_id,
                finalize_intent_id,
                terminal_commit_id,
                selected_cause,
                suspended_cause,
                expected_settlements,
            } => OperationPatch::FinalizationStarted {
                operation_id,
                finalize_intent_id,
                terminal_commit_id,
                selected_cause,
                suspended_cause,
                expected_settlements,
            },
            Self::FinalizationSettlementRecorded {
                operation_id,
                finalize_intent_id,
                receipt,
            } => OperationPatch::FinalizationSettlementRecorded {
                operation_id,
                finalize_intent_id,
                receipt,
            },
            Self::FinalizationDegraded {
                operation_id,
                finalize_intent_id,
                cause,
                last_error,
            } => OperationPatch::FinalizationDegraded {
                operation_id,
                finalize_intent_id,
                cause,
                last_error,
            },
            Self::Terminal { record } => OperationPatch::Terminal { record },
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredTaskV1 {
    task_id: SurfaceTaskId,
    revision: TaskRevision,
    task_type: SurfaceTaskType,
    status: SurfaceTaskStatus,
    backgrounded: bool,
    description: DisplayText,
    created_at: UnixMillis,
    started_at: Option<UnixMillis>,
    completed_at: Option<UnixMillis>,
    parent_operation: Option<SurfaceOperationId>,
    parent_task_id: Option<SurfaceTaskId>,
    background_fence: Option<StoredBackgroundFenceV1>,
    workflow_run_id: Option<SurfaceWorkflowRunId>,
    subagent_id: Option<SurfaceSubagentId>,
    pending_interaction_id: Option<SurfaceInteractionId>,
    usage: Option<UsageTotals>,
    result: Option<DisplayText>,
    error: Option<DisplayText>,
    #[serde(default)]
    retry_count: u32,
    #[serde(default)]
    output_truncated: bool,
}

impl StoredTaskV1 {
    fn from_live(task: &SurfaceTask) -> Result<Self, SurfaceLedgerError> {
        Ok(Self {
            task_id: task.task_id.clone(),
            revision: task.revision,
            task_type: task.task_type,
            status: task.status,
            backgrounded: task.backgrounded,
            description: task.description.clone(),
            created_at: task.created_at,
            started_at: task.started_at,
            completed_at: task.completed_at,
            parent_operation: task.parent_operation.clone(),
            parent_task_id: task.parent_task_id.clone(),
            background_fence: task
                .background_fence
                .as_ref()
                .map(StoredBackgroundFenceV1::from_live)
                .transpose()?,
            workflow_run_id: task.workflow_run_id.clone(),
            subagent_id: task.subagent_id.clone(),
            pending_interaction_id: task.pending_interaction_id.clone(),
            usage: task.usage.clone(),
            result: task.result.clone(),
            error: task.error.clone(),
            retry_count: task.retry_count,
            output_truncated: task.output_truncated,
        })
    }

    fn into_live(self) -> SurfaceTask {
        SurfaceTask {
            task_id: self.task_id,
            revision: self.revision,
            task_type: self.task_type,
            status: self.status,
            backgrounded: self.backgrounded,
            description: self.description,
            created_at: self.created_at,
            started_at: self.started_at,
            completed_at: self.completed_at,
            parent_operation: self.parent_operation,
            parent_task_id: self.parent_task_id,
            background_fence: self
                .background_fence
                .map(StoredBackgroundFenceV1::into_live),
            workflow_run_id: self.workflow_run_id,
            subagent_id: self.subagent_id,
            pending_interaction_id: self.pending_interaction_id,
            usage: self.usage,
            result: self.result,
            error: self.error,
            retry_count: self.retry_count,
            output_truncated: self.output_truncated,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum StoredTaskPatchV1 {
    Upserted {
        expected_revision: Option<TaskRevision>,
        task: StoredTaskV1,
    },
    StatusChanged {
        task_id: SurfaceTaskId,
        expected_revision: TaskRevision,
        next_revision: TaskRevision,
        status: SurfaceTaskStatus,
        completed_at: Option<UnixMillis>,
        result: Option<DisplayText>,
        error: Option<DisplayText>,
    },
    InteractionChanged {
        task_id: SurfaceTaskId,
        expected_revision: TaskRevision,
        next_revision: TaskRevision,
        status: SurfaceTaskStatus,
        pending_interaction_id: Option<SurfaceInteractionId>,
    },
    OwnershipChanged {
        task_id: SurfaceTaskId,
        expected_revision: TaskRevision,
        next_revision: TaskRevision,
        backgrounded: bool,
        background_fence: Option<StoredBackgroundFenceV1>,
    },
    Reconciled {
        source_revision: TaskRevision,
        tasks: Vec<StoredTaskV1>,
    },
}

impl StoredTaskPatchV1 {
    fn from_live(patch: &TaskPatch) -> Result<Self, SurfaceLedgerError> {
        Ok(match patch {
            TaskPatch::Upserted {
                expected_revision,
                task,
            } => Self::Upserted {
                expected_revision: *expected_revision,
                task: StoredTaskV1::from_live(task)?,
            },
            TaskPatch::StatusChanged {
                task_id,
                expected_revision,
                next_revision,
                status,
                completed_at,
                result,
                error,
            } => Self::StatusChanged {
                task_id: task_id.clone(),
                expected_revision: *expected_revision,
                next_revision: *next_revision,
                status: *status,
                completed_at: *completed_at,
                result: result.clone(),
                error: error.clone(),
            },
            TaskPatch::InteractionChanged {
                task_id,
                expected_revision,
                next_revision,
                status,
                pending_interaction_id,
            } => Self::InteractionChanged {
                task_id: task_id.clone(),
                expected_revision: *expected_revision,
                next_revision: *next_revision,
                status: *status,
                pending_interaction_id: pending_interaction_id.clone(),
            },
            TaskPatch::OwnershipChanged {
                task_id,
                expected_revision,
                next_revision,
                backgrounded,
                background_fence,
            } => Self::OwnershipChanged {
                task_id: task_id.clone(),
                expected_revision: *expected_revision,
                next_revision: *next_revision,
                backgrounded: *backgrounded,
                background_fence: background_fence
                    .as_ref()
                    .map(StoredBackgroundFenceV1::from_live)
                    .transpose()?,
            },
            TaskPatch::Reconciled {
                source_revision,
                tasks,
            } => Self::Reconciled {
                source_revision: *source_revision,
                tasks: tasks
                    .iter()
                    .map(StoredTaskV1::from_live)
                    .collect::<Result<Vec<_>, _>>()?,
            },
        })
    }

    fn into_live(self) -> TaskPatch {
        match self {
            Self::Upserted {
                expected_revision,
                task,
            } => TaskPatch::Upserted {
                expected_revision,
                task: task.into_live(),
            },
            Self::StatusChanged {
                task_id,
                expected_revision,
                next_revision,
                status,
                completed_at,
                result,
                error,
            } => TaskPatch::StatusChanged {
                task_id,
                expected_revision,
                next_revision,
                status,
                completed_at,
                result,
                error,
            },
            Self::InteractionChanged {
                task_id,
                expected_revision,
                next_revision,
                status,
                pending_interaction_id,
            } => TaskPatch::InteractionChanged {
                task_id,
                expected_revision,
                next_revision,
                status,
                pending_interaction_id,
            },
            Self::OwnershipChanged {
                task_id,
                expected_revision,
                next_revision,
                backgrounded,
                background_fence,
            } => TaskPatch::OwnershipChanged {
                task_id,
                expected_revision,
                next_revision,
                backgrounded,
                background_fence: background_fence.map(StoredBackgroundFenceV1::into_live),
            },
            Self::Reconciled {
                source_revision,
                tasks,
            } => TaskPatch::Reconciled {
                source_revision,
                tasks: tasks.into_iter().map(StoredTaskV1::into_live).collect(),
            },
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredAuthorityFingerprintV1 {
    operation_id: SurfaceOperationId,
    request_digest: Sha256Digest,
    tool_digest: Sha256Digest,
    cwd: CanonicalPath,
    workspace_roots_digest: Sha256Digest,
    policy_epoch: PolicyEpoch,
    executable_generation: Sha256Digest,
    artifact_generation: Sha256Digest,
    capability_digest: Sha256Digest,
}

impl StoredAuthorityFingerprintV1 {
    fn from_live(authority: &AuthorityFingerprint) -> Self {
        Self {
            operation_id: authority.operation_id().clone(),
            request_digest: authority.request_digest().clone(),
            tool_digest: authority.tool_digest().clone(),
            cwd: authority.cwd().clone(),
            workspace_roots_digest: authority.workspace_roots_digest().clone(),
            policy_epoch: authority.policy_epoch(),
            executable_generation: authority.executable_generation().clone(),
            artifact_generation: authority.artifact_generation().clone(),
            capability_digest: authority.capability_digest().clone(),
        }
    }

    fn into_live(self) -> AuthorityFingerprint {
        AuthorityFingerprint::new(
            self.operation_id,
            self.request_digest,
            self.tool_digest,
            self.cwd,
            self.workspace_roots_digest,
            self.policy_epoch,
            self.executable_generation,
            self.artifact_generation,
            self.capability_digest,
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredTaskFenceV1 {
    task_id: SurfaceTaskId,
    task_revision: TaskRevision,
    background_owner: Option<StoredBackgroundFenceV1>,
}

impl StoredTaskFenceV1 {
    fn from_live(fence: &SurfaceTaskFence) -> Result<Self, SurfaceLedgerError> {
        Ok(Self {
            task_id: fence.task_id.clone(),
            task_revision: fence.task_revision,
            background_owner: fence
                .background_owner
                .as_ref()
                .map(StoredBackgroundFenceV1::from_live)
                .transpose()?,
        })
    }

    fn into_live(self) -> SurfaceTaskFence {
        SurfaceTaskFence {
            task_id: self.task_id,
            task_revision: self.task_revision,
            background_owner: self
                .background_owner
                .map(StoredBackgroundFenceV1::into_live),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum StoredInteractionRequestV1 {
    ToolApproval {
        tool: SurfaceToolRequest,
        description: DisplayText,
        preview: Option<DisplayText>,
        authority: StoredAuthorityFingerprintV1,
        #[serde(default, skip_serializing_if = "super::interaction::is_false")]
        mcp_definition_changed: bool,
    },
    PermissionRequest {
        tool_call_id: SurfaceToolCallId,
        context: SurfacePermissionContext,
        reason: Option<DisplayText>,
        permissions: SurfacePermissionProfile,
        authority: StoredAuthorityFingerprintV1,
    },
    UserInput {
        question: NonEmptyText,
        suggestions: Vec<DisplayText>,
    },
    UserQuestionnaire {
        questionnaire: SurfaceUserInputQuestionnaire,
    },
    McpElicitation {
        server_name: NonEmptyText,
        server_request_id: NonEmptyText,
        message: DisplayText,
        request: SurfaceMcpElicitationRequest,
    },
    BackgroundApproval {
        task: StoredTaskFenceV1,
        tool: SurfaceToolRequest,
        authority: StoredAuthorityFingerprintV1,
        #[serde(default, skip_serializing_if = "super::interaction::is_false")]
        mcp_definition_changed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mcp_definition_digest: Option<NonEmptyText>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mcp_definition_change: Option<DisplayText>,
    },
}

impl StoredInteractionRequestV1 {
    fn from_live(request: &SurfaceInteractionRequest) -> Result<Self, SurfaceLedgerError> {
        Ok(match request {
            SurfaceInteractionRequest::ToolApproval {
                tool,
                description,
                preview,
                authority,
                mcp_definition_changed,
            } => Self::ToolApproval {
                tool: tool.clone(),
                description: description.clone(),
                preview: preview.clone(),
                authority: StoredAuthorityFingerprintV1::from_live(authority),
                mcp_definition_changed: *mcp_definition_changed,
            },
            SurfaceInteractionRequest::PermissionRequest {
                tool_call_id,
                context,
                reason,
                permissions,
                authority,
            } => Self::PermissionRequest {
                tool_call_id: tool_call_id.clone(),
                context: context.clone(),
                reason: reason.clone(),
                permissions: permissions.clone(),
                authority: StoredAuthorityFingerprintV1::from_live(authority),
            },
            SurfaceInteractionRequest::UserInput {
                question,
                suggestions,
            } => Self::UserInput {
                question: question.clone(),
                suggestions: suggestions.clone(),
            },
            SurfaceInteractionRequest::UserQuestionnaire { questionnaire } => {
                Self::UserQuestionnaire {
                    questionnaire: questionnaire.clone(),
                }
            }
            SurfaceInteractionRequest::McpElicitation {
                server_name,
                server_request_id,
                message,
                request,
            } => Self::McpElicitation {
                server_name: server_name.clone(),
                server_request_id: server_request_id.clone(),
                message: message.clone(),
                request: request.clone(),
            },
            SurfaceInteractionRequest::BackgroundApproval {
                task,
                tool,
                authority,
                mcp_definition_changed,
                mcp_definition_digest,
                mcp_definition_change,
            } => Self::BackgroundApproval {
                task: StoredTaskFenceV1::from_live(task)?,
                tool: tool.clone(),
                authority: StoredAuthorityFingerprintV1::from_live(authority),
                mcp_definition_changed: *mcp_definition_changed,
                mcp_definition_digest: mcp_definition_digest.clone(),
                mcp_definition_change: mcp_definition_change.clone(),
            },
        })
    }

    fn into_live(self) -> SurfaceInteractionRequest {
        match self {
            Self::ToolApproval {
                tool,
                description,
                preview,
                authority,
                mcp_definition_changed,
            } => SurfaceInteractionRequest::ToolApproval {
                tool,
                description,
                preview,
                authority: authority.into_live(),
                mcp_definition_changed,
            },
            Self::PermissionRequest {
                tool_call_id,
                context,
                reason,
                permissions,
                authority,
            } => SurfaceInteractionRequest::PermissionRequest {
                tool_call_id,
                context,
                reason,
                permissions,
                authority: authority.into_live(),
            },
            Self::UserInput {
                question,
                suggestions,
            } => SurfaceInteractionRequest::UserInput {
                question,
                suggestions,
            },
            Self::UserQuestionnaire { questionnaire } => {
                SurfaceInteractionRequest::UserQuestionnaire { questionnaire }
            }
            Self::McpElicitation {
                server_name,
                server_request_id,
                message,
                request,
            } => SurfaceInteractionRequest::McpElicitation {
                server_name,
                server_request_id,
                message,
                request,
            },
            Self::BackgroundApproval {
                task,
                tool,
                authority,
                mcp_definition_changed,
                mcp_definition_digest,
                mcp_definition_change,
            } => SurfaceInteractionRequest::BackgroundApproval {
                task: task.into_live(),
                tool,
                authority: authority.into_live(),
                mcp_definition_changed,
                mcp_definition_digest,
                mcp_definition_change,
            },
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum StoredInteractionLifecycleV1 {
    Requested,
    Resolved {
        receipt: SurfaceInteractionResolutionReceipt,
    },
    Cancelled {
        reason: InteractionCancelReason,
    },
    Expired {
        deadline: InteractionExpiryDeadline,
    },
    Transferred {
        background_fence: StoredBackgroundFenceV1,
    },
}

impl StoredInteractionLifecycleV1 {
    fn from_live(lifecycle: &SurfaceInteractionLifecycle) -> Result<Self, SurfaceLedgerError> {
        Ok(match lifecycle {
            SurfaceInteractionLifecycle::Requested => Self::Requested,
            SurfaceInteractionLifecycle::Resolved { receipt } => Self::Resolved {
                receipt: receipt.clone(),
            },
            SurfaceInteractionLifecycle::Cancelled { reason } => Self::Cancelled {
                reason: reason.clone(),
            },
            SurfaceInteractionLifecycle::Expired { deadline } => Self::Expired {
                deadline: deadline.clone(),
            },
            SurfaceInteractionLifecycle::Transferred { background_fence } => Self::Transferred {
                background_fence: StoredBackgroundFenceV1::from_live(background_fence)?,
            },
        })
    }

    fn into_live(self) -> SurfaceInteractionLifecycle {
        match self {
            Self::Requested => SurfaceInteractionLifecycle::Requested,
            Self::Resolved { receipt } => SurfaceInteractionLifecycle::Resolved { receipt },
            Self::Cancelled { reason } => SurfaceInteractionLifecycle::Cancelled { reason },
            Self::Expired { deadline } => SurfaceInteractionLifecycle::Expired { deadline },
            Self::Transferred { background_fence } => SurfaceInteractionLifecycle::Transferred {
                background_fence: background_fence.into_live(),
            },
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredInteractionViewV1 {
    interaction_id: SurfaceInteractionId,
    revision: InteractionRevision,
    fence: SurfaceOperationFence,
    kind: SurfaceInteractionKind,
    request: StoredInteractionRequestV1,
    route: SurfaceInteractionRoute,
    lifecycle: StoredInteractionLifecycleV1,
    recovery_disposition: InteractionUnavailableDisposition,
}

impl StoredInteractionViewV1 {
    fn from_live(interaction: &SurfaceInteractionView) -> Result<Self, SurfaceLedgerError> {
        Ok(Self {
            interaction_id: interaction.interaction_id.clone(),
            revision: interaction.revision,
            fence: interaction.fence.clone(),
            kind: interaction.kind,
            request: StoredInteractionRequestV1::from_live(&interaction.request)?,
            route: interaction.route.clone(),
            lifecycle: StoredInteractionLifecycleV1::from_live(&interaction.lifecycle)?,
            recovery_disposition: interaction.recovery_disposition.clone(),
        })
    }

    fn into_live(self) -> SurfaceInteractionView {
        SurfaceInteractionView {
            interaction_id: self.interaction_id,
            revision: self.revision,
            fence: self.fence,
            kind: self.kind,
            request: self.request.into_live(),
            route: self.route,
            lifecycle: self.lifecycle.into_live(),
            recovery_disposition: self.recovery_disposition,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum StoredInteractionPatchV1 {
    Requested {
        interaction: StoredInteractionViewV1,
    },
    RouteChanged {
        interaction_id: SurfaceInteractionId,
        expected_revision: InteractionRevision,
        next_revision: InteractionRevision,
        route: SurfaceInteractionRoute,
    },
    Resolved {
        interaction_id: SurfaceInteractionId,
        expected_revision: InteractionRevision,
        next_revision: InteractionRevision,
        receipt: SurfaceInteractionResolutionReceipt,
        #[serde(default)]
        continuation: Option<DurableInteractionContinuationAnswer>,
    },
    ContinuationDispatchStarted {
        interaction_id: SurfaceInteractionId,
        expected_revision: InteractionRevision,
        next_revision: InteractionRevision,
        receipt_id: super::SurfaceResponseReceiptId,
        dispatch_id: SurfaceSettlementId,
        operation_id: SurfaceOperationId,
        turn_id: SurfaceTurnId,
    },
    ContinuationDispatchConsumed {
        interaction_id: SurfaceInteractionId,
        expected_revision: InteractionRevision,
        next_revision: InteractionRevision,
        receipt_id: super::SurfaceResponseReceiptId,
        dispatch_id: SurfaceSettlementId,
        operation_id: SurfaceOperationId,
        turn_id: SurfaceTurnId,
    },
    Cancelled {
        interaction_id: SurfaceInteractionId,
        expected_revision: InteractionRevision,
        next_revision: InteractionRevision,
        reason: InteractionCancelReason,
    },
    Expired {
        interaction_id: SurfaceInteractionId,
        expected_revision: InteractionRevision,
        next_revision: InteractionRevision,
        deadline: InteractionExpiryDeadline,
    },
    Transferred {
        interaction_id: SurfaceInteractionId,
        expected_revision: InteractionRevision,
        next_revision: InteractionRevision,
        background_fence: StoredBackgroundFenceV1,
        route: SurfaceInteractionRoute,
    },
}

impl StoredInteractionPatchV1 {
    fn from_live(patch: &InteractionPatch) -> Result<Self, SurfaceLedgerError> {
        Ok(match patch {
            InteractionPatch::Requested { interaction } => Self::Requested {
                interaction: StoredInteractionViewV1::from_live(interaction)?,
            },
            InteractionPatch::RouteChanged {
                interaction_id,
                expected_revision,
                next_revision,
                route,
            } => Self::RouteChanged {
                interaction_id: interaction_id.clone(),
                expected_revision: *expected_revision,
                next_revision: *next_revision,
                route: route.clone(),
            },
            InteractionPatch::Resolved {
                interaction_id,
                expected_revision,
                next_revision,
                receipt,
                continuation,
            } => Self::Resolved {
                interaction_id: interaction_id.clone(),
                expected_revision: *expected_revision,
                next_revision: *next_revision,
                receipt: receipt.clone(),
                continuation: continuation.clone(),
            },
            InteractionPatch::ContinuationDispatchStarted {
                interaction_id,
                expected_revision,
                next_revision,
                receipt_id,
                dispatch_id,
                operation_id,
                turn_id,
            } => Self::ContinuationDispatchStarted {
                interaction_id: interaction_id.clone(),
                expected_revision: *expected_revision,
                next_revision: *next_revision,
                receipt_id: receipt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                operation_id: operation_id.clone(),
                turn_id: turn_id.clone(),
            },
            InteractionPatch::ContinuationDispatchConsumed {
                interaction_id,
                expected_revision,
                next_revision,
                receipt_id,
                dispatch_id,
                operation_id,
                turn_id,
            } => Self::ContinuationDispatchConsumed {
                interaction_id: interaction_id.clone(),
                expected_revision: *expected_revision,
                next_revision: *next_revision,
                receipt_id: receipt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                operation_id: operation_id.clone(),
                turn_id: turn_id.clone(),
            },
            InteractionPatch::Cancelled {
                interaction_id,
                expected_revision,
                next_revision,
                reason,
            } => Self::Cancelled {
                interaction_id: interaction_id.clone(),
                expected_revision: *expected_revision,
                next_revision: *next_revision,
                reason: reason.clone(),
            },
            InteractionPatch::Expired {
