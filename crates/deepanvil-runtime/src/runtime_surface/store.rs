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
