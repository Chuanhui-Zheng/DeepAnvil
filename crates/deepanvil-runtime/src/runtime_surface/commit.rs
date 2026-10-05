use super::{
    CommitClass, CommitProbe, ExclusiveOwnerLease, JsonlSurfaceCommitLedger, PreparedSurfaceCommit,
    RetryLocalProjectionToken, RetryProjectionToken, SurfaceBatchReceipt, SurfaceCommitBatch,
    SurfaceCommitBatchPreflightResult, SurfaceCommitId, SurfaceCommitLedger, SurfaceFactFamily,
    SurfaceLedgerError, SurfacePublisherPermit, SurfaceReduceMode, SurfaceReduceResult,
    SurfaceReducerError, SurfaceReducerState, SurfaceScope, ThreadOwnerEpoch, preflight_batch,
    reduce_batch,
};
use sha2::Digest;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::task_view::ShellEndDetail;
use crate::tasks::{
    LegacyActiveTaskAdoptionReceipt, LegacyActiveTaskAdoptionRecord,
    LegacyTerminalTaskReconciliationReceipt,
};

fn manual_compaction_surface_item_id(item: &super::SurfaceItem) -> &super::SurfaceItemId {
    match item {
        super::SurfaceItem::UserMessage { id, .. }
        | super::SurfaceItem::SystemMessage { id, .. }
        | super::SurfaceItem::AssistantMessage { id, .. }
        | super::SurfaceItem::AssistantReasoning { id, .. }
        | super::SurfaceItem::AssistantPlan { id, .. }
        | super::SurfaceItem::ToolResultMessage { id, .. } => id,
    }
}

pub(super) fn manual_compaction_item_rebuild_paired(
    snapshot: &super::SurfaceSnapshot,
    batch: &super::SurfaceCommitBatch,
) -> bool {
    let completes_manual_compaction = batch.events.as_slice().iter().any(|event| {
        matches!(
            &event.event,
            super::SurfaceEvent::Context(super::SurfaceContextSnapshot {
                compaction: super::CompactionState::Completed {
                    reason: super::CompactionReason::Manual,
                    ..
                },
                ..
            })
        )
    });
    if !completes_manual_compaction {
        return false;
    }
    let removed = batch
        .events
        .as_slice()
        .iter()
        .filter_map(|event| match &event.event {
            super::SurfaceEvent::Item(super::ItemPatch::Removed {
                item_id,
                reason: super::ItemRemovalReason::Compacted,
            }) => Some(item_id),
            _ => None,
        })
        .collect::<Vec<_>>();
    removed.len() == snapshot.items.len()
        && snapshot.items.iter().all(|item| {
            removed
                .iter()
                .filter(|item_id| **item_id == manual_compaction_surface_item_id(item))
                .count()
                == 1
        })
        && batch
            .events
            .as_slice()
            .iter()
            .all(|event| match &event.event {
                super::SurfaceEvent::Item(super::ItemPatch::Removed {
                    item_id,
                    reason: super::ItemRemovalReason::Compacted,
                }) => snapshot
                    .items
                    .iter()
                    .any(|item| manual_compaction_surface_item_id(item) == item_id),
                super::SurfaceEvent::Item(super::ItemPatch::Added { item }) => {
                    let item_id = manual_compaction_surface_item_id(item);
                    match snapshot
                        .items
                        .iter()
                        .find(|existing| manual_compaction_surface_item_id(existing) == item_id)
                    {
                        Some(existing) if existing == item => true,
                        Some(super::SurfaceItem::ToolResultMessage {
                            turn_id,
                            tool_call_id,
                            terminal,
                            ..
                        }) => matches!(
                            item,
                            super::SurfaceItem::ToolResultMessage {
                                turn_id: added_turn,
                                tool_call_id: added_tool,
                                terminal: added_terminal,
                                ..
                            } if added_turn == turn_id
                                && added_tool == tool_call_id
                                && added_terminal == terminal
                        ),
                        Some(_) => false,
                        None => matches!(
                            item,
                            super::SurfaceItem::SystemMessage {
                                origin: super::SurfaceItemOrigin::HistoryMaterialization,
                                ..
                            }
                        ),
                    }
                }
                super::SurfaceEvent::Item(_) => false,
                _ => true,
            })
        && {
            let added_ids = batch
                .events
                .as_slice()
                .iter()
                .filter_map(|event| match &event.event {
                    super::SurfaceEvent::Item(super::ItemPatch::Added { item }) => {
                        Some(manual_compaction_surface_item_id(item))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            added_ids.iter().enumerate().all(|(index, item_id)| {
                added_ids[index + 1..]
                    .iter()
                    .all(|other| *other != *item_id)
            })
        }
}

#[derive(Clone, Eq, PartialEq)]
pub enum SurfaceCommitError {
    OversizedBatch,
    InvalidBatch(SurfaceReducerError),
    StaleOwnerEpoch,
    StalePublisherPermit,
    CursorRangeAlreadyConsumed,
    Ledger(SurfaceLedgerError),
    Settlement(super::SettlementError),
    ProjectionPending { token: RetryProjectionToken },
}

impl std::fmt::Debug for SurfaceCommitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OversizedBatch => formatter.write_str("OversizedBatch"),
            Self::InvalidBatch(error) => {
                formatter.debug_tuple("InvalidBatch").field(error).finish()
            }
            Self::StaleOwnerEpoch => formatter.write_str("StaleOwnerEpoch"),
            Self::StalePublisherPermit => formatter.write_str("StalePublisherPermit"),
            Self::CursorRangeAlreadyConsumed => formatter.write_str("CursorRangeAlreadyConsumed"),
            Self::Ledger(error) => formatter.debug_tuple("Ledger").field(error).finish(),
            Self::Settlement(error) => formatter.debug_tuple("Settlement").field(error).finish(),
            Self::ProjectionPending { .. } => formatter.write_str("ProjectionPending"),
        }
    }
}

#[derive(Clone)]
pub struct SurfaceProjectionContext {
    pub request_id: super::SurfaceRequestId,
    pub target: super::MutationTarget,
    pub fact_family: SurfaceFactFamily,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SurfaceCommitApplied {
    pub receipt: SurfaceBatchReceipt,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct HistoricalToolResultCommitAuthority {
    current_owner_epoch: ThreadOwnerEpoch,
    current_incarnation: super::SurfaceIncarnation,
    historical_fence: super::SurfaceOperationFence,
    invocation_id: super::SurfaceToolCallId,
    invocation_started: super::ToolInvocationStartedReceiptV1,
    expected_projection_revision: super::ToolInvocationRevision,
}

impl HistoricalToolResultCommitAuthority {
    pub(crate) fn historical_fence(&self) -> &super::SurfaceOperationFence {
        &self.historical_fence
    }

    pub(crate) fn invocation_id(&self) -> &super::SurfaceToolCallId {
        &self.invocation_id
    }

    pub(crate) const fn expected_projection_revision(&self) -> super::ToolInvocationRevision {
        self.expected_projection_revision
    }
}

struct ColdOwnerTakeoverAuthority {
    previous_owner_epoch: ThreadOwnerEpoch,
    previous_incarnation: super::SurfaceIncarnation,
    current_owner_epoch: ThreadOwnerEpoch,
    new_incarnation: Option<super::SurfaceIncarnation>,
    recoverable_operations: Vec<super::SurfaceOperationId>,
}

#[derive(Default)]
struct BoundedPublicationSuffix {
    batches: VecDeque<SurfaceCommitBatch>,
    encoded_bytes: VecDeque<u64>,
    events: u64,
    bytes: u64,
}

impl BoundedPublicationSuffix {
    #[cfg(test)]
    fn from_committed(committed: Vec<SurfaceCommitBatch>) -> Self {
        let mut suffix = Self::default();
        let mut expected_after = None;
        for batch in committed.into_iter().rev() {
            if expected_after
                .as_ref()
                .is_some_and(|expected| expected != &batch.cursor_after)
            {
                break;
            }
            let batch_events = batch.event_count as u64;
            let batch_bytes = super::canonical_batch_encoded_bytes(&batch);
            if suffix.events.saturating_add(batch_events) > super::SURFACE_RETAINED_EVENT_LIMIT
                || suffix.bytes.saturating_add(batch_bytes) > super::SURFACE_RETAINED_BYTE_LIMIT
            {
                break;
            }
            expected_after = Some(batch.cursor_before.clone());
            suffix.events += batch_events;
            suffix.bytes += batch_bytes;
            suffix.batches.push_front(batch);
            suffix.encoded_bytes.push_front(batch_bytes);
        }
        suffix
    }

    fn push(&mut self, batch: &SurfaceCommitBatch) {
        if self
            .batches
            .back()
            .is_some_and(|previous| previous.cursor_after != batch.cursor_before)
        {
            self.clear();
        }
        let batch_bytes = super::canonical_batch_encoded_bytes(batch);
        self.events = self.events.saturating_add(batch.event_count as u64);
        self.bytes = self.bytes.saturating_add(batch_bytes);
        self.batches.push_back(batch.clone());
        self.encoded_bytes.push_back(batch_bytes);
        while self.events > super::SURFACE_RETAINED_EVENT_LIMIT
            || self.bytes > super::SURFACE_RETAINED_BYTE_LIMIT
        {
            let Some(expired) = self.batches.pop_front() else {
                break;
            };
            let expired_bytes = self
                .encoded_bytes
                .pop_front()
                .expect("publication bytes track every retained batch");
            self.events = self.events.saturating_sub(expired.event_count as u64);
            self.bytes = self.bytes.saturating_sub(expired_bytes);
        }
    }

    fn make_contiguous(&mut self) -> &[SurfaceCommitBatch] {
        self.batches.make_contiguous()
    }

    fn clear(&mut self) {
        self.batches.clear();
        self.encoded_bytes.clear();
        self.events = 0;
        self.bytes = 0;
    }
}

impl ColdOwnerTakeoverAuthority {
    fn authorizes_transition(
        &self,
        snapshot: &super::SurfaceSnapshot,
        new_incarnation: &super::SurfaceIncarnation,
        new_owner_epoch: &ThreadOwnerEpoch,
    ) -> bool {
        if new_owner_epoch != &self.current_owner_epoch {
            return false;
        }
        match &self.new_incarnation {
            Some(expected) => {
                new_incarnation == expected
                    && snapshot.thread.owner_epoch == self.current_owner_epoch
                    && snapshot.cursor.incarnation == *expected
            }
            None => {
                snapshot.thread.owner_epoch == self.previous_owner_epoch
                    && snapshot.cursor.incarnation == self.previous_incarnation
                    && new_incarnation != &self.previous_incarnation
            }
        }
    }

    fn authorizes(
        &self,
        operation_id: &super::SurfaceOperationId,
        snapshot: &super::SurfaceSnapshot,
        new_incarnation: &super::SurfaceIncarnation,
        new_owner_epoch: &ThreadOwnerEpoch,
    ) -> bool {
        self.recoverable_operations.contains(operation_id)
            && self.authorizes_transition(snapshot, new_incarnation, new_owner_epoch)
    }

    fn authorizes_historical_commit(
        &self,
        fence: &super::SurfaceOperationFence,
        snapshot: &super::SurfaceSnapshot,
        current_incarnation: &super::SurfaceIncarnation,
        current_owner_epoch: ThreadOwnerEpoch,
    ) -> bool {
        self.new_incarnation.as_ref() == Some(current_incarnation)
            && self.current_owner_epoch == current_owner_epoch
            && snapshot.thread.owner_epoch == current_owner_epoch
            && snapshot.cursor.incarnation == *current_incarnation
            && fence.thread_owner_epoch < current_owner_epoch
            && self.recoverable_operations.contains(&fence.operation_id)
    }
}

enum OwnerLeaseAuthority<'owner> {
    Borrowed(&'owner ExclusiveOwnerLease),
    Owned(ExclusiveOwnerLease),
}

enum BatchCommitAuthority<
    'permit,
    P = &'permit SurfacePublisherPermit,
    H = &'permit HistoricalToolResultCommitAuthority,
> {
    Single(P),
    ActiveTaskAdoption {
        actor: P,
        receipt: &'permit LegacyActiveTaskAdoptionReceipt,
    },
    RecoveredActiveTaskAdoption {
        actor: P,
    },
    TaskReconciliation {
        actor: P,
        receipt: &'permit LegacyTerminalTaskReconciliationReceipt,
    },
    RecoveredTaskReconciliation {
        actor: P,
    },
    ActorGoal {
        actor: P,
        goal: P,
    },
    ActorGoals {
        actor: P,
        first_goal: P,
        second_goal: P,
    },
    ActorGenerationTerminalization {
        actor: P,
        generation: P,
    },
    ActorGenerationInterrupt {
        actor: P,
        generation: P,
    },
    ActorGenerationPermissionResolution {
        actor: P,
        generation: P,
    },
    ActorGenerationPermissionRequest {
        actor: P,
        generation: P,
    },
    ActorFinalizerTaskTerminal {
        actor: P,
        finalizer: P,
    },
    ActorBackgroundControl {
        actor: P,
        background: P,
    },
    ProviderBackgroundSuspend {
        actor: P,
        background: P,
    },
    ProviderBackgroundInteractionRoute {
        actor: P,
        background: P,
    },
    ProviderBackgroundInteractionResolution {
        actor: P,
        background: P,
        expected_safe_projection: Option<&'permit super::SurfaceInteractionSafeProjection>,
    },
    ProviderBackgroundResume {
        actor: P,
        background: P,
    },
    WorkflowBackgroundStop {
        actor: P,
        background: P,
        finalizer: P,
    },
    #[allow(dead_code)]
    LiveGenerationSuspend {
        actor: P,
        generation: P,
    },
    LiveGenerationStop {
        generation: P,
        finalizer: P,
    },
    GoalGenerationStop {
        finished_goal: P,
        verification_goal: Option<P>,
        decision_goal: P,
        generation: P,
        finalizer: P,
    },
    GoalGenerationContinue {
        actor: P,
        finished_goal: P,
        verification_goal: Option<P>,
        decision_goal: P,
        predecessor: P,
    },
    HistoricalToolResult {
        authority: H,
    },
}

type RecoveredBatchAuthority =
    BatchCommitAuthority<'static, SurfacePublisherPermit, HistoricalToolResultCommitAuthority>;

impl RecoveredBatchAuthority {
    // Live commits and replay share the authority variants. A new variant
    // must be handled here before a recovered batch can borrow its permits.
    fn as_borrowed(&self) -> BatchCommitAuthority<'_> {
        match self {
            Self::Single(permit) => BatchCommitAuthority::Single(permit),
            Self::ActiveTaskAdoption { actor, .. } => {
                BatchCommitAuthority::RecoveredActiveTaskAdoption { actor }
            }
            Self::RecoveredActiveTaskAdoption { actor } => {
                BatchCommitAuthority::RecoveredActiveTaskAdoption { actor }
            }
            Self::TaskReconciliation { actor, .. } => {
                BatchCommitAuthority::RecoveredTaskReconciliation { actor }
            }
            Self::RecoveredTaskReconciliation { actor } => {
                BatchCommitAuthority::RecoveredTaskReconciliation { actor }
            }
            Self::ActorGoal { actor, goal } => BatchCommitAuthority::ActorGoal { actor, goal },
            Self::ActorGoals {
                actor,
                first_goal,
                second_goal,
            } => BatchCommitAuthority::ActorGoals {
                actor,
                first_goal,
                second_goal,
            },
            Self::ActorGenerationTerminalization { actor, generation } => {
                BatchCommitAuthority::ActorGenerationTerminalization { actor, generation }
            }
            Self::ActorGenerationInterrupt { actor, generation } => {
                BatchCommitAuthority::ActorGenerationInterrupt { actor, generation }
            }
            Self::ActorGenerationPermissionResolution { actor, generation } => {
                BatchCommitAuthority::ActorGenerationPermissionResolution { actor, generation }
            }
            Self::ActorGenerationPermissionRequest { actor, generation } => {
                BatchCommitAuthority::ActorGenerationPermissionRequest { actor, generation }
            }
            Self::ActorFinalizerTaskTerminal { actor, finalizer } => {
                BatchCommitAuthority::ActorFinalizerTaskTerminal { actor, finalizer }
            }
            Self::ActorBackgroundControl { actor, background } => {
                BatchCommitAuthority::ActorBackgroundControl { actor, background }
            }
            Self::ProviderBackgroundSuspend { actor, background } => {
                BatchCommitAuthority::ProviderBackgroundSuspend { actor, background }
            }
            Self::ProviderBackgroundInteractionRoute { actor, background } => {
                BatchCommitAuthority::ProviderBackgroundInteractionRoute { actor, background }
            }
            Self::ProviderBackgroundInteractionResolution {
                actor,
                background,
                expected_safe_projection,
            } => BatchCommitAuthority::ProviderBackgroundInteractionResolution {
                actor,
                background,
                expected_safe_projection: *expected_safe_projection,
            },
            Self::ProviderBackgroundResume { actor, background } => {
                BatchCommitAuthority::ProviderBackgroundResume { actor, background }
            }
            Self::WorkflowBackgroundStop {
                actor,
                background,
                finalizer,
            } => BatchCommitAuthority::WorkflowBackgroundStop {
                actor,
                background,
                finalizer,
            },
            Self::LiveGenerationSuspend { actor, generation } => {
                BatchCommitAuthority::LiveGenerationSuspend { actor, generation }
            }
            Self::LiveGenerationStop {
                generation,
                finalizer,
            } => BatchCommitAuthority::LiveGenerationStop {
                generation,
                finalizer,
            },
            Self::GoalGenerationStop {
                finished_goal,
                verification_goal,
                decision_goal,
                generation,
                finalizer,
            } => BatchCommitAuthority::GoalGenerationStop {
                finished_goal,
                verification_goal: verification_goal.as_ref(),
                decision_goal,
                generation,
                finalizer,
            },
            Self::GoalGenerationContinue {
                actor,
                finished_goal,
                verification_goal,
                decision_goal,
                predecessor,
            } => BatchCommitAuthority::GoalGenerationContinue {
                actor,
                finished_goal,
                verification_goal: verification_goal.as_ref(),
                decision_goal,
                predecessor,
            },
            Self::HistoricalToolResult { authority } => {
                BatchCommitAuthority::HistoricalToolResult { authority }
            }
        }
    }
}

impl OwnerLeaseAuthority<'_> {
    fn lease(&self) -> &ExclusiveOwnerLease {
        match self {
            Self::Borrowed(lease) => lease,
            Self::Owned(lease) => lease,
        }
    }
}

pub struct RuntimeCommitCoordinator<'owner, L> {
    ledger: L,
    state: SurfaceReducerState,
    surface_hub: Option<super::SurfaceHub>,
    recovered_publications: BoundedPublicationSuffix,
    owner_lease: OwnerLeaseAuthority<'owner>,
    owner_epoch: ThreadOwnerEpoch,
    actor_control_permit: SurfacePublisherPermit,
    issued_permits: Vec<SurfacePublisherPermit>,
    next_sequence: u64,
    incomplete: Option<SurfaceCommitBatch>,
    recovered_prepared: Option<SurfaceCommitBatch>,
    cold_takeover_authority: Option<ColdOwnerTakeoverAuthority>,
    pending_projection: Option<(RetryProjectionToken, SurfaceCommitBatch)>,
    #[cfg(test)]
    projection_failure_injected: bool,
}

fn recovered_cold_takeover_authority(
    state: &SurfaceReducerState,
    current_owner_epoch: ThreadOwnerEpoch,
    materialized: Option<ColdOwnerTakeoverAuthority>,
) -> Option<ColdOwnerTakeoverAuthority> {
    let snapshot = state.snapshot();
    if snapshot.thread.owner_epoch < current_owner_epoch {
        return Some(ColdOwnerTakeoverAuthority {
            previous_owner_epoch: snapshot.thread.owner_epoch,
            previous_incarnation: snapshot.cursor.incarnation.clone(),
            current_owner_epoch,
            new_incarnation: None,
            recoverable_operations: snapshot_operation_ids(snapshot),
        });
    }
    (snapshot.thread.owner_epoch == current_owner_epoch)
        .then_some(materialized)
        .flatten()
}

fn snapshot_operation_ids(snapshot: &super::SurfaceSnapshot) -> Vec<super::SurfaceOperationId> {
    snapshot
        .foreground_operation
        .iter()
        .chain(snapshot.queued_operations.iter())
        .chain(snapshot.operation_history.iter())
        .map(|operation| operation.operation_id.clone())
        .collect()
}

fn materialized_takeover_authority(
    state: &SurfaceReducerState,
    batch: &SurfaceCommitBatch,
) -> Option<ColdOwnerTakeoverAuthority> {
    let [transition] = batch.events.as_slice() else {
        return None;
    };
    let super::SurfaceEvent::Session(super::SessionPatch::OwnerEpochChanged { previous, next }) =
        &transition.event
    else {
        return None;
    };
    (*previous < *next
        && state.snapshot().thread.owner_epoch == *previous
        && matches!(batch.commit_class, CommitClass::Recorded { thread_owner_epoch, .. } if thread_owner_epoch == *next)
        && batch.cursor_before.incarnation != batch.cursor_after.incarnation)
        .then(|| ColdOwnerTakeoverAuthority {
            previous_owner_epoch: *previous,
            previous_incarnation: batch.cursor_before.incarnation.clone(),
            current_owner_epoch: *next,
            new_incarnation: Some(batch.cursor_after.incarnation.clone()),
            recoverable_operations: snapshot_operation_ids(state.snapshot()),
        })
}

impl<'owner, L: SurfaceCommitLedger> RuntimeCommitCoordinator<'owner, L> {
    pub fn new_with_owner_lease(
        ledger: L,
        state: SurfaceReducerState,
        owner_lease: &'owner ExclusiveOwnerLease,
    ) -> Result<Self, SurfaceCommitError> {
        Self::new_with_authority(ledger, state, OwnerLeaseAuthority::Borrowed(owner_lease))
    }

    fn new_with_authority(
        ledger: L,
        state: SurfaceReducerState,
        owner_lease: OwnerLeaseAuthority<'owner>,
    ) -> Result<Self, SurfaceCommitError> {
        let lease = owner_lease.lease();
        if !lease.authorizes_thread(&state.snapshot().thread.thread_id) {
            return Err(SurfaceCommitError::StaleOwnerEpoch);
        }
        let next_sequence = state.snapshot().cursor.next_seq.get();
        let owner_epoch = ThreadOwnerEpoch::new(lease.owner_epoch());
        let actor_control_permit = SurfacePublisherPermit::ActorControl {
            permit_id: next_permit_id(),
            thread_id: state.snapshot().thread.thread_id.clone(),
            owner_epoch,
        };
        Ok(Self {
            ledger,
            state,
            surface_hub: None,
            recovered_publications: BoundedPublicationSuffix::default(),
            owner_lease,
            owner_epoch,
            issued_permits: vec![actor_control_permit.clone()],
            actor_control_permit,
            next_sequence,
            incomplete: None,
            recovered_prepared: None,
            cold_takeover_authority: None,
            pending_projection: None,
            #[cfg(test)]
            projection_failure_injected: false,
        })
    }
}

impl<L: SurfaceCommitLedger> RuntimeCommitCoordinator<'static, L> {
    pub fn new_with_owned_lease(
        ledger: L,
        state: SurfaceReducerState,
        owner_lease: ExclusiveOwnerLease,
    ) -> Result<Self, SurfaceCommitError> {
        Self::new_with_authority(ledger, state, OwnerLeaseAuthority::Owned(owner_lease))
    }
}

impl<'owner> RuntimeCommitCoordinator<'owner, JsonlSurfaceCommitLedger> {
    pub fn recover(
        ledger: JsonlSurfaceCommitLedger,
        state: SurfaceReducerState,
        owner_lease: &'owner ExclusiveOwnerLease,
    ) -> Result<Self, SurfaceCommitError> {
        Self::recover_with_authority(ledger, state, OwnerLeaseAuthority::Borrowed(owner_lease))
    }

    fn recover_with_authority(
        ledger: JsonlSurfaceCommitLedger,
        mut state: SurfaceReducerState,
        owner_lease: OwnerLeaseAuthority<'owner>,
    ) -> Result<Self, SurfaceCommitError> {
        let lease = owner_lease.lease();
        if !lease.authorizes_thread(&state.snapshot().thread.thread_id) {
            return Err(SurfaceCommitError::StaleOwnerEpoch);
        }
        let mut replay = ledger
            .replay_for_cold_open()
            .map_err(SurfaceCommitError::Ledger)?;
        let first = replay
            .next()
            .transpose()
            .map_err(SurfaceCommitError::Ledger)?;
        let before_first_prepare = first
            .as_ref()
            .is_some_and(|(committed, _)| !committed)
            .then(|| state.clone());
        let current_owner_epoch = ThreadOwnerEpoch::new(lease.owner_epoch());
        if let Some((_, first)) = first.as_ref()
            && first.cursor_before.next_seq.get() == 0
        {
            let initial_owner_epoch = first
                .events
                .as_slice()
                .iter()
                .find_map(|event| match &event.event {
                    super::SurfaceEvent::Session(super::SessionPatch::OwnerEpochChanged {
                        previous,
                        ..
                    }) => Some(*previous),
                    _ => None,
                })
                .unwrap_or_else(|| match first.commit_class {
                    CommitClass::Recorded {
                        thread_owner_epoch, ..
                    } => thread_owner_epoch,
                    CommitClass::Ephemeral { .. } => {
                        unreachable!("JSONL surface ledger cannot contain ephemeral batches")
                    }
                });
            state
                .align_rematerialization_baseline(first.cursor_before.clone(), initial_owner_epoch);
        }
        let mut materialized_takeover = None;
        let mut recovered_publications = BoundedPublicationSuffix::default();
        let mut prepared = None;
        for entry in first.into_iter().map(Ok).chain(replay) {
            let (committed, batch) = entry.map_err(SurfaceCommitError::Ledger)?;
            if !committed {
                prepared = Some(batch);
                continue;
            }
            let candidate_takeover = materialized_takeover_authority(&state, &batch);
            state = match reduce_batch(SurfaceReduceMode::Rematerialization, &state, &batch) {
                SurfaceReduceResult::Applied { state } => state,
                SurfaceReduceResult::AlreadyApplied { .. } => state,
                SurfaceReduceResult::Rejected { error } => {
                    return Err(SurfaceCommitError::InvalidBatch(error));
                }
            };
            if candidate_takeover.is_some() {
                materialized_takeover = candidate_takeover;
            }
            recovered_publications.push(&batch);
        }

        let mut coordinator = Self::new_with_authority(ledger, state, owner_lease)?;
        coordinator.recovered_publications = recovered_publications;
        coordinator.cold_takeover_authority = materialized_takeover;
        if let Some(batch) = prepared {
            let permit_count = coordinator.issued_permits.len();
            coordinator.incomplete = Some(batch.clone());
            coordinator.recovered_prepared = Some(batch.clone());
            if let Err(error) = coordinator.retry_incomplete_batch() {
                let refused = match &error {
