use super::*;
use crate::runtime_surface::DurableBatchReceipt;
use crate::runtime_surface::reducer::tests::{
    digest, reducer_snapshot, started_operation, thread_id, uuid_v7_bytes,
};
use crate::tasks::{LegacyActiveTaskAdoptionRecord, TaskRegistry};

#[derive(Default)]
struct TestLedger {
    writes: usize,
    receipt: Option<SurfaceBatchReceipt>,
}

impl SurfaceCommitLedger for TestLedger {
    fn append_complete_batch(
        &mut self,
        batch: &SurfaceCommitBatch,
    ) -> Result<SurfaceBatchReceipt, SurfaceLedgerError> {
        self.writes += 1;
        let CommitClass::Recorded {
            commit_id,
            durable_revision,
            ..
        } = &batch.commit_class
        else {
            unreachable!();
        };
        let receipt = DurableBatchReceipt {
            commit_id: commit_id.clone(),
            durable_revision: *durable_revision,
            event_count: batch.event_count,
            batch_digest: batch.batch_digest.clone(),
            cursor_after: batch.cursor_after.clone(),
        };
        let receipt = SurfaceBatchReceipt::Recorded(receipt);
        self.receipt = Some(receipt.clone());
        Ok(receipt)
    }

    fn checkpoint(&mut self, _receipt: &SurfaceBatchReceipt) -> Result<(), SurfaceLedgerError> {
        self.writes += 1;
        Ok(())
    }

    fn probe_commit(
        &self,
        _id: &SurfaceCommitId,
        _digest: &super::super::Sha256Digest,
    ) -> CommitProbe {
        self.receipt
            .clone()
            .map(CommitProbe::Present)
            .unwrap_or(CommitProbe::Absent)
    }
}

struct TestClock;

impl super::super::InjectedRuntimeClock for TestClock {
    fn clock_id(&self) -> super::super::HostMonotonicClockId {
        super::super::HostMonotonicClockId::try_from_bytes(uuid_v7_bytes(90)).unwrap()
    }

    fn monotonic_tick(&self) -> u64 {
        1
    }

    fn wall_clock_ms(&self) -> i64 {
        1
    }
}

fn next_test_commit_identity(
    state: &SurfaceReducerState,
) -> (super::super::DurableRevision, SurfaceCommitId) {
    let super::super::CursorSourceRevision::Recorded { durable_revision } =
        state.snapshot().cursor.source_revision
    else {
        panic!("commit test batch requires a recorded cursor");
    };
    let next_revision =
        super::super::DurableRevision::try_new(durable_revision.get().checked_add(1).unwrap())
            .unwrap();
    let seed = 90 + u8::try_from(durable_revision.get()).unwrap();
    (
        next_revision,
        SurfaceCommitId::try_from_bytes(uuid_v7_bytes(seed)).unwrap(),
    )
}

fn test_batch(state: &SurfaceReducerState) -> SurfaceCommitBatch {
    let (durable_revision, commit_id) = next_test_commit_identity(state);
    let commit_class = CommitClass::Recorded {
        thread_owner_epoch: ThreadOwnerEpoch::new(1),
        durable_revision,
        commit_id,
    };
    let event = super::super::SurfaceEventEnvelope {
        ordinal: 0,
        event_id: super::super::SurfaceEventId::try_from_bytes(uuid_v7_bytes(
            92 + u8::try_from(state.snapshot().cursor.next_seq.get()).unwrap(),
        ))
        .unwrap(),
        commit_class: commit_class.clone(),
        scope: SurfaceScope::Thread,
        event: super::super::SurfaceEvent::Session(super::super::SessionPatch::RuntimeFault {
            class: super::super::FailureClass::Persistence,
            message: super::super::DisplayText::new("projection test"),
            causative_generation: None,
        }),
    };
    let mut batch = SurfaceCommitBatch {
        cursor_before: state.snapshot().cursor.clone(),
        cursor_after: super::super::SurfaceCursor {
            next_seq: super::super::SequenceNumber::new(
                state.snapshot().cursor.next_seq.get() + 1,
            ),
            source_revision: super::super::CursorSourceRevision::Recorded { durable_revision },
            ..state.snapshot().cursor.clone()
        },
        commit_class,
        event_count: 1,
        batch_digest: digest(0),
        events: super::super::NonEmptyVec::try_new(vec![event]).unwrap(),
    };
    batch.batch_digest = super::super::canonical_batch_digest(&batch);
    batch
}

fn test_batch_with_events(
    state: &SurfaceReducerState,
    events: Vec<(SurfaceScope, super::super::SurfaceEvent)>,
) -> SurfaceCommitBatch {
    let mut batch = test_batch(state);
    let event_count = events.len() as u32;
    batch.events = super::super::NonEmptyVec::try_new(
        events
            .into_iter()
            .enumerate()
            .map(
                |(ordinal, (scope, event))| super::super::SurfaceEventEnvelope {
                    ordinal: ordinal as u32,
                    event_id: super::super::SurfaceEventId::try_from_bytes(uuid_v7_bytes(
                        100 + u8::try_from(state.snapshot().cursor.next_seq.get()).unwrap()
                            + ordinal as u8,
                    ))
                    .unwrap(),
                    commit_class: batch.commit_class.clone(),
                    scope,
                    event,
                },
            )
            .collect(),
    )
    .unwrap();
    batch.event_count = event_count;
    batch.cursor_after.next_seq = super::super::SequenceNumber::new(
        batch.cursor_before.next_seq.get() + event_count as u64,
    );
    batch.batch_digest = super::super::canonical_batch_digest(&batch);
    batch
}

fn test_operation_fence(seed: u8) -> super::super::SurfaceOperationFence {
    super::super::SurfaceOperationFence {
        thread_id: thread_id(),
        thread_owner_epoch: ThreadOwnerEpoch::new(1),
        operation_id: super::super::SurfaceOperationId::try_from_bytes(uuid_v7_bytes(seed))
            .unwrap(),
        generation_id: super::super::SurfaceGenerationId::new(0),
    }
}

fn checkpoint_recovery_snapshot() -> (
    super::super::SurfaceSnapshot,
    super::super::SurfaceOperationId,
    super::super::SurfaceInteractionId,
) {
    let operation = started_operation();
    let operation_id = operation.operation_id.clone();
    let fence = operation.generations[0].fence.clone();
    let interaction_id =
        super::super::SurfaceInteractionId::try_from_bytes(uuid_v7_bytes(133)).unwrap();
    let request = super::super::SurfaceInteractionRequest::UserInput {
        question: super::super::NonEmptyText::try_new("continue after restart?").unwrap(),
        suggestions: Vec::new(),
    };
    let capsule = super::super::DurableInteractionContinuationCapsule::try_new(
        interaction_id.clone(),
        fence.clone(),
        request.clone(),
        digest(134),
    )
    .unwrap();
    let recovery_disposition =
        super::super::InteractionUnavailableDisposition::restartable_continuation_turn(
            &capsule,
        )
        .unwrap();
    let interaction = super::super::SurfaceInteractionView {
        interaction_id: interaction_id.clone(),
        revision: super::super::InteractionRevision::try_new(1).unwrap(),
        fence,
        kind: super::super::SurfaceInteractionKind::UserInput,
        request,
        route: super::super::SurfaceInteractionRoute::Unassigned {
            epoch: super::super::ResponseRouteEpoch::try_new(1).unwrap(),
        },
        lifecycle: super::super::SurfaceInteractionLifecycle::Requested,
        recovery_disposition,
    };
    let mut snapshot = reducer_snapshot();
    snapshot.foreground_operation = Some(operation);
    snapshot.interactions.push(interaction);
    (snapshot, operation_id, interaction_id)
}

#[test]
fn terminal_from_generation_stop_blocked_preserves_usage() {
    let operation = started_operation();
    let usage = super::super::UsageTotals {
        input_tokens: 101,
        output_tokens: 23,
        cache_tokens: 7,
        estimated_cost_usd_micros: 456,
        service: Default::default(),
    };
    let blocker = deepanvil_core::goal_runtime::BlockerSummary {
        question: None,
        kind: deepanvil_core::goal_runtime::BlockerKind::EnvironmentContradiction,
        summary: "workspace is read-only".to_string(),
        fingerprint: "read-only".to_string(),
        evidence: vec![],
    };
    let terminal = terminal_from_generation_stop(
        &operation,
        &super::super::GenerationStopReason::Completed {
            status: super::super::GenerationCompletionStatus::Blocked {
                blocker: blocker.clone(),
            },
        },
        &usage,
    )
    .unwrap();
    let super::super::OperationTerminal::Blocked {
        blocker: actual_blocker,
        usage: actual_usage,
    } = terminal
    else {
        panic!("expected blocked terminal");
    };
    assert_eq!(actual_blocker, blocker);
    assert_eq!(actual_usage, usage);
}

#[test]
fn generation_stop_terminal_mapping_preserves_not_started_reasons() {
    let operation = started_operation();
    let usage = super::super::UsageTotals::default();
    let message = super::super::SafeDiagnosticText::try_new("start failed").unwrap();
    let cases = [
        (
            super::super::NotStartedReason::ReservationExpired,
            super::super::OperationTerminal::NotAdmitted {
                reason: super::super::NotAdmittedReason::ReservationExpired,
            },
        ),
        (
            super::super::NotStartedReason::StartCommitFailure {
                message: message.clone(),
            },
            super::super::OperationTerminal::Failed {
                class: super::super::FailureClass::Persistence,
                message: message.clone(),
            },
        ),
        (
            super::super::NotStartedReason::AdmissionRejected {
                reason: super::super::AdmissionRejectionReason::PolicyConflict,
            },
            super::super::OperationTerminal::NotAdmitted {
                reason: super::super::NotAdmittedReason::PolicyConflict,
            },
        ),
        (
            super::super::NotStartedReason::Shutdown {
                reason: super::super::SurfaceShutdownReason::HostShutdown,
            },
            super::super::OperationTerminal::Shutdown {
                reason: super::super::SurfaceShutdownReason::HostShutdown,
            },
        ),
    ];
    for (reason, expected) in cases {
        let actual = terminal_from_generation_stop(
            &operation,
            &super::super::GenerationStopReason::NotStarted { reason },
            &usage,
        )
        .unwrap();
        assert_eq!(actual, expected);
    }
}

#[test]
fn checkpoint_rejection_cancels_and_terminalizes_once() {
    let dir = tempfile::tempdir().unwrap();
    let owner = ExclusiveOwnerLease::acquire_thread(
        dir.path().join("thread.lock"),
        dir.path().join("thread.epoch"),
        thread_id(),
        &TestClock,
    )
    .unwrap();
    let (snapshot, operation_id, interaction_id) = checkpoint_recovery_snapshot();
    let materialization = super::super::MaterializationCause::SameProcessProjectionReset {
        retained_incarnation: snapshot.cursor.incarnation.clone(),
    };
    let state = SurfaceReducerState::new(snapshot);
    let mut coordinator = RuntimeCommitCoordinator::new_with_owner_lease(
        TestLedger::default(),
        state.clone(),
        &owner,
    )
    .unwrap();
    let diagnostic = super::super::SafeDiagnosticText::try_new(
        "cold recovery rejected durable interaction checkpoint: Unsafe",
    )
    .unwrap();

    assert_eq!(
        coordinator
            .recover_operation_checkpoint_rejection(
                &operation_id,
                &materialization,
                super::super::GenerationExecutionFailureClass::ExternalEffectAmbiguous,
                diagnostic.clone(),
            )
            .unwrap(),
        RecoveryAction::StopAndFinalizeRuntimeRestart
    );
    assert_eq!(coordinator.ledger().writes, 2);
    assert!(matches!(
        coordinator
            .state()
            .snapshot()
            .interactions
            .iter()
            .find(|interaction| interaction.interaction_id == interaction_id)
            .map(|interaction| &interaction.lifecycle),
        Some(super::super::SurfaceInteractionLifecycle::Cancelled {
            reason: super::super::InteractionCancelReason::CapabilityUnavailable,
        })
    ));
    let finalizing = coordinator
        .state()
        .snapshot()
        .foreground_operation
        .as_ref()
        .expect("checkpoint rejection keeps the operation visible while finalizing");
    assert!(matches!(
        finalizing.phase,
        super::super::OperationPhase::Finalizing { .. }
    ));
    assert!(matches!(
        finalizing.generations[0].stop_reason.as_ref(),
        Some(super::super::GenerationStopReason::ExecutionFailed {
            class: super::super::GenerationExecutionFailureClass::ExternalEffectAmbiguous,
            message,
        }) if message == &diagnostic && message.as_str().contains("Unsafe")
    ));

    assert_eq!(
        coordinator
            .recover_operation_checkpoint_rejection(
                &operation_id,
                &materialization,
                super::super::GenerationExecutionFailureClass::ExternalEffectAmbiguous,
                diagnostic,
            )
            .unwrap(),
        RecoveryAction::ReconcileOriginalFinalizer
    );
    assert_eq!(coordinator.ledger().writes, 4);
    let terminal = coordinator
        .state()
        .snapshot()
        .operation_history
        .iter()
        .find(|operation| operation.operation_id == operation_id)
        .expect("checkpoint rejection reaches one durable terminal");
    assert!(matches!(
        terminal.terminal.as_ref().map(|record| &record.terminal),
        Some(super::super::OperationTerminal::Failed {
            class: super::super::FailureClass::ExternalEffectAmbiguous,
            message,
        }) if message.as_str().contains("Unsafe")
    ));

    assert_eq!(
        coordinator
            .recover_operation_checkpoint_rejection(
                &operation_id,
                &materialization,
                super::super::GenerationExecutionFailureClass::ExternalEffectAmbiguous,
                super::super::SafeDiagnosticText::try_new("must not replace terminal").unwrap(),
            )
            .unwrap(),
        RecoveryAction::NoOp
    );
    assert_eq!(coordinator.ledger().writes, 4);
    assert!(matches!(
        coordinator
            .state()
            .snapshot()
            .interactions
            .iter()
            .find(|interaction| interaction.interaction_id == interaction_id)
            .map(|interaction| &interaction.lifecycle),
        Some(super::super::SurfaceInteractionLifecycle::Cancelled { .. })
    ));
}

#[test]
fn retained_checkpoint_is_not_cancelled_by_unavailable_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let owner = ExclusiveOwnerLease::acquire_thread(
        dir.path().join("thread.lock"),
        dir.path().join("thread.epoch"),
        thread_id(),
        &TestClock,
    )
    .unwrap();
    let (snapshot, operation_id, interaction_id) = checkpoint_recovery_snapshot();
    let materialization = super::super::MaterializationCause::SameProcessProjectionReset {
        retained_incarnation: snapshot.cursor.incarnation.clone(),
    };
    let state = SurfaceReducerState::new(snapshot);
    let mut coordinator = RuntimeCommitCoordinator::new_with_owner_lease(
        TestLedger::default(),
        state.clone(),
        &owner,
    )
    .unwrap();

    coordinator
        .recover_unavailable_interactions_except(
            &operation_id,
            &materialization,
            std::slice::from_ref(&interaction_id),
        )
        .unwrap();

    assert_eq!(coordinator.ledger().writes, 0);
    assert!(matches!(
        coordinator
            .state()
            .snapshot()
            .interactions
            .iter()
            .find(|interaction| interaction.interaction_id == interaction_id)
            .map(|interaction| &interaction.lifecycle),
        Some(super::super::SurfaceInteractionLifecycle::Requested)
    ));
}

fn finalization_started(
    operation_id: super::super::SurfaceOperationId,
    finalize_intent_id: super::super::SurfaceFinalizeIntentId,
) -> super::super::OperationPatch {
    super::super::OperationPatch::FinalizationStarted {
        operation_id,
        finalize_intent_id,
        terminal_commit_id: SurfaceCommitId::try_from_bytes(uuid_v7_bytes(110)).unwrap(),
        selected_cause: super::super::OperationFinalizationCause::Reservation(
            super::super::ReservationFinalizerReason::RuntimeRestart,
        ),
        suspended_cause: None,
        expected_settlements: Vec::new(),
    }
}

fn terminal_history_task(
    task_id: super::super::SurfaceTaskId,
    status: super::super::SurfaceTaskStatus,
) -> super::super::SurfaceTask {
    super::super::SurfaceTask {
        task_id,
        revision: super::super::TaskRevision::try_new(1).unwrap(),
        task_type: super::super::SurfaceTaskType::MainSession,
        status,
        backgrounded: false,
        description: super::super::DisplayText::new("legacy terminal history"),
        created_at: super::super::UnixMillis::new(1),
        started_at: Some(super::super::UnixMillis::new(2)),
        completed_at: Some(super::super::UnixMillis::new(3)),
        parent_operation: None,
        parent_task_id: None,
        background_fence: None,
        workflow_run_id: None,
        subagent_id: None,
        pending_interaction_id: None,
        usage: None,
        result: Some(super::super::DisplayText::new("done")),
        error: None,
        retry_count: 0,
        output_truncated: false,
    }
}

fn active_task_adoption_events(
    state: &SurfaceReducerState,
    record: &LegacyActiveTaskAdoptionRecord,
    index: u8,
) -> Vec<(SurfaceScope, super::super::SurfaceEvent)> {
    let snapshot = state.snapshot();
    let prior_reservation_sequence = snapshot
        .foreground_operation
        .iter()
        .chain(snapshot.queued_operations.iter())
        .chain(snapshot.operation_history.iter())
        .map(|operation| operation.reservation.reservation_sequence.get())
        .max()
        .unwrap_or(0);
    let prior_operation_count = snapshot.foreground_operation.iter().count()
        + snapshot.queued_operations.len()
        + snapshot.operation_history.len();
    let seed = 140 + (u8::try_from(prior_operation_count).unwrap() + index) * 6;
    let operation_id =
        super::super::SurfaceOperationId::try_from_bytes(uuid_v7_bytes(seed)).unwrap();
    let logical_turn_id = super::super::SurfaceTurnId::new();
    let replayability = super::super::Replayability::NonReplayable {
        reason: super::super::NonReplayableReason::Missing,
        live_capsule: super::super::LiveOperationCapsule::Unavailable,
    };
    let capability_fingerprint = legacy_active_task_adoption_capability_fingerprint();
    let fence = super::super::SurfaceOperationFence {
        thread_id: snapshot.thread.thread_id.clone(),
        thread_owner_epoch: snapshot.thread.owner_epoch,
        operation_id: operation_id.clone(),
        generation_id: super::super::SurfaceGenerationId::new(0),
    };
    let generation = super::super::GenerationRecord {
        fence: fence.clone(),
        logical_turn_id: logical_turn_id.clone(),
        input: super::super::GenerationInputState::NotApplicable,
        predecessor: None,
        attempt: super::super::GenerationAttempt::Initial,
        goal_identity: None,
        replayability: replayability.clone(),
        required_capabilities: Default::default(),
        capability_fingerprint: capability_fingerprint.clone(),
        phase: super::super::GenerationPhase::Reserved,
        started_witness: None,
        stop_reason: None,
    };
    let operation = super::super::OperationRecord {
        operation_id: operation_id.clone(),
        request_id: super::super::SurfaceRequestId::try_from_bytes(uuid_v7_bytes(seed + 1))
            .unwrap(),
        intent: super::super::OperationIntent {
            origin: super::super::OperationOrigin::TuiUser,
            kind: super::super::OperationKind::UserTurn,
            initial_replayability: replayability.clone(),
            busy_disposition: super::super::BusyDisposition::Queue,
            interrupt_settlement:
                super::super::InterruptSettlement::SuspendUntilExplicitControl,
            legacy_visibility: super::super::LegacyVisibility::PublishAfterAdmitted,
            settings_revision: snapshot.settings.thread_revision,
            policy_epoch: snapshot.settings.effective.policy_epoch,
            required_capabilities: Default::default(),
            capability_fingerprint: capability_fingerprint.clone(),
            settings_receipt: super::super::OperationSettingsPreparationReceipt::Current {
                settings_revision: snapshot.settings.thread_revision,
                policy_epoch: snapshot.settings.effective.policy_epoch,
            },
        },
        phase: super::super::OperationPhase::Requested,
        reservation: super::super::ReservationLease::new(
            super::super::SurfaceAdmissionLeaseId::try_from_bytes(uuid_v7_bytes(seed + 2))
                .unwrap(),
            operation_id.clone(),
            super::super::SequenceNumber::new(
                prior_reservation_sequence + u64::from(index) + 1,
            ),
            super::super::HostIncarnation::try_from_bytes(uuid_v7_bytes(seed + 3)).unwrap(),
            super::super::MonotonicInstant {
                clock_id: super::super::HostMonotonicClockId::try_from_bytes(uuid_v7_bytes(
                    seed + 4,
                ))
                .unwrap(),
                tick: super::super::MonotonicTick::new(0),
            },
        ),
        ready_for_admission: false,
        initial_logical_turn_id: None,
        initial_input_item_id: None,
        generations: Vec::new(),
        agent_loop_turns: Vec::new(),
        pending_control: None,
        finalization: None,
        terminal: None,
    };
    let background_fence = super::super::SurfaceBackgroundFence {
        operation_fence: fence.clone(),
        background_owner_token: super::super::SurfaceBackgroundOwnerToken::new([seed + 5; 32]),
    };
    let task_id = super::super::SurfaceTaskId::try_new(record.id()).unwrap();
    let task = super::super::SurfaceTask {
        task_id: task_id.clone(),
        revision: super::super::TaskRevision::try_new(1).unwrap(),
        task_type: super::super::SurfaceTaskType::MainSession,
        status: super::super::SurfaceTaskStatus::Running,
        backgrounded: true,
        description: super::super::DisplayText::new(record.description()),
        created_at: super::super::UnixMillis::new(record.created_at_ms()),
        started_at: record.started_at_ms().map(super::super::UnixMillis::new),
        completed_at: None,
        parent_operation: Some(operation_id.clone()),
        parent_task_id: None,
        background_fence: Some(background_fence.clone()),
        workflow_run_id: None,
        subagent_id: None,
        pending_interaction_id: None,
        usage: None,
        result: None,
        error: None,
        retry_count: record.retry_count(),
        output_truncated: record.output_truncated(),
    };
    vec![
        (
            SurfaceScope::Operation {
                operation_id: operation_id.clone(),
            },
            super::super::SurfaceEvent::Operation(super::super::OperationPatch::Requested {
                operation,
            }),
        ),
        (
            SurfaceScope::Operation {
                operation_id: operation_id.clone(),
            },
            super::super::SurfaceEvent::Operation(super::super::OperationPatch::Admitted {
                operation_id: operation_id.clone(),
                logical_turn_id,
                input: super::super::AdmittedInput::NotApplicable,
                first_generation: generation,
            }),
        ),
        (
            SurfaceScope::Generation {
                fence: fence.clone(),
            },
            super::super::SurfaceEvent::Operation(
                super::super::OperationPatch::GenerationStarted {
                    fence: fence.clone(),
                    witness: super::super::GenerationStartedWitness {
                        started_commit_id: next_test_commit_identity(state).1,
                        settings_revision: snapshot.settings.thread_revision,
                        policy_epoch: snapshot.settings.effective.policy_epoch,
                        durable_replayability_digest:
                            super::super::canonical_replayability_digest(&replayability),
                        capability_fingerprint,
                    },
                },
            ),
        ),
        (
            SurfaceScope::Thread,
            super::super::SurfaceEvent::Task(super::super::TaskPatch::Upserted {
                expected_revision: None,
                task,
            }),
        ),
        (
            SurfaceScope::Generation {
                fence: fence.clone(),
            },
            super::super::SurfaceEvent::Operation(
                super::super::OperationPatch::GenerationTransferred {
                    fence,
                    background_fence,
                    task_id: Some(task_id),
                },
            ),
        ),
    ]
}

fn active_task_adoption_batch(
    state: &SurfaceReducerState,
    records: &[LegacyActiveTaskAdoptionRecord],
) -> SurfaceCommitBatch {
    let events = records
        .iter()
        .enumerate()
        .flat_map(|(index, record)| {
            active_task_adoption_events(state, record, u8::try_from(index).unwrap())
        })
        .collect();
    test_batch_with_events(state, events)
}

fn replace_batch_events(
    batch: &mut SurfaceCommitBatch,
    mut events: Vec<super::super::SurfaceEventEnvelope>,
) {
    for (ordinal, event) in events.iter_mut().enumerate() {
        event.ordinal = ordinal as u32;
    }
    batch.event_count = events.len() as u32;
    batch.cursor_after.next_seq = super::super::SequenceNumber::new(
        batch.cursor_before.next_seq.get() + events.len() as u64,
    );
    batch.events = super::super::NonEmptyVec::try_new(events).unwrap();
    batch.batch_digest = super::super::canonical_batch_digest(batch);
}

#[test]
fn active_task_receipt_authorizes_exact_operation_transfer_batch() {
    let state = SurfaceReducerState::new(reducer_snapshot());
    let dir = tempfile::tempdir().unwrap();
    let owner = ExclusiveOwnerLease::acquire_thread(
        dir.path().join("thread.lock"),
        dir.path().join("thread.epoch"),
        thread_id(),
        &TestClock,
    )
    .unwrap();
    let mut coordinator =
        RuntimeCommitCoordinator::new_with_owned_lease(TestLedger::default(), state, owner)
            .unwrap();
    let registry = TaskRegistry::new_persistent(
        uuid::Uuid::from_bytes(*thread_id().as_bytes()).to_string(),
        dir.path().join("tasks"),
    )
    .unwrap();
    let legacy = registry.create_main_session("legacy active".to_string());
    registry.mark_running(&legacy.id).unwrap();

    let committed = registry
        .with_active_main_session_adoption(|receipt| {
            let batch = active_task_adoption_batch(coordinator.state(), receipt.records());
            coordinator.commit_active_task_adoption_batch(receipt, &batch)
        })
        .unwrap()
        .unwrap();

    assert!(committed.is_ok());
    assert_eq!(coordinator.state().snapshot().tasks.len(), 1);
    assert_eq!(
        coordinator.state().snapshot().background_operations.len(),
        1
    );
    assert_eq!(
        coordinator.state().snapshot().tasks[0].task_id.as_str(),
        legacy.id
    );
}

#[test]
fn active_task_receipt_rejects_ambiguous_existing_operation_lineage() {
    let state = SurfaceReducerState::new(reducer_snapshot());
    let dir = tempfile::tempdir().unwrap();
    let owner = ExclusiveOwnerLease::acquire_thread(
        dir.path().join("thread.lock"),
        dir.path().join("thread.epoch"),
        thread_id(),
        &TestClock,
    )
    .unwrap();
    let mut coordinator =
        RuntimeCommitCoordinator::new_with_owned_lease(TestLedger::default(), state, owner)
            .unwrap();
    let registry = TaskRegistry::new_persistent(
        uuid::Uuid::from_bytes(*thread_id().as_bytes()).to_string(),
        dir.path().join("tasks"),
    )
    .unwrap();
    let first = registry.create_main_session("first legacy active".to_string());
    registry.mark_running(&first.id).unwrap();
    registry
        .with_active_main_session_adoption(|receipt| {
            let batch = active_task_adoption_batch(coordinator.state(), receipt.records());
            coordinator
                .commit_active_task_adoption_batch(receipt, &batch)
                .unwrap();
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        coordinator.state().snapshot().background_operations.len(),
        1
    );

    let ambiguous_snapshot = coordinator.state().snapshot().clone();
    assert_eq!(ambiguous_snapshot.operation_history.len(), 1);
    let ambiguous_owner_dir = tempfile::tempdir().unwrap();
    let ambiguous_owner = ExclusiveOwnerLease::acquire_thread(
        ambiguous_owner_dir.path().join("thread.lock"),
        ambiguous_owner_dir.path().join("thread.epoch"),
        thread_id(),
        &TestClock,
    )
    .unwrap();
    let mut coordinator = RuntimeCommitCoordinator::new_with_owned_lease(
        TestLedger::default(),
        SurfaceReducerState::new(ambiguous_snapshot),
        ambiguous_owner,
    )
    .unwrap();

    let second = registry.create_main_session("ambiguous legacy active".to_string());
    registry.mark_running(&second.id).unwrap();
    let rejected = registry
        .with_active_main_session_adoption(|receipt| {
            let missing = receipt
                .records()
                .iter()
                .filter(|record| record.id() == second.id)
                .cloned()
                .collect::<Vec<_>>();
            let batch = active_task_adoption_batch(coordinator.state(), &missing);
            coordinator.commit_active_task_adoption_batch(receipt, &batch)
        })
        .unwrap()
        .unwrap();

    assert_eq!(rejected, Err(SurfaceCommitError::StalePublisherPermit));
    assert_eq!(coordinator.state().snapshot().tasks.len(), 1);
}

#[test]
fn active_task_receipt_rejects_substitution_omission_and_fence_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let registry = TaskRegistry::new_persistent(
        uuid::Uuid::from_bytes(*thread_id().as_bytes()).to_string(),
        dir.path().join("tasks"),
    )
    .unwrap();
    let first = registry.create_main_session("active a".to_string());
    let second = registry.create_main_session("active z".to_string());
    registry.mark_running(&first.id).unwrap();
    registry.mark_running(&second.id).unwrap();

    registry
        .with_active_main_session_adoption(|receipt| {
            assert_eq!(receipt.records().len(), 2);
            let state = SurfaceReducerState::new(reducer_snapshot());
            let exact = active_task_adoption_batch(&state, receipt.records());
            let mut variants = Vec::new();

            let mut substituted = exact.clone();
            let mut events = substituted.events.as_slice().to_vec();
            let super::super::SurfaceEvent::Task(super::super::TaskPatch::Upserted {
                task,
                ..
            }) = &mut events[3].event
            else {
                unreachable!();
            };
            task.description = super::super::DisplayText::new("substituted");
            replace_batch_events(&mut substituted, events);
            variants.push(substituted);

