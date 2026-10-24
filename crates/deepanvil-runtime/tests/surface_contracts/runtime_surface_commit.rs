use deepanvil_runtime::surface::*;
use sha2::Digest;

const MANIFEST: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../docs/superpowers/specs/2026-07-21-runtime-owned-typed-surface-private-contract.manifest.json"
));

fn uuid(seed: u8) -> [u8; 16] {
    let mut bytes = [seed; 16];
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    bytes
}

fn digest(seed: u8) -> Sha256Digest {
    Sha256Digest::new([seed; 32])
}

fn path() -> CanonicalPath {
    CanonicalPath::try_new(std::env::temp_dir().join("deepanvil-surface-commit")).unwrap()
}

fn cursor(next_seq: u64) -> SurfaceCursor {
    SurfaceCursor {
        thread_id: SurfaceThreadId::try_from_bytes([1; 16]).unwrap(),
        incarnation: SurfaceIncarnation::try_from_bytes(uuid(2)).unwrap(),
        next_seq: SequenceNumber::new(next_seq),
        source_revision: CursorSourceRevision::Recorded {
            durable_revision: DurableRevision::try_new(1).unwrap(),
        },
    }
}

fn same_process_reset() -> MaterializationCause {
    MaterializationCause::SameProcessProjectionReset {
        retained_incarnation: cursor(0).incarnation,
    }
}

fn actor_permit(thread_id: SurfaceThreadId, epoch: u64) -> SurfacePublisherPermit {
    // The frozen permit id is intentionally opaque to external callers; only its authority
    // fields are relevant to these coordinator integration tests.
    let permit_id =
        unsafe { std::mem::MaybeUninit::<SurfacePublisherPermitId>::zeroed().assume_init() };
    SurfacePublisherPermit::ActorControl {
        permit_id,
        thread_id,
        owner_epoch: ThreadOwnerEpoch::new(epoch),
    }
}

fn background_owner_token() -> SurfaceBackgroundOwnerToken {
    // The token is opaque outside the runtime; integration tests only need a stable identity.
    unsafe { std::mem::MaybeUninit::<SurfaceBackgroundOwnerToken>::zeroed().assume_init() }
}

fn snapshot() -> SurfaceSnapshot {
    let settings = SurfaceRuntimeSettings {
        model: NonEmptyText::try_new("deepseek-v4").unwrap(),
        reasoning_effort: SurfaceReasoningEffort::High,
        approval_mode: SurfaceApprovalMode::AutoEdit,
        cwd: path(),
        workspace_roots: vec![path()],
        active_permission_profile: None,
        permission_rules: SurfacePermissionRuleSet {
            ordered_rules: Vec::new(),
            digest: digest(1),
        },
        additional_working_directories: Vec::new(),
        network_permissions: SurfaceNetworkPermissions {
            enabled: Some(true),
            domains: Vec::new(),
        },
        policy_epoch: PolicyEpoch::try_new(1).unwrap(),
    };
    SurfaceSnapshot {
        cursor: cursor(0),
        thread: SurfaceThreadSnapshot {
            thread_id: cursor(0).thread_id,
            owner_epoch: ThreadOwnerEpoch::new(1),
            persistence: ThreadPersistence::RecordedCatalogued,
            title: DisplayText::new("commit test"),
            metadata_revision: SessionMetadataRevision::try_new(1).unwrap(),
            created_at: UnixMillis::new(1),
            updated_at: UnixMillis::new(1),
            cwd: path(),
            workspace_roots: vec![path()],
            closed: false,
        },
        foreground_operation: None,
        queued_operations: Vec::new(),
        background_operations: Vec::new(),
        operation_history: Vec::new(),
        items: Vec::new(),
        transcript_positions: Default::default(),
        background_reply_items: Default::default(),
        assistant_streams: Vec::new(),
        tools: Vec::new(),
        plan: SurfacePlanSnapshot {
            revision: PlanRevision::try_new(1).unwrap(),
            explanation: None,
            items: Vec::new(),
            causative_generation: None,
        },
        usage: SurfaceUsageSnapshot {
            revision: UsageRevision::try_new(1).unwrap(),
            thread_total: UsageTotals::default(),
            active_operation: None,
            goal: None,
            workflow: Vec::new(),
        },
        context: SurfaceContextSnapshot {
            revision: ContextRevision::try_new(1).unwrap(),
            window_id: deepanvil_runtime::surface::ContextWindowId::new(),
            used_tokens: 0,
            limit_tokens: 128_000,
            compaction: CompactionState::Idle,
            fragments: Vec::new(),
            provider_replay: ProviderReplayHealth::None,
        },
        interactions: Vec::new(),
        tasks: Vec::new(),
        workflows: Vec::new(),
        subagents: Vec::new(),
        goal: None,
        settings: SurfaceSettingsSnapshot {
            host_revision: SettingsRevision::try_new(1).unwrap(),
            thread_revision: SettingsRevision::try_new(1).unwrap(),
            effective: settings,
            pending: None,
            frozen_generation_revision: None,
        },
        mcp_catalog: SurfaceMcpCatalogSnapshot {
            revision: McpCatalogRevision::try_new(1).unwrap(),
            servers: Vec::new(),
            tools: Vec::new(),
            prompts: Vec::new(),
            resources: Vec::new(),
            resource_templates: Vec::new(),
            diagnostics: Vec::new(),
        },
        pinned_context: SurfacePinnedContextSnapshot {
            revision: PinnedContextRevision::try_new(1).unwrap(),
            entries: Vec::new(),
        },
        session_health: SurfaceSessionHealth {
            revision: SessionHealthRevision::try_new(1).unwrap(),
            accepting_admission: true,
            issues: Vec::new(),
            closing: false,
            closed: false,
        },
    }
}

fn batch(seed: u8) -> SurfaceCommitBatch {
    let class = CommitClass::Recorded {
        thread_owner_epoch: ThreadOwnerEpoch::new(1),
        durable_revision: DurableRevision::try_new(2).unwrap(),
        commit_id: SurfaceCommitId::try_from_bytes(uuid(seed)).unwrap(),
    };
    let event = SurfaceEventEnvelope {
        ordinal: 0,
        event_id: SurfaceEventId::try_from_bytes(uuid(seed.wrapping_add(1))).unwrap(),
        commit_class: class.clone(),
        scope: SurfaceScope::Thread,
        event: SurfaceEvent::Session(SessionPatch::RuntimeFault {
            class: FailureClass::Persistence,
            message: DisplayText::new("durable fact"),
            causative_generation: None,
        }),
    };
    let mut batch = SurfaceCommitBatch {
        cursor_before: cursor(0),
        cursor_after: SurfaceCursor {
            next_seq: SequenceNumber::new(1),
            source_revision: CursorSourceRevision::Recorded {
                durable_revision: DurableRevision::try_new(2).unwrap(),
            },
            ..cursor(0)
        },
        commit_class: class,
        event_count: 1,
        batch_digest: digest(0),
        events: NonEmptyVec::try_new(vec![event]).unwrap(),
    };
    batch.batch_digest = canonical_batch_digest(&batch);
    batch
}

fn ephemeral_cursor(next_seq: u64, live_revision: u64) -> SurfaceCursor {
    SurfaceCursor {
        thread_id: SurfaceThreadId::try_from_bytes(uuid(81)).unwrap(),
        incarnation: SurfaceIncarnation::try_from_bytes(uuid(82)).unwrap(),
        next_seq: SequenceNumber::new(next_seq),
        source_revision: CursorSourceRevision::Ephemeral {
            live_revision: LiveRevision::try_new(live_revision).unwrap(),
        },
    }
}

fn ephemeral_batch(seed: u8) -> SurfaceCommitBatch {
    let cursor_before = ephemeral_cursor(0, 1);
    let live_revision = LiveRevision::try_new(2).unwrap();
    let class = CommitClass::Ephemeral {
        incarnation: cursor_before.incarnation.clone(),
        live_revision,
        commit_id: SurfaceCommitId::try_from_bytes(uuid(seed)).unwrap(),
    };
    let event = SurfaceEventEnvelope {
        ordinal: 0,
        event_id: SurfaceEventId::try_from_bytes(uuid(seed.wrapping_add(1))).unwrap(),
        commit_class: class.clone(),
        scope: SurfaceScope::Thread,
        event: SurfaceEvent::Session(SessionPatch::RuntimeFault {
            class: FailureClass::RuntimeInvariant,
            message: DisplayText::new("ephemeral fact"),
            causative_generation: None,
        }),
    };
    let mut batch = SurfaceCommitBatch {
        cursor_before: cursor_before.clone(),
        cursor_after: SurfaceCursor {
            next_seq: SequenceNumber::new(1),
            source_revision: CursorSourceRevision::Ephemeral { live_revision },
            ..cursor_before
        },
        commit_class: class,
        event_count: 1,
        batch_digest: digest(0),
        events: NonEmptyVec::try_new(vec![event]).unwrap(),
    };
    batch.batch_digest = canonical_batch_digest(&batch);
    batch
}

#[test]
fn in_memory_ledger_commits_ephemeral_batches_without_fabricating_durability() {
    let initial = ephemeral_cursor(0, 1);
    let mut ledger = InMemorySurfaceCommitLedger::new(initial);
    let batch = ephemeral_batch(83);

    let receipt = ledger
        .append_complete_batch(&batch)
        .expect("append ephemeral batch");
    assert_eq!(
        receipt,
        SurfaceBatchReceipt::Ephemeral(EphemeralBatchReceipt {
            commit_id: SurfaceCommitId::try_from_bytes(uuid(83)).unwrap(),
            live_revision: LiveRevision::try_new(2).unwrap(),
            event_count: 1,
            batch_digest: batch.batch_digest.clone(),
            cursor_after: batch.cursor_after.clone(),
        })
    );
    ledger.checkpoint(&receipt).expect("checkpoint in memory");
    assert_eq!(
        ledger.probe_commit(
            match &batch.commit_class {
                CommitClass::Ephemeral { commit_id, .. } => commit_id,
                CommitClass::Recorded { .. } => unreachable!(),
            },
            &batch.batch_digest,
        ),
        CommitProbe::Present(receipt.clone())
    );
    assert_eq!(ledger.append_complete_batch(&batch), Ok(receipt.clone()));
    let commit_id = match &batch.commit_class {
        CommitClass::Ephemeral { commit_id, .. } => commit_id,
        CommitClass::Recorded { .. } => unreachable!(),
    };
    assert_eq!(ledger.lookup_commit(commit_id), Some(receipt));
}

#[test]
fn in_memory_ledger_rejects_recorded_wrong_cursor_and_conflicting_identity() {
    let initial = ephemeral_cursor(0, 1);
    let mut recorded_ledger = InMemorySurfaceCommitLedger::new(initial.clone());
    assert_eq!(
        recorded_ledger.append_complete_batch(&batch(84)),
        Err(SurfaceLedgerError::CommitIdentityConflict)
    );

    let mut wrong_cursor = ephemeral_batch(85);
    wrong_cursor.cursor_before.next_seq = SequenceNumber::new(7);
    wrong_cursor.batch_digest = canonical_batch_digest(&wrong_cursor);
    let mut cursor_ledger = InMemorySurfaceCommitLedger::new(initial.clone());
    assert_eq!(
        cursor_ledger.append_complete_batch(&wrong_cursor),
        Err(SurfaceLedgerError::CommitIdentityConflict)
    );

    let mut ledger = InMemorySurfaceCommitLedger::new(initial);
    let original = ephemeral_batch(86);
    ledger
        .append_complete_batch(&original)
        .expect("append original batch");
    let mut conflict = original.clone();
    let mut event = conflict.events.as_slice()[0].clone();
    event.event = SurfaceEvent::Session(SessionPatch::RuntimeFault {
        class: FailureClass::RuntimeInvariant,
        message: DisplayText::new("different fact"),
        causative_generation: None,
    });
    conflict.events = NonEmptyVec::try_new(vec![event]).unwrap();
    conflict.batch_digest = canonical_batch_digest(&conflict);
    assert_eq!(
        ledger.append_complete_batch(&conflict),
        Err(SurfaceLedgerError::CommitIdentityConflict)
    );
}

fn reservation(operation_id: &SurfaceOperationId, seed: u8) -> ReservationLease {
    serde_json::from_value(serde_json::json!({
        "lease_id": SurfaceAdmissionLeaseId::try_from_bytes(uuid(seed)).unwrap(),
        "operation_id": operation_id,
        "reservation_sequence": 1,
        "issuing_host_incarnation": HostIncarnation::try_from_bytes(uuid(seed.wrapping_add(1))).unwrap(),
        "issued_at": {
            "clock_id": HostMonotonicClockId::try_from_bytes(uuid(seed.wrapping_add(2))).unwrap(),
            "tick": 1
        },
        "duration": SURFACE_RESERVATION_LEASE_MS
    }))
    .unwrap()
}

fn requested_operation(seed: u8) -> OperationRecord {
    let operation_id = SurfaceOperationId::try_from_bytes(uuid(seed)).unwrap();
    OperationRecord {
        operation_id: operation_id.clone(),
        request_id: SurfaceRequestId::try_from_bytes(uuid(seed.wrapping_add(1))).unwrap(),
        intent: OperationIntent {
            origin: OperationOrigin::TuiUser,
            kind: OperationKind::ManualCompaction {
                reason: ManualCompactionReason::Manual,
            },
            initial_replayability: Replayability::NonReplayable {
                reason: NonReplayableReason::HistoryDisabled,
                live_capsule: LiveOperationCapsule::Unavailable,
            },
            busy_disposition: BusyDisposition::Queue,
            interrupt_settlement: InterruptSettlement::SuspendUntilExplicitControl,
            legacy_visibility: LegacyVisibility::PublishAfterAdmitted,
            settings_revision: SettingsRevision::try_new(1).unwrap(),
            policy_epoch: PolicyEpoch::try_new(1).unwrap(),
            required_capabilities: Default::default(),
            capability_fingerprint: digest(seed),
            settings_receipt: OperationSettingsPreparationReceipt::Current {
                settings_revision: SettingsRevision::try_new(1).unwrap(),
                policy_epoch: PolicyEpoch::try_new(1).unwrap(),
            },
        },
        phase: OperationPhase::Requested,
        reservation: reservation(&operation_id, seed.wrapping_add(2)),
        ready_for_admission: false,
        initial_logical_turn_id: None,
        initial_input_item_id: None,
        generations: Vec::new(),
        agent_loop_turns: Vec::new(),
        pending_control: None,
        finalization: None,
        terminal: None,
    }
}

fn operation_batch(seed: u8, operation: OperationRecord) -> SurfaceCommitBatch {
    let class = CommitClass::Recorded {
        thread_owner_epoch: ThreadOwnerEpoch::new(1),
        durable_revision: DurableRevision::try_new(2).unwrap(),
        commit_id: SurfaceCommitId::try_from_bytes(uuid(seed)).unwrap(),
    };
    let event = SurfaceEventEnvelope {
        ordinal: 0,
        event_id: SurfaceEventId::try_from_bytes(uuid(seed.wrapping_add(1))).unwrap(),
        commit_class: class.clone(),
        scope: SurfaceScope::Operation {
            operation_id: operation.operation_id.clone(),
        },
        event: SurfaceEvent::Operation(OperationPatch::Requested { operation }),
    };
    let mut batch = SurfaceCommitBatch {
        cursor_before: cursor(0),
        cursor_after: SurfaceCursor {
            next_seq: SequenceNumber::new(1),
            source_revision: CursorSourceRevision::Recorded {
                durable_revision: DurableRevision::try_new(2).unwrap(),
            },
            ..cursor(0)
        },
        commit_class: class,
        event_count: 1,
        batch_digest: digest(0),
        events: NonEmptyVec::try_new(vec![event]).unwrap(),
    };
    batch.batch_digest = canonical_batch_digest(&batch);
    batch
}

fn next_operation_batch(
    seed: u8,
    cursor_before: SurfaceCursor,
    operation_id: SurfaceOperationId,
    patches: Vec<OperationPatch>,
) -> SurfaceCommitBatch {
    let durable_revision = match cursor_before.source_revision {
        CursorSourceRevision::Recorded { durable_revision } => {
            DurableRevision::try_new(durable_revision.get() + 1).unwrap()
        }
        CursorSourceRevision::Ephemeral { .. } => panic!("test requires recorded cursor"),
    };
    let class = CommitClass::Recorded {
        thread_owner_epoch: ThreadOwnerEpoch::new(1),
        durable_revision,
        commit_id: SurfaceCommitId::try_from_bytes(uuid(seed)).unwrap(),
    };
    let event_count = patches.len() as u32;
    let events = patches
        .into_iter()
        .enumerate()
        .map(|(ordinal, patch)| SurfaceEventEnvelope {
            ordinal: ordinal as u32,
            event_id: SurfaceEventId::try_from_bytes(uuid(
                seed.wrapping_add(ordinal as u8).wrapping_add(1),
            ))
            .unwrap(),
            commit_class: class.clone(),
            scope: match &patch {
                OperationPatch::GenerationStarted { fence, .. }
                | OperationPatch::GenerationStopped { fence, .. }
                | OperationPatch::GenerationTransferred { fence, .. } => SurfaceScope::Generation {
                    fence: fence.clone(),
                },
                _ => SurfaceScope::Operation {
                    operation_id: operation_id.clone(),
                },
            },
            event: SurfaceEvent::Operation(patch),
        })
        .collect::<Vec<_>>();
    let mut batch = SurfaceCommitBatch {
        cursor_after: SurfaceCursor {
            next_seq: SequenceNumber::new(cursor_before.next_seq.get() + event_count as u64),
            source_revision: CursorSourceRevision::Recorded { durable_revision },
            ..cursor_before.clone()
        },
        cursor_before,
        commit_class: class,
        event_count,
        batch_digest: digest(0),
        events: NonEmptyVec::try_new(events).unwrap(),
    };
    batch.batch_digest = canonical_batch_digest(&batch);
    batch
}

fn main_session_transfer_batch(
    seed: u8,
    cursor_before: SurfaceCursor,
    fence: SurfaceOperationFence,
    background_fence: SurfaceBackgroundFence,
    task: SurfaceTask,
) -> SurfaceCommitBatch {
    let durable_revision = match cursor_before.source_revision {
        CursorSourceRevision::Recorded { durable_revision } => {
            DurableRevision::try_new(durable_revision.get() + 1).unwrap()
        }
        CursorSourceRevision::Ephemeral { .. } => panic!("test requires recorded cursor"),
    };
    let class = CommitClass::Recorded {
        thread_owner_epoch: ThreadOwnerEpoch::new(1),
        durable_revision,
        commit_id: SurfaceCommitId::try_from_bytes(uuid(seed)).unwrap(),
    };
    let task_id = task.task_id.clone();
    let events = vec![
        SurfaceEventEnvelope {
            ordinal: 0,
            event_id: SurfaceEventId::try_from_bytes(uuid(seed.wrapping_add(1))).unwrap(),
            commit_class: class.clone(),
            scope: SurfaceScope::Generation {
                fence: fence.clone(),
            },
            event: SurfaceEvent::Operation(OperationPatch::GenerationTransferred {
                fence,
                background_fence,
                task_id: Some(task_id),
            }),
        },
        SurfaceEventEnvelope {
            ordinal: 1,
            event_id: SurfaceEventId::try_from_bytes(uuid(seed.wrapping_add(2))).unwrap(),
            commit_class: class.clone(),
            scope: SurfaceScope::Thread,
            event: SurfaceEvent::Task(TaskPatch::Upserted {
                expected_revision: None,
                task,
            }),
        },
    ];
    let mut batch = SurfaceCommitBatch {
        cursor_after: SurfaceCursor {
            next_seq: SequenceNumber::new(cursor_before.next_seq.get() + 2),
            source_revision: CursorSourceRevision::Recorded { durable_revision },
            ..cursor_before.clone()
        },
        cursor_before,
        commit_class: class,
        event_count: 2,
        batch_digest: digest(0),
        events: NonEmptyVec::try_new(events).unwrap(),
    };
    batch.batch_digest = canonical_batch_digest(&batch);
    batch
}

fn with_owner_epoch(mut batch: SurfaceCommitBatch, owner_epoch: u64) -> SurfaceCommitBatch {
    let CommitClass::Recorded {
        durable_revision,
        commit_id,
        ..
    } = batch.commit_class.clone()
    else {
        panic!("test requires recorded batch");
    };
    let commit_class = CommitClass::Recorded {
        thread_owner_epoch: ThreadOwnerEpoch::new(owner_epoch),
        durable_revision,
        commit_id,
    };
    batch.commit_class = commit_class.clone();
    batch.events = NonEmptyVec::try_new(
        batch
            .events
            .as_slice()
            .iter()
            .cloned()
            .map(|mut event| {
                event.commit_class = commit_class.clone();
                event
            })
            .collect(),
    )
    .unwrap();
    batch.batch_digest = canonical_batch_digest(&batch);
    batch
}

#[derive(Clone, Copy)]
enum Fault {
    Partial,
    Failed,
}

#[derive(Debug, Eq, PartialEq)]
enum LedgerEvent {
    Append,
    Checkpoint,
}

#[derive(Default)]
struct FakeLedger {
    fault: Option<Fault>,
    events: Vec<LedgerEvent>,
    receipt: Option<SurfaceBatchReceipt>,
}

impl SurfaceCommitLedger for FakeLedger {
    fn append_complete_batch(
        &mut self,
        batch: &SurfaceCommitBatch,
    ) -> Result<SurfaceBatchReceipt, SurfaceLedgerError> {
        self.events.push(LedgerEvent::Append);
        if matches!(self.fault, Some(Fault::Partial)) {
            return Err(SurfaceLedgerError::PartialAppend);
        }
        if matches!(self.fault, Some(Fault::Failed)) {
            return Err(SurfaceLedgerError::AppendFailed);
        }
        let (commit_id, durable_revision) = match &batch.commit_class {
            CommitClass::Recorded {
                commit_id,
                durable_revision,
                ..
            } => (commit_id.clone(), *durable_revision),
            CommitClass::Ephemeral { .. } => unreachable!(),
        };
        let receipt = DurableBatchReceipt {
            commit_id,
            durable_revision,
            event_count: batch.event_count,
            batch_digest: batch.batch_digest.clone(),
            cursor_after: batch.cursor_after.clone(),
        };
        let receipt = SurfaceBatchReceipt::Recorded(receipt);
        self.receipt = Some(receipt.clone());
        Ok(receipt)
    }

    fn checkpoint(&mut self, _receipt: &SurfaceBatchReceipt) -> Result<(), SurfaceLedgerError> {
        self.events.push(LedgerEvent::Checkpoint);
        Ok(())
    }

    fn probe_commit(&self, id: &SurfaceCommitId, digest: &Sha256Digest) -> CommitProbe {
        let Some(receipt) = self.receipt.clone() else {
            return CommitProbe::Absent;
        };
        let (stored_id, stored_digest) = match &receipt {
            SurfaceBatchReceipt::Recorded(receipt) => (&receipt.commit_id, &receipt.batch_digest),
            SurfaceBatchReceipt::Ephemeral(receipt) => (&receipt.commit_id, &receipt.batch_digest),
        };
        if stored_id != id {
            CommitProbe::Absent
        } else if stored_digest == digest {
            CommitProbe::Present(receipt)
        } else {
            CommitProbe::Conflict
        }
    }
}

#[test]
fn commit_controller_trace_equivalence() {
    let (_owner_dir, owner) = test_owner_lease();
    let mut coordinator = RuntimeCommitCoordinator::new_with_owner_lease(
        FakeLedger {
            fault: Some(Fault::Failed),
            ..FakeLedger::default()
        },
        SurfaceReducerState::new(snapshot()),
        &owner,
    )
    .unwrap();
    let prepared = batch(9);
    let commit_id = match &prepared.commit_class {
        CommitClass::Recorded { commit_id, .. } => commit_id.clone(),
        CommitClass::Ephemeral { .. } => unreachable!(),
    };

    assert!(coordinator.commit_actor_batch(&prepared).is_err());
    assert_eq!(coordinator.state().snapshot().cursor.next_seq.get(), 0);
    assert_eq!(coordinator.ledger().events, [LedgerEvent::Append]);

    coordinator.ledger_mut().fault = None;
    coordinator.commit_actor_batch(&prepared).unwrap();
    assert_eq!(
        coordinator.ledger().events,
        [
            LedgerEvent::Append,
            LedgerEvent::Append,
            LedgerEvent::Checkpoint
        ]
    );
    assert_eq!(coordinator.state().snapshot().cursor, prepared.cursor_after);
    assert!(matches!(
        coordinator
            .ledger()
            .probe_commit(&commit_id, &prepared.batch_digest),
        CommitProbe::Present(_)
    ));
    let unrelated = batch(10);
    let unrelated_id = match &unrelated.commit_class {
        CommitClass::Recorded { commit_id, .. } => commit_id,
        CommitClass::Ephemeral { .. } => unreachable!(),
    };
    assert_eq!(
        coordinator
            .ledger()
            .probe_commit(unrelated_id, &unrelated.batch_digest),
        CommitProbe::Absent
    );
}

#[test]
fn durable_append_precedes_materialization() {
    let (_owner_dir, owner) = test_owner_lease();
    let mut coordinator = RuntimeCommitCoordinator::new_with_owner_lease(
        FakeLedger::default(),
        SurfaceReducerState::new(snapshot()),
        &owner,
    )
    .unwrap();
    coordinator.commit_actor_batch(&batch(10)).unwrap();
    assert_eq!(
        coordinator.ledger().events,
        [LedgerEvent::Append, LedgerEvent::Checkpoint]
    );
    assert_eq!(coordinator.state().snapshot().cursor.next_seq.get(), 1);
}

#[test]
fn recovery_terminalizes_interrupted_capability_calls_without_replay() {
    let mut recovered_snapshot = snapshot();
    let mut operation = requested_operation(180);
    operation.intent.kind = OperationKind::UserTurn;
    operation.phase = OperationPhase::Admitted;
    operation.ready_for_admission = true;
    let turn_id = SurfaceTurnId::new();
    let fence = SurfaceOperationFence {
        thread_id: recovered_snapshot.thread.thread_id.clone(),
        thread_owner_epoch: ThreadOwnerEpoch::new(1),
        operation_id: operation.operation_id.clone(),
        generation_id: SurfaceGenerationId::new(0),
    };
    operation.generations.push(GenerationRecord {
        fence: fence.clone(),
        logical_turn_id: turn_id.clone(),
        input: GenerationInputState::NotApplicable,
        predecessor: None,
        attempt: GenerationAttempt::Initial,
        goal_identity: None,
        replayability: operation.intent.initial_replayability.clone(),
        required_capabilities: Default::default(),
        capability_fingerprint: operation.intent.capability_fingerprint.clone(),
        phase: GenerationPhase::Started,
        started_witness: None,
        stop_reason: None,
    });
    let tool_call_id = SurfaceToolCallId::try_new("read-recovery").unwrap();
    let second_tool_call_id = SurfaceToolCallId::try_new("write-recovery").unwrap();
    let terminal_tool_call_id = SurfaceToolCallId::try_new("terminal-create-recovery").unwrap();
    let live_terminal_tool_call_id = SurfaceToolCallId::try_new("terminal-live-recovery").unwrap();
    let call = |seed, owning_tool_call_id: &SurfaceToolCallId, kind, state| SurfaceCapabilityCall {
        call_id: SurfaceCapabilityCallId::try_from_bytes(uuid(seed)).unwrap(),
        acp_session_id: NonEmptyText::try_new("session-recovery").unwrap(),
        fence: fence.clone(),
        capability_revision: CapabilityRevision::try_new(1).unwrap(),
        policy_epoch: PolicyEpoch::try_new(1).unwrap(),
        kind,
        arguments_digest: digest(seed),
        owning_tool_call_id: owning_tool_call_id.clone(),
        state,
    };
    recovered_snapshot.foreground_operation = Some(operation.clone());
    recovered_snapshot.tools.push(SurfaceToolView {
        request: SurfaceToolRequest {
            tool_call_id: tool_call_id.clone(),
            source_response_id: Some(UuidV7::try_from_bytes(uuid(183)).unwrap()),
            turn_id,
            name: NonEmptyText::try_new("read_file").unwrap(),
            action: SurfaceToolAction::Read,
            target: Some(DisplayText::new("/tmp/input.txt")),
            raw_arguments: DisplayText::new(r#"{"path":"/tmp/input.txt"}"#),
            arguments_digest: digest(184),
        },
        state: SurfaceToolViewState::Running,
        invocation_started: None,
        arguments_bytes: ByteCount::new(30),
        output_bytes: ByteCount::new(0),
        streamed_output: DisplayText::new(""),
        streamed_output_truncated: false,
        result: None,
        capability_calls: vec![
            call(
                185,
                &tool_call_id,
                SurfaceCapabilityCallKind::ReadTextFile,
                SurfaceCapabilityCallState::Prepared,
            ),
            call(
                186,
                &tool_call_id,
                SurfaceCapabilityCallKind::ReadTextFile,
                SurfaceCapabilityCallState::WrittenAwaitingResponse,
            ),
            call(
                190,
                &tool_call_id,
                SurfaceCapabilityCallKind::WriteTextFile,
                SurfaceCapabilityCallState::Prepared,
            ),
            call(
                191,
                &tool_call_id,
                SurfaceCapabilityCallKind::WriteTextFile,
                SurfaceCapabilityCallState::DeliveryPossible,
            ),
            call(
                207,
                &tool_call_id,
                SurfaceCapabilityCallKind::TerminalOutput,
                SurfaceCapabilityCallState::Prepared,
            ),
            call(
                208,
                &tool_call_id,
                SurfaceCapabilityCallKind::TerminalWaitForExit,
                SurfaceCapabilityCallState::WrittenAwaitingResponse,
            ),
        ],
        terminal_leases: Vec::new(),
    });
    let live_terminal_id = SurfaceRemoteTerminalId::try_new("terminal-live").unwrap();
    let second_live_terminal_id = SurfaceRemoteTerminalId::try_new("terminal-live-second").unwrap();
    let live_create_call = call(
        198,
        &live_terminal_tool_call_id,
        SurfaceCapabilityCallKind::TerminalCreate,
        SurfaceCapabilityCallState::Completed {
            result: CapabilityCallResult::TerminalCreated {
                terminal_id: live_terminal_id.clone(),
            },
