use deepanvil_runtime::surface::*;
use serde_json::Value;
use std::collections::{BTreeSet, HashSet};

const MANIFEST: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../docs/superpowers/specs/2026-07-21-runtime-owned-typed-surface-private-contract.manifest.json"
));

fn uuid_v7_bytes(seed: u32) -> [u8; 16] {
    let mut bytes = [0_u8; 16];
    bytes[..4].copy_from_slice(&seed.to_be_bytes());
    bytes[4..].fill((seed % 251) as u8);
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    bytes
}

fn thread_id() -> SurfaceThreadId {
    SurfaceThreadId::try_from_bytes([1; 16]).unwrap()
}

fn incarnation() -> SurfaceIncarnation {
    SurfaceIncarnation::try_from_bytes(uuid_v7_bytes(2)).unwrap()
}

fn digest(seed: u8) -> Sha256Digest {
    Sha256Digest::new([seed; 32])
}

fn subagent_turn_id() -> SurfaceTurnId {
    SurfaceTurnId::parse("turn_01900000-0000-7000-8000-000000000001").unwrap()
}

fn path() -> CanonicalPath {
    CanonicalPath::try_new(std::env::temp_dir().join("deepanvil-surface-reducer")).unwrap()
}

fn usage() -> UsageTotals {
    UsageTotals::default()
}

fn settings() -> SurfaceSettingsSnapshot {
    SurfaceSettingsSnapshot {
        host_revision: SettingsRevision::try_new(1).unwrap(),
        thread_revision: SettingsRevision::try_new(1).unwrap(),
        effective: SurfaceRuntimeSettings {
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
        },
        pending: None,
        frozen_generation_revision: None,
    }
}

fn cursor(next_seq: u64) -> SurfaceCursor {
    SurfaceCursor {
        thread_id: thread_id(),
        incarnation: incarnation(),
        next_seq: SequenceNumber::new(next_seq),
        source_revision: CursorSourceRevision::Recorded {
            durable_revision: DurableRevision::try_new(1).unwrap(),
        },
    }
}

fn snapshot() -> SurfaceSnapshot {
    SurfaceSnapshot {
        cursor: cursor(0),
        thread: SurfaceThreadSnapshot {
            thread_id: thread_id(),
            owner_epoch: ThreadOwnerEpoch::new(1),
            persistence: ThreadPersistence::RecordedCatalogued,
            title: DisplayText::new("reducer test"),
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
            thread_total: usage(),
            active_operation: None,
            goal: None,
            workflow: Vec::new(),
        },
        context: SurfaceContextSnapshot {
            revision: ContextRevision::try_new(1).unwrap(),
            window_id: ContextWindowId::new(),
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
        settings: settings(),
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

fn state() -> SurfaceReducerState {
    SurfaceReducerState::new(snapshot())
}

fn commit_class(seed: u32) -> CommitClass {
    CommitClass::Recorded {
        thread_owner_epoch: ThreadOwnerEpoch::new(1),
        durable_revision: DurableRevision::try_new(1).unwrap(),
        commit_id: SurfaceCommitId::try_from_bytes(uuid_v7_bytes(seed)).unwrap(),
    }
}

fn batch(
    state: &SurfaceReducerState,
    seed: u32,
    events: Vec<(SurfaceScope, SurfaceEvent)>,
) -> SurfaceCommitBatch {
    let class = commit_class(seed);
    let before = state.snapshot().cursor.clone();
    let after = SurfaceCursor {
        next_seq: SequenceNumber::new(before.next_seq.get() + events.len() as u64),
        source_revision: CursorSourceRevision::Recorded {
            durable_revision: DurableRevision::try_new(1).unwrap(),
        },
        ..before.clone()
    };
    let envelopes = events
        .into_iter()
        .enumerate()
        .map(|(ordinal, (scope, event))| SurfaceEventEnvelope {
            ordinal: ordinal as u32,
            event_id: SurfaceEventId::try_from_bytes(uuid_v7_bytes(
                seed.wrapping_mul(2_000).wrapping_add(ordinal as u32 + 1),
            ))
            .unwrap(),
            commit_class: class.clone(),
            scope,
            event,
        })
        .collect::<Vec<_>>();
    let mut batch = SurfaceCommitBatch {
        cursor_before: before,
        cursor_after: after,
        commit_class: class,
        event_count: envelopes.len() as u32,
        batch_digest: digest(0),
        events: NonEmptyVec::try_new(envelopes).unwrap(),
    };
    batch.batch_digest = canonical_batch_digest(&batch);
    batch
}

fn ephemeral_batch(
    state: &SurfaceReducerState,
    seed: u32,
    events: Vec<(SurfaceScope, SurfaceEvent)>,
) -> SurfaceCommitBatch {
    let class = CommitClass::Ephemeral {
        incarnation: incarnation(),
        live_revision: LiveRevision::try_new(seed as u64 + 1).unwrap(),
        commit_id: SurfaceCommitId::try_from_bytes(uuid_v7_bytes(seed)).unwrap(),
    };
    let before = state.snapshot().cursor.clone();
    let after = SurfaceCursor {
        next_seq: SequenceNumber::new(before.next_seq.get() + events.len() as u64),
        source_revision: CursorSourceRevision::Ephemeral {
            live_revision: LiveRevision::try_new(seed as u64 + 1).unwrap(),
        },
        ..before.clone()
    };
    let envelopes = events
        .into_iter()
        .enumerate()
        .map(|(ordinal, (scope, event))| SurfaceEventEnvelope {
            ordinal: ordinal as u32,
            event_id: SurfaceEventId::try_from_bytes(uuid_v7_bytes(
                seed.wrapping_mul(2_000).wrapping_add(ordinal as u32 + 1),
            ))
            .unwrap(),
            commit_class: class.clone(),
            scope,
            event,
        })
        .collect::<Vec<_>>();
    let mut batch = SurfaceCommitBatch {
        cursor_before: before,
        cursor_after: after,
        commit_class: class,
        event_count: envelopes.len() as u32,
        batch_digest: digest(0),
        events: NonEmptyVec::try_new(envelopes).unwrap(),
    };
    batch.batch_digest = canonical_batch_digest(&batch);
    batch
}

fn plan_event(revision: u64, explanation: impl Into<String>) -> SurfaceEvent {
    SurfaceEvent::Plan(SurfacePlanSnapshot {
        revision: PlanRevision::try_new(revision).unwrap(),
        explanation: Some(DisplayText::new(explanation)),
        items: Vec::new(),
        causative_generation: None,
    })
}

fn applied(result: SurfaceReduceResult) -> SurfaceReducerState {
    match result {
        SurfaceReduceResult::Applied { state } => state,
        SurfaceReduceResult::AlreadyApplied { .. } => {
            panic!("expected Applied, got AlreadyApplied")
        }
        SurfaceReduceResult::Rejected { error } => panic!(
            "expected Applied, got {:?}: {}",
            error.code,
            error.message.as_str()
        ),
    }
}

fn rejected(result: SurfaceReduceResult, code: SurfaceReducerErrorCode) -> SurfaceReducerError {
    match result {
        SurfaceReduceResult::Rejected { error } => {
            assert_eq!(error.code, code);
            error
        }
        _ => panic!("expected Rejected"),
    }
}

fn manifest_pairs(key: &str) -> HashSet<(String, String)> {
    let manifest: Value = serde_json::from_str(MANIFEST).unwrap();
    manifest[key]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let row = row.as_array().unwrap();
            (
                row[0].as_str().unwrap().to_owned(),
                row[1].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[test]
fn reducer_api_is_pure_and_cursor_continuous() {
    let initial = state();
    let original = initial.clone();
    let first = batch(
        &initial,
        10,
        vec![(SurfaceScope::Thread, plan_event(2, "first"))],
    );
    let after_first = applied(reduce_batch(SurfaceReduceMode::Live, &initial, &first));
    assert!(initial == original);
    assert_eq!(after_first.snapshot().cursor, first.cursor_after);

    let second = batch(
        &after_first,
        11,
        vec![(SurfaceScope::Thread, plan_event(3, "second"))],
    );
    assert_eq!(second.cursor_before, first.cursor_after);
    let after_second = applied(reduce_batch(SurfaceReduceMode::Live, &after_first, &second));
    assert_eq!(after_second.snapshot().cursor.next_seq.get(), 2);
    assert_eq!(after_second.snapshot().plan.revision.get(), 3);
}

#[test]
fn preflight_enforces_exact_event_and_canonical_byte_limits() {
    let state = state();
    let events = (0..SURFACE_COMMIT_BATCH_EVENT_LIMIT)
        .map(|index| {
            (
                SurfaceScope::Thread,
                SurfaceEvent::Session(SessionPatch::RuntimeFault {
                    class: FailureClass::RuntimeInvariant,
                    message: DisplayText::new(format!("fault-{index}")),
                    causative_generation: None,
                }),
            )
        })
        .collect();
    let at_event_limit = batch(&state, 20, events);
    assert!(matches!(
        preflight_batch(&at_event_limit),
        SurfaceCommitBatchPreflightResult::Ready {
            event_count: 1_024,
            ..
        }
    ));

    let mut over_events = at_event_limit.clone();
    let mut envelopes = over_events.events.as_slice().to_vec();
    let mut extra = envelopes[0].clone();
    extra.ordinal = 1_024;
    extra.event_id = SurfaceEventId::try_from_bytes(uuid_v7_bytes(99_999)).unwrap();
    envelopes.push(extra);
    over_events.events = NonEmptyVec::try_new(envelopes).unwrap();
    over_events.event_count = 1_025;
    over_events.cursor_after.next_seq = SequenceNumber::new(1_025);
    over_events.batch_digest = canonical_batch_digest(&over_events);
    assert!(matches!(
        preflight_batch(&over_events),
        SurfaceCommitBatchPreflightResult::Rejected {
            code: SurfaceCommitBatchPreflightErrorCode::CommitBatchTooLarge,
            observed_event_count: 1_025,
            event_limit: 1_024,
            byte_limit: 8_388_608,
            ..
        }
    ));

    let empty_payload = batch(&state, 21, vec![(SurfaceScope::Thread, plan_event(2, ""))]);
    let base = canonical_batch_encoded_bytes(&empty_payload);
    assert!(base < SURFACE_COMMIT_BATCH_BYTE_LIMIT);
    let below_payload_len = (SURFACE_COMMIT_BATCH_BYTE_LIMIT - base - 256) as usize;
    let at_byte_limit = batch(
        &state,
        22,
        vec![(
            SurfaceScope::Thread,
            plan_event(2, "x".repeat(below_payload_len)),
        )],
    );
    let below_bytes = canonical_batch_encoded_bytes(&at_byte_limit);
    assert!(below_bytes <= SURFACE_COMMIT_BATCH_BYTE_LIMIT);
    assert!(matches!(
        preflight_batch(&at_byte_limit),
        SurfaceCommitBatchPreflightResult::Ready {
            canonical_encoded_bytes,
            ..
        } if canonical_encoded_bytes == below_bytes
    ));

    let over_byte_limit = batch(
        &state,
        23,
        vec![(
            SurfaceScope::Thread,
            plan_event(2, "x".repeat(below_payload_len + 512)),
        )],
    );
    let over_bytes = canonical_batch_encoded_bytes(&over_byte_limit);
    assert!(over_bytes > SURFACE_COMMIT_BATCH_BYTE_LIMIT);
    assert!(matches!(
        preflight_batch(&over_byte_limit),
        SurfaceCommitBatchPreflightResult::Rejected {
            code: SurfaceCommitBatchPreflightErrorCode::CommitBatchTooLarge,
            observed_canonical_encoded_bytes,
            ..
        } if observed_canonical_encoded_bytes == over_bytes
    ));
}

#[test]
fn structural_failures_have_exact_codes_locations_and_no_mutation() {
    let state = state();
    let original = state.clone();
    let valid = batch(
        &state,
        30,
        vec![(SurfaceScope::Thread, plan_event(2, "valid"))],
    );

    let mut wrong_cursor = valid.clone();
    wrong_cursor.cursor_before.next_seq = SequenceNumber::new(9);
    let error = rejected(
        reduce_batch(SurfaceReduceMode::Live, &state, &wrong_cursor),
        SurfaceReducerErrorCode::CursorMismatch,
    );
    assert!(matches!(
        error.location,
        SurfaceReducerErrorLocation::Batch { .. }
    ));

    let mut wrong_count = valid.clone();
    wrong_count.event_count = 2;
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &state, &wrong_count),
        SurfaceReducerErrorCode::InvalidOrdering,
    );

    let mut wrong_ordinal = valid.clone();
    let mut events = wrong_ordinal.events.as_slice().to_vec();
    events[0].ordinal = 1;
    wrong_ordinal.events = NonEmptyVec::try_new(events).unwrap();
    let error = rejected(
        reduce_batch(SurfaceReduceMode::Live, &state, &wrong_ordinal),
        SurfaceReducerErrorCode::InvalidOrdering,
    );
    assert!(matches!(
        error.location,
        SurfaceReducerErrorLocation::Event { ordinal: 1, .. }
    ));

    let mut wrong_scope = valid.clone();
    let mut events = wrong_scope.events.as_slice().to_vec();
    events[0].scope = SurfaceScope::Operation {
        operation_id: SurfaceOperationId::try_from_bytes(uuid_v7_bytes(31)).unwrap(),
    };
    wrong_scope.events = NonEmptyVec::try_new(events).unwrap();
    wrong_scope.batch_digest = canonical_batch_digest(&wrong_scope);
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &state, &wrong_scope),
        SurfaceReducerErrorCode::ScopeMismatch,
    );

    let mut wrong_class = valid.clone();
    let mut events = wrong_class.events.as_slice().to_vec();
    events[0].commit_class = commit_class(32);
    wrong_class.events = NonEmptyVec::try_new(events).unwrap();
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &state, &wrong_class),
        SurfaceReducerErrorCode::CommitClassMismatch,
    );

    let mut wrong_revision = valid.clone();
    wrong_revision.cursor_after.source_revision = CursorSourceRevision::Recorded {
        durable_revision: DurableRevision::try_new(2).unwrap(),
    };
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &state, &wrong_revision),
        SurfaceReducerErrorCode::StaleRevision,
    );

    let mut wrong_digest = valid.clone();
    wrong_digest.batch_digest = digest(99);
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &state, &wrong_digest),
        SurfaceReducerErrorCode::InvalidOrdering,
    );
    assert!(state == original);
}

#[test]
fn complete_batch_failure_is_atomic() {
    let state = state();
    let original = state.clone();
    let task = task(SurfaceTaskStatus::Running, 1);
    let events = vec![
        (
            SurfaceScope::Thread,
            SurfaceEvent::Task(TaskPatch::Upserted {
                expected_revision: None,
                task: task.clone(),
            }),
        ),
        (
            SurfaceScope::Thread,
            SurfaceEvent::Task(TaskPatch::StatusChanged {
                task_id: task.task_id,
                expected_revision: TaskRevision::try_new(9).unwrap(),
                next_revision: TaskRevision::try_new(10).unwrap(),
                status: SurfaceTaskStatus::Completed,
                completed_at: Some(UnixMillis::new(3)),
                result: None,
                error: None,
            }),
        ),
    ];
    let invalid = batch(&state, 40, events);
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &state, &invalid),
        SurfaceReducerErrorCode::StaleRevision,
    );
    assert!(state == original);
    assert!(state.snapshot().tasks.is_empty());
}

#[test]
fn frozen_event_families_reject_wrong_scope_classes() {
    let fence = operation_fence();
    let wrong_scoped = vec![
        (
            SurfaceScope::Thread,
            SurfaceEvent::Item(ItemPatch::Added {
                item: SurfaceItem::SystemMessage {
                    id: SurfaceItemId::new(),
                    content: DisplayText::new("wrong scope"),
                    pinned: false,
                    origin: SurfaceItemOrigin::RuntimeContext,
                },
            }),
        ),
        (
            SurfaceScope::Thread,
            SurfaceEvent::Assistant(AssistantPatch::StreamOpened {
                stream: SurfaceAssistantStream {
                    stream_id: SurfaceStreamId::try_from_bytes(uuid_v7_bytes(41)).unwrap(),
                    fence: fence.clone(),
                    turn_id: SurfaceTurnId::new(),
                    item_id: SurfaceItemId::new(),
                    channel: AssistantChannel::Message,
                    next_offset: ByteOffset::new(0),
                    text: DisplayText::new(""),
                    state: SurfaceAssistantStreamState::Open,
                },
            }),
        ),
        (
            SurfaceScope::Thread,
            SurfaceEvent::Tool(ToolPatch::Requested {
                request: SurfaceToolRequest {
                    tool_call_id: SurfaceToolCallId::try_new("wrong-scope-tool").unwrap(),
                    source_response_id: None,
                    turn_id: SurfaceTurnId::new(),
                    name: NonEmptyText::try_new("bash").unwrap(),
                    action: SurfaceToolAction::Shell,
                    target: None,
                    raw_arguments: DisplayText::new("{}"),
                    arguments_digest: digest(42),
                },
            }),
        ),
        (
            SurfaceScope::Thread,
            SurfaceEvent::Interaction(InteractionPatch::Requested {
                interaction: SurfaceInteractionView {
                    interaction_id: SurfaceInteractionId::try_from_bytes(uuid_v7_bytes(43))
                        .unwrap(),
                    revision: InteractionRevision::try_new(1).unwrap(),
                    fence: fence.clone(),
                    kind: SurfaceInteractionKind::UserInput,
                    request: SurfaceInteractionRequest::UserInput {
                        question: NonEmptyText::try_new("wrong scope?").unwrap(),
                        suggestions: Vec::new(),
                    },
                    route: SurfaceInteractionRoute::Unassigned {
                        epoch: ResponseRouteEpoch::try_new(1).unwrap(),
                    },
                    lifecycle: SurfaceInteractionLifecycle::Requested,
                    recovery_disposition: InteractionUnavailableDisposition::FailOperation,
                },
            }),
        ),
        (
            SurfaceScope::Generation {
                fence: fence.clone(),
            },
            SurfaceEvent::Workflow(WorkflowPatch::Started {
                workflow: workflow(SurfaceWorkflowStatus::Running),
            }),
        ),
        (
            SurfaceScope::Thread,
            SurfaceEvent::Subagent(SubagentPatch::Started {
                expected_revision: ExpectedAbsentSubagentRevision,
                subagent: RunningSurfaceSubagent::try_new(subagent(
                    SurfaceSubagentStatus::Running,
                    1,
                ))
                .unwrap(),
            }),
        ),
    ];

    for (index, (scope, event)) in wrong_scoped.into_iter().enumerate() {
        let initial = state();
        let invalid = batch(&initial, 41_000 + index as u32, vec![(scope, event)]);
        rejected(
            reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
            SurfaceReducerErrorCode::ScopeMismatch,
        );
    }
}

#[test]
fn missing_tool_argument_progress_is_rejected() {
    let initial = state();
    let invalid = batch(
        &initial,
        41_100,
        vec![(
            SurfaceScope::Generation {
                fence: operation_fence(),
            },
            SurfaceEvent::Tool(ToolPatch::ArgumentsProgress {
                tool_call_id: SurfaceToolCallId::try_new("missing-tool").unwrap(),
                arguments_bytes: ByteCount::new(1),
            }),
        )],
    );
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::MissingIdentity,
    );
}

#[test]
fn pre_request_tool_argument_progress_is_consumed_without_snapshot_state() {
    let (initial, generation) = active_generation_state();
    let tool_call_id = SurfaceToolCallId::try_new("pre-request-tool").unwrap();
    let progress = ephemeral_batch(
        &initial,
        41_101,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::ArgumentsProgress {
                tool_call_id: tool_call_id.clone(),
                arguments_bytes: ByteCount::new(5),
            }),
        )],
    );
    let after_progress = applied(reduce_batch(SurfaceReduceMode::Live, &initial, &progress));
    assert!(after_progress.snapshot().tools.is_empty());

    let requested = batch(
        &after_progress,
        41_102,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::Requested {
                request: SurfaceToolRequest {
                    tool_call_id,
                    source_response_id: None,
                    turn_id: generation.logical_turn_id,
                    name: NonEmptyText::try_new("bash").unwrap(),
                    action: SurfaceToolAction::Shell,
                    target: None,
                    raw_arguments: DisplayText::new("{\"x\":1}"),
                    arguments_digest: digest(42),
                },
            }),
        )],
    );
    let after_request = applied(reduce_batch(
        SurfaceReduceMode::Live,
        &after_progress,
        &requested,
    ));

    assert_eq!(after_request.snapshot().tools.len(), 1);
    assert_eq!(
        after_request.snapshot().tools[0].arguments_bytes,
        ByteCount::new(7)
    );
}

fn active_generation_state() -> (SurfaceReducerState, GenerationRecord) {
    let mut operation = operation_record();
    let mut active_generation = generation(&operation);
    active_generation.phase = GenerationPhase::Started;
    active_generation.started_witness = Some(GenerationStartedWitness {
        started_commit_id: SurfaceCommitId::try_from_bytes(uuid_v7_bytes(41_201)).unwrap(),
        settings_revision: SettingsRevision::try_new(1).unwrap(),
        policy_epoch: PolicyEpoch::try_new(1).unwrap(),
        durable_replayability_digest: digest(43),
        capability_fingerprint: active_generation.capability_fingerprint.clone(),
    });
    operation.phase = OperationPhase::Admitted;
    operation.initial_logical_turn_id = Some(active_generation.logical_turn_id.clone());
    operation.generations.push(active_generation.clone());
    let mut initial_snapshot = snapshot();
    initial_snapshot.foreground_operation = Some(operation);
    (
        SurfaceReducerState::new(initial_snapshot),
        active_generation,
    )
}

#[test]
fn provider_response_rejects_an_extra_unpaired_tool_request() {
    let (initial, generation) = active_generation_state();
    let response_id = UuidV7::try_from_bytes(uuid_v7_bytes(41_202)).unwrap();
    let paired = SurfaceToolRequest {
        tool_call_id: SurfaceToolCallId::try_new("paired").unwrap(),
        source_response_id: Some(response_id.clone()),
        turn_id: generation.logical_turn_id.clone(),
        name: NonEmptyText::try_new("bash").unwrap(),
        action: SurfaceToolAction::Shell,
        target: None,
        raw_arguments: DisplayText::new("{}"),
        arguments_digest: digest(44),
    };
    let extra = SurfaceToolRequest {
        tool_call_id: SurfaceToolCallId::try_new("extra").unwrap(),
        source_response_id: Some(response_id.clone()),
        turn_id: generation.logical_turn_id.clone(),
        name: NonEmptyText::try_new("write_file").unwrap(),
        action: SurfaceToolAction::Write,
        target: Some(DisplayText::new("/tmp/extra")),
        raw_arguments: DisplayText::new("{\"path\":\"/tmp/extra\"}"),
        arguments_digest: digest(45),
    };
    let invalid = batch(
        &initial,
        41_203,
        vec![
            (
                generation_scope(&generation),
                SurfaceEvent::Assistant(AssistantPatch::ResponseCompleted {
                    response: SurfaceCompletedModelResponse {
                        response_id,
                        turn_id: generation.logical_turn_id.clone(),
                        message_item: None,
                        reasoning_item: None,
                        plan_item: None,
                        tool_calls: vec![SurfaceRawToolCall {
                            id: paired.tool_call_id.clone(),
                            name: paired.name.clone(),
                            raw_arguments: paired.raw_arguments.clone(),
                            arguments_digest: paired.arguments_digest.clone(),
                        }],
                    },
                }),
            ),
            (
                generation_scope(&generation),
                SurfaceEvent::Tool(ToolPatch::Requested { request: paired }),
            ),
            (
                generation_scope(&generation),
                SurfaceEvent::Tool(ToolPatch::Requested { request: extra }),
            ),
        ],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::InvalidOrdering,
    );
}

fn state_with_capability_call(
    kind: SurfaceCapabilityCallKind,
    call_state: SurfaceCapabilityCallState,
) -> (SurfaceReducerState, GenerationRecord, SurfaceCapabilityCall) {
    let (initial, generation) = active_generation_state();
    let tool_call_id = SurfaceToolCallId::try_new("capability-tool").unwrap();
    let call = SurfaceCapabilityCall {
        call_id: SurfaceCapabilityCallId::try_from_bytes(uuid_v7_bytes(41_210)).unwrap(),
        acp_session_id: NonEmptyText::try_new("acp-session").unwrap(),
        fence: generation.fence.clone(),
        capability_revision: CapabilityRevision::try_new(1).unwrap(),
        policy_epoch: PolicyEpoch::try_new(1).unwrap(),
        kind,
        arguments_digest: digest(47),
        owning_tool_call_id: tool_call_id.clone(),
        state: call_state,
    };
    let mut initial_snapshot = initial.snapshot().clone();
    initial_snapshot.tools.push(SurfaceToolView {
        request: SurfaceToolRequest {
            tool_call_id,
            source_response_id: None,
            turn_id: generation.logical_turn_id.clone(),
            name: NonEmptyText::try_new("bash").unwrap(),
            action: SurfaceToolAction::Shell,
            target: None,
            raw_arguments: DisplayText::new("{}"),
            arguments_digest: digest(48),
        },
        state: SurfaceToolViewState::Running,
        invocation_started: None,
        arguments_bytes: ByteCount::new(2),
        output_bytes: ByteCount::new(0),
        streamed_output: DisplayText::new(""),
        streamed_output_truncated: false,
        result: None,
        capability_calls: vec![call.clone()],
        terminal_leases: Vec::new(),
    });
    (SurfaceReducerState::new(initial_snapshot), generation, call)
}

#[test]
fn capability_call_cannot_skip_the_side_effect_delivery_barrier() {
    let (initial, generation, mut call) = state_with_capability_call(
        SurfaceCapabilityCallKind::WriteTextFile,
        SurfaceCapabilityCallState::Prepared,
    );
    call.state = SurfaceCapabilityCallState::WrittenAwaitingResponse;
    let invalid = batch(
        &initial,
        41_211,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::CapabilityCallChanged { call }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::IllegalTransition,
    );
}

#[test]
fn capability_call_success_result_must_match_the_method() {
    let (initial, generation, mut call) = state_with_capability_call(
        SurfaceCapabilityCallKind::ReadTextFile,
        SurfaceCapabilityCallState::WrittenAwaitingResponse,
    );
    call.state = SurfaceCapabilityCallState::Completed {
        result: CapabilityCallResult::WriteTextFileAcknowledged,
        response_digest: digest(49),
    };
    let invalid = batch(
        &initial,
        41_212,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::CapabilityCallChanged { call }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::IllegalTransition,
    );
}

fn capability_method_name(kind: SurfaceCapabilityCallKind) -> &'static str {
    match kind {
        SurfaceCapabilityCallKind::ReadTextFile => "ReadTextFile",
        SurfaceCapabilityCallKind::WriteTextFile => "WriteTextFile",
        SurfaceCapabilityCallKind::TerminalCreate => "TerminalCreate",
        SurfaceCapabilityCallKind::TerminalOutput => "TerminalOutput",
        SurfaceCapabilityCallKind::TerminalWaitForExit => "TerminalWaitForExit",
        SurfaceCapabilityCallKind::TerminalKill => "TerminalKill",
        SurfaceCapabilityCallKind::TerminalRelease => "TerminalRelease",
    }
}

fn capability_success_result(kind: SurfaceCapabilityCallKind, seed: u8) -> CapabilityCallResult {
    match kind {
        SurfaceCapabilityCallKind::ReadTextFile => CapabilityCallResult::ReadTextFile {
            content: AcpCapabilityText::try_new("content").unwrap(),
            content_digest: digest(seed),
        },
        SurfaceCapabilityCallKind::WriteTextFile => CapabilityCallResult::WriteTextFileAcknowledged,
        SurfaceCapabilityCallKind::TerminalCreate => CapabilityCallResult::TerminalCreated {
            terminal_id: SurfaceRemoteTerminalId::try_new(format!("terminal-{seed}")).unwrap(),
        },
        SurfaceCapabilityCallKind::TerminalOutput => CapabilityCallResult::TerminalOutputObserved {
            output: AcpCapabilityText::try_new("output").unwrap(),
            truncated: false,
            exit_status: None,
        },
        SurfaceCapabilityCallKind::TerminalWaitForExit => {
            CapabilityCallResult::TerminalExitObserved {
                exit_status: SurfaceTerminalExitStatus {
                    exit_code: Some(0),
                    signal: None,
                },
            }
        }
        SurfaceCapabilityCallKind::TerminalKill => CapabilityCallResult::TerminalKillAcknowledged,
        SurfaceCapabilityCallKind::TerminalRelease => {
            CapabilityCallResult::TerminalReleaseAcknowledged
        }
    }
}

#[test]
fn capability_success_matrix_executes_every_manifest_method_and_rejects_complements() {
    let methods = [
        SurfaceCapabilityCallKind::ReadTextFile,
        SurfaceCapabilityCallKind::WriteTextFile,
        SurfaceCapabilityCallKind::TerminalCreate,
        SurfaceCapabilityCallKind::TerminalOutput,
        SurfaceCapabilityCallKind::TerminalWaitForExit,
        SurfaceCapabilityCallKind::TerminalKill,
        SurfaceCapabilityCallKind::TerminalRelease,
    ];
    assert_eq!(
        methods
            .iter()
            .map(|kind| capability_method_name(*kind).to_owned())
            .collect::<Vec<_>>(),
        manifest_string_inventory("acp_capability_call_methods")
    );

    for (index, kind) in methods.into_iter().enumerate() {
        let seed = 41_230 + index as u32 * 10;
        let (initial, generation, mut call) =
            state_with_capability_call(kind, SurfaceCapabilityCallState::WrittenAwaitingResponse);
        let success = capability_success_result(kind, 60 + index as u8);
        call.state = SurfaceCapabilityCallState::Completed {
            result: success.clone(),
            response_digest: digest(70 + index as u8),
        };
        let mut initial_snapshot = initial.snapshot().clone();
        let lease_id = UuidV7::try_from_bytes(uuid_v7_bytes(seed + 1)).unwrap();
        let terminal_id =
            SurfaceRemoteTerminalId::try_new(format!("terminal-{}", 60 + index)).unwrap();
        let lease_event = match &success {
            CapabilityCallResult::TerminalCreated { terminal_id } => {
                Some(SurfaceRemoteTerminalLease {
                    lease_id,
                    owning_tool_call_id: call.owning_tool_call_id.clone(),
                    state: SurfaceRemoteTerminalLeaseState::Live {
                        terminal_id: terminal_id.clone(),
                        owner_fence: generation.fence.clone(),
                    },
                })
            }
            CapabilityCallResult::TerminalKillAcknowledged => {
                initial_snapshot.tools[0]
                    .terminal_leases
                    .push(SurfaceRemoteTerminalLease {
                        lease_id: lease_id.clone(),
                        owning_tool_call_id: call.owning_tool_call_id.clone(),
                        state: SurfaceRemoteTerminalLeaseState::KillPending {
                            terminal_id: terminal_id.clone(),
                            owner_fence: generation.fence.clone(),
                        },
                    });
                Some(SurfaceRemoteTerminalLease {
                    lease_id,
                    owning_tool_call_id: call.owning_tool_call_id.clone(),
                    state: SurfaceRemoteTerminalLeaseState::ReleasePending {
                        terminal_id,
                        owner_fence: generation.fence.clone(),
                    },
                })
            }
            CapabilityCallResult::TerminalReleaseAcknowledged => {
                initial_snapshot.tools[0]
                    .terminal_leases
                    .push(SurfaceRemoteTerminalLease {
                        lease_id: lease_id.clone(),
                        owning_tool_call_id: call.owning_tool_call_id.clone(),
                        state: SurfaceRemoteTerminalLeaseState::ReleasePending {
                            terminal_id,
                            owner_fence: generation.fence.clone(),
                        },
                    });
                Some(SurfaceRemoteTerminalLease {
                    lease_id,
                    owning_tool_call_id: call.owning_tool_call_id.clone(),
                    state: SurfaceRemoteTerminalLeaseState::Released,
                })
            }
            _ => None,
        };
        let initial = SurfaceReducerState::new(initial_snapshot);
        let mut events = vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::CapabilityCallChanged { call: call.clone() }),
        )];
        if let Some(lease) = lease_event {
            events.push((
                generation_scope(&generation),
                SurfaceEvent::Tool(ToolPatch::RemoteTerminalLeaseChanged { lease }),
            ));
        }
        let valid = batch(&initial, seed + 2, events);
        applied(reduce_batch(SurfaceReduceMode::Live, &initial, &valid));

        let (wrong_initial, wrong_generation, mut wrong_call) =
            state_with_capability_call(kind, SurfaceCapabilityCallState::WrittenAwaitingResponse);
        wrong_call.state = SurfaceCapabilityCallState::Completed {
            result: if kind == SurfaceCapabilityCallKind::ReadTextFile {
                CapabilityCallResult::WriteTextFileAcknowledged
            } else {
                CapabilityCallResult::ReadTextFile {
                    content: AcpCapabilityText::try_new("wrong").unwrap(),
                    content_digest: digest(99),
                }
            },
            response_digest: digest(98),
        };
        let invalid = batch(
            &wrong_initial,
            seed + 3,
            vec![(
                generation_scope(&wrong_generation),
                SurfaceEvent::Tool(ToolPatch::CapabilityCallChanged { call: wrong_call }),
            )],
        );
        rejected(
            reduce_batch(SurfaceReduceMode::Live, &wrong_initial, &invalid),
            SurfaceReducerErrorCode::IllegalTransition,
        );
    }
}

#[test]
fn tool_completion_requires_all_capability_calls_to_be_terminal() {
    let (initial, generation, call) = state_with_capability_call(
        SurfaceCapabilityCallKind::ReadTextFile,
        SurfaceCapabilityCallState::Prepared,
    );
    let tool = &initial.snapshot().tools[0].request;
    let content = DisplayText::new("done");
    let terminal = SurfaceToolTerminal {
        kind: SurfaceToolResultKind::Success,
        source: ToolTerminalSource::Observed,
        invocation_started: ToolInvocationStarted::Yes,
    };
    let result = SurfaceToolResult {
        tool_call_id: tool.tool_call_id.clone(),
        name: tool.name.clone(),
        terminal: terminal.clone(),
        output: Some(content.clone()),
        error: None,
        exit_code: None,
        truncated: false,
        file_change: None,
    };
    let invalid = batch(
        &initial,
        41_221,
        vec![
            (
                generation_scope(&generation),
                SurfaceEvent::Tool(ToolPatch::Completed {
                    result: result.clone(),
                }),
            ),
            (
                generation_scope(&generation),
                SurfaceEvent::Item(ItemPatch::Added {
                    item: SurfaceItem::ToolResultMessage {
                        id: SurfaceItemId::new(),
                        turn_id: tool.turn_id.clone(),
                        tool_call_id: tool.tool_call_id.clone(),
                        content,
                        terminal,
                        pinned: false,
                    },
                }),
            ),
        ],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::IllegalTransition,
    );
    assert_eq!(
        initial.snapshot().tools[0].capability_calls[0].call_id,
        call.call_id
    );
}

fn state_with_terminal_lease(
    lease_state: SurfaceRemoteTerminalLeaseState,
) -> (
    SurfaceReducerState,
    GenerationRecord,
    SurfaceRemoteTerminalLease,
) {
    let (initial, generation, _) = state_with_capability_call(
        SurfaceCapabilityCallKind::TerminalRelease,
        SurfaceCapabilityCallState::Prepared,
    );
    let lease_state = match lease_state {
        SurfaceRemoteTerminalLeaseState::Live { terminal_id, .. } => {
            SurfaceRemoteTerminalLeaseState::Live {
                terminal_id,
                owner_fence: generation.fence.clone(),
            }
        }
        SurfaceRemoteTerminalLeaseState::KillPending { terminal_id, .. } => {
            SurfaceRemoteTerminalLeaseState::KillPending {
                terminal_id,
                owner_fence: generation.fence.clone(),
            }
        }
        SurfaceRemoteTerminalLeaseState::ReleasePending { terminal_id, .. } => {
            SurfaceRemoteTerminalLeaseState::ReleasePending {
                terminal_id,
                owner_fence: generation.fence.clone(),
            }
        }
        SurfaceRemoteTerminalLeaseState::CleanupAmbiguous { terminal_id, .. } => {
            SurfaceRemoteTerminalLeaseState::CleanupAmbiguous {
                terminal_id,
                owner_fence: generation.fence.clone(),
            }
        }
        state => state,
    };
    let lease = SurfaceRemoteTerminalLease {
        lease_id: UuidV7::try_from_bytes(uuid_v7_bytes(41_213)).unwrap(),
        owning_tool_call_id: initial.snapshot().tools[0].request.tool_call_id.clone(),
        state: lease_state,
    };
    let mut snapshot = initial.snapshot().clone();
    snapshot.tools[0].capability_calls.clear();
    snapshot.tools[0].terminal_leases.push(lease.clone());
    (SurfaceReducerState::new(snapshot), generation, lease)
}

#[test]
fn remote_terminal_lease_cannot_skip_kill_and_release() {
    let (initial, generation, mut lease) =
        state_with_terminal_lease(SurfaceRemoteTerminalLeaseState::Live {
            terminal_id: SurfaceRemoteTerminalId::try_new("terminal-1").unwrap(),
            owner_fence: operation_fence(),
        });
    lease.state = SurfaceRemoteTerminalLeaseState::Released;
    let invalid = batch(
        &initial,
        41_214,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::RemoteTerminalLeaseChanged { lease }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::IllegalTransition,
    );
}

#[test]
fn remote_terminal_release_requires_same_batch_capability_ack() {
    let (initial, generation, mut lease) =
        state_with_terminal_lease(SurfaceRemoteTerminalLeaseState::ReleasePending {
            terminal_id: SurfaceRemoteTerminalId::try_new("terminal-2").unwrap(),
            owner_fence: operation_fence(),
        });
    lease.state = SurfaceRemoteTerminalLeaseState::Released;
    let invalid = batch(
        &initial,
        41_215,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::RemoteTerminalLeaseChanged { lease }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::InvalidOrdering,
    );
}

#[test]
fn terminal_create_completion_requires_same_batch_live_lease() {
    let (initial, generation, mut call) = state_with_capability_call(
        SurfaceCapabilityCallKind::TerminalCreate,
        SurfaceCapabilityCallState::WrittenAwaitingResponse,
    );
    call.state = SurfaceCapabilityCallState::Completed {
        result: CapabilityCallResult::TerminalCreated {
            terminal_id: SurfaceRemoteTerminalId::try_new("terminal-3").unwrap(),
        },
        response_digest: digest(50),
    };
    let invalid = batch(
        &initial,
        41_216,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::CapabilityCallChanged { call }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::InvalidOrdering,
    );
}

#[test]
fn ambiguous_terminal_lease_requires_its_capability_settlement_pair() {
    let (initial, generation, _) = state_with_capability_call(
        SurfaceCapabilityCallKind::TerminalKill,
        SurfaceCapabilityCallState::Prepared,
    );
    let tool_call_id = initial.snapshot().tools[0].request.tool_call_id.clone();
    let invalid = batch(
        &initial,
        41_217,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::RemoteTerminalLeaseChanged {
                lease: SurfaceRemoteTerminalLease {
                    lease_id: UuidV7::try_from_bytes(uuid_v7_bytes(41_218)).unwrap(),
                    owning_tool_call_id: tool_call_id,
                    state: SurfaceRemoteTerminalLeaseState::CleanupAmbiguous {
                        terminal_id: Some(
                            SurfaceRemoteTerminalId::try_new("terminal-ambiguous").unwrap(),
                        ),
                        owner_fence: generation.fence,
                    },
                },
            }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::InvalidOrdering,
    );
}

#[test]
fn cleanup_ambiguous_lease_requires_a_known_terminal_identity() {
    let (initial, generation, _) = state_with_capability_call(
        SurfaceCapabilityCallKind::TerminalRelease,
        SurfaceCapabilityCallState::Prepared,
    );
    let tool_call_id = initial.snapshot().tools[0].request.tool_call_id.clone();
    let invalid = batch(
        &initial,
        41_219,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Tool(ToolPatch::RemoteTerminalLeaseChanged {
                lease: SurfaceRemoteTerminalLease {
                    lease_id: UuidV7::try_from_bytes(uuid_v7_bytes(41_220)).unwrap(),
                    owning_tool_call_id: tool_call_id,
                    state: SurfaceRemoteTerminalLeaseState::CleanupAmbiguous {
                        terminal_id: None,
                        owner_fence: generation.fence,
                    },
                },
            }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::IllegalTransition,
    );
}

fn interaction_deadline(seed: u32) -> InteractionExpiryDeadline {
    InteractionExpiryDeadline {
        issuing_host_incarnation: HostIncarnation::try_from_bytes(uuid_v7_bytes(seed)).unwrap(),
        expires_at: MonotonicInstant {
            clock_id: HostMonotonicClockId::try_from_bytes(uuid_v7_bytes(seed + 1)).unwrap(),
            tick: MonotonicTick::new(seed as u64 + 10),
        },
        observed_expires_at: Some(UnixMillis::new(seed as i64 + 10)),
    }
}

fn state_with_user_input_interaction(
    route: SurfaceInteractionRoute,
    recovery_disposition: InteractionUnavailableDisposition,
) -> (
    SurfaceReducerState,
    GenerationRecord,
    SurfaceInteractionView,
) {
    let (initial, generation) = active_generation_state();
    let interaction = SurfaceInteractionView {
        interaction_id: SurfaceInteractionId::try_from_bytes(uuid_v7_bytes(41_220)).unwrap(),
        revision: InteractionRevision::try_new(1).unwrap(),
        fence: generation.fence.clone(),
        kind: SurfaceInteractionKind::UserInput,
        request: SurfaceInteractionRequest::UserInput {
            question: NonEmptyText::try_new("continue?").unwrap(),
            suggestions: vec![DisplayText::new("yes")],
        },
        route,
        lifecycle: SurfaceInteractionLifecycle::Requested,
        recovery_disposition,
    };
    let mut snapshot = initial.snapshot().clone();
    snapshot.interactions.push(interaction.clone());
    (SurfaceReducerState::new(snapshot), generation, interaction)
}

#[test]
fn interaction_resolution_receipt_kind_and_projection_must_match_request() {
    let (initial, generation, interaction) = state_with_user_input_interaction(
        SurfaceInteractionRoute::Unassigned {
            epoch: ResponseRouteEpoch::try_new(1).unwrap(),
        },
        InteractionUnavailableDisposition::FailOperation,
    );
    let invalid = batch(
        &initial,
        41_221,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Interaction(InteractionPatch::Resolved {
                interaction_id: interaction.interaction_id,
                expected_revision: InteractionRevision::try_new(1).unwrap(),
                next_revision: InteractionRevision::try_new(2).unwrap(),
                receipt: SurfaceInteractionResolutionReceipt {
                    response_id: SurfaceResponseId::try_from_bytes(uuid_v7_bytes(41_222)).unwrap(),
                    receipt_id: SurfaceResponseReceiptId::try_from_bytes(uuid_v7_bytes(41_223))
                        .unwrap(),
                    kind: SurfaceInteractionKind::ToolApproval,
                    safe_projection: SurfaceInteractionSafeProjection::ToolApproval {
                        allowed: true,
                    },
                },
                continuation: None,
            }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::IllegalTransition,
    );
}

#[test]
fn interaction_route_change_must_advance_the_epoch() {
    let (initial, generation, interaction) = state_with_user_input_interaction(
        SurfaceInteractionRoute::Unassigned {
            epoch: ResponseRouteEpoch::try_new(1).unwrap(),
        },
        InteractionUnavailableDisposition::FailOperation,
    );
    let invalid = batch(
        &initial,
        41_224,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Interaction(InteractionPatch::RouteChanged {
                interaction_id: interaction.interaction_id,
                expected_revision: InteractionRevision::try_new(1).unwrap(),
                next_revision: InteractionRevision::try_new(2).unwrap(),
                route: SurfaceInteractionRoute::Unassigned {
                    epoch: ResponseRouteEpoch::try_new(1).unwrap(),
                },
            }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::StaleRevision,
    );
}

#[test]
fn interaction_expiry_requires_the_persisted_deadline() {
    let persisted_deadline = interaction_deadline(41_225);
    let (initial, generation, interaction) = state_with_user_input_interaction(
        SurfaceInteractionRoute::Unassigned {
            epoch: ResponseRouteEpoch::try_new(1).unwrap(),
        },
        InteractionUnavailableDisposition::AwaitCapableAttachment {
            deadline: persisted_deadline,
        },
    );
    let invalid = batch(
        &initial,
        41_227,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Interaction(InteractionPatch::Expired {
                interaction_id: interaction.interaction_id,
                expected_revision: InteractionRevision::try_new(1).unwrap(),
                next_revision: InteractionRevision::try_new(2).unwrap(),
                deadline: interaction_deadline(41_228),
            }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::IllegalTransition,
    );
}

#[test]
fn interaction_unavailable_reason_must_match_the_persisted_disposition() {
    let persisted_deadline = interaction_deadline(41_229);
    let (initial, generation, interaction) = state_with_user_input_interaction(
        SurfaceInteractionRoute::Unassigned {
            epoch: ResponseRouteEpoch::try_new(1).unwrap(),
        },
        InteractionUnavailableDisposition::FailOperation,
    );
    let invalid = batch(
        &initial,
        41_230,
        vec![(
            generation_scope(&generation),
            SurfaceEvent::Interaction(InteractionPatch::Cancelled {
                interaction_id: interaction.interaction_id,
                expected_revision: InteractionRevision::try_new(1).unwrap(),
                next_revision: InteractionRevision::try_new(2).unwrap(),
                reason: InteractionCancelReason::ExpiryAuthorityUnavailable {
                    deadline: persisted_deadline,
                    failure: InteractionExpiryAuthorityFailure::TickArithmeticOverflow {
                        clock_id: HostMonotonicClockId::try_from_bytes(uuid_v7_bytes(41_231))
                            .unwrap(),
                    },
                },
            }),
        )],
    );

    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &invalid),
        SurfaceReducerErrorCode::IllegalTransition,
    );
}

#[test]
fn generation_owned_families_reject_stale_exact_fences() {
    let (initial, active_generation) = active_generation_state();
    let stale_fence = SurfaceOperationFence {
        generation_id: SurfaceGenerationId::new(active_generation.fence.generation_id.get() + 1),
        ..active_generation.fence.clone()
    };
    let stale_scope = SurfaceScope::Generation {
        fence: stale_fence.clone(),
    };

    let item = batch(
        &initial,
        41_202,
        vec![(
            stale_scope.clone(),
            SurfaceEvent::Item(ItemPatch::Added {
                item: SurfaceItem::SystemMessage {
                    id: SurfaceItemId::new(),
                    content: DisplayText::new("stale item fence"),
                    pinned: false,
                    origin: SurfaceItemOrigin::RuntimeContext,
                },
            }),
        )],
    );
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &item),
        SurfaceReducerErrorCode::ScopeMismatch,
    );

    let stream_id = SurfaceStreamId::try_from_bytes(uuid_v7_bytes(41_203)).unwrap();
    let mut stream_snapshot = initial.snapshot().clone();
    stream_snapshot
        .assistant_streams
        .push(SurfaceAssistantStream {
            stream_id: stream_id.clone(),
            fence: active_generation.fence.clone(),
            turn_id: active_generation.logical_turn_id.clone(),
            item_id: SurfaceItemId::new(),
            channel: AssistantChannel::Message,
            next_offset: ByteOffset::new(0),
            text: DisplayText::new(""),
            state: SurfaceAssistantStreamState::Open,
        });
    let stream_state = SurfaceReducerState::new(stream_snapshot);
    let assistant = batch(
        &stream_state,
        41_204,
        vec![(
            stale_scope.clone(),
            SurfaceEvent::Assistant(AssistantPatch::Delta {
                stream_id,
                offset: ByteOffset::new(0),
                text: DisplayText::new("stale"),
            }),
        )],
    );
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &stream_state, &assistant),
        SurfaceReducerErrorCode::ScopeMismatch,
    );

    let tool = batch(
        &initial,
        41_205,
        vec![(
            stale_scope.clone(),
            SurfaceEvent::Tool(ToolPatch::Requested {
                request: SurfaceToolRequest {
                    tool_call_id: SurfaceToolCallId::try_new("stale-fence-tool").unwrap(),
                    source_response_id: None,
                    turn_id: active_generation.logical_turn_id.clone(),
                    name: NonEmptyText::try_new("bash").unwrap(),
                    action: SurfaceToolAction::Shell,
                    target: None,
                    raw_arguments: DisplayText::new("{}"),
                    arguments_digest: digest(44),
                },
            }),
        )],
    );
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &initial, &tool),
        SurfaceReducerErrorCode::ScopeMismatch,
    );

    let interaction_id = SurfaceInteractionId::try_from_bytes(uuid_v7_bytes(41_206)).unwrap();
    let mut interaction_snapshot = initial.snapshot().clone();
    interaction_snapshot
        .interactions
        .push(SurfaceInteractionView {
            interaction_id: interaction_id.clone(),
            revision: InteractionRevision::try_new(1).unwrap(),
            fence: active_generation.fence,
            kind: SurfaceInteractionKind::UserInput,
            request: SurfaceInteractionRequest::UserInput {
                question: NonEmptyText::try_new("stale interaction fence?").unwrap(),
                suggestions: Vec::new(),
            },
            route: SurfaceInteractionRoute::Unassigned {
                epoch: ResponseRouteEpoch::try_new(1).unwrap(),
            },
            lifecycle: SurfaceInteractionLifecycle::Requested,
            recovery_disposition: InteractionUnavailableDisposition::FailOperation,
        });
    let interaction_state = SurfaceReducerState::new(interaction_snapshot);
    let interaction = batch(
        &interaction_state,
        41_207,
        vec![(
            stale_scope,
            SurfaceEvent::Interaction(InteractionPatch::Cancelled {
                interaction_id,
                expected_revision: InteractionRevision::try_new(1).unwrap(),
                next_revision: InteractionRevision::try_new(2).unwrap(),
                reason: InteractionCancelReason::HostShutdown,
            }),
        )],
    );
    rejected(
        reduce_batch(SurfaceReduceMode::Live, &interaction_state, &interaction),
        SurfaceReducerErrorCode::ScopeMismatch,
    );
}

#[test]
fn assistant_delta_append_is_linear_and_uses_utf8_byte_offsets() {
    let (initial, active_generation) = active_generation_state();
    let stream_id = SurfaceStreamId::try_from_bytes(uuid_v7_bytes(41_232)).unwrap();
    let mut stream_snapshot = initial.snapshot().clone();
    stream_snapshot
        .assistant_streams
        .push(SurfaceAssistantStream {
            stream_id: stream_id.clone(),
            fence: active_generation.fence.clone(),
            turn_id: active_generation.logical_turn_id.clone(),
            item_id: SurfaceItemId::new(),
            channel: AssistantChannel::Message,
            next_offset: ByteOffset::new(0),
            text: DisplayText::new(""),
            state: SurfaceAssistantStreamState::Open,
        });
    let mut state = SurfaceReducerState::new(stream_snapshot.clone());
    let mut replayed = SurfaceReducerState::new(stream_snapshot);
    let mut offset = 0_u64;
    let mut expected = String::new();
    for (index, delta) in ["hello", " ", "\u{4e16}\u{754c}", " ", "\u{1f680}"]
        .into_iter()
        .chain(std::iter::repeat_n("0123456789", 1_000))
        .enumerate()
    {
        let update = batch(
            &state,
            41_233 + index as u32,
            vec![(
                SurfaceScope::Generation {
                    fence: active_generation.fence.clone(),
                },
                SurfaceEvent::Assistant(AssistantPatch::Delta {
                    stream_id: stream_id.clone(),
                    offset: ByteOffset::new(offset),
                    text: DisplayText::new(delta),
                }),
            )],
        );
        state = applied(reduce_batch(SurfaceReduceMode::Live, &state, &update));
