use deepanvil_core::goal_runtime::{BlockerKind, BlockerSummary};
use deepanvil_runtime::surface::*;
use std::collections::BTreeSet;
use std::path::PathBuf;

fn uuid_v7_bytes(seed: u8) -> [u8; 16] {
    let mut bytes = [seed; 16];
    bytes[6] = 0x70 | (seed & 0x0f);
    bytes[8] = 0x80 | (seed & 0x3f);
    bytes
}

fn operation_fence(seed: u8) -> SurfaceOperationFence {
    SurfaceOperationFence {
        thread_id: SurfaceThreadId::try_from_bytes([seed; 16]).unwrap(),
        thread_owner_epoch: ThreadOwnerEpoch::new(0),
        operation_id: SurfaceOperationId::try_from_bytes(uuid_v7_bytes(seed)).unwrap(),
        generation_id: SurfaceGenerationId::new(0),
    }
}

#[test]
fn primitive_wrappers_enforce_the_frozen_contract() {
    assert!(NonEmptyText::try_new("surface").is_ok());
    assert!(NonEmptyText::try_new(" \n\t").is_err());

    assert!(SafeDiagnosticText::try_new("x".repeat(4_096)).is_ok());
    assert!(SafeDiagnosticText::try_new("x".repeat(4_097)).is_err());

    assert!(FiniteF64::try_new(1.25).is_ok());
    assert!(FiniteF64::try_new(f64::NAN).is_err());
    assert!(FiniteF64::try_new(f64::INFINITY).is_err());
    assert!(FiniteF64::try_new(f64::NEG_INFINITY).is_err());

    assert!(Revision::try_new(1).is_ok());
    assert!(Revision::try_new(0).is_err());

    assert!(Uuid::try_from_bytes([0; 16]).is_ok());
    assert!(UuidV7::try_from_bytes([0; 16]).is_err());
    assert!(UuidV7::try_from_bytes(uuid_v7_bytes(1)).is_ok());

    assert!(NonEmptyVec::<u8>::try_new(Vec::new()).is_err());
    assert!(NonEmptyVec::try_new(vec![1]).is_ok());
    assert!(NonEmptySet::<u8>::try_new(BTreeSet::new()).is_err());
    assert!(NonEmptySet::try_new(BTreeSet::from([1])).is_ok());

    let canonical_path = std::env::temp_dir().join("surface");
    let parent_path = std::env::temp_dir().join("..").join("surface");
    let current_path = std::env::temp_dir().join(".").join("surface");
    let duplicate_separator_path = PathBuf::from(format!(
        "{}{}{}surface",
        std::env::temp_dir().display(),
        std::path::MAIN_SEPARATOR,
        std::path::MAIN_SEPARATOR,
    ));
    assert!(CanonicalPath::try_new(canonical_path).is_ok());
    assert!(CanonicalPath::try_new(PathBuf::from("relative")).is_err());
    assert!(CanonicalPath::try_new(parent_path).is_err());
    assert!(CanonicalPath::try_new(current_path).is_err());
    assert!(CanonicalPath::try_new(duplicate_separator_path.clone()).is_err());
    assert!(
        serde_json::from_value::<CanonicalPath>(serde_json::json!(duplicate_separator_path))
            .is_err()
    );
    assert!(CanonicalUri::try_new("https://example.com/path").is_ok());
    assert!(CanonicalUri::try_new("https://example.com:8443/path").is_ok());
    assert!(CanonicalUri::try_new("not a uri").is_err());
    assert!(CanonicalUri::try_new("HTTPS://example.com/path").is_err());
    assert!(CanonicalUri::try_new("https://EXAMPLE.COM/path").is_err());
    assert!(CanonicalUri::try_new("https://example.com:443/path").is_err());
    assert!(CanonicalUri::try_new("https://example.com:0443/path").is_err());
    assert!(
        serde_json::from_value::<CanonicalUri>(serde_json::json!("https://EXAMPLE.COM/path"))
            .is_err()
    );
    assert!(CanonicalMime::try_new("application/json").is_ok());
    assert!(CanonicalMime::try_new("Application/JSON").is_err());
    assert!(CanonicalMime::try_new("application/json; charset=utf-8").is_err());
    assert!(CanonicalDomainName::try_new("example.com").is_ok());
    assert!(CanonicalDomainName::try_new("*.example.com").is_err());
    assert!(CanonicalDomainName::try_new("https://example.com").is_err());
    assert!(Rfc3339Timestamp::try_new("2026-07-22T00:00:00Z").is_ok());
    assert!(Rfc3339Timestamp::try_new("2026-07-22T08:00:00+08:00").is_err());
}

#[test]
fn canonical_path_unicode_wire_shape_round_trips() {
    let path = std::env::temp_dir().join("deepanvil-\u{8868}\u{9762}");

    let canonical = CanonicalPath::try_new(path).unwrap();
    let encoded = serde_json::to_value(&canonical).unwrap();
    let decoded: CanonicalPath = serde_json::from_value(encoded).unwrap();

    assert_eq!(decoded, canonical);
}

#[cfg(unix)]
#[test]
fn canonical_path_rejects_invalid_utf8_unix_path() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let mut bytes = b"/tmp/deepanvil-surface-".to_vec();
    bytes.push(0xff);
    let path = PathBuf::from(OsString::from_vec(bytes));

    assert!(path.is_absolute());
    assert!(CanonicalPath::try_new(path).is_err());
}

#[cfg(windows)]
#[test]
fn canonical_path_rejects_unpaired_utf16_windows_path() {
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt;

    let mut wide: Vec<u16> = "C:\\tmp\\deepanvil-surface-".encode_utf16().collect();
    wide.push(0xd800);
    let path = PathBuf::from(OsString::from_wide(&wide));

    assert!(path.is_absolute());
    assert!(CanonicalPath::try_new(path).is_err());
}

#[test]
fn canonical_uri_validates_the_complete_authority_userinfo() {
    for valid in [
        "https://user@example.com/path",
        "https://user:pa%40ss@example.com:8443/path",
    ] {
        assert!(
            CanonicalUri::try_new(valid).is_ok(),
            "constructor rejected canonical userinfo: {valid}"
        );
        assert!(
            serde_json::from_value::<CanonicalUri>(serde_json::json!(valid)).is_ok(),
            "serde rejected canonical userinfo: {valid}"
        );
    }

    for invalid in [
        "https://@example.com/path",
        "https://user@@example.com/path",
        "https://user[admin]@example.com/path",
        "https://user%@example.com/path",
        "https://user%4@example.com/path",
        "https://user%GG@example.com/path",
        "https://user%4a@example.com/path",
        "https://%75ser@example.com/path",
    ] {
        assert!(
            CanonicalUri::try_new(invalid).is_err(),
            "constructor accepted noncanonical userinfo: {invalid}"
        );
        assert!(
            serde_json::from_value::<CanonicalUri>(serde_json::json!(invalid)).is_err(),
            "serde accepted noncanonical userinfo: {invalid}"
        );
    }
}

#[test]
fn reservation_lease_has_one_canonical_v1_duration() {
    let canonical = serde_json::json!({
        "lease_id": SurfaceAdmissionLeaseId::try_from_bytes(uuid_v7_bytes(21)).unwrap(),
        "operation_id": SurfaceOperationId::try_from_bytes(uuid_v7_bytes(22)).unwrap(),
        "reservation_sequence": SequenceNumber::new(7),
        "issuing_host_incarnation": HostIncarnation::try_from_bytes(uuid_v7_bytes(23)).unwrap(),
        "issued_at": MonotonicInstant {
            clock_id: HostMonotonicClockId::try_from_bytes(uuid_v7_bytes(24)).unwrap(),
            tick: MonotonicTick::new(11),
        },
        "duration": SURFACE_RESERVATION_LEASE_MS,
    });
    let lease: ReservationLease = serde_json::from_value(canonical.clone()).unwrap();
    assert_eq!(SURFACE_RESERVATION_LEASE_MS, 30_000);
    assert_eq!(lease.duration().get(), SURFACE_RESERVATION_LEASE_MS);

    let serialized = serde_json::to_value(&lease).unwrap();
    assert_eq!(
        serialized.get("duration"),
        Some(&serde_json::json!(SURFACE_RESERVATION_LEASE_MS))
    );
    assert_eq!(serialized, canonical);

    for invalid_duration in [0, 29_999, 30_001] {
        let mut invalid = canonical.clone();
        invalid["duration"] = serde_json::json!(invalid_duration);
        assert!(
            serde_json::from_value::<ReservationLease>(invalid).is_err(),
            "accepted noncanonical lease duration {invalid_duration}"
        );
    }
}

#[test]
fn operation_generation_and_terminal_algebras_are_closed() {
    let generation_id = SurfaceGenerationId::new(0);
    let diagnostic = SafeDiagnosticText::try_new("bounded failure").unwrap();
    let budget = OperationBudget::TurnRequests {
        scope: TurnRequestBudgetScope::AgentLoop,
        limit: 128,
        observed: 128,
    };
    let usage = UsageTotals {
        input_tokens: 1,
        output_tokens: 2,
        cache_tokens: 3,
        estimated_cost_usd_micros: 4,
        service: Default::default(),
    };

    let phases = [
        OperationPhase::Requested,
        OperationPhase::Admitted,
        OperationPhase::Suspended {
            cause: SuspensionCause::Interrupted { generation_id },
        },
        OperationPhase::Finalizing {
            finalize_intent_id: SurfaceFinalizeIntentId::try_from_bytes(uuid_v7_bytes(31)).unwrap(),
        },
        OperationPhase::FinalizingDegraded {
            finalize_intent_id: SurfaceFinalizeIntentId::try_from_bytes(uuid_v7_bytes(32)).unwrap(),
        },
        OperationPhase::Terminal,
    ];
    for phase in phases {
        match phase {
            OperationPhase::Requested
            | OperationPhase::Admitted
            | OperationPhase::Suspended { .. }
            | OperationPhase::Finalizing { .. }
            | OperationPhase::FinalizingDegraded { .. }
            | OperationPhase::Terminal => {}
        }
    }

    for phase in [
        GenerationPhase::Reserved,
        GenerationPhase::Started,
        GenerationPhase::Transferred,
        GenerationPhase::Stopped,
    ] {
        match phase {
            GenerationPhase::Reserved
            | GenerationPhase::Started
            | GenerationPhase::Transferred
            | GenerationPhase::Stopped => {}
        }
    }

    let causes = [
        TerminalizationCause::UserCancel,
        TerminalizationCause::GoalPause,
        TerminalizationCause::HostShutdown,
        TerminalizationCause::ThreadClose,
    ];
    for cause in causes {
        match cause {
            TerminalizationCause::UserCancel
            | TerminalizationCause::GoalPause
            | TerminalizationCause::HostShutdown
            | TerminalizationCause::ThreadClose => {}
        }
    }

    let terminals = [
        OperationTerminal::NotAdmitted {
            reason: NotAdmittedReason::ReservationExpired,
        },
        OperationTerminal::Succeeded {
            usage: usage.clone(),
        },
        OperationTerminal::Cancelled {
            reason: CancelReason::User,
        },
        OperationTerminal::BudgetExhausted {
            budget: budget.clone(),
        },
        OperationTerminal::Failed {
            class: FailureClass::Provider,
            message: diagnostic.clone(),
        },
        OperationTerminal::Panicked {
            message: diagnostic.clone(),
        },
        OperationTerminal::JoinFailed {
            message: diagnostic.clone(),
        },
        OperationTerminal::AbortedByRuntimeRestart {
            last_generation: generation_id,
        },
        OperationTerminal::Shutdown {
            reason: SurfaceShutdownReason::HostShutdown,
        },
        OperationTerminal::Blocked {
            blocker: BlockerSummary {
                question: None,
                kind: BlockerKind::ExternalState,
                summary: "workspace is read-only".to_string(),
                fingerprint: "blocked-terminal".to_string(),
                evidence: vec![],
            },
            usage: UsageTotals::default(),
        },
    ];
    assert_eq!(terminals.len(), 10);
    for terminal in terminals {
        match terminal {
            OperationTerminal::NotAdmitted { .. }
            | OperationTerminal::Succeeded { .. }
            | OperationTerminal::Cancelled { .. }
            | OperationTerminal::BudgetExhausted { .. }
            | OperationTerminal::Failed { .. }
            | OperationTerminal::Panicked { .. }
            | OperationTerminal::JoinFailed { .. }
            | OperationTerminal::AbortedByRuntimeRestart { .. }
            | OperationTerminal::Shutdown { .. }
            | OperationTerminal::Blocked { .. } => {}
        }
    }

    let json = serde_json::to_string(&OperationTerminal::Succeeded { usage }).unwrap();
    let round_trip: OperationTerminal = serde_json::from_str(&json).unwrap();
    assert!(matches!(round_trip, OperationTerminal::Succeeded { .. }));
}

#[test]
fn every_generation_stop_and_finalizer_source_is_constructible() {
    let diagnostic = SafeDiagnosticText::try_new("failure").unwrap();
    let budget = OperationBudget::ModelTokens {
        limit: Some(1),
        observed: Some(2),
    };
    let stop_reasons = [
        GenerationStopReason::Completed {
            status: GenerationCompletionStatus::Success,
        },
        GenerationStopReason::Completed {
            status: GenerationCompletionStatus::VerificationFailed {
                message: diagnostic.clone(),
            },
        },
        GenerationStopReason::Completed {
            status: GenerationCompletionStatus::BudgetExhausted { budget },
        },
        GenerationStopReason::Completed {
            status: GenerationCompletionStatus::Blocked {
                blocker: BlockerSummary {
                    question: None,
                    kind: BlockerKind::ExternalState,
                    summary: "workspace is read-only".to_string(),
                    fingerprint: "blocked-status".to_string(),
                    evidence: vec![],
                },
            },
        },
        GenerationStopReason::Cancelled {
            cause: TerminalizationCause::UserCancel,
        },
        GenerationStopReason::InterruptedResumable,
        GenerationStopReason::ProviderSuspended,
        GenerationStopReason::RuntimeRestart,
        GenerationStopReason::ProjectionFailure {
            message: diagnostic.clone(),
        },
        GenerationStopReason::ExecutionFailed {
            class: GenerationExecutionFailureClass::ExternalEffectAmbiguous,
            message: diagnostic.clone(),
        },
        GenerationStopReason::Panicked {
            message: diagnostic.clone(),
        },
        GenerationStopReason::NotStarted {
            reason: NotStartedReason::StartCommitFailure {
                message: diagnostic.clone(),
            },
        },
    ];
    for reason in stop_reasons {
        match reason {
            GenerationStopReason::Completed { .. }
            | GenerationStopReason::Cancelled { .. }
            | GenerationStopReason::InterruptedResumable
            | GenerationStopReason::ProviderSuspended
            | GenerationStopReason::RuntimeRestart
            | GenerationStopReason::ProjectionFailure { .. }
            | GenerationStopReason::ExecutionFailed { .. }
            | GenerationStopReason::Panicked { .. }
            | GenerationStopReason::NotStarted { .. } => {}
        }
    }

    let operation_id = operation_fence(41).operation_id;
    let finalize_intent_id = SurfaceFinalizeIntentId::try_from_bytes(uuid_v7_bytes(42)).unwrap();
    let join = OperationJoinSettlementSource {
        operation_id,
        finalize_intent_id,
        settlement_id: SurfaceSettlementId::try_from_bytes(uuid_v7_bytes(43)).unwrap(),
        settlement_receipt_digest: Sha256Digest::new([1; 32]),
        message: diagnostic,
    };
    let sources = [
        OperationFinalizerSource::GenerationStop {
            reason: GenerationStopReason::RuntimeRestart,
        },
        OperationFinalizerSource::Reservation {
            source: ReservationFinalizerSource {
                reason: ReservationFinalizerReason::RuntimeRestart,
            },
        },
        OperationFinalizerSource::OperationJoinSettlement { source: join },
    ];
    for source in sources {
        match source {
            OperationFinalizerSource::GenerationStop { .. }
            | OperationFinalizerSource::Reservation { .. }
            | OperationFinalizerSource::OperationJoinSettlement { .. } => {}
        }
    }

    for cause in [
        SuspendedFinalizationCause::Terminalization(TerminalizationCause::UserCancel),
        SuspendedFinalizationCause::ResumeStartCommitFailure {
            message: SafeDiagnosticText::try_new("commit").unwrap(),
        },
        SuspendedFinalizationCause::RecoveryAbortNonReplayable {
            last_generation: SurfaceGenerationId::new(1),
        },
    ] {
        match cause {
            SuspendedFinalizationCause::Terminalization(_)
            | SuspendedFinalizationCause::ResumeStartCommitFailure { .. }
            | SuspendedFinalizationCause::RecoveryAbortNonReplayable { .. } => {}
        }
    }
}

#[test]
fn operation_input_and_replayability_values_are_closed() {
    let blocks = NonEmptyVec::try_new(vec![SurfaceInputRequestBlock::Text {
        text: DisplayText::new("prompt"),
    }])
    .unwrap();
    let request = SurfaceInputRequest {
        blocks,
        typed: None,
    };
    let kinds = [
        OperationKind::UserTurn,
        OperationKind::GoalRun {
            goal_id: SurfaceGoalId::try_new("goal").unwrap(),
            goal_run_id: SurfaceGoalRunId::try_new("run").unwrap(),
            initial_objective_revision: GoalObjectiveRevision::new(0),
        },
        OperationKind::ManualCompaction {
            reason: ManualCompactionReason::Manual,
        },
        OperationKind::Backtrack {
            target: LastUserTurn::MostRecent,
        },
        OperationKind::StandaloneWorkflow {
            workflow: SurfaceCatalogEntryId::try_new("workflow").unwrap(),
        },
        OperationKind::WorkflowResultFollowup {
            result_id: SurfaceWorkflowResultId::try_new("result").unwrap(),
        },
    ];
    for kind in kinds {
        match kind {
            OperationKind::UserTurn
            | OperationKind::GoalRun { .. }
            | OperationKind::ManualCompaction { .. }
            | OperationKind::Backtrack { .. }
            | OperationKind::StandaloneWorkflow { .. }
            | OperationKind::WorkflowResultFollowup { .. } => {}
        }
    }

    let _intent = OperationRequestIntent {
        correlation: OperationIngressCorrelation::TuiUser,
        kind: OperationKind::UserTurn,
        input: Some(request),
        replayability: ReplayabilityRequest::CaptureReplayableCapsule,
        settings_preparation: OperationSettingsPreparation::UseCurrent {
            expected_settings_revision: SettingsRevision::try_new(1).unwrap(),
            expected_policy_epoch: PolicyEpoch::try_new(1).unwrap(),
        },
    };
    for replayability in [
        ReplayabilityClass::Replayable,
        ReplayabilityClass::NonReplayable(LiveCapsuleStatus::Current),
        ReplayabilityClass::NonReplayable(LiveCapsuleStatus::NotCurrent {
            descriptor: StaleLiveCapsuleDescriptor::Unavailable,
        }),
    ] {
        match replayability {
            ReplayabilityClass::Replayable | ReplayabilityClass::NonReplayable(_) => {}
        }
    }
}

#[test]
fn interaction_kinds_routes_answers_and_lifecycles_are_closed() {
    let kinds = [
        SurfaceInteractionKind::ToolApproval,
        SurfaceInteractionKind::PermissionRequest,
        SurfaceInteractionKind::UserInput,
        SurfaceInteractionKind::McpElicitation,
        SurfaceInteractionKind::BackgroundApproval,
    ];
    assert_eq!(kinds.len(), 5);
    for kind in kinds {
        match kind {
            SurfaceInteractionKind::ToolApproval
            | SurfaceInteractionKind::PermissionRequest
            | SurfaceInteractionKind::UserInput
            | SurfaceInteractionKind::McpElicitation
            | SurfaceInteractionKind::BackgroundApproval => {}
        }
    }

    let revision = ResponseRouteEpoch::try_new(1).unwrap();
    let attachment = SurfaceAttachmentId::try_from_bytes(uuid_v7_bytes(51)).unwrap();
    let routes = [
        SurfaceInteractionRoute::Unassigned { epoch: revision },
        SurfaceInteractionRoute::Exclusive {
            epoch: revision,
            attachment_id: attachment.clone(),
        },
        SurfaceInteractionRoute::SharedFirstCommitWins {
            epoch: revision,
            attachments: NonEmptySet::try_new(BTreeSet::from([attachment])).unwrap(),
        },
    ];
    for route in routes {
        match route {
            SurfaceInteractionRoute::Unassigned { .. }
            | SurfaceInteractionRoute::Exclusive { .. }
            | SurfaceInteractionRoute::SharedFirstCommitWins { .. } => {}
        }
    }

    let answers = [
        SurfaceClientInteractionAnswer::ToolApproval {
            decision: SurfaceAllowDeny::Allow,
        },
        SurfaceClientInteractionAnswer::PermissionRequest {
            decision: SurfacePermissionClientDecision::Deny {
                scope: PermissionGrantScope::Turn,
                permissions: SurfacePermissionProfile::empty(),
                strict_auto_review: false,
            },
        },
        SurfaceClientInteractionAnswer::UserInput {
            decision: SurfaceUserInputDecision::Answer(DisplayText::new("")),
        },
        SurfaceClientInteractionAnswer::McpElicitation {
            decision: SurfaceMcpElicitationDecision::Accept {
                content: SurfaceDataValue::Object(Vec::new()),
            },
        },
        SurfaceClientInteractionAnswer::BackgroundApproval {
            decision: SurfaceAllowDeny::Deny,
            confirmed_mcp_definition_digest: None,
        },
    ];
    for answer in answers {
        match answer {
            SurfaceClientInteractionAnswer::ToolApproval { .. }
            | SurfaceClientInteractionAnswer::PermissionRequest { .. }
            | SurfaceClientInteractionAnswer::UserInput { .. }
            | SurfaceClientInteractionAnswer::McpElicitation { .. }
            | SurfaceClientInteractionAnswer::BackgroundApproval { .. } => {}
        }
    }

    let receipt = SurfaceInteractionResolutionReceipt {
        response_id: SurfaceResponseId::try_from_bytes(uuid_v7_bytes(52)).unwrap(),
        receipt_id: SurfaceResponseReceiptId::try_from_bytes(uuid_v7_bytes(53)).unwrap(),
        kind: SurfaceInteractionKind::UserInput,
        safe_projection: SurfaceInteractionSafeProjection::UserInput { answered: true },
    };
    let deadline = InteractionExpiryDeadline {
        issuing_host_incarnation: HostIncarnation::try_from_bytes(uuid_v7_bytes(54)).unwrap(),
        expires_at: MonotonicInstant {
            clock_id: HostMonotonicClockId::try_from_bytes(uuid_v7_bytes(55)).unwrap(),
            tick: MonotonicTick::new(10),
        },
        observed_expires_at: Some(UnixMillis::new(10)),
    };
    let lifecycles = [
        SurfaceInteractionLifecycle::Requested,
        SurfaceInteractionLifecycle::Resolved { receipt },
        SurfaceInteractionLifecycle::Cancelled {
            reason: InteractionCancelReason::HostShutdown,
        },
        SurfaceInteractionLifecycle::Expired { deadline },
    ];
    for lifecycle in lifecycles {
        match lifecycle {
            SurfaceInteractionLifecycle::Requested
            | SurfaceInteractionLifecycle::Resolved { .. }
            | SurfaceInteractionLifecycle::Cancelled { .. }
            | SurfaceInteractionLifecycle::Expired { .. }
            | SurfaceInteractionLifecycle::Transferred { .. } => {}
        }
    }
}

#[test]
fn schemas_and_closed_data_reject_noncanonical_numbers_and_bounds() {
    assert!(NegativeI64::try_new(-1).is_ok());
    assert!(NegativeI64::try_new(0).is_err());
    assert!(NegativeI64::try_new(1).is_err());
    assert!(SurfaceSchemaInteger::try_negative(-1).is_ok());
    assert!(SurfaceSchemaInteger::try_negative(0).is_err());
    let schema = SurfaceSchema::Object {
        title: None,
        description: None,
        properties: vec![SurfaceSchemaProperty {
            name: DisplayText::new("answer"),
            required: true,
            schema: Box::new(SurfaceSchema::String {
                title: None,
                description: None,
                enum_values: Vec::new(),
                min_length: Some(1),
                max_length: Some(10),
            }),
        }],
        additional_properties: (),
    };
    let json = serde_json::to_string(&schema).unwrap();
    assert_eq!(
        serde_json::from_str::<SurfaceSchema>(&json).unwrap(),
        schema
    );

    let data = SurfaceDataValue::Array(vec![
        SurfaceDataValue::Null,
        SurfaceDataValue::Boolean(true),
        SurfaceDataValue::Integer(NegativeI64::try_new(-1).unwrap()),
        SurfaceDataValue::Unsigned(0),
        SurfaceDataValue::Number(FiniteF64::try_new(1.5).unwrap()),
        SurfaceDataValue::String(DisplayText::new("value")),
        SurfaceDataValue::Object(vec![SurfaceDataProperty {
            name: DisplayText::new("key"),
            value: Box::new(SurfaceDataValue::Null),
        }]),
    ]);
    let json = serde_json::to_string(&data).unwrap();
    assert_eq!(
        serde_json::from_str::<SurfaceDataValue>(&json).unwrap(),
        data
    );
}

#[test]
fn all_public_interaction_patch_variants_are_constructible() {
    let interaction_id = SurfaceInteractionId::try_from_bytes(uuid_v7_bytes(61)).unwrap();
    let revision = InteractionRevision::try_new(1).unwrap();
    let next_revision = InteractionRevision::try_new(2).unwrap();
    let route = SurfaceInteractionRoute::Unassigned {
        epoch: ResponseRouteEpoch::try_new(1).unwrap(),
    };
    let deadline = InteractionExpiryDeadline {
        issuing_host_incarnation: HostIncarnation::try_from_bytes(uuid_v7_bytes(62)).unwrap(),
        expires_at: MonotonicInstant {
            clock_id: HostMonotonicClockId::try_from_bytes(uuid_v7_bytes(63)).unwrap(),
            tick: MonotonicTick::new(1),
        },
        observed_expires_at: None,
    };
    let receipt = SurfaceInteractionResolutionReceipt {
        response_id: SurfaceResponseId::try_from_bytes(uuid_v7_bytes(64)).unwrap(),
        receipt_id: SurfaceResponseReceiptId::try_from_bytes(uuid_v7_bytes(65)).unwrap(),
        kind: SurfaceInteractionKind::ToolApproval,
        safe_projection: SurfaceInteractionSafeProjection::ToolApproval { allowed: true },
    };
    let patches = [
        InteractionPatch::RouteChanged {
            interaction_id: interaction_id.clone(),
            expected_revision: revision,
            next_revision,
            route: route.clone(),
        },
        InteractionPatch::Resolved {
            interaction_id: interaction_id.clone(),
            expected_revision: revision,
            next_revision,
            receipt,
            continuation: None,
        },
        InteractionPatch::Cancelled {
            interaction_id: interaction_id.clone(),
            expected_revision: revision,
            next_revision,
            reason: InteractionCancelReason::ThreadClose,
        },
        InteractionPatch::Expired {
            interaction_id,
            expected_revision: revision,
            next_revision,
            deadline,
        },
    ];
    for patch in patches {
        match patch {
            InteractionPatch::Requested { .. }
            | InteractionPatch::RouteChanged { .. }
            | InteractionPatch::Resolved { .. }
            | InteractionPatch::ContinuationDispatchStarted { .. }
            | InteractionPatch::ContinuationDispatchConsumed { .. }
            | InteractionPatch::Cancelled { .. }
            | InteractionPatch::Expired { .. }
            | InteractionPatch::Transferred { .. } => {}
        }
    }
}

fn operation_patch_name(value: &OperationPatch) -> &'static str {
    match value {
        OperationPatch::Requested { .. } => "Requested",
        OperationPatch::ReservationQueueChanged { .. } => "ReservationQueueChanged",
        OperationPatch::Admitted { .. } => "Admitted",
        OperationPatch::InputBindingsResolved { .. } => "InputBindingsResolved",
        OperationPatch::InputBindingsFailed { .. } => "InputBindingsFailed",
        OperationPatch::ControlIntentCommitted { .. } => "ControlIntentCommitted",
        OperationPatch::GenerationReserved { .. } => "GenerationReserved",
        OperationPatch::GenerationStarted { .. } => "GenerationStarted",
        OperationPatch::AgentLoopTurnStarted { .. } => "AgentLoopTurnStarted",
        OperationPatch::ModelRouteSelected { .. } => "ModelRouteSelected",
        OperationPatch::VerificationStarted { .. } => "VerificationStarted",
        OperationPatch::VerificationCompleted { .. } => "VerificationCompleted",
        OperationPatch::GenerationStopped { .. } => "GenerationStopped",
        OperationPatch::GenerationTransferred { .. } => "GenerationTransferred",
        OperationPatch::Suspended { .. } => "Suspended",
        OperationPatch::SuspensionRebasedAfterUnstartedResume { .. } => {
            "SuspensionRebasedAfterUnstartedResume"
        }
        OperationPatch::RecoveryRequired { .. } => "RecoveryRequired",
        OperationPatch::FinalizationStarted { .. } => "FinalizationStarted",
        OperationPatch::FinalizationSettlementRecorded { .. } => "FinalizationSettlementRecorded",
        OperationPatch::FinalizationDegraded { .. } => "FinalizationDegraded",
        OperationPatch::Terminal { .. } => "Terminal",
    }
}

macro_rules! patch_name_matcher {
    ($function:ident, $type:ident, [$($variant:ident),+ $(,)?]) => {
        fn $function(value: &$type) -> &'static str {
            match value {
                $($type::$variant { .. } => stringify!($variant),)+
            }
        }
    };
}

patch_name_matcher!(
    item_patch_name,
    ItemPatch,
    [Added, InputResolved, InputResolutionFailed, Removed]
);
patch_name_matcher!(
    assistant_patch_name,
    AssistantPatch,
    [
        StreamOpened,
        Delta,
        ResponseCompleted,
        ResponseKept,
        StreamDiscarded
    ]
);
patch_name_matcher!(
    tool_patch_name,
    ToolPatch,
    [
        Requested,
        ArgumentsProgress,
        OutputDelta,
        InvocationStartedV1,
        Completed,
        CapabilityCallChanged,
        RemoteTerminalLeaseChanged
    ]
);
patch_name_matcher!(
    interaction_patch_name,
    InteractionPatch,
    [
        Requested,
        RouteChanged,
        Resolved,
        ContinuationDispatchStarted,
        ContinuationDispatchConsumed,
        Cancelled,
        Expired,
        Transferred
    ]
);
patch_name_matcher!(
    task_patch_name,
    TaskPatch,
    [
        Upserted,
        StatusChanged,
        InteractionChanged,
        OwnershipChanged,
        Reconciled
    ]
);
patch_name_matcher!(
    workflow_patch_name,
    WorkflowPatch,
    [
        Started,
        Resumed,
        PhaseStarted,
        PhaseCompleted,
        AgentStarted,
        AgentCached,
        AgentCompleted,
        AgentFailed,
        AgentCancelled,
        ProgressUpdated,
        Paused,
        Stopping,
        Stopped,
        AsyncLaunched,
        Completed,
        Failed,
        Cancelled,
        ResultReady,
        ResultAcknowledged
    ]
);
patch_name_matcher!(
    subagent_patch_name,
    SubagentPatch,
    [
        Started,
        ChildThreadBound,
        Progress,
        Completed,
        Stopped,
        Settled
    ]
);
patch_name_matcher!(
    goal_patch_name,
    GoalPatch,
    [
        Created,
        Edited,
        Removed,
        RunStarted,
        OuterTurnStarted,
        IntentRequested,
        IntentAcknowledged,
        OuterTurnFinished,
        VerificationCompleted,
        Transitioned,
        ContinuationDecided,
        Paused,
        Recovered,
        Completed
    ]
);
patch_name_matcher!(
    settings_patch_name,
    SettingsPatch,
    [Committed, PendingChanged]
);
patch_name_matcher!(
    mcp_patch_name,
    McpCatalogPatch,
    [Reconciled, ServerStatusChanged]
);
patch_name_matcher!(
    pinned_patch_name,
    PinnedContextPatch,
    [Added, Removed, Reconciled]
);
patch_name_matcher!(
    session_patch_name,
    SessionPatch,
    [
        Materialized,
        OwnerEpochChanged,
        MetadataChanged,
        HealthIssueAdded,
        HealthIssueCleared,
        RuntimeFault,
        Closing,
        Closed
    ]
);

fn subagent_patch_refinements_are_exact(value: &SubagentPatch) {
    if let SubagentPatch::Started {
        expected_revision,
        subagent,
    } = value
    {
        let _: &ExpectedAbsentSubagentRevision = expected_revision;
        let _: &RunningSurfaceSubagent = subagent;
    }
}

fn goal_stop_reason_refinements_are_exact(value: &GoalContinuationStopReason) {
    if let GoalContinuationStopReason::BudgetLimited { budget } = value {
        let _: &GoalTokenBudget = budget;
    }
}

fn goal_patch_refinements_are_exact(value: &GoalPatch) {
    if let GoalPatch::Recovered {
        discarded_continuation,
        ..
    } = value
    {
        let _: &DiscardedContinuation = discarded_continuation;
    }
}

#[test]
fn subagent_and_goal_projection_refinements_are_exact() {
    let _: fn(&SubagentPatch) = subagent_patch_refinements_are_exact;
    let _: fn(&GoalContinuationStopReason) = goal_stop_reason_refinements_are_exact;
    let _: fn(&GoalPatch) = goal_patch_refinements_are_exact;

    let expected_absent = ExpectedAbsentSubagentRevision;
    assert_eq!(
        serde_json::to_value(expected_absent).unwrap(),
        serde_json::Value::Null
    );
    assert!(
        serde_json::from_value::<ExpectedAbsentSubagentRevision>(serde_json::Value::Null).is_ok()
    );
    assert!(
        serde_json::from_value::<ExpectedAbsentSubagentRevision>(serde_json::json!(1)).is_err()
    );

    let running = SurfaceSubagent {
        subagent_id: SurfaceSubagentId::try_new("subagent-1").unwrap(),
        task_id: SurfaceTaskId::try_new("task-1").unwrap(),
        revision: SubagentRevision::try_new(1).unwrap(),
        description: DisplayText::new("focused projection"),
        child_thread_id: None,
        batch_id: NonEmptyText::try_new("batch-test").unwrap(),
        batch_size: 1,
        status: SurfaceSubagentStatus::Running,
        activity: None,
        subagent_activity_history: Vec::new(),
        turn: None,
        usage: None,
        output: None,
        error: None,
        continuation: None,
        owner: SurfaceSubagentOwner::Generation {
            fence: operation_fence(41),
        },
        source: SurfaceSubagentSource::new(
            SurfaceTaskAttemptId::try_new("attempt-41").unwrap(),
            SurfaceTurnId::new(),
            1,
            UnixMillis::new(4_242),
            SurfaceCommitId::try_from_bytes(uuid_v7_bytes(42)).unwrap(),
            Sha256Digest::new([41; 32]),
        ),
    };
    let running_refinement = RunningSurfaceSubagent::try_new(running.clone()).unwrap();
    assert_eq!(running_refinement.as_subagent(), &running);
    assert_eq!(
        serde_json::to_value(&running_refinement).unwrap(),
        serde_json::to_value(&running).unwrap()
    );

    let mut timestamped = serde_json::to_value(&running).unwrap();
    timestamped["source"]["occurred_at"] = serde_json::json!(4_242);
    let timestamped: SurfaceSubagent = serde_json::from_value(timestamped).unwrap();
    assert_eq!(
        serde_json::to_value(timestamped).unwrap()["source"]["occurred_at"],
        serde_json::json!(4_242),
        "subagent activity time must survive the durable surface wire shape"
    );

    let mut completed = running;
    completed.status = SurfaceSubagentStatus::Completed;
    assert!(RunningSurfaceSubagent::try_new(completed.clone()).is_err());
    assert!(
        serde_json::from_value::<RunningSurfaceSubagent>(serde_json::to_value(completed).unwrap())
            .is_err()
    );

    let discarded = DiscardedContinuation::new();
    assert!(discarded.get());
    assert_eq!(
        serde_json::to_value(discarded).unwrap(),
        serde_json::json!(true)
    );
    assert!(serde_json::from_value::<DiscardedContinuation>(serde_json::json!(true)).is_ok());
    assert!(serde_json::from_value::<DiscardedContinuation>(serde_json::json!(false)).is_err());

    let goal_budget = OperationBudget::GoalTokenBudget {
        goal_id: SurfaceGoalId::try_new("goal-1").unwrap(),
        limit: 10_000,
        observed: 10_000,
    };
    let goal_budget_refinement = GoalTokenBudget::try_new(goal_budget.clone()).unwrap();
    assert_eq!(goal_budget_refinement.as_budget(), &goal_budget);
    assert_eq!(
        serde_json::to_value(&goal_budget_refinement).unwrap(),
        serde_json::to_value(&goal_budget).unwrap()
    );
    let non_goal_budget = OperationBudget::ModelTokens {
        limit: Some(10_000),
        observed: Some(10_000),
    };
    assert!(GoalTokenBudget::try_new(non_goal_budget.clone()).is_err());
    assert!(
        serde_json::from_value::<GoalTokenBudget>(serde_json::to_value(non_goal_budget).unwrap())
            .is_err()
    );
}

#[test]
fn every_manifest_patch_inventory_has_an_exhaustive_rust_match() {
    let manifest: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../docs/superpowers/specs/2026-07-21-runtime-owned-typed-surface-private-contract.manifest.json"
    ))
    .unwrap();
    let inventory = &manifest["closed_inventory"];
    let expected: &[(&str, &[&str])] = &[
        (
            "operation_patch_variants",
            &[
                "Requested",
                "ReservationQueueChanged",
                "Admitted",
                "InputBindingsResolved",
                "InputBindingsFailed",
                "ControlIntentCommitted",
                "GenerationReserved",
                "GenerationStarted",
                "AgentLoopTurnStarted",
                "ModelRouteSelected",
                "VerificationStarted",
                "VerificationCompleted",
                "GenerationStopped",
                "GenerationTransferred",
                "Suspended",
                "SuspensionRebasedAfterUnstartedResume",
                "RecoveryRequired",
                "FinalizationStarted",
                "FinalizationSettlementRecorded",
                "FinalizationDegraded",
                "Terminal",
            ],
        ),
        (
            "item_patch_variants",
            &["Added", "InputResolved", "InputResolutionFailed", "Removed"],
        ),
        (
            "assistant_patch_variants",
            &[
                "StreamOpened",
                "Delta",
                "ResponseCompleted",
                "ResponseKept",
                "StreamDiscarded",
            ],
        ),
        (
            "tool_patch_variants",
            &[
                "Requested",
                "ArgumentsProgress",
                "OutputDelta",
                "Completed",
                "CapabilityCallChanged",
                "RemoteTerminalLeaseChanged",
            ],
        ),
        (
            "interaction_patch_variants",
            &[
                "Requested",
                "RouteChanged",
                "Resolved",
                "Cancelled",
                "Expired",
                "Transferred",
            ],
        ),
        (
            "task_patch_variants",
            &[
                "Upserted",
                "StatusChanged",
                "InteractionChanged",
                "OwnershipChanged",
                "Reconciled",
            ],
        ),
        (
            "workflow_patch_variants",
            &[
                "Started",
                "Resumed",
                "PhaseStarted",
                "PhaseCompleted",
                "AgentStarted",
                "AgentCached",
                "AgentCompleted",
                "AgentFailed",
                "AgentCancelled",
                "ProgressUpdated",
                "Paused",
                "Stopping",
                "Stopped",
                "AsyncLaunched",
                "Completed",
                "Failed",
                "Cancelled",
                "ResultReady",
                "ResultAcknowledged",
            ],
        ),
        (
            "subagent_patch_variants",
            &[
                "Started",
                "Progress",
                "Completed",
                "ContinuationCheckpointed",
                "ContinuationSuspended",
                "ContinuationResumed",
                "ContinuationOrphanReconciled",
                "ContinuationIndeterminate",
            ],
        ),
        (
            "goal_patch_variants",
            &[
                "Created",
                "Edited",
                "Removed",
                "RunStarted",
                "OuterTurnStarted",
                "IntentRequested",
                "IntentAcknowledged",
                "OuterTurnFinished",
                "VerificationCompleted",
                "Transitioned",
                "ContinuationDecided",
                "Paused",
                "Recovered",
                "Completed",
            ],
        ),
        ("settings_patch_variants", &["Committed", "PendingChanged"]),
        (
            "mcp_catalog_patch_variants",
            &["Reconciled", "ServerStatusChanged"],
        ),
        (
            "pinned_context_patch_variants",
            &["Added", "Removed", "Reconciled"],
        ),
        (
            "session_patch_variants",
            &[
                "Materialized",
                "OwnerEpochChanged",
                "MetadataChanged",
                "HealthIssueAdded",
                "HealthIssueCleared",
                "RuntimeFault",
                "Closing",
                "Closed",
            ],
        ),
    ];
    for (key, variants) in expected {
        let actual = inventory[*key]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value.as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(actual, *variants, "manifest inventory drift for {key}");
    }

    let _matchers = (
        operation_patch_name as fn(&OperationPatch) -> _,
        item_patch_name as fn(&ItemPatch) -> _,
        assistant_patch_name as fn(&AssistantPatch) -> _,
        tool_patch_name as fn(&ToolPatch) -> _,
        interaction_patch_name as fn(&InteractionPatch) -> _,
        task_patch_name as fn(&TaskPatch) -> _,
        workflow_patch_name as fn(&WorkflowPatch) -> _,
        subagent_patch_name as fn(&SubagentPatch) -> _,
        goal_patch_name as fn(&GoalPatch) -> _,
        settings_patch_name as fn(&SettingsPatch) -> _,
        mcp_patch_name as fn(&McpCatalogPatch) -> _,
        pinned_patch_name as fn(&PinnedContextPatch) -> _,
        session_patch_name as fn(&SessionPatch) -> _,
    );
}

fn surface_command_name(command: &SurfaceCommand) -> &'static str {
    match command {
        SurfaceCommand::ReserveOperation {
            request_id,
            caller,
            intent,
        } => {
            let _ = (request_id, caller, intent);
            "ReserveOperation"
        }
        SurfaceCommand::AdmitReserved {
            request_id,
            caller,
            operation_id,
            admission_lease_id,
        } => {
            let _ = (request_id, caller, operation_id, admission_lease_id);
            "AdmitReserved"
        }
        SurfaceCommand::CancelOperation {
            request_id,
            caller,
            operation_id,
        } => {
            let _ = (request_id, caller, operation_id);
            "CancelOperation"
        }
        SurfaceCommand::CancelSessionCurrent {
            request_id,
            caller,
            legacy_rpc_id_digest,
        } => {
            let _ = (request_id, caller, legacy_rpc_id_digest);
            "CancelSessionCurrent"
        }
        SurfaceCommand::InterruptGeneration {
            request_id,
            caller,
            fence,
        } => {
            let _ = (request_id, caller, fence);
            "InterruptGeneration"
        }
        SurfaceCommand::PauseGoalOperation {
            request_id,
            caller,
            goal_fence,
        } => {
            let _ = (request_id, caller, goal_fence);
            "PauseGoalOperation"
        }
        SurfaceCommand::ResumeOperation {
            request_id,
            caller,
            operation_id,
            expected_last_generation,
            resume_source,
        } => {
            let _ = (
                request_id,
                caller,
                operation_id,
                expected_last_generation,
                resume_source,
            );
            "ResumeOperation"
        }
        SurfaceCommand::SteerOperation {
            request_id,
            caller,
            fence,
            input,
        } => {
            let _ = (request_id, caller, fence, input);
            "SteerOperation"
        }
        SurfaceCommand::TransferBackground {
            request_id,
            caller,
            target,
        } => {
            let _ = (request_id, caller, target);
            "TransferBackground"
        }
        SurfaceCommand::RespondInteraction {
            request_id,
            caller,
            selector,
            response,
        } => {
            let _ = (request_id, caller, selector, response);
            "RespondInteraction"
        }
        SurfaceCommand::ReconcileMutation { token } => {
            let _ = token;
            "ReconcileMutation"
        }
        SurfaceCommand::RetryStartCommit { token } => {
            let _ = token;
            "RetryStartCommit"
        }
        SurfaceCommand::RetryProjection { token } => {
            let _ = token;
            "RetryProjection"
        }
        SurfaceCommand::RetryFinalization { token } => {
            let _ = token;
            "RetryFinalization"
        }
        SurfaceCommand::ManualCompact {
            request_id,
            caller,
            expected_context_revision,
        } => {
            let _ = (request_id, caller, expected_context_revision);
            "ManualCompact"
        }
        SurfaceCommand::Backtrack {
            request_id,
            caller,
            expected_cursor,
            target,
        } => {
            let _ = (request_id, caller, expected_cursor, target);
            "Backtrack"
        }
        SurfaceCommand::TaskControl {
            request_id,
            caller,
            action,
        } => {
            let _ = (request_id, caller, action);
            "TaskControl"
        }
        SurfaceCommand::WorkflowControl {
            request_id,
            caller,
            action,
        } => {
            let _ = (request_id, caller, action);
            "WorkflowControl"
        }
        SurfaceCommand::GoalMutation {
            request_id,
            caller,
            action,
        } => {
            let _ = (request_id, caller, action);
            "GoalMutation"
        }
        SurfaceCommand::SettingsMutation {
            request_id,
            caller,
            host_incarnation,
            expected_thread_revision,
            patch,
        } => {
            let _ = (
                request_id,
                caller,
                host_incarnation,
                expected_thread_revision,
                patch,
            );
            "SettingsMutation"
        }
        SurfaceCommand::McpCatalogQuery {
            request_id,
            caller,
            expected_revision,
            query,
        } => {
            let _ = (request_id, caller, expected_revision, query);
            "McpCatalogQuery"
        }
        SurfaceCommand::PinnedContextMutation {
            request_id,
            caller,
            action,
        } => {
            let _ = (request_id, caller, action);
            "PinnedContextMutation"
        }
    }
}

fn surface_host_command_name(command: &SurfaceHostCommand) -> &'static str {
    match command {
        SurfaceHostCommand::ListSessions { request_id, page } => {
            let _ = (request_id, page);
            "ListSessions"
        }
        SurfaceHostCommand::SearchSessions { request_id, search } => {
            let _ = (request_id, search);
            "SearchSessions"
        }
        SurfaceHostCommand::ReadSessionMetadata {
            request_id,
            thread_id,
        } => {
            let _ = (request_id, thread_id);
            "ReadSessionMetadata"
        }
        SurfaceHostCommand::ReadSession {
            request_id,
            thread_id,
            include_messages,
            include_turns,
        } => {
            let _ = (request_id, thread_id, include_messages, include_turns);
            "ReadSession"
        }
        SurfaceHostCommand::ReadThreadPage {
            request_id,
            thread_id,
            query,
            read_token,
            cursor,
            limit,
        } => {
            let _ = (request_id, thread_id, query, read_token, cursor, limit);
            "ReadThreadPage"
        }
        SurfaceHostCommand::CreateThread { request_id, spec } => {
            let _ = (request_id, spec);
            "CreateThread"
        }
        SurfaceHostCommand::OpenThread {
            request_id,
            thread_id,
            mode,
            expected_settings_digest,
        } => {
            let _ = (request_id, thread_id, mode, expected_settings_digest);
            "OpenThread"
        }
        SurfaceHostCommand::LoadThread {
            request_id,
            thread_id,
            expected_settings_digest,
            settings_overrides,
            mcp_servers,
        } => {
            let _ = (
                request_id,
                thread_id,
                expected_settings_digest,
                settings_overrides,
                mcp_servers,
            );
            "LoadThread"
        }
        SurfaceHostCommand::ForkThread {
            request_id,
            source_thread_id,
            source_read_token,
            title,
            settings_overrides,
        } => {
            let _ = (
                request_id,
                source_thread_id,
                source_read_token,
                title,
                settings_overrides,
            );
            "ForkThread"
        }
        SurfaceHostCommand::ResolveRunningThread {
            request_id,
            thread_id,
            mode,
        } => {
            let _ = (request_id, thread_id, mode);
            "ResolveRunningThread"
        }
        SurfaceHostCommand::ResumeLatestActiveGoal {
            request_id,
            expected_goal_store_revision,
        } => {
            let _ = (request_id, expected_goal_store_revision);
            "ResumeLatestActiveGoal"
        }
        SurfaceHostCommand::UpdateSessionMetadata {
            request_id,
            thread_id,
            precondition,
            patch,
        } => {
            let _ = (request_id, thread_id, precondition, patch);
            "UpdateSessionMetadata"
        }
