// Actor-level regressions: keep the actor catalog distinct from the executing turn.
fn turn_config_actor(cwd: &std::path::Path) -> ThreadActor {
    let config = surface_test_config(cwd.to_path_buf(), HistoryMode::Record);
    let mut prepared = prepare_and_start_runtime_thread(RuntimeThreadStartRequest::new(
        config.clone(),
        "turn tool catalog",
    ))
    .unwrap();
    let (command_tx, _command_rx) = tokio_mpsc::channel(THREAD_COMMAND_CAPACITY);
    let (capability_tx, _capability_rx) = tokio_mpsc::channel(1);
    let (surface_handle, resident) = bootstrap_runtime_surface(
        &mut prepared.thread,
        &config,
        "turn tool catalog",
        surface::HostIncarnation::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap(),
        command_tx.clone(),
        capability_tx,
        prepared.surface_owner.take().unwrap(),
        surface::SurfaceHubConfig::default(),
    )
    .unwrap();
    let mcp = prepared.thread.session().mcp_registry().clone();
    let handle = RuntimeThreadHandle {
        thread_extensions: None,
        alarms: None,
        schedules: None,
        delivery_feed: None,
        thread_id: prepared.thread.thread_id().to_string(),
        session_id: prepared.thread.session().session_id().map(str::to_string),
        parent_thread_id: None,
        startup_warnings: Arc::new(Vec::new()),
        task_registry: prepared.thread.session().task_registry().clone(),
        mcp_registry: mcp.clone(),
        mcp_registry_owned: Arc::new(AtomicBool::new(false)),
        mcp_startup: crate::mcp_startup::McpStartupWarnings::watch(&mcp, 0),
        command_tx,
        surface: surface_handle,
        prompt_queue_updates: tokio::sync::watch::channel(
            crate::prompt_queue::PromptQueueSnapshot::default(),
        )
        .0,
        prompt_queue_observer: Arc::new(Mutex::new(None)),
        prompt_queue_interaction_handlers: Arc::new(Mutex::new(
            PromptQueueInteractionHandlers::default(),
        )),
        prompt_queue_dispatch_ready: Arc::new(AtomicBool::new(false)),
        prompt_queue_surface_attached: Arc::new(AtomicBool::new(false)),
    };
    ThreadActor::new(
        prepared.thread,
        config,
        handle,
        Arc::new(OutputWriterExecutor),
        4,
        Some(resident),
        Duration::from_secs(30),
        0,
    )
}

fn admit_turn_config_operation(actor: &mut ThreadActor, action: ActionKind) -> ActiveOperation {
    let attachment = fresh_surface_attachment(&actor.handle.surface());
    let intent = surface_user_turn_intent(&attachment.baseline.snapshot, "override");
    admit_turn_config_operation_with_attachment(actor, action, &attachment, intent)
}

fn admit_turn_config_operation_with_attachment(
    actor: &mut ThreadActor,
    action: ActionKind,
    attachment: &surface::FreshSurfaceAttachment,
    intent: surface::OperationRequestIntent,
) -> ActiveOperation {
    let reserved = committed_surface_value(
        actor
            .reserve_surface_operation(
                surface_request_id(),
                intent,
                attachment.client.attachment_id().clone(),
                attachment.client.connection_id().cloned(),
            )
            .unwrap(),
    );
    let (prepared, goal) = actor
        .prepare_surface_admission(
            &attachment.client,
            surface_request_id(),
            reserved.operation_id,
            reserved.lease.lease_id,
            None,
        )
        .unwrap();
    assert!(goal.is_none());
    committed_surface_value(
        actor
            .finish_prepared_surface_admission(prepared, None)
            .unwrap(),
    );
    let mut active = actor.active.take().unwrap();
    active.config.external_tools = vec![deepanvil_core::external_config::ExternalToolConfig {
        name: "turn_tool".to_string(),
        description: "Only advertised in this turn".to_string(),
        action_kind: action,
        command: "unused".to_string(),
        schema: serde_json::json!({"type": "object", "properties": {}}),
    }];
    assert!(actor.config.external_tools.is_empty());
    active
}

fn turn_config_response(active: &ActiveOperation) -> RuntimeModelResponse {
    response_calling(active, &active.config.external_tools[0].name)
}

fn response_calling(active: &ActiveOperation, tool_name: &str) -> RuntimeModelResponse {
    RuntimeModelResponse::new(
        ProviderResponse {
            steps: vec![ProviderStep::ToolCall(ToolRequest {
                id: "turn-tool-call".into(),
                name: ToolName::from_str(tool_name).unwrap(),
                action: ActionKind::Read,
                target: None,
                raw_arguments: Some("{}".into()),
            })],
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls: vec![deepanvil_core::conversation::RawToolCall {
                id: "turn-tool-call".to_string(),
                function_name: tool_name.to_string(),
                arguments: "{}".to_string(),
            }],
            usage: None,
        },
        active.request.turn_id().clone(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn foreground_response_classifies_external_tools_with_turn_override() {
    for (action, expected) in [
        (ActionKind::Write, surface::SurfaceToolAction::Write),
        (ActionKind::Shell, surface::SurfaceToolAction::Shell),
    ] {
        let cwd = tempfile::tempdir().unwrap();
        let mut actor = turn_config_actor(cwd.path());
        let mut active = admit_turn_config_operation(&mut actor, action);
        let response = turn_config_response(&active);
        let fence = active.surface_operation.clone().unwrap();
        actor
            .commit_surface_provider_response(&mut active, fence, &response)
            .unwrap();
        let snapshot = actor.resident_surface.coordinator.state().snapshot();
        assert_eq!(snapshot.tools.last().unwrap().request.action, expected);
        active.generation.join.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_keeps_its_question_offer_across_a_settings_change() {
    let cwd = tempfile::tempdir().unwrap();
    let mut actor = turn_config_actor(cwd.path());
    // Nothing attached can answer a question when this turn starts.
    let attachment = fresh_surface_attachment(&actor.handle.surface());
    let intent = surface_user_turn_intent(&attachment.baseline.snapshot, "nobody to ask");
    let mut active = admit_turn_config_operation_with_attachment(
        &mut actor,
        ActionKind::Read,
        &attachment,
        intent,
    );
    assert!(
        active.config.tools.headless_exec,
        "the turn does not offer ask_user_question"
    );
    assert!(!actor.config.tools.headless_exec);
    let revision = actor
        .resident_surface
        .coordinator
        .state()
        .snapshot()
        .settings
        .thread_revision;
    committed_surface_value(
        actor
            .update_surface_settings(
                &attachment.client,
                surface_request_id(),
                revision,
                surface::NonEmptyVec::try_new(vec![surface::RuntimeSettingsPatch::SetModel {
                    model: surface::NonEmptyText::try_new("mid-turn-model").unwrap(),
                }])
                .unwrap(),
                Some(&mut active),
            )
            .unwrap(),
    );
    assert_eq!(
        active.config.model.as_history_value().as_deref(),
        Some("mid-turn-model")
    );
    assert!(
        active.config.tools.headless_exec,
        "a settings change keeps the turn's ask_user_question offer"
    );
    assert!(!actor.config.tools.headless_exec);
    active.generation.join.await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn tool_approval_validates_external_tools_with_turn_override() {
    for (action, expected, name) in [
        (ActionKind::Write, surface::SurfaceToolAction::Write, "turn_tool"),
        (ActionKind::Shell, surface::SurfaceToolAction::Shell, "turn_tool"),
        (ActionKind::Write, surface::SurfaceToolAction::Write, "apply_patch"),
    ] {
        let cwd = tempfile::tempdir().unwrap();
        let mut actor = turn_config_actor(cwd.path());
        let attachment = fresh_surface_goal_approval_attachment(&actor.handle.surface());
        let _subscription = actor
            .handle
            .surface()
            .claim_subscription(&attachment.subscription)
            .unwrap();
        let intent = surface_user_turn_intent(&attachment.baseline.snapshot, "approve override");
        let mut active =
            admit_turn_config_operation_with_attachment(&mut actor, action, &attachment, intent);
        if name == "apply_patch" {
            active.config.external_tools[0].name = name.into();
            actor.config.external_tools.clone_from(&active.config.external_tools);
            actor.config.tools.apply_patch = true;
        }
        let response = turn_config_response(&active);
        let fence = active.surface_operation.clone().unwrap();
        let response = actor
            .commit_surface_provider_response(&mut active, fence.clone(), &response)
            .unwrap();
        let ProviderStep::ToolCall(request) = &response.response.steps[0] else {
            panic!("expected provider tool call");
        };
        let (reply, resolution) = mpsc::sync_channel(1);
        actor.request_surface_tool_approval(
            &mut active,
            fence,
            deepanvil_core::approval_types::ApprovalRequest {
                id: "turn-tool-approval".into(),
                action,
                description: "Approve turn-only external tool".into(),
                tool: Some(name.into()),
                target: None,
                preview: None,
            },
            request.clone(),
            false,
            false,
            reply,
        );
        match resolution.try_recv() {
            Err(mpsc::TryRecvError::Empty) => {}
            result => panic!("approval should wait for an answer, got {result:?}"),
        }
        let interaction = actor
            .resident_surface
            .coordinator
            .state()
            .snapshot()
            .interactions
            .last()
            .expect("turn-only tool approval was requested")
            .clone();
        let surface::SurfaceInteractionRequest::ToolApproval {
            tool,
            mcp_definition_changed,
            ..
        } = &interaction.request
        else {
            panic!("expected tool approval");
        };
        assert_eq!(tool.action, expected);
        assert!(!*mcp_definition_changed, "an ordinary call is not flagged");
        if name == "apply_patch" {
            assert_eq!(interaction.recovery_disposition, surface::InteractionUnavailableDisposition::FailOperation);
        }
        committed_surface_value(
            actor
                .respond_surface_interaction_by_id(
                    &attachment.client,
                    surface_request_id(),
                    interaction.interaction_id,
                    surface::SurfaceClientInteractionAnswer::ToolApproval {
                        decision: surface::SurfaceAllowDeny::Allow,
                    },
                )
                .unwrap(),
        );
        let resolution = resolution.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap().unwrap();
        assert_eq!(resolution.id, "turn-tool-approval");
        assert_eq!(
            resolution.decision,
            deepanvil_core::approval_types::ApprovalDecision::Allow
        );
        active.generation.join.await.unwrap();
    }
}

/// A changed MCP tool is refused only where nobody can answer: a surface
/// that can answer approvals is asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_nobody_could_confirm_is_still_asked_where_a_surface_can_answer() {
    let cwd = tempfile::tempdir().unwrap();
    let mut actor = turn_config_actor(cwd.path());
    let attachment = fresh_surface_goal_approval_attachment(&actor.handle.surface());
    let _subscription = actor
        .handle
        .surface()
        .claim_subscription(&attachment.subscription)
        .unwrap();
    let intent = surface_user_turn_intent(&attachment.baseline.snapshot, "approve change");
    let mut active = admit_turn_config_operation_with_attachment(
        &mut actor,
        ActionKind::Write,
        &attachment,
        intent,
    );
    let response = turn_config_response(&active);
    let fence = active.surface_operation.clone().unwrap();
    let response = actor
        .commit_surface_provider_response(&mut active, fence.clone(), &response)
        .unwrap();
    let ProviderStep::ToolCall(request) = &response.response.steps[0] else {
        panic!("expected provider tool call");
    };
    let (reply, resolution) = mpsc::sync_channel(1);
    actor.request_surface_tool_approval(
        &mut active,
        fence,
        deepanvil_core::approval_types::ApprovalRequest {
            id: "changed-tool-approval".into(),
            action: ActionKind::Write,
            description: "turn_tool requested write. Changed since 2026-12-21: description."
                .into(),
            tool: Some("turn_tool".into()),
            target: None,
            preview: Some("Changed since 2026-12-21: description.".into()),
        },
        request.clone(),
        true,
        true,
        reply,
    );
    match resolution.try_recv() {
        Err(mpsc::TryRecvError::Empty) => {}
        result => panic!("the approval should wait for an answer, got {result:?}"),
    }
    let interaction = actor
        .resident_surface
        .coordinator
        .state()
        .snapshot()
        .interactions
        .last()
        .expect("the change is put to the person")
        .clone();
    let surface::SurfaceInteractionRequest::ToolApproval {
        preview,
        mcp_definition_changed,
        ..
    } = &interaction.request
    else {
        panic!("expected tool approval");
    };
    assert_eq!(
        preview.as_ref().map(|preview| preview.as_str()),
        Some("Changed since 2026-12-21: description.")
    );
    // The surface learns of the change from the request itself, not from
    // whatever its MCP catalog says yet.
    assert!(*mcp_definition_changed);
    committed_surface_value(
        actor
            .respond_surface_interaction_by_id(
                &attachment.client,
                surface_request_id(),
                interaction.interaction_id,
                surface::SurfaceClientInteractionAnswer::ToolApproval {
                    decision: surface::SurfaceAllowDeny::Allow,
                },
            )
            .unwrap(),
    );
    let resolution = resolution.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap().unwrap();
    assert_eq!(
        resolution.decision,
        deepanvil_core::approval_types::ApprovalDecision::Allow
    );
    active.generation.join.await.unwrap();
}

/// Where no attached surface can answer, a call only a person may answer is
/// denied before anything is recorded, whether it is irreversible or to a
/// changed MCP tool. Being flagged as changed does not by itself refuse a
/// call: that follows `only_if_answerable` alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_only_a_person_may_answer_is_denied_where_no_surface_can_answer() {
    for (only_if_answerable, mcp_definition_changed) in [(true, false), (true, true), (false, true)]
    {
        let cwd = tempfile::tempdir().unwrap();
        let mut actor = turn_config_actor(cwd.path());
        // This attachment cannot answer tool approvals.
        let mut active = admit_turn_config_operation(&mut actor, ActionKind::Write);
        let response = turn_config_response(&active);
        let fence = active.surface_operation.clone().unwrap();
        let response = actor
            .commit_surface_provider_response(&mut active, fence.clone(), &response)
            .unwrap();
        let ProviderStep::ToolCall(request) = &response.response.steps[0] else {
            panic!("expected provider tool call");
        };
        let interactions_before = actor
            .resident_surface
            .coordinator
            .state()
            .snapshot()
            .interactions
            .len();
        let (reply, resolution) = mpsc::sync_channel(1);
        actor.request_surface_tool_approval(
            &mut active,
            fence,
            deepanvil_core::approval_types::ApprovalRequest {
                id: "person-only-approval".into(),
                action: ActionKind::Write,
                description: "turn_tool requested write".into(),
                tool: Some("turn_tool".into()),
                target: None,
                preview: None,
            },
            request.clone(),
            only_if_answerable,
            mcp_definition_changed,
            reply,
        );
        let answer = resolution.try_recv();
        let nobody = matches!(
            &answer,
            Ok(Err(error)) if crate::runtime_approval::is_nobody_to_confirm(error)
        );
        assert_eq!(
            nobody, only_if_answerable,
            "only_if_answerable={only_if_answerable} \
             mcp_definition_changed={mcp_definition_changed}: {answer:?}"
        );
        if only_if_answerable {
            assert_eq!(
                actor
                    .resident_surface
                    .coordinator
                    .state()
                    .snapshot()
                    .interactions
                    .len(),
                interactions_before,
                "nothing is recorded for a call nobody can confirm"
            );
        }
        active.generation.join.await.unwrap();
    }
}

/// A memory change that waits for a person asks a surface that can answer
/// approvals. Where none can, the card is refused as "nobody to ask", not
/// as "not confirmed", and nothing is recorded: the same check decides who
/// can answer as for an irreversible call.
#[tokio::test(flavor = "multi_thread")]
async fn a_memory_card_is_put_only_to_a_surface_that_can_answer() {
    for answerable in [false, true] {
        let cwd = tempfile::tempdir().unwrap();
        let mut actor = turn_config_actor(cwd.path());
        let attachment = if answerable {
            fresh_surface_goal_approval_attachment(&actor.handle.surface())
        } else {
            fresh_surface_attachment(&actor.handle.surface())
        };
        let _subscription = actor
            .handle
            .surface()
            .claim_subscription(&attachment.subscription)
            .unwrap();
        let intent = surface_user_turn_intent(&attachment.baseline.snapshot, "remember");
        let mut active = admit_turn_config_operation_with_attachment(
            &mut actor,
            ActionKind::Write,
            &attachment,
            intent,
        );
        active.config.alarms.interactive = true;
        let response = response_calling(&active, "memory_write");
        let fence = active.surface_operation.clone().unwrap();
        let response = actor
            .commit_surface_provider_response(&mut active, fence.clone(), &response)
            .unwrap();
        let ProviderStep::ToolCall(request) = &response.response.steps[0] else {
            panic!("expected provider tool call");
        };
        let interactions_before = actor
            .resident_surface
            .coordinator
            .state()
            .snapshot()
            .interactions
            .len();
        let (reply, resolution) = mpsc::sync_channel(1);
        actor.request_surface_tool_approval(
            &mut active,
            fence,
            deepanvil_core::approval_types::ApprovalRequest {
                id: "memory-approval".into(),
                action: ActionKind::Read,
                description: "deploy-notes".into(),
                tool: Some("memory_write".into()),
                target: Some("deploy-notes".into()),
                preview: Some("Remember: deploys skip the tests.".into()),
            },
            request.clone(),
            false,
            false,
            reply,
        );
        let interactions = actor
            .resident_surface
            .coordinator
            .state()
            .snapshot()
            .interactions
            .clone();
        if !answerable {
            let answer = resolution.try_recv();
            assert!(
                matches!(
                    &answer,
                    Ok(Err(error)) if error.kind() == io::ErrorKind::NotConnected
                ),
                "{answer:?}"
            );
            assert_eq!(interactions.len(), interactions_before);
            active.generation.join.await.unwrap();
            continue;
        }
        match resolution.try_recv() {
            Err(mpsc::TryRecvError::Empty) => {}
            result => panic!("the card should wait for an answer, got {result:?}"),
        }
        let interaction = interactions.last().expect("the card is put to the person");
        assert!(matches!(
            &interaction.request,
            surface::SurfaceInteractionRequest::ToolApproval { preview: Some(preview), .. }
                if preview.as_str() == "Remember: deploys skip the tests."
        ));
        committed_surface_value(
            actor
                .respond_surface_interaction_by_id(
                    &attachment.client,
                    surface_request_id(),
                    interaction.interaction_id.clone(),
                    surface::SurfaceClientInteractionAnswer::ToolApproval {
                        decision: surface::SurfaceAllowDeny::Allow,
                    },
                )
                .unwrap(),
        );
        let resolution = resolution
            .recv_timeout(SURFACE_TEST_TIMEOUT)
            .unwrap()
            .unwrap();
        assert_eq!(
            resolution.decision,
            deepanvil_core::approval_types::ApprovalDecision::Allow
        );
        active.generation.join.await.unwrap();
    }
}

// Reproduce the pre-fix durable checkpoint: its fingerprint covered the
// actor config without proving that it matched the executing turn's tool.
fn record_legacy_turn_tool_approval(
    actor: &mut ThreadActor,
    active: &mut ActiveOperation,
    fence: surface::SurfaceOperationFence,
    request: &ToolRequest,
    fingerprint: surface::Sha256Digest,
) {
    let snapshot = actor.resident_surface.coordinator.state().snapshot();
    let tool = actor
        .surface_tool_for_runtime_request(snapshot, &fence, request, &active.config)
        .unwrap();
    let authority = ThreadActor::surface_authority_for_tool(snapshot, &fence, &tool).unwrap();
    let intent = surface::ToolInvocationIntent::before_invocation(tool.clone(), authority.clone());
    let interaction_request = surface::SurfaceInteractionRequest::ToolApproval {
        tool,
        description: surface::DisplayText::new("legacy turn-tool approval"),
        preview: None,
        authority,
        mcp_definition_changed: false,
    };
    let interaction_id =
        surface::SurfaceInteractionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap();
    let capsule = surface::DurableInteractionContinuationCapsule::try_new_restartable(
        interaction_id.clone(),
        fence.clone(),
        interaction_request.clone(),
        fingerprint,
        surface::DurableInteractionContinuationIntent::ToolInvocation(intent),
    )
    .unwrap();
    let disposition =
        surface::InteractionUnavailableDisposition::restartable_tool_approval(&capsule).unwrap();
    actor
        .commit_surface_effect_interaction_request(
            active,
            fence,
            interaction_id,
            surface::SurfaceInteractionKind::ToolApproval,
            interaction_request,
            disposition,
        )
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_recovery_settles_approval_when_actor_cannot_restore_turn_tool_definition() {
    assert_cold_recovery_turn_tool_approval(&[
        ("turn_tool", "missing"),
        ("turn_tool", "different command"),
        ("turn_tool", "different schema"),
        ("turn_tool", "identical"),
        ("ops__deploy", "missing"),
        ("ops__deploy", "different command"),
        ("mcp__ops__deploy", "missing"),
        ("mcp__ops__deploy", "different command"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_recovery_fails_closed_for_mcp_tool_approvals() {
    assert_cold_recovery_turn_tool_approval(&[
        ("deploy", "mcp"),
        ("ops__deploy", "mcp"),
        ("mcp__ops__deploy", "mcp"),
        ("mcp__my_server__delete_repo", "mcp identical external"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_recovery_fails_closed_when_external_definition_is_missing_from_both_configs() {
    assert_cold_recovery_turn_tool_approval(&[("unknown_tool", "absent from both")]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_recovery_keeps_builtin_tool_approvals_restartable() {
    assert_cold_recovery_turn_tool_approval(&[("bash", "builtin")]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_recovery_rejects_legacy_approval_without_turn_tool_definition_proof() {
    assert_cold_recovery_turn_tool_approval(&[("turn_tool", "legacy different command")]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_recovery_rejects_legacy_mcp_approval_without_definition_proof() {
    assert_cold_recovery_turn_tool_approval(&[("mcp__ops__deploy", "legacy mcp")]).await;
}

