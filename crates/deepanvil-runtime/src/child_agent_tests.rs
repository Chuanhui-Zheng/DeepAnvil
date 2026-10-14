use std::cell::RefCell;
use std::io;
use std::io::Cursor;
use std::sync::Arc;

use crate::agent_child::*;
use crate::cost::CostTracker;
use deepanvil_core::approval_rules::PermissionRules;
use deepanvil_core::approval_types::{ActionKind, ApprovalMode};
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{
    HistoryMode, OutputFormat, ProviderKind, RunConfig, ThemeName, ToolConfig, WorkflowConfig,
};
use deepanvil_core::conversation::{ImageDetail, ImageInput, ImageSource, Message, RawToolCall};
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::external_config::ExternalToolConfig;
use deepanvil_core::hook_types::{HookConfig, HookEvent};
use deepanvil_core::mcp_types::McpServerConfig;
use deepanvil_core::model::{AUTO_MODEL, FLASH_MODEL, ModelSelection, PRO_MODEL};
use deepanvil_core::provider_types::{
    ProviderError, ProviderErrorKind, ProviderResponse, ProviderStep, Usage,
};
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::subagent_types::SubagentType;
use deepanvil_core::thread_identity::TurnId;
use deepanvil_core::tool_images::TOOL_IMAGE_UNAVAILABLE_NOTE;
use deepanvil_core::tool_types::{ToolInvocationStarted, ToolName, ToolRequest, ToolResult, ToolStatus};
use deepanvil_mcp::McpRegistry;

use crate::child_agent_provider_turn::child_agent_model_conversation;
use crate::child_agent_response_folding::fold_child_agent_tool_result_and_close_siblings;
use crate::hooks::{HookOutcome, HookRunner};
use crate::instructions::ProjectInstructions;
use crate::memory::MemoryBlock;

fn config(model: Option<&str>) -> RunConfig {
    RunConfig {
        app_version: "0.0.0-test".to_string(),
        prompt: String::new(),
        cwd: None,
        output_format: OutputFormat::Text,
        approval_mode: ApprovalMode::Suggest,
        startup_approval_mode: None,
        execution_profile: deepanvil_core::capability::ExecutionProfile::Workspace,
        provider: ProviderKind::Mock,
        verifier: None,
        model: ModelSelection::from_unchecked(model.map(str::to_string)),
        model_runtime: Default::default(),
        reasoning_effort: deepanvil_core::config::ReasoningEffort::Max,
        api_key: None,
        base_url: None,
        mcp_servers: Vec::<McpServerConfig>::new(),
        mcp_credentials_path: None,
        hooks: Vec::<HookConfig>::new(),
        external_tools: Vec::<ExternalToolConfig>::new(),
        history_mode: HistoryMode::Disabled,
        show_session_picker: false,
        active_permission_profile: None,
        permission_profiles: Default::default(),
        runtime_workspace_roots: None,
        permission_rules: PermissionRules::default(),
        additional_working_directories: Vec::new(),
        budget: Default::default(),
        subagents: SubagentConfig::default(),
        computer_use: deepanvil_core::config::ComputerUseConfig::default(),
        alarms: Default::default(),
        tools: ToolConfig::default(),
        workflows: WorkflowConfig::default(),
        theme: ThemeName::default(),
        vim_mode: false,
        vim_insert_escape: None,
        update_check: false,
        pricing_refresh: false,
        desktop_notifications: false,
        terminal_notifications: false,
        auto_memory: false,
        agent_memory: false,
    }
}

fn runtime<'a>(
    sink: &'a mut EventSink<Cursor<Vec<u8>>>,
    events: &'a mut EventFactory,
    cancel: &'a CancelToken,
    executor: ChildAgentExecutor<Cursor<Vec<u8>>>,
) -> ChildAgentRuntime<'a, Cursor<Vec<u8>>> {
    let instructions = Box::leak(Box::new(ProjectInstructions::default()));
    let memory = Box::leak(Box::new(MemoryBlock::default()));
    let mcp_registry = Box::leak(Box::new(McpRegistry::default()));
    let hooks = Box::leak(Box::new(HookRunner::new(Vec::new())));
    let cwd = Box::leak(Box::new(std::env::temp_dir()));
    ChildAgentRuntime::new(ChildAgentRuntimeContext {
        cwd: cwd.as_path(),
        events,
        sink,
        instructions,
        memory,
        mcp_registry,
        hooks,
        cancel,
        lifecycle: None,
        task_registry: None,
        root_task_id: None,
        child_task_id: None,
        checkpoint_observer: None,
        permission_handler: None,
        turn_id: None,
        executor,
    })
}

fn noop_child_executor<W: io::Write>(
    _: &RunConfig,
    _: &ChildAgentRequest,
    _: &mut ChildAgentRuntime<'_, W>,
    _: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    Ok(ChildAgentResult {
        status: RunStatus::Success,
        final_message: None,
        error: None,
        budget_usage: None,
    })
}

#[test]
fn child_runtime_retains_owned_permission_handler() {
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::new(Vec::new());
    let cancel = CancelToken::new();
    let mut events = EventFactory::new("permission-handler-retained".to_string());
    let mut sink = EventSink::new(Cursor::new(Vec::new()), OutputFormat::Jsonl);
    let handler: Arc<dyn crate::runtime_permission::RuntimePermissionRequestHandler + Send + Sync> =
        Arc::new(crate::runtime_permission::AllowRequestedPermissions);
    let runtime = ChildAgentRuntime::new(ChildAgentRuntimeContext {
        cwd: std::path::Path::new("."),
        events: &mut events,
        sink: &mut sink,
        instructions: &instructions,
        memory: &memory,
        mcp_registry: &mcp_registry,
        hooks: &hooks,
        cancel: &cancel,
        lifecycle: None,
        task_registry: None,
        root_task_id: None,
        child_task_id: None,
        checkpoint_observer: None,
        permission_handler: Some(handler),
        turn_id: Some(TurnId::new()),
        executor: noop_child_executor::<Cursor<Vec<u8>>>,
    });

    assert!(runtime.permission_handler.is_some());
    assert!(runtime.turn_id.is_some());
}

fn child_loop_setup(runtime_config: &RunConfig) -> ChildAgentLoopSetup {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    prepare_child_agent_loop(
        runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    )
}

#[test]
fn prepare_child_agent_loop_builds_provider_conversation_and_policy() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let setup = prepare_child_agent_loop(
        &config(Some("deepseek-v4-pro")),
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );

    assert_eq!(
        setup.provider_config.model.as_deref(),
        Some(deepanvil_core::model::FLASH_MODEL)
    );
    assert!(setup.provider_config.tools_override.is_some());
    assert!(setup.provider_config.mcp_registry.is_some());
    assert!(setup.context_config.max_tokens > 0);
    assert_eq!(setup.conversation.messages.len(), 2);
    assert!(matches!(
        setup.conversation.messages.first(),
        Some(Message::System { .. })
    ));
    assert!(matches!(
        setup.conversation.messages.get(1),
        Some(Message::User { content, .. }) if content == "inspect repo"
    ));
    assert!(format!("{:?}", setup.policy).contains("Suggest"));
    assert_eq!(setup.turn, 0);
    assert!(!setup.compaction_retry.has_prompt_too_long_retry());
}

#[test]
fn prepare_child_agent_loop_applies_request_tool_allowlist_to_provider_schema() {
    let mut request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    request.allowed_tools = Some(vec!["read_file".to_string()]);
    request.tool_policy_label = Some("review-only".to_string());
    let setup = prepare_child_agent_loop(
        &config(None),
        &request,
        std::env::temp_dir().as_path(),
        &ProjectInstructions::default(),
        &MemoryBlock::default(),
    );

    let tools = setup.provider_config.tools_override.expect("tool override");
    assert_eq!(
        tools.into_iter().map(|tool| tool.name).collect::<Vec<_>>(),
        vec!["read_file"]
    );
}

#[test]
fn advance_child_agent_turn_stops_when_lease_is_exhausted() {
    let runtime_config = config(None);
    let mut setup = child_loop_setup(&runtime_config);
    let mut controller =
        crate::budget_controller::BudgetController::new(deepanvil_core::budget::BudgetSpec {
            max_turns: Some(1),
            ..deepanvil_core::budget::BudgetSpec::default()
        });
    let mut lease = controller
        .child_lease(deepanvil_core::budget::BudgetSpec {
            max_turns: Some(1),
            ..deepanvil_core::budget::BudgetSpec::default()
        })
        .expect("child lease");

    assert!(matches!(
        advance_child_agent_turn(&mut setup, &mut lease),
        ChildAgentTurnBudget::Continue
    ));
    assert_eq!(setup.turn, 1);

    match advance_child_agent_turn(&mut setup, &mut lease) {
        ChildAgentTurnBudget::Stop(result) => {
            assert_eq!(result.status, RunStatus::Failed);
            assert!(
                result
                    .error
                    .as_deref()
                    .is_some_and(|error| error.contains("budget stopped"))
            );
        }
        ChildAgentTurnBudget::Continue => panic!("turn beyond lease should stop"),
    }
    assert_eq!(setup.turn, 2);
    assert_eq!(lease.finish().turns, 1);
}

#[test]
fn advance_child_agent_turn_uses_child_config_budget() {
    let runtime_config = config(None);
    let mut setup = child_loop_setup(&runtime_config);
    let mut controller =
        crate::budget_controller::BudgetController::new(runtime_config.budget.to_spec());
    let mut lease = controller
        .child_lease(runtime_config.budget.to_spec())
        .expect("child lease");

    assert!(matches!(
        advance_child_agent_turn(&mut setup, &mut lease),
        ChildAgentTurnBudget::Continue
    ));

    assert_eq!(setup.turn, 1);
}

#[test]
fn route_child_agent_model_updates_provider_config_and_cost_model() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let runtime_config = config(None);
    let setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    // Seeded with a different model than the auto route resolves to, so the
    // assertion below actually proves route_child_agent_model overrides the
    // tracker's pricing rather than merely leaving it unchanged.
    let mut tracker = CostTracker::new(Some(deepanvil_core::model::PRO_MODEL))
        .with_clock(crate::pricing::rates::off_peak_instant);

    let provider_config =
        route_child_agent_model(&runtime_config, &request, &setup, &mut tracker).provider_config;
    let totals = tracker.add_usage(Usage {
        input_tokens: 1_000,
        output_tokens: 1_000,
        cache_tokens: 0,
    });

    assert_eq!(provider_config.model.as_deref(), Some(FLASH_MODEL));
    let expected_flash_cost = (1_000.0 * 0.15 + 1_000.0 * 0.6) / 1_000_000.0;
    assert!((totals.estimated_cost_usd - expected_flash_cost).abs() < 1e-12);
}

#[test]
fn a_child_agent_on_a_model_that_cannot_see_images_gets_a_note() {
    // Routes a child whose conversation holds one tool image and returns the
    // tool message the child sends to that model.
    fn sent_tool_message(model: &str) -> Message {
        let runtime_config = config(Some(model));
        let mut setup = child_loop_setup(&runtime_config);
        setup.conversation.messages.push(Message::Assistant {
            cut_short: None,
            content: None,
            reasoning_content: None,
            tool_calls: vec![RawToolCall {
                id: "call-screenshot".to_string(),
                function_name: "mcp__screen__capture".to_string(),
                arguments: "{}".to_string(),
            }],
            pinned: false,
        });
        setup.conversation.messages.push(Message::Tool {
            tool_call_id: "call-screenshot".to_string(),
            content: "screenshot taken\n[1 image attached]".to_string(),
            images: vec![ImageInput {
                source: ImageSource::Base64 {
                    media_type: "image/png".to_string(),
                    data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=".to_string(),
                },
                detail: ImageDetail::High,
            }],
            terminal: None,
            pinned: false,
        });
        let request = ChildAgentRequest::new(
            "inspect repo".to_string(),
            SubagentType::General,
            None,
            2,
            false,
        );
        let model_turn = route_child_agent_model(
            &runtime_config,
            &request,
            &setup,
            &mut CostTracker::new(None),
        );

        let sent = child_agent_model_conversation(
            &setup.conversation,
            &HookOutcome::default(),
            &model_turn,
        );

        assert!(
            matches!(
                setup.conversation.messages.last(),
                Some(Message::Tool { images, .. }) if images.len() == 1
            ),
            "the child's own conversation keeps its image"
        );
        sent.messages
            .into_iter()
            .rev()
            .find(|message| matches!(message, Message::Tool { .. }))
            .expect("the child sends its tool message")
    }

    let Message::Tool {
        content, images, ..
    } = sent_tool_message(PRO_MODEL)
    else {
        panic!("expected a tool message");
    };
    assert!(images.is_empty());
    assert!(content.ends_with(TOOL_IMAGE_UNAVAILABLE_NOTE));

    for model in [FLASH_MODEL, AUTO_MODEL] {
        let Message::Tool {
            content, images, ..
        } = sent_tool_message(model)
        else {
            panic!("expected a tool message");
        };
        assert_eq!(images.len(), 1, "{model} keeps its tool image");
        assert!(!content.contains(TOOL_IMAGE_UNAVAILABLE_NOTE));
    }
}

#[test]
fn a_child_agent_on_a_custom_vision_model_gets_a_note_instead_of_tool_images() {
    const CUSTOM_MODEL: &str = "provider/multimodal-model";
    let mut runtime_config = config(Some(CUSTOM_MODEL));
    runtime_config.model = ModelSelection::parse_with_models(
        Some(CUSTOM_MODEL.to_string()),
        std::collections::BTreeMap::from([(
            CUSTOM_MODEL.to_string(),
            deepanvil_core::model::ModelDefinition {
                supports_images: Some(true),
                ..deepanvil_core::model::ModelDefinition::default()
            },
        )]),
    )
    .expect("custom model selection");
    let image = ImageInput {
        source: ImageSource::Base64 {
            media_type: "image/png".to_string(),
            data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=".to_string(),
        },
        detail: ImageDetail::High,
    };
    let mut setup = child_loop_setup(&runtime_config);
    setup.conversation.messages.push(Message::user_with_images(
        "compare with this".to_string(),
        vec![image.clone()],
    ));
    setup.conversation.messages.push(Message::Assistant {
        cut_short: None,
        content: None,
        reasoning_content: None,
        tool_calls: vec![RawToolCall {
            id: "call-screenshot".to_string(),
            function_name: "mcp__screen__capture".to_string(),
            arguments: "{}".to_string(),
        }],
        pinned: false,
    });
    setup.conversation.messages.push(Message::Tool {
        tool_call_id: "call-screenshot".to_string(),
        content: "screenshot taken\n[1 image attached]".to_string(),
        images: vec![image],
        terminal: None,
        pinned: false,
    });
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let model_turn = route_child_agent_model(
        &runtime_config,
        &request,
        &setup,
        &mut CostTracker::new(None),
    );
    assert_eq!(
        model_turn.decision.image_route,
        deepanvil_core::model::ImageRouteDecision::Direct
    );

    let sent =
        child_agent_model_conversation(&setup.conversation, &HookOutcome::default(), &model_turn);

    assert!(
        sent.messages
            .iter()
            .any(|message| matches!(message, Message::User { images, .. } if images.len() == 1)),
        "the user image still reaches the model"
    );
    let Some(Message::Tool {
        content, images, ..
    }) = sent.messages.last()
    else {
        panic!("the tool message must stay last");
    };
    assert!(images.is_empty());
    assert!(content.ends_with(TOOL_IMAGE_UNAVAILABLE_NOTE));
    assert!(
        matches!(
            setup.conversation.messages.last(),
            Some(Message::Tool { images, .. }) if images.len() == 1
        ),
        "the child's own conversation keeps its image"
    );
}

#[test]
fn run_child_agent_provider_turn_applies_model_hooks_around_provider_call() {
    let request = ChildAgentRequest::new(
        "mock_system_echo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let runtime_config = config(None);
    let setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    let model_turn = route_child_agent_model(
        &runtime_config,
        &request,
        &setup,
        &mut CostTracker::new(None),
    );
    let hooks = HookRunner::new(vec![HookConfig {
        event: HookEvent::PreModelCall,
        command: "printf runtime-hook-context".to_string(),
        tool: None,
    }]);
    let cancel = CancelToken::new();

    let turn = run_child_agent_provider_turn(
        &runtime_config,
        &setup,
        std::env::temp_dir().as_path(),
        &hooks,
        &model_turn,
        &cancel,
    );

    let ChildAgentProviderTurn::Response(response) = turn else {
        panic!("expected provider response")
    };
    assert!(
        response
            .assistant_content
            .as_deref()
            .unwrap_or_default()
            .contains("runtime-hook-context")
    );
}

#[test]
fn run_child_agent_provider_turn_returns_child_failure_for_model_hook_errors() {
    let request = ChildAgentRequest::new(
        "mock_usage".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let runtime_config = config(None);
    let setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    let model_turn = route_child_agent_model(
        &runtime_config,
        &request,
        &setup,
        &mut CostTracker::new(None),
    );
    let cancel = CancelToken::new();
    let pre_hooks = HookRunner::new(vec![HookConfig {
        event: HookEvent::PreModelCall,
        command: "printf pre-failed >&2; exit 7".to_string(),
        tool: None,
    }]);

    let pre_turn = run_child_agent_provider_turn(
        &runtime_config,
        &setup,
        std::env::temp_dir().as_path(),
        &pre_hooks,
        &model_turn,
        &cancel,
    );

    match pre_turn {
        ChildAgentProviderTurn::Fail { result, usage } => {
            assert!(usage.is_none());
            assert_eq!(result.status, RunStatus::Failed);
            assert!(
                result
                    .error
                    .as_deref()
                    .unwrap_or_default()
                    .contains("pre_model_call hook failed")
            );
        }
        ChildAgentProviderTurn::Response(_) => panic!("pre hook failure should fail the child"),
    }

    let post_hooks = HookRunner::new(vec![HookConfig {
        event: HookEvent::PostModelCall,
        command: "printf post-failed >&2; exit 8".to_string(),
        tool: None,
    }]);

    let post_turn = run_child_agent_provider_turn(
        &runtime_config,
        &setup,
        std::env::temp_dir().as_path(),
        &post_hooks,
        &model_turn,
        &cancel,
    );

    match post_turn {
        ChildAgentProviderTurn::Fail { result, usage } => {
            assert_eq!(
                usage,
                Some(Usage {
                    input_tokens: 120,
                    output_tokens: 30,
                    cache_tokens: 10,
                })
            );
            assert_eq!(result.status, RunStatus::Failed);
            assert!(
                result
                    .error
                    .as_deref()
                    .unwrap_or_default()
                    .contains("post_model_call hook failed")
            );
        }
        ChildAgentProviderTurn::Response(_) => {
            panic!("post hook failure should fail the child")
        }
    }
}

#[test]
fn a_child_agent_on_another_model_uses_that_models_context_window() {
    const SMALL_MODEL: &str = "vendor/small-model";
    let mut runtime_config = config(Some(FLASH_MODEL));
    runtime_config.model = ModelSelection::parse_with_models(
        Some(FLASH_MODEL.to_string()),
        std::collections::BTreeMap::from([(
            SMALL_MODEL.to_string(),
            deepanvil_core::model::ModelDefinition {
                context_window: Some(128_000),
                ..deepanvil_core::model::ModelDefinition::default()
            },
        )]),
    )
    .expect("selection");
    runtime_config.model_runtime.context_window = Some(400_000);
    let window_for = |model: Option<&str>| {
        let request = ChildAgentRequest::new(
            "inspect repo".to_string(),
            SubagentType::General,
            model.map(str::to_string),
            1,
            false,
        );
        let mut window = None;
        let (result, _) =
            run_child_agent_with_executor(&runtime_config, &request, |child_config, request, _| {
                let setup = prepare_child_agent_loop(
                    child_config,
                    request,
                    std::env::temp_dir().as_path(),
                    &ProjectInstructions::default(),
                    &MemoryBlock::default(),
                );
                window = Some(setup.context_config.max_tokens);
                Ok(ChildAgentResult {
                    status: RunStatus::Success,
                    final_message: None,
                    error: None,
                    budget_usage: None,
                })
            });
        assert_eq!(result.status, RunStatus::Success);
        window.expect("the executor ran")
    };

    assert_eq!(window_for(Some(SMALL_MODEL)), 128_000);
    // A child on the parent's model, or on one without its own window,
    // takes the global window.
    assert_eq!(window_for(None), 400_000);
    assert_eq!(window_for(Some(PRO_MODEL)), 400_000);
}

/// The effort the child's provider requests are sent with.
fn child_effort(
    parent: &RunConfig,
    request: &ChildAgentRequest,
) -> deepanvil_core::config::ReasoningEffort {
    let mut effort = None;
    let (result, _) = run_child_agent_with_executor(parent, request, |child_config, request, _| {
        let setup = prepare_child_agent_loop(
            child_config,
            request,
            std::env::temp_dir().as_path(),
            &ProjectInstructions::default(),
            &MemoryBlock::default(),
        );
        effort = Some(setup.provider_config.reasoning_effort);
        Ok(ChildAgentResult {
            status: RunStatus::Success,
            final_message: None,
            error: None,
            budget_usage: None,
        })
    });
    assert_eq!(result.status, RunStatus::Success, "{:?}", result.error);
    effort.expect("the executor ran")
}

#[test]
fn a_child_agent_runs_at_the_requested_reasoning_effort_or_the_parents() {
    use deepanvil_core::config::ReasoningEffort;

    let mut parent = config(Some(PRO_MODEL));
    parent.reasoning_effort = ReasoningEffort::Max;
    let mut request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::Explorer,
        None,
        1,
        false,
    );
    assert_eq!(request.reasoning_effort, None);
    assert_eq!(child_effort(&parent, &request), ReasoningEffort::Max);

    request.reasoning_effort = Some(ReasoningEffort::Low);
    assert_eq!(child_effort(&parent, &request), ReasoningEffort::Low);

    parent.reasoning_effort = ReasoningEffort::High;
    request.reasoning_effort = None;
    assert_eq!(child_effort(&parent, &request), ReasoningEffort::High);
}

#[test]
fn a_custom_agent_runs_at_the_effort_frozen_in_its_definition() {
    use deepanvil_core::config::ReasoningEffort;
    use deepanvil_core::subagent_types::agent_definition::EffectiveAgentDefinition;

    let mut parent = config(Some(PRO_MODEL));
    parent.reasoning_effort = ReasoningEffort::Max;
    let definition = |effort| EffectiveAgentDefinition {
        name: "finder".into(),
        description: "Search quickly".into(),
        system_prompt: "Search the tree.".into(),
        allowed_tools: vec!["read_file".into()],
        model: None,
        reasoning_effort: effort,
    };
    let mut request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::Custom("finder".into()),
        None,
        1,
        false,
    );

    parent.subagents.effective_definition = Some(definition(Some(ReasoningEffort::Low)));
    assert_eq!(child_effort(&parent, &request), ReasoningEffort::Low);
    // The frozen choice is the agent's identity; a later call cannot change it.
    request.reasoning_effort = Some(ReasoningEffort::High);
    assert_eq!(child_effort(&parent, &request), ReasoningEffort::Low);

    // An agent frozen without an effort runs like a built-in child.
    parent.subagents.effective_definition = Some(definition(None));
    assert_eq!(child_effort(&parent, &request), ReasoningEffort::High);
    request.reasoning_effort = None;
    assert_eq!(child_effort(&parent, &request), ReasoningEffort::Max);
}

#[test]
fn compact_child_agent_conversation_uses_runtime_compaction_step() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mut runtime_config = config(None);
    runtime_config.model_runtime.context_window = Some(128);
    runtime_config.model_runtime.auto_compact_token_limit = Some(64);
    let mut setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    for index in 0..20 {
        setup.conversation.add_user(format!(
            "child message {index}: {}",
            "important context ".repeat(20)
        ));
        setup.conversation.add_assistant(
            Some(format!(
                "child answer {index}: {}",
                "detailed response ".repeat(20)
            )),
            None,
            vec![],
        );
    }
    let before_messages = setup.conversation.messages.len();

    let compacted = compact_child_agent_conversation_if_needed(
        &runtime_config,
        &mut setup,
        std::env::temp_dir().as_path(),
        &HookRunner::default(),
    )
    .expect("child compaction should not fail");

    assert!(compacted);
    assert!(setup.conversation.messages.len() < before_messages);
}

#[test]
fn compact_child_agent_conversation_uses_soft_compaction_limit() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mut runtime_config = config(None);
    runtime_config.model_runtime.context_window = Some(1_000_000);
    runtime_config.model_runtime.auto_compact_token_limit = None;
    runtime_config.model_runtime.soft_compact_token_limit = Some(64);
    let mut setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    for index in 0..20 {
        setup.conversation.add_user(format!(
            "child message {index}: {}",
            "important context ".repeat(20)
        ));
        setup.conversation.add_assistant(
            Some(format!(
                "child answer {index}: {}",
                "detailed response ".repeat(20)
            )),
            None,
            vec![],
        );
    }
    let before_messages = setup.conversation.messages.len();

    let compacted = compact_child_agent_conversation_if_needed(
        &runtime_config,
        &mut setup,
        std::env::temp_dir().as_path(),
        &HookRunner::default(),
    )
    .expect("child compaction should not fail");

    assert!(compacted);
    assert!(setup.conversation.messages.len() < before_messages);
}

#[test]
fn handle_child_agent_provider_error_retries_prompt_too_long_once() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mut runtime_config = config(None);
    runtime_config.model_runtime.context_window = Some(128);
    runtime_config.model_runtime.auto_compact_token_limit = Some(64);
    let mut setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    for index in 0..20 {
        setup.conversation.add_user(format!(
            "child message {index}: {}",
            "important context ".repeat(20)
        ));
        setup.conversation.add_assistant(
            Some(format!(
                "child answer {index}: {}",
                "detailed response ".repeat(20)
            )),
            None,
            vec![],
        );
    }
    let before_messages = setup.conversation.messages.len();
    let response = ProviderResponse {
        steps: vec![ProviderStep::Error(ProviderError::new(
            ProviderErrorKind::ContextExceeded,
            "prompt_too_long",
        ))],
        assistant_content: None,
        assistant_reasoning: None,
        tool_calls: vec![],
        usage: None,
    };

    let decision = handle_child_agent_provider_error(
        &runtime_config,
        &mut setup,
        std::env::temp_dir().as_path(),
        &HookRunner::default(),
        &response,
    )
    .expect("provider-error handling should not fail")
    .expect("prompt-too-long should produce a decision");

    assert!(matches!(
        decision,
        ChildAgentProviderErrorDecision::RetryAfterCompaction
    ));
    assert!(setup.compaction_retry.has_prompt_too_long_retry());
    assert!(setup.conversation.messages.len() < before_messages);

    let decision = handle_child_agent_provider_error(
        &runtime_config,
        &mut setup,
        std::env::temp_dir().as_path(),
        &HookRunner::default(),
        &response,
    )
    .expect("provider-error handling should not fail")
    .expect("repeated prompt-too-long should fail");

    match decision {
        ChildAgentProviderErrorDecision::Fail(result) => {
            assert_eq!(result.status, RunStatus::Failed);
            assert_eq!(result.error.as_deref(), Some("prompt_too_long"));
        }
        ChildAgentProviderErrorDecision::RetryAfterCompaction => {
            panic!("repeated prompt-too-long should not retry")
        }
    }
}

#[test]
fn child_that_cannot_fit_a_reply_fails_without_sending_the_user_to_new() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mut runtime_config = config(None);
    // No window this small leaves room for a minimal reply, and a child's
    // opening request holds nothing compaction could remove.
    runtime_config.model_runtime.context_window = Some(1_000);
    let mut tracker = CostTracker::new(None);

    let result = run_child_agent_loop_with_tool_executor(
        &runtime_config,
        ChildAgentLoopContext {
            request: &request,
            cwd: std::env::temp_dir().as_path(),
            instructions: &instructions,
            memory: &memory,
            hooks: &HookRunner::default(),
            child_cost_tracker: &mut tracker,
            lease: None,
        },
        |_setup, _cancel, _tool_request| unreachable!("the child sends no request"),
    )
    .expect("child loop runner should return a result");

    assert_eq!(result.status, RunStatus::Failed);
    let error = result.error.expect("the child reports why it stopped");
    assert!(error.contains("sub-agent"), "{error}");
    assert!(!error.contains("/new"), "{error}");
}

#[test]
fn child_prompt_too_long_that_cannot_shrink_fails_without_sending_the_user_to_new() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let runtime_config = config(None);
    // Only the system prompt and the task: nothing compaction could remove.
    let mut setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    let response = ProviderResponse {
        steps: vec![ProviderStep::Error(ProviderError::new(
            ProviderErrorKind::ContextExceeded,
            "prompt_too_long",
        ))],
        assistant_content: None,
        assistant_reasoning: None,
        tool_calls: vec![],
        usage: None,
    };

    let decision = handle_child_agent_provider_error(
        &runtime_config,
        &mut setup,
        std::env::temp_dir().as_path(),
        &HookRunner::default(),
        &response,
    )
    .expect("provider-error handling should not fail")
    .expect("prompt-too-long should produce a decision");

    let ChildAgentProviderErrorDecision::Fail(result) = decision else {
        panic!("an unshrinkable child must not retry");
    };
    assert_eq!(result.status, RunStatus::Failed);
    let error = result.error.expect("the child reports why it stopped");
    assert!(error.starts_with("prompt_too_long"), "{error}");
    assert!(error.contains("sub-agent"), "{error}");
    assert!(!error.contains("/new"), "{error}");
}

#[test]
fn a_child_reply_at_the_output_limit_is_kept() {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = config(None);
    config.provider = ProviderKind::DeepSeek;
    config.api_key = Some("test-only".into());
    config.base_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut request = BufReader::new(&mut stream);
        let mut content_length = 0;
        loop {
            let mut line = String::new();
            assert_ne!(request.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some((key, value)) = line.split_once(':')
                && key.eq_ignore_ascii_case("content-length")
            {
                content_length = value.trim().parse().unwrap();
            }
        }
        request.read_exact(&mut vec![0; content_length]).unwrap();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        stream.write_all(br#"data: {"choices":[{"delta":{"content":"Child text","reasoning_content":"Child reasoning","tool_calls":[{"index":0,"id":"call_1","function":{"name":"task_list","arguments":"{"}}]},"finish_reason":null}]}

data: {"choices":[{"delta":{},"finish_reason":"length"}]}

data: [DONE]

"#).unwrap();
    });
    let cwd = tempfile::tempdir().unwrap();
    let request =
        ChildAgentRequest::new("inspect repo".into(), SubagentType::General, None, 2, false);
    let mut checkpoint = Vec::new();
    let observer = crate::child_agent_types::ChildAgentCheckpointObserver::new_with_tool_boundary(
        |observation| {
            checkpoint = observation.conversation.messages.clone();
            Ok(())
        },
        |_| panic!("an unfinished tool must not start"),
    );
    let result =
        crate::child_agent_loop_runner::run_child_agent_loop_with_tool_executor_checkpointed(
            &config,
            ChildAgentLoopContext {
                request: &request,
                cwd: cwd.path(),
                instructions: &ProjectInstructions::default(),
                memory: &MemoryBlock::default(),
                hooks: &HookRunner::default(),
                child_cost_tracker: &mut CostTracker::new(None),
                lease: None,
            },
            Some(&observer),
            |_, _, _| panic!("an unfinished tool must not execute"),
        )
        .unwrap();
    drop(observer);
    server.join().unwrap();
    assert_eq!(result.status, RunStatus::Failed);
    assert!(result.error.unwrap().contains("finish_reason=length"));
    assert!(matches!(checkpoint.last(), Some(Message::Assistant {
        content: Some(content), reasoning_content: Some(reasoning), tool_calls,
        cut_short: Some(deepanvil_core::conversation::CutShort::OutputLimit), ..
    }) if content == "Child text" && reasoning == "Child reasoning" && tool_calls.is_empty()));
}

#[test]
fn child_agent_provider_error_records_usage_before_failure() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let runtime_config = config(None);
    let mut setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    let response = ProviderResponse {
        steps: vec![ProviderStep::Error(ProviderError::other("quota exhausted"))],
        assistant_content: None,
        assistant_reasoning: None,
        tool_calls: vec![],
        usage: Some(Usage {
            input_tokens: 120,
            output_tokens: 30,
            cache_tokens: 10,
        }),
    };
    let mut tracker = CostTracker::new(None);

    let decision = crate::child_agent_loop_runner::handle_child_agent_provider_error_with_usage(
        &runtime_config,
        &mut setup,
        std::env::temp_dir().as_path(),
        &HookRunner::default(),
        &response,
        &mut tracker,
        None,
        None,
    )
    .expect("provider-error handling should not fail")
    .expect("provider error should produce a decision");

    assert!(matches!(
        decision,
        ChildAgentProviderErrorDecision::Fail(ChildAgentResult {
            status: RunStatus::Failed,
            ..
        })
    ));
    let totals = tracker.totals();
    assert_eq!(totals.input_tokens, 120);
    assert_eq!(totals.output_tokens, 30);
    assert_eq!(totals.cache_tokens, 10);
}

#[test]
fn fold_child_agent_provider_response_records_usage_and_terminal_assistant() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let runtime_config = config(None);
    let mut setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    let response = ProviderResponse {
        steps: vec![ProviderStep::MessageDelta("done".to_string())],
        assistant_content: Some("done".to_string()),
        assistant_reasoning: Some("reasoned".to_string()),
        tool_calls: vec![],
        usage: Some(Usage {
            input_tokens: 120,
            output_tokens: 30,
            cache_tokens: 10,
        }),
    };
    let mut tracker = CostTracker::new(Some(deepanvil_core::model::PRO_MODEL));

    let decision = crate::child_agent_loop_runner::handle_child_agent_provider_error_with_usage(
        &runtime_config,
        &mut setup,
        std::env::temp_dir().as_path(),
        &HookRunner::default(),
        &response,
        &mut tracker,
        None,
        None,
    )
    .expect("provider-error handling should not fail");
    assert!(decision.is_none());
    let fold = fold_child_agent_provider_response(&mut setup, &response, &mut tracker);

    match fold {
        ChildAgentProviderResponseFold::Complete(result) => {
            assert_eq!(result.status, RunStatus::Success);
            assert_eq!(result.final_message.as_deref(), Some("done"));
        }
        ChildAgentProviderResponseFold::ContinueToTools => {
            panic!("terminal response should complete child run")
        }
    }
    let totals = tracker.totals();
    assert_eq!(totals.input_tokens, 120);
    assert_eq!(totals.output_tokens, 30);
    assert_eq!(totals.cache_tokens, 10);
    assert!(matches!(
        setup.conversation.messages.last(),
        Some(Message::Assistant {
            content: Some(content),
            reasoning_content: Some(reasoning),
            tool_calls,
            ..
        }) if content == "done" && reasoning == "reasoned" && tool_calls.is_empty()
    ));
}

#[test]
fn fold_child_agent_provider_response_records_assistant_before_tools() {
    let request = ChildAgentRequest::new(
        "inspect repo".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let runtime_config = config(None);
    let mut setup = prepare_child_agent_loop(
        &runtime_config,
        &request,
        std::env::temp_dir().as_path(),
        &instructions,
        &memory,
    );
    let response = ProviderResponse {
        steps: vec![],
        assistant_content: Some("I need a tool".to_string()),
        assistant_reasoning: None,
        tool_calls: vec![RawToolCall {
            id: "tool-1".to_string(),
            function_name: "bash".to_string(),
            arguments: "{\"command\":\"echo hi\"}".to_string(),
        }],
        usage: None,
    };
    let mut tracker = CostTracker::new(None);

    let fold = fold_child_agent_provider_response(&mut setup, &response, &mut tracker);

    assert!(matches!(
        fold,
        ChildAgentProviderResponseFold::ContinueToTools
    ));
    assert!(matches!(
        setup.conversation.messages.last(),
        Some(Message::Assistant {
            content: Some(content),
            tool_calls,
            ..
        }) if content == "I need a tool" && tool_calls.len() == 1
    ));
}

#[test]
fn child_agent_tool_requests_extracts_only_provider_tool_calls() {
    let first = ToolRequest {
        id: "tool-1".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("echo one".to_string()),
        raw_arguments: None,
    };
    let second = ToolRequest {
        id: "tool-2".to_string(),
        name: ToolName::ReadFile,
        action: ActionKind::Read,
        target: Some("Cargo.toml".to_string()),
        raw_arguments: None,
    };
    let response = ProviderResponse {
        steps: vec![
            ProviderStep::MessageDelta("before".to_string()),
            ProviderStep::ToolCall(first.clone()),
            ProviderStep::Error(ProviderError::other("ignored here")),
            ProviderStep::ToolCall(second.clone()),
        ],
        assistant_content: Some("tool please".to_string()),
        assistant_reasoning: None,
        tool_calls: vec![],
        usage: None,
    };

    let requests = child_agent_tool_requests(&response);

    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].id, first.id);
    assert_eq!(requests[1].id, second.id);
}

#[test]
fn run_child_agent_loop_with_tool_executor_runs_tools_until_provider_completes() {
    let request = ChildAgentRequest::new(
        "bash echo child".to_string(),
        SubagentType::General,
        None,
        2,
        false,
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let runtime_config = config(None);
    let mut tracker = CostTracker::new(None);
    let mut tool_count = 0;

    let result = run_child_agent_loop_with_tool_executor(
        &runtime_config,
        ChildAgentLoopContext {
            request: &request,
            cwd: std::env::temp_dir().as_path(),
            instructions: &instructions,
            memory: &memory,
            hooks: &HookRunner::default(),
            child_cost_tracker: &mut tracker,
            lease: None,
        },
        |_setup, _cancel, tool_request| {
            tool_count += 1;
            assert_eq!(tool_request.name, ToolName::Bash);
            assert_eq!(tool_request.target.as_deref(), Some("echo child"));
            ChildAgentToolExecution {
                should_stop: false,
                result: ToolResult::completed(tool_request, "child tool ran".to_string(), false),
                child_cost: None,
            }
        },
    )
    .expect("child loop runner should complete");

    assert_eq!(result.status, RunStatus::Success);
    assert_eq!(
        result.final_message.as_deref(),
        Some("Mock completed after tool execution.")
    );
    assert_eq!(tool_count, 1);
    let budget_usage = result
        .budget_usage
        .expect("child loop returns an exact budget receipt");
    assert_eq!(budget_usage.turns, 2);
    assert_eq!(budget_usage.tool_calls, 1);
}

#[test]
fn child_compaction_allows_the_last_admitted_turn_in_both_loops() {
    use crate::budget_controller::BudgetController;
    use deepanvil_core::budget::BudgetSpec;

    for observed in [false, true] {
        let config = config(None);
        let request =
            ChildAgentRequest::new("mock_usage".into(), SubagentType::General, None, 2, false);
        let mut lease = BudgetController::new(BudgetSpec::default())
            .child_lease(BudgetSpec {
                max_turns: Some(1),
                ..Default::default()
            })
            .unwrap();
        let mut tracker = CostTracker::new(None);
        let cwd = std::env::temp_dir();
        let instructions = ProjectInstructions::default();
        let memory = MemoryBlock::default();
        let hooks = HookRunner::default();
        let context = ChildAgentLoopContext {
            request: &request,
            cwd: &cwd,
            instructions: &instructions,
            memory: &memory,
            hooks: &hooks,
            child_cost_tracker: &mut tracker,
            lease: Some(&mut lease),
        };
        let result = if observed {
            run_child_agent_loop_with_tool_executor_observed(
                &config,
                context,
                None,
                |_, _, _| unreachable!(),
            )
        } else {
            run_child_agent_loop_with_tool_executor(&config, context, |_, _, _| unreachable!())
        }
        .unwrap();
        assert_eq!(result.status, RunStatus::Success, "{:?}", result.error);
        assert_eq!(tracker.totals().input_tokens, 120);
        assert!(lease.admit_turn().is_err());
    }
}

fn run_child_compaction_fixture(
    retry: bool,
    expire: bool,
) -> (io::Result<ChildAgentResult>, usize, u64, u64) {
    use crate::budget_controller::{BudgetClock, BudgetController};
    use deepanvil_core::budget::BudgetSpec;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    const LEASE_LIMIT_MS: u64 = 1_000;
    let clock = expire.then(BudgetClock::new);
    let server_clock = clock.clone();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
