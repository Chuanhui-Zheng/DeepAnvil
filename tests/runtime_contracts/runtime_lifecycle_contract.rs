use deepanvil_approval::ApprovalPolicy;
use deepanvil_core::approval_rules::PermissionRules;
use deepanvil_core::approval_types::{ActionKind, ApprovalDecision, ApprovalMode, ApprovalRequest};
use deepanvil_core::config::{
    ActivePermissionProfile, HistoryMode, ModelRuntimeConfig, OutputFormat,
    PermissionProfileNetworkAccess, ProviderKind, RunConfig, ThemeName, ToolConfig, WorkflowConfig,
};
use deepanvil_core::conversation::Conversation;
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::hook_types::{HookConfig, HookEvent};
use deepanvil_core::model::{FLASH_MODEL, ModelSelection, PRO_MODEL};
use deepanvil_core::provider_types::{ProviderStep, Usage};
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::subagent_types::SubagentType;
use deepanvil_core::task_types::{TaskStatus, TaskType};
use deepanvil_core::thread_identity::TurnId;
use deepanvil_core::tool_types::{ToolName, ToolRequest, ToolResult};
use deepanvil_mcp::McpRegistry;
use deepanvil_provider::ProviderConfig;
use deepanvil_runtime::cost::CostTracker;
use deepanvil_runtime::hooks::HookRunner;
use deepanvil_runtime::lifecycle::{
    RuntimeApprovalDecision, RuntimeApprovalHandler, RuntimeInteractionToolDispatch,
    RuntimePermissionRequest, RuntimePermissionRequestHandler, RuntimePermissionResponse,
    RuntimeSessionLifecycle, RuntimeSpecialToolDispatch, RuntimeTaskActor, RuntimeTaskKind,
    RuntimeTaskStatus, RuntimeToolActorContext, RuntimeTurnRunner, RuntimeUserInputAnswer,
    RuntimeUserInputHandler, RuntimeUserInputRequest, RuntimeUserInputResponse,
    RuntimeWorkflowDraftRequest, RuntimeWorkflowIpc, TurnPermissionOverlay,
};
use deepanvil_runtime::protocol::{
    PermissionGrantScope, PermissionResponseDecision, RequestFileSystemPermissions,
    RequestNetworkPermissions, RequestPermissionProfile,
};
use deepanvil_runtime::runtime_permission::RuntimePermissionContext;
use deepanvil_runtime::tasks::TaskRegistry;
use serde_json::Value;
use tempfile::tempdir;

fn hook_test_cwd() -> String {
    std::env::temp_dir().display().to_string()
}

use crate::sandbox_test_parent::sandbox_test_parent;

fn danger_full_access_config() -> RunConfig {
    let mut config = test_run_config();
    config.active_permission_profile = Some(ActivePermissionProfile {
        id: "danger-full-access".to_string(),
        extends: None,
    });
    config
}

fn host_long_running_command() -> &'static str {
    match deepanvil_platform::shell::ShellResolver::for_current_host()
        .resolve_from_environment()
        .expect("resolve host shell")
        .kind()
    {
        deepanvil_platform::shell::ShellKind::Posix | deepanvil_platform::shell::ShellKind::GitBash => {
            "sleep 5"
        }
        deepanvil_platform::shell::ShellKind::PowerShell(_) => "Start-Sleep -Seconds 5",
        deepanvil_platform::shell::ShellKind::Cmd => "ping 127.0.0.1 -n 6 > nul",
    }
}

fn host_delayed_output_command() -> &'static str {
    match deepanvil_platform::shell::ShellResolver::for_current_host()
        .resolve_from_environment()
        .expect("resolve host shell")
        .kind()
    {
        deepanvil_platform::shell::ShellKind::Posix | deepanvil_platform::shell::ShellKind::GitBash => {
            "sleep 2; printf default-yield-completed"
        }
        deepanvil_platform::shell::ShellKind::PowerShell(_) => {
            "Start-Sleep -Seconds 2; Write-Host -NoNewline default-yield-completed"
        }
        deepanvil_platform::shell::ShellKind::Cmd => {
            "ping 127.0.0.1 -n 3 > nul && echo default-yield-completed"
        }
    }
}

fn execute_bash_for_yield_test(
    id: &str,
    command: &str,
    terminal: Option<&str>,
    yield_time_ms: Option<u64>,
) -> ToolResult {
    let config = danger_full_access_config();
    let mut context = RuntimeToolActorContext::new(id);
    let task_registry = TaskRegistry::new(id.to_string());
    let mut arguments = serde_json::json!({
        "command": command,
        "timeout_ms": 15_000,
    });
    if let Some(terminal) = terminal {
        arguments["terminal"] = serde_json::json!(terminal);
    }
    if let Some(yield_time_ms) = yield_time_ms {
        arguments["yield_time_ms"] = serde_json::json!(yield_time_ms);
    }
    let request = ToolRequest {
        id: id.to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some(command.to_string()),
        raw_arguments: Some(arguments.to_string()),
    };

    context.execute_normal_tool_with_roots_and_cancel(
        &config,
        &request,
        std::env::current_dir().expect("cwd").as_path(),
        &[],
        &McpRegistry::default(),
        &[],
        ToolConfig::default().output_truncation,
        ToolConfig::default().shell_timeout_secs,
        Some(&task_registry),
        None,
        None,
    )
}

#[test]
fn reported_session_triggers_soft_compaction() {
    // Exact JSONL bytes reproduce the released session incident contract.
    let fixture = include_str!("../fixtures/session_stuck_2026_07_08.min.jsonl");
    let records = fixture
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("fixture jsonl line"))
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0]["type"], "session.usage");
    assert_eq!(records[1]["type"], "conversation.message");
    assert_eq!(records[2]["type"], "conversation.message");

    let read_arguments = records[1]["message"]["tool_calls"][0]["arguments"]
        .as_str()
        .expect("read_file arguments");
    let read_args: Value = serde_json::from_str(read_arguments).expect("read args json");
    assert_eq!(read_args["path"], "lib/meta.ts");
    assert_eq!(read_args["offset"], 175);
    assert_eq!(read_args["limit"], 70);

    let cwd = tempdir().expect("temp workspace");
    std::fs::create_dir_all(cwd.path().join("lib")).expect("create lib dir");
    let contents = (1..=250)
        .map(|line| format!("line {line}"))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(cwd.path().join("lib/meta.ts"), contents).expect("write synthetic file");
    let read_request = ToolRequest {
        id: "call_read".to_string(),
        name: ToolName::ReadFile,
        action: ActionKind::Read,
        target: Some("lib/meta.ts".to_string()),
        raw_arguments: Some(read_arguments.to_string()),
    };

    let read_result =
        deepanvil_tools::read_file::execute(&read_request, &cwd.path().canonicalize().unwrap(), 100_000);
    let read_output = read_result.output.as_deref().expect("read output");
    let read_lines = read_output.lines().collect::<Vec<_>>();
    assert_eq!(read_lines.len(), 70);
    assert_eq!(read_lines[0], "175: line 175");
    assert_eq!(read_lines[69], "244: line 244");

    let mut with_reasoning = Conversation::new();
    with_reasoning.add_user("first".to_string());
    with_reasoning.add_assistant(
        Some("done".to_string()),
        Some("private reasoning ".repeat(20_000)),
        vec![],
    );
    with_reasoning.add_user("next".to_string());
    let mut without_reasoning = Conversation::new();
    without_reasoning.add_user("first".to_string());
    without_reasoning.add_assistant(Some("done".to_string()), None, vec![]);
    without_reasoning.add_user("next".to_string());
    assert_eq!(
        deepanvil_provider::context::conversation_tokens(&with_reasoning),
        deepanvil_provider::context::conversation_tokens(&without_reasoning)
    );

    let runtime = ModelRuntimeConfig {
        context_window: Some(1_000_000),
        auto_compact_token_limit: None,
        soft_compact_token_limit: Some(96_000),
        max_output_tokens: None,
    };
    let context_config = deepanvil_provider::context::ContextConfig::for_model_with_runtime(
        Some(PRO_MODEL),
        &runtime,
        deepanvil_core::config::ReasoningEffort::default(),
    );
    let pressure = deepanvil_provider::context::context_pressure_for_tokens(120_000, &context_config);
    assert_eq!(pressure.soft_limit, 96_000);
    // Hard ceiling = 1_000_000 * 0.90 - 131_072 = 768_928: the default (max)
    // reasoning effort now reserves 131,072 reply tokens off the input
    // budget, instead of the old fixed 4,096; the soft line above is an
    // explicit absolute override.
    assert_eq!(pressure.effective_limit, 768_928);
    assert!(pressure.should_soft_compact);
    assert!(!pressure.should_hard_compact);
}

#[test]
fn session_lifecycle_assigns_agent_task_and_monotonic_turns() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-test");
    let task = lifecycle.start_task(RuntimeTaskKind::Agent);

    assert_eq!(task.id(), "run-test:task-1");
    assert_eq!(task.kind(), RuntimeTaskKind::Agent);
    assert_eq!(task.status(), RuntimeTaskStatus::Running);

    let first = lifecycle.next_turn();
    let second = lifecycle.next_turn();

    assert_eq!(first.number(), 1);
    assert_eq!(second.number(), 2);
    assert_eq!(lifecycle.active_task().unwrap().current_turn(), 2);
}

#[test]
fn turn_started_event_carries_task_lifecycle_payload() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-test");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let turn = lifecycle.next_turn();
    let task = lifecycle.active_task().unwrap();
    let mut events = EventFactory::new(lifecycle.run_id().to_string());
    let turn_id = TurnId::new();

    let event = turn.started_event(&mut events, &turn_id, Some("hello"), task);

    assert_eq!(event.payload["turn_id"], turn_id.as_str());
    assert_eq!(event.payload["turn"], 1);
    assert_eq!(event.payload["prompt"], "hello");
    assert_eq!(event.payload["task"]["task_id"], "run-test:task-1");
    assert_eq!(event.payload["task"]["kind"], "agent");
    assert_eq!(event.payload["task"]["status"], "running");
}

#[test]
fn turn_runner_advances_lifecycle_and_builds_started_event() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-test");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut events = EventFactory::new(lifecycle.run_id().to_string());
    let mut runner = RuntimeTurnRunner::new(&mut lifecycle);
    let turn_id = TurnId::new();

    let started = runner.start_turn(&mut events, &turn_id, Some("hello"));

    assert_eq!(started.turn(), 1);
    assert_eq!(started.event.payload["turn_id"], turn_id.as_str());
    assert_eq!(started.event.payload["turn"], 1);
    assert_eq!(started.event.payload["prompt"], "hello");
    assert_eq!(started.event.payload["task"]["kind"], "agent");
    assert_eq!(started.event.payload["task"]["status"], "running");
    assert_eq!(started.event.payload["task"]["turn"], 1);
}

#[test]
fn turn_runner_advances_lifecycle_without_emitting_event() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-test");
    lifecycle.start_task(RuntimeTaskKind::Subagent);
    let mut runner = RuntimeTurnRunner::new(&mut lifecycle);

    let advanced = runner.advance_turn();

    assert_eq!(advanced.turn(), 1);
    let task = advanced.task().expect("task snapshot");
    assert_eq!(task.kind(), RuntimeTaskKind::Subagent);
    assert_eq!(task.current_turn(), 1);
}

#[test]
fn finish_task_maps_run_status_to_lifecycle_status() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-test");
    lifecycle.start_task(RuntimeTaskKind::Agent);

    let task = lifecycle.finish_task(RunStatus::Failed).unwrap();

    assert_eq!(task.status(), RuntimeTaskStatus::Failed);
    assert_eq!(task.payload()["status"], "failed");
}

#[test]
fn shell_task_snapshot_serializes_lifecycle_payload() {
    let task = deepanvil_runtime::lifecycle::RuntimeTaskLifecycle::new_snapshot(
        "shell-call-1:task-1",
        RuntimeTaskKind::Shell,
        RuntimeTaskStatus::Succeeded,
        1,
    );

    assert_eq!(task.payload()["task_id"], "shell-call-1:task-1");
    assert_eq!(task.payload()["kind"], "shell");
    assert_eq!(task.payload()["status"], "succeeded");
    assert_eq!(task.payload()["turn"], 1);
}

#[test]
fn task_actor_starts_turns_without_implicit_ceiling() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let mut events = EventFactory::new("run-actor".to_string());
    let turn_id = TurnId::new();

    // The hidden 128-turn ceiling is gone: an unbounded actor admits turns
    // far beyond the legacy limit; explicit limits live in BudgetController.
    for turn in 1..=150 {
        let started = actor
            .start_turn(&mut events, &turn_id, Some("hello"), true)
            .expect("unlimited turns start");
        assert_eq!(started.turn(), turn);
    }
    let started = actor
        .start_turn(&mut events, &turn_id, Some("hello"), true)
        .expect("151st turn starts");
    let event = started.event().expect("emitted event");
    assert_eq!(event.payload["turn"], 151);
    assert_eq!(event.payload["task"]["task_id"], "run-actor:task-1");
    assert_eq!(event.payload["task"]["kind"], "agent");
}

#[test]
fn task_actor_starts_turn_from_existing_lifecycle_state() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    lifecycle.next_turn();
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let mut events = EventFactory::new("run-actor".to_string());
    let turn_id = TurnId::new();

    let started = actor
        .start_turn(&mut events, &turn_id, Some("second turn"), true)
        .expect("turn starts regardless of prior lifecycle state");

    assert_eq!(started.turn(), 2);
    assert_eq!(actor.active_task().expect("task").current_turn(), 2);
}

#[test]
fn task_actor_advances_turn_without_emitting_event() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let mut events = EventFactory::new("run-actor".to_string());
    let turn_id = TurnId::new();

    let first = actor
        .start_turn(&mut events, &turn_id, Some("hello"), false)
        .expect("first turn");

    assert_eq!(first.turn(), 1);
    assert!(first.event().is_none());
    assert_eq!(actor.active_task().expect("task").payload()["turn"], 1);
}

#[test]
fn task_actor_routes_model_turn_and_updates_cost_model() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    // Seeded with a different model than the auto route resolves to, so the
    // assertion below actually proves route_model_turn overrides the
    // tracker's pricing rather than merely leaving it unchanged.
    let mut cost_tracker = CostTracker::new(Some(PRO_MODEL))
        .with_clock(deepanvil_runtime::pricing::rates::off_peak_instant);
    let provider_config = ProviderConfig {
        api_key: None,
        base_url: None,
        model: None,
        reasoning_effort: deepanvil_core::config::ReasoningEffort::Max,
        tools_override: None,
        mcp_registry: None,
        external_tools: Vec::new(),
        max_output_tokens: None,
    };

    let routed = actor.route_model_turn(
        &ModelSelection::from_unchecked(Some("auto".to_string())),
        &SubagentType::General,
        None,
        false,
        &provider_config,
        &mut cost_tracker,
    );

    assert_eq!(routed.decision.actual_model, FLASH_MODEL);
    assert_eq!(routed.provider_config.model.as_deref(), Some(FLASH_MODEL));
    let totals = cost_tracker.add_usage(Usage {
        input_tokens: 100,
        output_tokens: 50,
        cache_tokens: 0,
    });
    let expected_flash_cost = (100.0 * 0.15 + 50.0 * 0.6) / 1_000_000.0;
    assert!((totals.estimated_cost_usd - expected_flash_cost).abs() < 1e-12);
}

#[test]
fn task_actor_records_usage_and_reports_budget_exhaustion() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let mut cost_tracker = CostTracker::new(Some(PRO_MODEL));

    let exhausted = actor
        .record_usage(
            Usage {
                input_tokens: 1_000_000,
                output_tokens: 1_000_000,
                cache_tokens: 0,
            },
            &mut cost_tracker,
            Some(1),
        )
        .expect_err("budget exhausted");

    assert_eq!(exhausted.status, RunStatus::Failed);
    assert!(exhausted.message.contains("budget stopped"));
    assert_eq!(cost_tracker.totals().total_tokens(), 2_000_000);
}

#[test]
fn task_actor_runs_pre_model_hook_and_returns_injected_context() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let hooks = HookRunner::new(vec![HookConfig {
        event: HookEvent::PreModelCall,
        command: "printf '%s' '{\"action\":\"inject\",\"context\":\"actor hook context\"}'"
            .to_string(),
        tool: None,
    }]);

    let outcome = actor
        .run_pre_model_hook(&hooks, &hook_test_cwd())
        .expect("pre model hook");

    assert_eq!(outcome.injected_context, vec!["actor hook context"]);
}

#[test]
fn task_actor_formats_post_model_hook_failure_as_warning() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let hooks = HookRunner::new(vec![HookConfig {
        event: HookEvent::PostModelCall,
        command: "exit 7".to_string(),
        tool: None,
    }]);

    let warning = actor
        .run_post_model_hook(
            &hooks,
            &hook_test_cwd(),
            Some(&Usage {
                input_tokens: 1,
                output_tokens: 2,
                cache_tokens: 0,
            }),
        )
        .expect("post model warning");

    assert!(warning.contains("post_model_call hook failed"));
}

#[test]
fn task_actor_calls_streaming_provider_and_forwards_model_deltas() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let provider_config = ProviderConfig {
        api_key: None,
        base_url: None,
        model: None,
        reasoning_effort: deepanvil_core::config::ReasoningEffort::Max,
        tools_override: None,
        mcp_registry: None,
        external_tools: Vec::new(),
        max_output_tokens: None,
    };
    let mut conversation = Conversation::new();
    conversation.add_user("mock_usage".to_string());
    let cancel = deepanvil_core::cancel::CancelToken::new();
    let mut streamed = Vec::new();

    let response = actor.call_streaming_provider(
        ProviderKind::Mock,
        &conversation,
        &provider_config,
        &cancel,
        &mut |step| match step {
            ProviderStep::ReasoningDelta(text) | ProviderStep::MessageDelta(text) => {
                streamed.push(text.clone())
            }
            _ => {}
        },
    );

    assert_eq!(
        streamed,
        vec![
            "Mock runtime is preserving the DeepSeek reasoning channel.".to_string(),
            "Mock runtime completed with usage accounting.".to_string(),
        ]
    );
    assert_eq!(
        response.assistant_content.as_deref(),
        Some("Mock runtime completed with usage accounting.")
    );
    let usage = response.usage.expect("usage");
    assert_eq!(
        usage.input_tokens + usage.output_tokens + usage.cache_tokens,
        160
    );
}

#[test]
fn task_actor_builds_shell_tool_events_with_task_lifecycle() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let mut events = EventFactory::new("run-actor".to_string());
    let request = ToolRequest {
        id: "tool-1".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("printf hi".to_string()),
        raw_arguments: None,
    };

    let requested = actor.tool_call_requested_event(&mut events, &request);

    assert_eq!(requested.payload["task"]["task_id"], "shell-tool-1:task-1");
    assert_eq!(requested.payload["task"]["kind"], "shell");
    assert_eq!(requested.payload["task"]["status"], "running");
    assert_eq!(requested.payload["task"]["turn"], 1);

    let result = ToolResult::completed(&request, "hi".to_string(), false);
    let completed = actor.tool_call_completed_event(&mut events, &request, &result);

    assert_eq!(completed.payload["task"]["task_id"], "shell-tool-1:task-1");
    assert_eq!(completed.payload["task"]["kind"], "shell");
    assert_eq!(completed.payload["task"]["status"], "succeeded");
    assert_eq!(completed.payload["task"]["turn"], 1);
}

#[test]
fn task_actor_runs_pre_tool_hook_and_formats_blocked_result() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let request = ToolRequest {
        id: "tool-1".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("printf hi".to_string()),
        raw_arguments: None,
    };
    let hooks = HookRunner::new(vec![HookConfig {
        event: HookEvent::PreToolUse,
        command: "printf '%s' '{\"action\":\"deny\",\"reason\":\"blocked by actor\"}'".to_string(),
        tool: None,
    }]);

    let blocked = actor
        .run_pre_tool_hook(&hooks, &hook_test_cwd(), &request)
        .expect_err("blocked result");

    assert_eq!(blocked.status, deepanvil_core::tool_types::ToolStatus::Failed);
    assert_eq!(
        blocked.error.as_deref(),
        Some("pre_tool_use hook blocked tool: blocked by actor")
    );
}

#[test]
fn task_actor_formats_post_tool_hook_failure_as_warning() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let request = ToolRequest {
        id: "tool-1".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("printf hi".to_string()),
        raw_arguments: None,
    };
    let result = ToolResult::completed(&request, "hi".to_string(), false);
    let hooks = HookRunner::new(vec![HookConfig {
        event: HookEvent::PostToolUse,
        command: "exit 9".to_string(),
        tool: None,
    }]);

    let warning = actor
        .run_post_tool_hook(&hooks, &hook_test_cwd(), &request, &result)
        .expect("post tool warning");

    assert!(warning.contains("post_tool_use hook failed"));
}

#[test]
fn task_actor_resolves_required_tool_approval_as_allowed() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let request = ToolRequest {
        id: "tool-1".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("printf hi".to_string()),
        raw_arguments: None,
    };
    let approval = deepanvil_core::approval_types::ApprovalRequest {
        id: "approval-tool-1".to_string(),
        action: ActionKind::Shell,
        description: "bash requested shell".to_string(),
        tool: Some("bash".to_string()),
        target: Some("printf hi".to_string()),
        preview: None,
    };

    let decision = actor.resolve_tool_approval(
        &ApprovalPolicy::new(ApprovalMode::FullAuto),
        Some(approval),
        &request,
    );

    match decision {
        RuntimeApprovalDecision::Allowed(resolution) => {
            assert_eq!(
                resolution.decision,
                deepanvil_core::approval_types::ApprovalDecision::Allow
            );
            assert_eq!(resolution.reason, "full-auto permits shell");
        }
        other => panic!("expected allowed approval decision, got {other:?}"),
    }
}

#[test]
fn task_actor_resolves_denied_tool_approval_with_denied_result() {
    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let request = ToolRequest {
        id: "tool-1".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("printf hi".to_string()),
        raw_arguments: None,
    };
    let approval = deepanvil_core::approval_types::ApprovalRequest {
        id: "approval-tool-1".to_string(),
        action: ActionKind::Shell,
        description: "bash requested shell".to_string(),
        tool: Some("bash".to_string()),
        target: Some("printf hi".to_string()),
        preview: None,
    };

    let decision = actor.resolve_tool_approval(
        &ApprovalPolicy::new(ApprovalMode::Plan),
        Some(approval),
        &request,
    );

    match decision {
        RuntimeApprovalDecision::Denied { resolution, result } => {
            assert_eq!(
                resolution.decision,
                deepanvil_core::approval_types::ApprovalDecision::Deny
            );
            assert_eq!(resolution.reason, "plan denies shell");
            assert_eq!(result.status, deepanvil_core::tool_types::ToolStatus::Denied);
            assert_eq!(result.error.as_deref(), Some("plan denies shell"));
        }
        other => panic!("expected denied approval decision, got {other:?}"),
    }
}

#[test]
fn task_actor_routes_interactive_approval_through_handler() {
    struct DenyHandler;

    impl RuntimeApprovalHandler for DenyHandler {
        fn resolve_interactive(
            &self,
            approval: &ApprovalRequest,
            _request: &ToolRequest,
        ) -> std::io::Result<deepanvil_core::approval_types::ApprovalResolution> {
            Ok(deepanvil_core::approval_types::ApprovalResolution {
                id: approval.id.clone(),
                decision: ApprovalDecision::Deny,
                reason: "handler denied".to_string(),
            })
        }
    }

    let mut lifecycle = RuntimeSessionLifecycle::new("run-actor");
    lifecycle.start_task(RuntimeTaskKind::Agent);
    let mut actor = RuntimeTaskActor::new(&mut lifecycle);
    let request = ToolRequest {
        id: "tool-1".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("printf hi".to_string()),
        raw_arguments: None,
    };
    let approval = ApprovalRequest {
        id: "approval-tool-1".to_string(),
        action: ActionKind::Shell,
        description: "bash requested shell".to_string(),
        tool: Some("bash".to_string()),
        target: Some("printf hi".to_string()),
        preview: None,
    };

    let resolution = actor
        .resolve_interactive_tool_approval(&DenyHandler, &approval, &request)
        .expect("interactive approval resolution");

    assert_eq!(resolution.id, "approval-tool-1");
    assert_eq!(resolution.decision, ApprovalDecision::Deny);
    assert_eq!(resolution.reason, "handler denied");
}

#[test]
fn tool_actor_context_routes_canonical_user_question_through_handler() {
    struct AnswerHandler;

    impl RuntimeUserInputHandler for AnswerHandler {
        fn request_user_input(
            &self,
            request: &RuntimeUserInputRequest,
        ) -> std::io::Result<Option<RuntimeUserInputResponse>> {
            assert_eq!(request.id, "ask");
            assert_eq!(request.questions[0].header, "Confirm");
            assert_eq!(request.questions[0].question, "Continue?");
            assert_eq!(request.questions[0].options[0].label, "yes");
            Ok(Some(RuntimeUserInputResponse::Submitted {
                answers: vec![RuntimeUserInputAnswer {
                    question_id: request.questions[0].id.clone(),
                    answers: vec!["yes".to_string()],
                }],
            }))
        }
    }

    let mut context = RuntimeToolActorContext::new("run-tools");
    let request = ToolRequest {
        id: "ask".to_string(),
        name: ToolName::AskUserQuestion,
        action: ActionKind::Read,
        target: None,
        raw_arguments: Some(
            r#"{"questions":[{"header":"Confirm","question":"Continue?","options":[{"label":"yes","description":"Continue"},{"label":"no","description":"Stop"}]}]}"#
                .to_string(),
        ),
    };

    let result = context
        .execute_user_input_tool(&request, &AnswerHandler)
        .expect("user input result");

    assert_eq!(result.status, deepanvil_core::tool_types::ToolStatus::Completed);
    assert_eq!(
        result.output.as_deref(),
        Some(r#"{"answers":{"Continue?":"yes"}}"#)
    );
}

#[test]
fn tool_actor_context_cancelled_user_input_returns_cancelled_result() {
    struct CancelHandler;

    impl RuntimeUserInputHandler for CancelHandler {
        fn request_user_input(
            &self,
            request: &RuntimeUserInputRequest,
        ) -> std::io::Result<Option<RuntimeUserInputResponse>> {
            assert_eq!(request.id, "ask");
            Ok(None)
        }
    }

    let mut context = RuntimeToolActorContext::new("run-tools");
    let request = ToolRequest {
        id: "ask".to_string(),
        name: ToolName::AskUserQuestion,
        action: ActionKind::Read,
        target: None,
        raw_arguments: Some(
            r#"{"questions":[{"header":"Confirm","question":"Continue?","options":[{"label":"yes","description":"Continue"},{"label":"no","description":"Stop"}]}]}"#
                .to_string(),
        ),
    };

    let result = context
        .execute_user_input_tool(&request, &CancelHandler)
        .expect("user input result");

    assert_eq!(result.status, deepanvil_core::tool_types::ToolStatus::Cancelled);
    assert_eq!(
        result.kind,
        deepanvil_core::tool_types::ToolResultKind::Cancelled
    );
    assert_eq!(
        result.error.as_deref(),
        Some("user question request cancelled")
    );
}

#[test]
fn tool_actor_context_maps_invalid_ask_user_question_to_invalid_input_result() {
    struct UnexpectedHandler;
