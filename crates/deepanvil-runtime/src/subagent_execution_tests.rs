use std::io;
use std::process::Command;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use crate::agent_child::{ChildAgentRequest, ChildAgentResult, ChildAgentRuntime};
use crate::cost::CostTracker;
use crate::hooks::HookRunner;
use crate::instructions::ProjectInstructions;
use crate::memory::MemoryBlock;
use crate::tasks::TaskRegistry;
use deepanvil_core::approval_types::ActionKind;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{OutputFormat, ProviderKind, RunConfig};
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::hook_types::{HookConfig, HookEvent};
use deepanvil_core::model::ModelSelection;
use deepanvil_core::provider_types::Usage;
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::tool_types;
use deepanvil_mcp::McpRegistry;

use crate::agent_continuation::ContinuationStatus;
use crate::child_agent_types::{
    SubagentActivityEvent, SubagentActivityOwner, SubagentActivityPayload,
    SubagentActivityReceipt,
};
use crate::protocol::{
    PermissionGrantScope, PermissionResponseDecision, RequestPermissionProfile,
};
use crate::runtime_permission::{
    RuntimePermissionContext, RuntimePermissionRequest, RuntimePermissionRequestHandler,
    RuntimePermissionResponse,
};
use crate::runtime_surface::{
    RuntimeSubagentActivityIngress, Sha256Digest, SurfaceTaskId, TaskRevision,
};
use crate::surface::SurfacePermissionOrigin;
use crate::tool_turn::ToolTurnOutcome;

fn platform_hook_script(unix: &str, windows: &str) -> String {
    if cfg!(windows) {
        windows.to_string()
    } else {
        unix.to_string()
    }
}

fn platform_test_deadline(unix_secs: u64, windows_secs: u64) -> Duration {
    Duration::from_secs(if cfg!(windows) {
        windows_secs
    } else {
        unix_secs
    })
}

/// A config whose threads work in `cwd`, as a parent's children do in
/// production, not in the test process's directory, whose `.deepanvil` can
/// hold anything a developer left there.
fn config_in(cwd: &std::path::Path, subagents: SubagentConfig) -> RunConfig {
    RunConfig {
        cwd: Some(cwd.to_path_buf()),
        ..config(subagents)
    }
}

fn config(subagents: SubagentConfig) -> RunConfig {
    RunConfig {
        app_version: "0.0.0-test".to_string(),
        prompt: String::new(),
        cwd: None,
        output_format: OutputFormat::Text,
        approval_mode: deepanvil_core::approval_types::ApprovalMode::Suggest,
        startup_approval_mode: None,
        execution_profile: deepanvil_core::capability::ExecutionProfile::Workspace,
        provider: ProviderKind::Mock,
        verifier: None,
        model: ModelSelection::parse(None).unwrap(),
        model_runtime: Default::default(),
        reasoning_effort: deepanvil_core::config::ReasoningEffort::Max,
        api_key: None,
        base_url: None,
        history_mode: deepanvil_core::config::HistoryMode::Disabled,
        show_session_picker: false,
        active_permission_profile: None,
        permission_profiles: Default::default(),
        runtime_workspace_roots: None,
        permission_rules: Default::default(),
        additional_working_directories: Vec::new(),
        budget: deepanvil_core::config::BudgetConfig::default(),
        mcp_servers: Vec::new(),
        mcp_credentials_path: None,
        external_tools: Vec::new(),
        hooks: Vec::new(),
        subagents,
        computer_use: deepanvil_core::config::ComputerUseConfig::default(),
        alarms: Default::default(),
        tools: Default::default(),
        workflows: Default::default(),
        theme: deepanvil_core::config::ThemeName::Dark,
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

fn subagent_request(id: &str) -> tool_types::ToolRequest {
    tool_types::ToolRequest {
        id: id.to_string(),
        name: tool_types::ToolName::Subagent,
        action: ActionKind::Agent,
        target: Some(format!("inspect {id}")),
        raw_arguments: Some(
            serde_json::json!({
                "description": format!("inspect {id}"),
                "prompt": format!("inspect {id}"),
                "mode": "sync"
            })
            .to_string(),
        ),
    }
}

fn history_writer_that_fails_on_append(
    label: &str,
) -> (tempfile::TempDir, crate::thread_store::SessionWriter) {
    let history = tempfile::tempdir().expect("history tempdir");
    let history_path = history.path().join("session.jsonl");
    let meta = crate::history::create_meta(history.path(), "mock", None, label);
    let mut meta_record = serde_json::to_value(meta)
        .expect("serialize history metadata")
        .as_object()
        .cloned()
        .expect("history metadata object");
    meta_record.insert("type".to_string(), serde_json::json!("session.meta"));
    std::fs::write(
        &history_path,
        format!("{}\n", serde_json::Value::Object(meta_record)),
    )
    .expect("seed history file");
    let mut writer =
        crate::thread_store::SessionWriter::append_to_existing(history_path.clone())
            .expect("open existing history");
    writer.enter_turn(deepanvil_core::thread_identity::TurnId::new());
    std::fs::remove_file(&history_path).expect("remove history file");
    std::fs::create_dir(&history_path).expect("replace history file with directory");
    (history, writer)
}

#[test]
fn batch_plan_stops_at_async_request_boundary() {
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 3;
    let config = config(subagents);
    let async_request = tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({
                "description": "async task",
                "prompt": "inspect later",
                "mode": "async"
            })
            .to_string(),
        ),
        ..subagent_request("async")
    };
    let requests = vec![subagent_request("a"), async_request, subagent_request("b")];

    assert!(super::should_run_subagent_batch(&config, &requests[0], 0));
    assert_eq!(super::collect_subagent_batch(&config, &requests, 0), 1);
}

#[test]
fn budget_mode_disables_parallel_subagent_batching() {
    let subagents = SubagentConfig {
        limits: deepanvil_core::subagent_config::SubagentLimits {
            max_running: 3,
            ..Default::default()
        },
        ..SubagentConfig::default()
    };
    let mut config = config(subagents);
    config.budget.max_cost_usd_micros = Some(1_000_000);
    let requests = [subagent_request("a"), subagent_request("b")];

    assert!(!super::should_run_subagent_batch(&config, &requests[0], 0));
}

#[test]
fn sync_subagent_receives_only_remaining_aggregate_budget() {
    let mut config = config(SubagentConfig::default());
    config.budget.max_cost_usd_micros = Some(500_000);
    let mut cost_tracker =
        CostTracker::new(None).with_clock(crate::pricing::rates::off_peak_instant);
    cost_tracker.add_usage(Usage {
        input_tokens: 1_000_000,
        output_tokens: 0,
        cache_tokens: 0,
    });

    let child_config =
        super::config_for_remaining_subagent_budget(&config, &cost_tracker, None);

    // 1M flash input tokens cost $0.15 off-peak, leaving $0.35 of the $0.50 budget.
    let remaining = child_config
        .budget
        .max_cost_usd_micros
        .expect("remaining budget");
    assert!((remaining as f64 - 350_000.0).abs() < 2_000.0);
    assert_eq!(config.budget.max_cost_usd_micros, Some(500_000));
}

#[test]
fn record_subagent_batch_results_returns_plain_failure_to_the_model() {
    let request = subagent_request("failed");
    let result = tool_types::ToolResult::failed(&request, "child failed", None);
    let mut conversation = deepanvil_core::conversation::Conversation::new();

    let outcome = super::record_subagent_batch_results(
        &mut conversation,
        None,
        vec![(RunStatus::Failed, result)],
        true,
    )
    .expect("records subagent batch result");

    assert!(matches!(
        outcome,
        super::SubagentBatchRecordOutcome::Continue
    ));
    assert_eq!(conversation.messages.len(), 1);
}

#[test]
fn record_subagent_batch_results_terminalizes_continuation_ownership_violation() {
    let request = subagent_request("resume");
    let result = tool_types::ToolResult::failed(
        &request,
        "continuation_parent_mismatch: attempted cross-session resume",
        None,
    );
    let mut conversation = deepanvil_core::conversation::Conversation::new();

    let outcome = super::record_subagent_batch_results(
        &mut conversation,
        None,
        vec![(RunStatus::Failed, result)],
        true,
    )
    .expect("record continuation violation");

    assert!(matches!(
        outcome,
        super::SubagentBatchRecordOutcome::Return {
            status: RunStatus::Failed,
            ..
        }
    ));
    assert_eq!(conversation.messages.len(), 1);
}

#[test]
fn record_subagent_batch_results_records_all_siblings_after_plain_failure() {
    let first_request = subagent_request("first");
    let failed_request = subagent_request("failed");
    let third_request = subagent_request("third");
    let mut conversation = deepanvil_core::conversation::Conversation::new();

    let outcome = super::record_subagent_batch_results(
        &mut conversation,
        None,
        vec![
            (
                RunStatus::Success,
                tool_types::ToolResult::completed(
                    &first_request,
                    "first completed".to_string(),
                    false,
                ),
            ),
            (
                RunStatus::Failed,
                tool_types::ToolResult::failed(&failed_request, "child failed", None),
            ),
            (
                RunStatus::Success,
                tool_types::ToolResult::completed(
                    &third_request,
                    "third completed".to_string(),
                    false,
                ),
            ),
        ],
        false,
    )
    .expect("record complete subagent batch");

    assert!(matches!(
        outcome,
        super::SubagentBatchRecordOutcome::Continue
    ));
    assert_eq!(conversation.messages.len(), 3);
    assert_eq!(
        conversation
            .messages
            .iter()
            .map(|message| match message {
                deepanvil_core::conversation::Message::Tool { tool_call_id, .. } => {
                    tool_call_id.as_str()
                }
                _ => panic!("expected tool result"),
            })
            .collect::<Vec<_>>(),
        vec!["first", "failed", "third"]
    );
}

#[test]
fn record_subagent_batch_results_keeps_live_terminals_after_history_failure() {
    let (_history, mut writer) =
        history_writer_that_fails_on_append("subagent batch history failure");
    let first = subagent_request("first");
    let second = subagent_request("second");
    let mut conversation = deepanvil_core::conversation::Conversation::new();

    super::record_subagent_batch_results(
        &mut conversation,
        Some(&mut writer),
        vec![
            (
                RunStatus::Success,
                tool_types::ToolResult::completed(&first, "first completed".to_string(), false),
            ),
            (
                RunStatus::Success,
                tool_types::ToolResult::completed(
                    &second,
                    "second completed".to_string(),
                    false,
                ),
            ),
        ],
        true,
    )
    .expect("a history append failure must not fail the subagent batch");

    // The writer is degraded but both live results (and their terminals)
    // stay in the conversation.
    assert!(writer.is_degraded());
    assert_eq!(
        conversation
            .messages
            .iter()
            .map(|message| match message {
                deepanvil_core::conversation::Message::Tool {
                    tool_call_id,
                    terminal: Some(terminal),
                    ..
                } => (tool_call_id.as_str(), terminal.status),
                _ => panic!("expected terminal-aware tool result"),
            })
            .collect::<Vec<_>>(),
        [
            ("first", tool_types::ToolStatus::Completed),
            ("second", tool_types::ToolStatus::Completed),
        ]
    );
}

#[test]
fn run_subagent_batch_tool_turn_executes_and_records_results() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 2;
    let config = config(subagents);
    let mut events = EventFactory::new("subagent-batch-turn".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let requests = vec![subagent_request("injected"), subagent_request("injected")];
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("subagent-batch-turn".to_string());
    let mut conversation = deepanvil_core::conversation::Conversation::new();

    let (batch_result, _receipts) =
        super::run_subagent_batch_tool_turn(super::RuntimeSubagentBatchToolTurnContext {
            request: super::RuntimeSubagentBatchToolTurnRequest {
                config: &config,
                cwd: cwd.path(),
                tool_requests: &requests,
                subagent_depth: 0,
                child_budgets: Vec::new(),
                emit_deltas: true,
            },
            io: super::RuntimeSubagentBatchToolTurnIo {
                events: &mut events,
                sink: &mut sink,
                conversation: &mut conversation,
                history_writer: None,
                cost_tracker: &mut cost_tracker,
            },
            services: super::RuntimeSubagentBatchToolTurnServices {
                instructions: &instructions,
                memory: &memory,
                mcp_registry: &mcp_registry,
                hooks: &hooks,
            },
            runtime: super::RuntimeSubagentBatchToolTurnRuntime {
                agent_catalog: None,
                cancel: &cancel,
                task_registry: &task_registry,
                root_task_id: None,
                parent_task_id: None,
                workflow_ipc: None,
                activity_ingress: None,
                permission_handler: None,
                agent_controller: None,
            },
            child_executor: fake_child_executor::<std::io::Sink>,
        });
    let outcome = batch_result.expect("run subagent batch tool turn");

    assert!(matches!(outcome, ToolTurnOutcome::Continue));
    assert_eq!(conversation.messages.len(), 2);
    assert!(
        matches!(&conversation.messages[0], deepanvil_core::conversation::Message::Tool { tool_call_id, content, .. }
            if tool_call_id == "injected" && content.contains("injected child result"))
    );
    assert!(
        matches!(&conversation.messages[1], deepanvil_core::conversation::Message::Tool { tool_call_id, content, .. }
            if tool_call_id == "injected" && content.contains("injected child result"))
    );
}

fn fake_child_executor<W: io::Write>(
    _config: &RunConfig,
    request: &ChildAgentRequest,
    _runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    assert_eq!(request.prompt, "inspect injected");
    Ok(ChildAgentResult {
        status: RunStatus::Success,
        final_message: Some("injected child result".to_string()),
        error: None,
        budget_usage: None,
    })
}

fn silent_child_executor<W: io::Write>(
    _config: &RunConfig,
    _request: &ChildAgentRequest,
    _runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    Ok(ChildAgentResult {
        status: RunStatus::Success,
        final_message: Some("Mock silent final response.".to_string()),
        error: None,
        budget_usage: None,
    })
}

struct CapturingPermissionHandler {
    requests: Arc<Mutex<Vec<RuntimePermissionRequest>>>,
}

#[derive(Debug, Default)]
struct CapturingActivityIngress {
    events: Mutex<Vec<SubagentActivityEvent>>,
}

impl RuntimeSubagentActivityIngress for CapturingActivityIngress {
    fn owner(&self) -> SubagentActivityOwner {
        SubagentActivityOwner::DetachedTask {
            task_id: SurfaceTaskId::try_new("permission-test-owner").unwrap(),
            task_revision: TaskRevision::try_new(1).unwrap(),
            authority_digest: Sha256Digest::new([7; 32]),
        }
    }

    fn commit_activity(
        &self,
        event: SubagentActivityEvent,
    ) -> io::Result<SubagentActivityReceipt> {
        self.events.lock().unwrap().push(event);
        Ok(SubagentActivityReceipt::Committed)
    }
}

#[derive(Debug, Default)]
struct FailingTerminalActivityIngress {
    events: Mutex<Vec<SubagentActivityEvent>>,
}

impl RuntimeSubagentActivityIngress for FailingTerminalActivityIngress {
    fn owner(&self) -> SubagentActivityOwner {
        SubagentActivityOwner::DetachedTask {
            task_id: SurfaceTaskId::try_new("failing-terminal-owner").unwrap(),
            task_revision: TaskRevision::try_new(1).unwrap(),
            authority_digest: Sha256Digest::new([6; 32]),
        }
    }

    fn commit_activity(
        &self,
        event: SubagentActivityEvent,
    ) -> io::Result<SubagentActivityReceipt> {
        if matches!(event.payload, SubagentActivityPayload::Completed { .. }) {
            return Err(io::Error::other("simulated ambiguous terminal commit"));
        }
        self.events.lock().unwrap().push(event);
        Ok(SubagentActivityReceipt::Committed)
    }
}

#[derive(Debug)]
struct ContinuationCheckingActivityIngress {
    registry: TaskRegistry,
    events: Mutex<Vec<SubagentActivityEvent>>,
    terminal_continuation_statuses: Mutex<Vec<Option<ContinuationStatus>>>,
}

impl ContinuationCheckingActivityIngress {
    fn new(registry: TaskRegistry) -> Self {
        Self {
            registry,
            events: Mutex::new(Vec::new()),
            terminal_continuation_statuses: Mutex::new(Vec::new()),
        }
    }
}

impl RuntimeSubagentActivityIngress for ContinuationCheckingActivityIngress {
    fn owner(&self) -> SubagentActivityOwner {
        SubagentActivityOwner::DetachedTask {
            task_id: SurfaceTaskId::try_new("continuation-order-owner").unwrap(),
            task_revision: TaskRevision::try_new(1).unwrap(),
            authority_digest: Sha256Digest::new([8; 32]),
        }
    }

    fn commit_activity(
        &self,
        event: SubagentActivityEvent,
    ) -> io::Result<SubagentActivityReceipt> {
        if matches!(event.payload, SubagentActivityPayload::Completed { .. }) {
            let status = self
                .registry
                .continuation_projection(event.task_id.as_str())
                .ok()
                .flatten()
                .and_then(|projection| {
                    self.registry
                        .continuation_store()
                        .ok()?
                        .load_record(&projection.continuation_id)
                        .ok()?
                        .map(|record| record.status)
                });
            self.terminal_continuation_statuses
                .lock()
                .unwrap()
                .push(status);
        }
        self.events.lock().unwrap().push(event);
        Ok(SubagentActivityReceipt::Committed)
    }
}

fn hosted_request(id: &str, description: &str, prompt: &str) -> tool_types::ToolRequest {
    tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({"mode": "sync",
                "description": description,
                "prompt": prompt,
            })
            .to_string(),
        ),
        ..subagent_request(id)
    }
}

fn execute_hosted_batch_for_test(
    config: RunConfig,
    cwd: std::path::PathBuf,
    requests: Vec<tool_types::ToolRequest>,
    cancel: CancelToken,
    task_registry: TaskRegistry,
    activity_ingress: Arc<dyn RuntimeSubagentActivityIngress>,
    controller: Arc<crate::agent_controller::AgentController>,
) -> super::SubagentBatchExecution {
    let mut events = EventFactory::new("hosted-cancellation-batch".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    super::execute_subagent_batch(
        None,
        &config,
        &cwd,
        &mut events,
        &mut sink,
        &requests,
        0,
        false,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        None,
        unexpected_child_executor::<io::Sink>,
        None,
        Some(activity_ingress),
        Some(controller),
        &[],
        None,
    )
}

impl RuntimePermissionRequestHandler for CapturingPermissionHandler {
    fn request_permissions(
        &self,
        request: &RuntimePermissionRequest,
    ) -> io::Result<RuntimePermissionResponse> {
        self.requests.lock().unwrap().push(request.clone());
        Ok(RuntimePermissionResponse {
            decision: PermissionResponseDecision::Allow,
            scope: PermissionGrantScope::Turn,
            permissions: request.permissions.clone(),
            strict_auto_review: false,
        })
    }
}

fn child_executor_observes_permission_handler<W: io::Write>(
    _config: &RunConfig,
    request: &ChildAgentRequest,
    runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    let handler = runtime
        .permission_handler
        .as_ref()
        .ok_or_else(|| io::Error::other("sync child permission handler missing"))?;
    let permission_request = RuntimePermissionRequest {
        id: request.prompt.clone(),
        reason: None,
        permissions: RequestPermissionProfile::default(),
        context: RuntimePermissionContext::foreground(SurfacePermissionOrigin::CommandExec),
    };
    handler.request_permissions(&permission_request)?;
    Ok(ChildAgentResult {
        status: RunStatus::Success,
        final_message: Some("permission handler observed".to_string()),
        error: None,
        budget_usage: None,
    })
}

fn unexpected_child_executor<W: io::Write>(
    _config: &RunConfig,
    _request: &ChildAgentRequest,
    _runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    panic!("budget-rejected async subagent must not start a child executor")
}

fn cancelled_child_executor<W: io::Write>(
    _config: &RunConfig,
    _request: &ChildAgentRequest,
    _runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    Ok(ChildAgentResult {
        status: RunStatus::Cancelled,
        final_message: None,
        error: Some("child turn cancelled".to_string()),
        budget_usage: None,
    })
}

fn started_child_executor<W: io::Write>(
    _config: &RunConfig,
    request: &ChildAgentRequest,
    runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    let marker = runtime
        .cwd
        .join(format!("{}.started", request.prompt.replace(' ', "-")));
    std::fs::write(marker, "started\n")?;
    Ok(ChildAgentResult {
        status: RunStatus::Success,
        final_message: Some("child finished".to_string()),
        error: None,
        budget_usage: None,
    })
}

fn delayed_child_executor<W: io::Write>(
    _config: &RunConfig,
    _request: &ChildAgentRequest,
    runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    std::thread::sleep(Duration::from_millis(250));
    std::fs::write(runtime.cwd.join("delayed-child-finished"), "finished\n")?;
    Ok(ChildAgentResult {
        status: RunStatus::Success,
        final_message: Some("finished".to_string()),
        error: None,
        budget_usage: None,
    })
}

fn panic_child_executor<W: io::Write>(
    _config: &RunConfig,
    _request: &ChildAgentRequest,
    _runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    panic!("child worker panic")
}

#[derive(Default)]
struct FailThirdFlush {
    flushes: usize,
}

impl io::Write for FailThirdFlush {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes += 1;
        if self.flushes == 3 {
            return Err(io::Error::other("event consumer disconnected"));
        }
        Ok(())
    }
}

#[test]
fn subagent_batch_cancellation_stops_blocked_hook_and_unstarted_sibling() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 2;
    let config = config(subagents);
    let mut events = EventFactory::new("subagent-batch-hook-cancel".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let requests = vec![subagent_request("first"), subagent_request("second")];
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::new(vec![HookConfig {
        event: HookEvent::PreToolUse,
        command: platform_hook_script(
            r#"if [ "$DEEPANVIL_TOOL_TARGET" = "inspect second" ]; then sleep 5; fi"#,
            "if ($env:DEEPANVIL_TOOL_TARGET -eq 'inspect second') { Start-Sleep -Seconds 5 }",
        ),
        tool: Some("subagent".to_string()),
    }]);
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("subagent-batch-hook-cancel".to_string());
    let mut conversation = deepanvil_core::conversation::Conversation::new();
    let started = Instant::now();
    let parent_cancel = cancel.clone();
    let first_child_started = cwd.path().join("inspect-first.started");
    let cancel_parent = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !first_child_started.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        parent_cancel.cancel();
    });

    let (batch_result, _receipts) =
        super::run_subagent_batch_tool_turn(super::RuntimeSubagentBatchToolTurnContext {
            request: super::RuntimeSubagentBatchToolTurnRequest {
                config: &config,
                cwd: cwd.path(),
                tool_requests: &requests,
                subagent_depth: 0,
                child_budgets: Vec::new(),
                emit_deltas: false,
            },
            io: super::RuntimeSubagentBatchToolTurnIo {
                events: &mut events,
                sink: &mut sink,
                conversation: &mut conversation,
                history_writer: None,
                cost_tracker: &mut cost_tracker,
            },
            services: super::RuntimeSubagentBatchToolTurnServices {
                instructions: &instructions,
                memory: &memory,
                mcp_registry: &mcp_registry,
                hooks: &hooks,
            },
            runtime: super::RuntimeSubagentBatchToolTurnRuntime {
                agent_catalog: None,
                cancel: &cancel,
                task_registry: &task_registry,
                root_task_id: None,
                parent_task_id: None,
                workflow_ipc: None,
                activity_ingress: None,
                permission_handler: None,
                agent_controller: None,
            },
            child_executor: started_child_executor::<std::io::Sink>,
        });
    cancel_parent.join().unwrap();
    let outcome = batch_result.expect("cancel subagent batch");

    assert!(started.elapsed() < platform_test_deadline(2, 4));
    assert!(matches!(
        outcome,
        ToolTurnOutcome::Return {
            status: RunStatus::Cancelled,
            ..
        }
    ));
    assert!(cwd.path().join("inspect-first.started").exists());
    assert!(!cwd.path().join("inspect-second.started").exists());
    assert_eq!(conversation.messages.len(), 2);
    assert!(matches!(
        &conversation.messages[1],
        deepanvil_core::conversation::Message::Tool {
            terminal: Some(terminal),
            ..
        } if terminal.status == tool_types::ToolStatus::Cancelled
            && terminal.started == tool_types::ToolInvocationStarted::No
    ));
}

#[test]
fn subagent_batch_joins_started_worker_before_event_io_error_returns() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 2;
    let config = config(subagents);
    let mut events = EventFactory::new("subagent-batch-event-error".to_string());
    let mut sink = EventSink::new(FailThirdFlush::default(), OutputFormat::Text);
    let requests = vec![subagent_request("first"), subagent_request("second")];
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("subagent-batch-event-error".to_string());
    let mut conversation = deepanvil_core::conversation::Conversation::new();
    let started = Instant::now();

    let (batch_result, _receipts) =
        super::run_subagent_batch_tool_turn(super::RuntimeSubagentBatchToolTurnContext {
            request: super::RuntimeSubagentBatchToolTurnRequest {
                config: &config,
                cwd: cwd.path(),
                tool_requests: &requests,
                subagent_depth: 0,
                child_budgets: Vec::new(),
                emit_deltas: true,
            },
            io: super::RuntimeSubagentBatchToolTurnIo {
                events: &mut events,
                sink: &mut sink,
                conversation: &mut conversation,
                history_writer: None,
                cost_tracker: &mut cost_tracker,
            },
            services: super::RuntimeSubagentBatchToolTurnServices {
                instructions: &instructions,
                memory: &memory,
                mcp_registry: &mcp_registry,
                hooks: &hooks,
            },
            runtime: super::RuntimeSubagentBatchToolTurnRuntime {
                agent_catalog: None,
                cancel: &cancel,
                task_registry: &task_registry,
                root_task_id: None,
                parent_task_id: None,
                workflow_ipc: None,
                activity_ingress: None,
                permission_handler: None,
                agent_controller: None,
            },
            child_executor: delayed_child_executor::<std::io::Sink>,
        });
    let error = match batch_result {
        Err(error) => error,
        Ok(_) => panic!("third event flush should fail after recording terminals"),
    };

    assert!(error.to_string().contains("event consumer disconnected"));
    assert!(started.elapsed() >= Duration::from_millis(200));
    assert!(cwd.path().join("delayed-child-finished").exists());
    assert_eq!(conversation.messages.len(), 2);
    assert!(matches!(
        &conversation.messages[0],
        deepanvil_core::conversation::Message::Tool {
            terminal: Some(terminal),
            ..
        } if terminal.status == tool_types::ToolStatus::Completed
    ));
    assert!(matches!(
        &conversation.messages[1],
        deepanvil_core::conversation::Message::Tool {
            terminal: Some(terminal),
            ..
        } if terminal.status == tool_types::ToolStatus::Failed
            && terminal.started == tool_types::ToolInvocationStarted::No
    ));
}

#[test]
fn subagent_batch_panic_is_indeterminate_and_closes_lifecycle_event() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 2;
    let config = config(subagents);
    let mut events = EventFactory::new("subagent-batch-panic".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let requests = vec![subagent_request("panic")];
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("subagent-batch-panic".to_string());
    let mut conversation = deepanvil_core::conversation::Conversation::new();

    let (batch_result, _receipts) =
        super::run_subagent_batch_tool_turn(super::RuntimeSubagentBatchToolTurnContext {
            request: super::RuntimeSubagentBatchToolTurnRequest {
                config: &config,
                cwd: cwd.path(),
                tool_requests: &requests,
                subagent_depth: 0,
                child_budgets: Vec::new(),
                emit_deltas: true,
            },
            io: super::RuntimeSubagentBatchToolTurnIo {
                events: &mut events,
                sink: &mut sink,
                conversation: &mut conversation,
                history_writer: None,
                cost_tracker: &mut cost_tracker,
            },
            services: super::RuntimeSubagentBatchToolTurnServices {
                instructions: &instructions,
                memory: &memory,
                mcp_registry: &mcp_registry,
                hooks: &hooks,
            },
            runtime: super::RuntimeSubagentBatchToolTurnRuntime {
                agent_catalog: None,
                cancel: &cancel,
                task_registry: &task_registry,
                root_task_id: None,
                parent_task_id: None,
                workflow_ipc: None,
                activity_ingress: None,
                permission_handler: None,
                agent_controller: None,
            },
            child_executor: panic_child_executor::<std::io::Sink>,
        });
    let outcome = batch_result.expect("panic must become a terminal result");

    assert!(matches!(
        outcome,
        ToolTurnOutcome::Return {
            status: RunStatus::Failed,
            ..
        }
    ));
    assert!(matches!(
        &conversation.messages[0],
        deepanvil_core::conversation::Message::Tool {
            terminal: Some(terminal),
            ..
        } if terminal.status == tool_types::ToolStatus::Indeterminate
            && terminal.started == tool_types::ToolInvocationStarted::Yes
    ));
    let emitted = String::from_utf8(sink.writer_mut().clone()).expect("jsonl events");
    let parsed = emitted
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert!(parsed.iter().any(|event| {
        event["type"] == "subagent.completed"
            && event["payload"]["status"] == "failed"
            && event["payload"]["task"]["status"] == "failed"
    }));
    assert!(parsed.iter().any(|event| {
        event["type"] == "tool.call.completed" && event["payload"]["status"] == "indeterminate"
    }));
}

fn remove_worktree_child_executor<W: io::Write>(
    _config: &RunConfig,
    _request: &ChildAgentRequest,
    runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    std::fs::remove_dir_all(runtime.cwd).expect("remove child worktree");
    Ok(ChildAgentResult {
        status: RunStatus::Success,
        final_message: Some("child completed before cleanup".to_string()),
        error: None,
        budget_usage: None,
    })
}

fn run_git(cwd: &std::path::Path, args: &[&str]) {
    let output = Command::new("git")
        .current_dir(cwd)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        output.status.success(),
        "git {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn isolated_subagent_cleanup_failure_returns_started_terminal() {
    let repo = tempfile::tempdir().expect("temp repo");
    run_git(repo.path(), &["init"]);
    run_git(repo.path(), &["config", "user.email", "deepanvil@example.test"]);
    run_git(repo.path(), &["config", "user.name", "DeepAnvil Test"]);
    std::fs::write(repo.path().join("tracked.txt"), "tracked\n").expect("write fixture");
    run_git(repo.path(), &["add", "tracked.txt"]);
    run_git(repo.path(), &["commit", "-m", "seed"]);

    let config = config(SubagentConfig::default());
    let request = tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({"mode": "sync",
                "description": "cleanup failure",
                "prompt": "cleanup failure",
                "isolation": "worktree"
            })
            .to_string(),
        ),
        ..subagent_request("cleanup-failure")
    };
    let mut events = EventFactory::new("subagent-cleanup-failure".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("subagent-cleanup-failure".to_string());
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool(
        &config,
        repo.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        true,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        remove_worktree_child_executor::<io::Sink>,
        &mut event_error,
        None,
    )
    .expect("cleanup failure must return a tool terminal");

    assert_eq!(result.status, tool_types::ToolStatus::Failed);
    assert_eq!(
        result.terminal().started,
        tool_types::ToolInvocationStarted::Yes
    );
    assert!(
        result
            .error
            .as_deref()
            .is_some_and(|error| error.contains("failed to finish subagent worktree"))
    );
    let emitted = String::from_utf8(sink.writer_mut().clone()).expect("jsonl events");
    assert!(emitted.lines().any(|line| {
        let event: serde_json::Value = serde_json::from_str(line).unwrap();
        event["type"] == "subagent.completed" && event["payload"]["status"] == "failed"
    }));
}

#[test]
fn isolated_subagent_panic_cleans_registered_worktree_before_returning() {
    let repo = tempfile::tempdir().expect("temp repo");
    run_git(repo.path(), &["init"]);
    run_git(repo.path(), &["config", "user.email", "deepanvil@example.test"]);
    run_git(repo.path(), &["config", "user.name", "DeepAnvil Test"]);
    std::fs::write(repo.path().join("tracked.txt"), "tracked\n").expect("write fixture");
    run_git(repo.path(), &["add", "tracked.txt"]);
    run_git(repo.path(), &["commit", "-m", "seed"]);

    let config = config(SubagentConfig::default());
    let request = tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({"mode": "sync",
                "description": "panic cleanup",
                "prompt": "panic cleanup",
                "isolation": "worktree"
            })
            .to_string(),
        ),
        ..subagent_request("panic-cleanup")
    };
    let mut events = EventFactory::new("subagent-panic-cleanup".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("subagent-panic-cleanup".to_string());
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool(
        &config,
        repo.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        true,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        panic_child_executor::<io::Sink>,
        &mut event_error,
        None,
    )
    .expect("panic must become a terminal after worktree cleanup");

    assert_eq!(result.status, tool_types::ToolStatus::Indeterminate);
    assert!(
        result
            .error
            .as_deref()
            .is_some_and(|error| error.contains("Worktree cleaned:"))
    );
    let listed = Command::new("git")
        .current_dir(repo.path())
        .args(["worktree", "list", "--porcelain"])
        .output()
        .expect("list worktrees");
    assert!(listed.status.success());
    let registered = String::from_utf8_lossy(&listed.stdout)
        .lines()
        .filter(|line| line.starts_with("worktree "))
        .count();
    assert_eq!(registered, 1, "clean panic worktree must be removed");
}

#[test]
fn subagent_batch_preserves_cancelled_child_terminals() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 2;
    let config = config(subagents);
    let mut events = EventFactory::new("subagent-batch-cancelled".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let requests = vec![
        subagent_request("cancelled-1"),
        subagent_request("cancelled-2"),
    ];
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("subagent-batch-cancelled".to_string());
    let mut conversation = deepanvil_core::conversation::Conversation::new();

    let (batch_result, _receipts) =
        super::run_subagent_batch_tool_turn(super::RuntimeSubagentBatchToolTurnContext {
            request: super::RuntimeSubagentBatchToolTurnRequest {
                config: &config,
                cwd: cwd.path(),
                tool_requests: &requests,
                subagent_depth: 0,
                child_budgets: Vec::new(),
                emit_deltas: true,
            },
            io: super::RuntimeSubagentBatchToolTurnIo {
                events: &mut events,
                sink: &mut sink,
                conversation: &mut conversation,
                history_writer: None,
                cost_tracker: &mut cost_tracker,
            },
            services: super::RuntimeSubagentBatchToolTurnServices {
                instructions: &instructions,
                memory: &memory,
                mcp_registry: &mcp_registry,
                hooks: &hooks,
            },
            runtime: super::RuntimeSubagentBatchToolTurnRuntime {
                agent_catalog: None,
                cancel: &cancel,
                task_registry: &task_registry,
                root_task_id: None,
                parent_task_id: None,
                workflow_ipc: None,
                activity_ingress: None,
                permission_handler: None,
                agent_controller: None,
            },
            child_executor: cancelled_child_executor::<std::io::Sink>,
        });
    let outcome = batch_result.expect("run cancelled subagent batch");

    assert!(matches!(
        outcome,
        ToolTurnOutcome::Return {
            status: RunStatus::Cancelled,
            ..
        }
    ));
    assert_eq!(conversation.messages.len(), 2);
    for message in &conversation.messages {
        assert!(matches!(
            message,
            deepanvil_core::conversation::Message::Tool {
                terminal: Some(terminal),
                ..
            } if terminal.status == tool_types::ToolStatus::Cancelled
                && terminal.started == tool_types::ToolInvocationStarted::Yes
        ));
    }
}

#[test]
fn sync_subagent_uses_injected_child_executor() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config(SubagentConfig::default());
    let mut events = EventFactory::new("subagent-injected".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({"mode": "sync",
                "description": "inspect injected",
                "prompt": "inspect injected"
            })
            .to_string(),
        ),
        ..subagent_request("injected")
    };
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("subagent-injected".to_string());
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool(
        &config,
        cwd.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        true,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        fake_child_executor::<io::Sink>,
        &mut event_error,
        None,
    )
    .expect("subagent tool");

    assert_eq!(result.status, tool_types::ToolStatus::Completed);
    assert!(
        result
            .output
            .as_deref()
            .unwrap_or_default()
            .contains("injected child result")
    );
}

fn effort_reporting_child_executor<W: io::Write>(
    config: &RunConfig,
    _request: &ChildAgentRequest,
    _runtime: &mut ChildAgentRuntime<'_, W>,
    _child_cost_tracker: &mut CostTracker,
) -> io::Result<ChildAgentResult> {
    Ok(ChildAgentResult {
        status: RunStatus::Success,
        final_message: Some(format!("effort={}", config.reasoning_effort.as_str())),
        error: None,
        budget_usage: None,
    })
}

#[test]
fn sync_subagent_runs_at_the_reasoning_effort_the_call_names() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config(SubagentConfig::default());
    let run = |arguments: serde_json::Value| {
        let mut events = EventFactory::new("subagent-effort".to_string());
        let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
        let request = tool_types::ToolRequest {
            raw_arguments: Some(arguments.to_string()),
            ..subagent_request("effort")
        };
        let mut cost_tracker = CostTracker::new(None);
        let task_registry = TaskRegistry::new("subagent-effort".to_string());
        let mut event_error = None;
        let (result, _receipt) = super::execute_subagent_tool(
            &config,
            cwd.path(),
            &mut events,
            &mut sink,
            &request,
            0,
            &ProjectInstructions::default(),
            &MemoryBlock::default(),
            &McpRegistry::default(),
            &HookRunner::default(),
            false,
            &mut cost_tracker,
            &CancelToken::new(),
            &task_registry,
            None,
            None,
            effort_reporting_child_executor::<io::Sink>,
            &mut event_error,
            None,
        )
        .expect("subagent tool");
        assert_eq!(
            result.status,
            tool_types::ToolStatus::Completed,
            "{:?}",
            result.error
        );
        result.output.unwrap_or_default()
    };

    let low = run(serde_json::json!({"mode": "sync",
        "description": "scan", "prompt": "scan", "reasoning_effort": "low"
    }));
    assert!(low.contains("effort=low"), "{low}");
    // The parent in `config` runs at max; omitting the effort keeps it.
    let inherited = run(serde_json::json!({"mode": "sync",
        "description": "scan", "prompt": "scan"
    }));
    assert!(inherited.contains("effort=max"), "{inherited}");
}

#[test]
fn sync_subagent_child_executor_receives_scoped_permission_handler() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config(SubagentConfig::default());
    let mut events = EventFactory::new("subagent-permission-bridge".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({"mode": "sync",
                "description": "inspect bridge",
                "prompt": "child-permission-request"
            })
            .to_string(),
        ),
        ..subagent_request("permission-bridge")
    };
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("subagent-permission-bridge".to_string());
    let mut event_error = None;
    let captured = Arc::new(Mutex::new(Vec::new()));
    let permission_handler: Arc<dyn RuntimePermissionRequestHandler + Send + Sync> =
        Arc::new(CapturingPermissionHandler {
            requests: Arc::clone(&captured),
        });
    let activity_ingress = Arc::new(CapturingActivityIngress::default());

    let (result, _receipt) = super::execute_subagent_tool_with_activity_ingress(
        None,
        &config,
        cwd.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        true,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        child_executor_observes_permission_handler::<io::Sink>,
        Some(permission_handler),
        Some(activity_ingress.clone()),
        None,
        &mut event_error,
        None,
        None,
    )
    .expect("subagent permission bridge");

    assert_eq!(result.status, tool_types::ToolStatus::Completed);
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(matches!(
        requests[0].context,
        RuntimePermissionContext::Child { .. }
    ));
    assert!(!activity_ingress.events.lock().unwrap().is_empty());
}

#[test]
fn threaded_sync_subagent_without_surface_ingress_uses_legacy_observer_path() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config_in(cwd.path(), SubagentConfig::default());
    let mut events = EventFactory::new("threaded-sync-missing-ingress".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = subagent_request("threaded-sync-missing-ingress");
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("threaded-sync-missing-ingress".to_string());
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "threaded-sync-missing-ingress".to_string(),
        "threaded-sync-missing-ingress".to_string(),
        0,
    ));
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool_with_activity_ingress(
        None,
        &config,
        cwd.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        false,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        fake_child_executor::<io::Sink>,
        None,
        None,
        Some(controller),
        &mut event_error,
        None,
        None,
    )
    .expect("threaded sync launch result");

    assert_eq!(result.status, tool_types::ToolStatus::Completed);
    assert!(result.error.is_none());
    // Every launch is a task in the tree even on the legacy observer path:
    // the submitted record is adopted, marked running, and settled, so it
    // neither leaks a queue position nor hides its execution lease.
    let tasks = task_registry.list();
    assert_eq!(tasks.len(), 1, "one child, one task record");
    assert_eq!(
        tasks[0].status,
        deepanvil_core::task_types::TaskStatus::Completed
    );
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn hosted_async_subagent_uses_the_controller_when_no_parent_fence_exists() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config_in(cwd.path(), SubagentConfig::default());
    let mut events = EventFactory::new("hosted-async-durable-route".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({
                "description": "inspect later",
                "prompt": "inspect later",
                "mode": "async"
            })
            .to_string(),
        ),
        ..subagent_request("hosted-async-durable-route")
    };
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("hosted-async-durable-route".to_string());
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "hosted-async-durable-route".to_string(),
        "hosted-async-durable-route".to_string(),
        0,
    ));
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool_with_activity_ingress(
        None,
        &config,
        cwd.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        false,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        fake_child_executor::<io::Sink>,
        None,
        None,
        Some(controller),
        &mut event_error,
        None,
        None,
    )
    .expect("hosted async route result");

    assert_eq!(result.status, tool_types::ToolStatus::Running);
    let handle: serde_json::Value =
        serde_json::from_str(result.output.as_deref().unwrap()).unwrap();
    let id = handle["task_id"].as_str().expect("submission handle");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let task = task_registry.get(id).expect("accepted task");
        if !matches!(
            task.status,
            deepanvil_core::task_types::TaskStatus::Queued
                | deepanvil_core::task_types::TaskStatus::Running
        ) {
            assert_eq!(
                task.status,
                deepanvil_core::task_types::TaskStatus::Completed,
                "{:?}",
                task.error
            );
            assert!(task.subagent_child_thread_id.is_some());
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "background child did not finish"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn threaded_sync_launch_failure_finishes_the_canonical_registry_task() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let mut subagents = SubagentConfig::default();
    subagents.max_depth = 1;
    let config = config_in(cwd.path(), subagents);
    let mut events = EventFactory::new("threaded-sync-launch-failure".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = subagent_request("threaded-sync-launch-failure");
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("threaded-sync-launch-failure".to_string());
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "threaded-sync-launch-failure".to_string(),
        "threaded-sync-launch-failure".to_string(),
        1,
    ));
    let activity_ingress = Arc::new(CapturingActivityIngress::default());
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool_with_activity_ingress(
        None,
        &config,
        cwd.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        false,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        fake_child_executor::<io::Sink>,
        None,
        Some(activity_ingress.clone()),
        Some(controller),
        &mut event_error,
        None,
        None,
    )
    .expect("threaded sync launch failure result");

    assert_eq!(result.status, tool_types::ToolStatus::Failed);
    let tasks = task_registry.list();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].status, deepanvil_core::task_types::TaskStatus::Failed);
    let activity = activity_ingress.events.lock().expect("surface activity");
    assert!(matches!(
        activity.first().map(|event| &event.payload),
        Some(crate::child_agent_types::SubagentActivityPayload::Started { .. })
    ));
    assert!(matches!(
        activity.last().map(|event| &event.payload),
        Some(
            crate::child_agent_types::SubagentActivityPayload::Completed {
                status: crate::runtime_surface::SurfaceSubagentTerminalStatus::Failed,
                ..
            }
        )
    ));
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn threaded_sync_registry_stop_interrupts_the_hosted_child() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let cwd_path = cwd.path().to_path_buf();
    let config = config_in(cwd.path(), SubagentConfig::default());
    let request = tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({"mode": "sync",
                "description": "wait until stopped",
                "prompt": "mock_stream_delay_ms 30000"
            })
            .to_string(),
        ),
        ..subagent_request("threaded-sync-registry-stop")
    };
    let task_registry = TaskRegistry::new("threaded-sync-registry-stop".to_string());
    let worker_registry = task_registry.clone();
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "threaded-sync-registry-stop".to_string(),
        "threaded-sync-registry-stop".to_string(),
        0,
    ));
    let activity_ingress = Arc::new(CapturingActivityIngress::default());
    let observed_activity = activity_ingress.clone();
    let parent_cancel = CancelToken::new();
    let cleanup_cancel = parent_cancel.clone();
    let (result_tx, result_rx) = mpsc::channel();

    let worker = thread::spawn(move || {
        let mut events = EventFactory::new("threaded-sync-registry-stop".to_string());
        let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
        let instructions = ProjectInstructions::default();
        let memory = MemoryBlock::default();
        let mcp_registry = McpRegistry::default();
        let hooks = HookRunner::default();
        let mut cost_tracker = CostTracker::new(None);
        let mut event_error = None;
        let result = super::execute_subagent_tool_with_activity_ingress(
            None,
            &config,
            &cwd_path,
            &mut events,
            &mut sink,
            &request,
            0,
            &instructions,
            &memory,
            &mcp_registry,
            &hooks,
            false,
            &mut cost_tracker,
            &parent_cancel,
            &worker_registry,
            None,
            None,
            fake_child_executor::<io::Sink>,
            None,
            Some(activity_ingress),
            Some(controller),
            &mut event_error,
            None,
            None,
        )
        .expect("threaded sync stop result")
        .0;
        let _ = result_tx.send(result);
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    let task_id = loop {
        if let Some(task) = task_registry.list().into_iter().next()
            && task.status == deepanvil_core::task_types::TaskStatus::Running
            && observed_activity
                .events
                .lock()
                .expect("surface activity")
                .iter()
                .any(|event| {
                    matches!(
                        event.payload,
                        crate::child_agent_types::SubagentActivityPayload::ChildThreadBound { .. }
                    )
                })
        {
            break task.id;
        }
        assert!(
            Instant::now() < deadline,
            "threaded child never reached running"
        );
        thread::sleep(Duration::from_millis(10));
    };
    task_registry
        .request_stop(&task_id)
        .expect("request registry stop");

    let (stopped_by_registry, result) = match result_rx.recv_timeout(Duration::from_secs(2)) {
        Ok(result) => (true, result),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            cleanup_cancel.cancel();
            (
                false,
                result_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("parent cancellation must clean up delayed child"),
            )
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            panic!("threaded child result channel disconnected")
        }
    };
    worker.join().expect("join threaded child caller");
    host.shutdown().expect("shutdown runtime host");

    assert!(
        stopped_by_registry,
        "request_stop(task_id) did not interrupt the hosted child"
    );
    assert_eq!(result.status, tool_types::ToolStatus::Cancelled);
    assert_eq!(
        task_registry.get(&task_id).expect("registry task").status,
        deepanvil_core::task_types::TaskStatus::Stopped
    );
}

#[test]
fn stopping_one_hosted_sibling_does_not_cancel_the_other_or_the_parent() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let release_marker = cwd.path().join("release-sibling");
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 2;
    let config = config_in(cwd.path(), subagents);
    let requests = vec![
        hosted_request(
            "stop-one",
            "stop only this child",
            "mock_stream_delay_ms 10000",
        ),
        hosted_request(
            "finish-one",
            "finish sibling",
            &format!("mock_stream_release_marker {}", release_marker.display()),
        ),
    ];
    let task_registry = TaskRegistry::new("hosted-independent-cancel".to_string());
    let worker_registry = task_registry.clone();
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "hosted-independent-cancel".to_string(),
        "hosted-independent-cancel".to_string(),
        0,
    ));
    let activity_ingress = Arc::new(CapturingActivityIngress::default());
    let parent_cancel = CancelToken::new();
    let worker_cancel = parent_cancel.clone();
    let cwd_path = cwd.path().to_path_buf();
    let (result_tx, result_rx) = mpsc::channel();

    let worker = thread::spawn(move || {
        let result = execute_hosted_batch_for_test(
            config,
            cwd_path,
            requests,
            worker_cancel,
            worker_registry,
            activity_ingress,
            controller,
        );
        let _ = result_tx.send(result);
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    let stopped_task_id = loop {
        let tasks = task_registry.list();
        if tasks.len() == 2
            && tasks
                .iter()
                .all(|task| task.status == deepanvil_core::task_types::TaskStatus::Running)
        {
            break tasks
                .iter()
                .find(|task| task.description == "stop only this child")
                .expect("stopped sibling task")
                .id
                .clone();
        }
        assert!(Instant::now() < deadline, "siblings never reached running");
        thread::sleep(Duration::from_millis(10));
    };
    task_registry
        .request_stop(&stopped_task_id)
        .expect("stop one sibling");
    thread::sleep(Duration::from_millis(100));
    std::fs::write(&release_marker, "release\n").expect("release sibling");

    let execution = match result_rx.recv_timeout(Duration::from_secs(5)) {
        Ok(execution) => execution,
        Err(error) => {
            parent_cancel.cancel();
            panic!("hosted sibling batch did not finish: {error}");
        }
    };
    worker.join().expect("join hosted batch");
    host.shutdown().expect("shutdown runtime host");

    assert!(!parent_cancel.is_cancelled());
    assert_eq!(execution.results[0].0, RunStatus::Cancelled);
    assert_eq!(
        execution.results[0].1.status,
        tool_types::ToolStatus::Cancelled
    );
    assert_eq!(execution.results[1].0, RunStatus::Success);
    assert_eq!(
        execution.results[1].1.status,
        tool_types::ToolStatus::Completed
    );
}

/// A cancelled batch still answers for every child it accepted.
///
/// The children that never got a lease must come back as not started, not
/// as a missing result, and their records must be closed instead of
/// keeping a queue position after the turn is gone.
#[test]
fn a_cancelled_batch_reports_queued_children_as_not_started() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 1;
    subagents.limits.max_queued = 8;
    let config = config_in(cwd.path(), subagents);
    let requests = (0..3)
        .map(|index| {
            hosted_request(
                &format!("blocked-{index}"),
                &format!("blocked child {index}"),
                "mock_stream_delay_ms 10000",
            )
        })
        .collect::<Vec<_>>();
    let task_registry = TaskRegistry::new("hosted-batch-cancel".to_string());
    let worker_registry = task_registry.clone();
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "hosted-batch-cancel".to_string(),
        "hosted-batch-cancel".to_string(),
        0,
    ));
    let activity_ingress = Arc::new(CapturingActivityIngress::default());
    let parent_cancel = CancelToken::new();
    let worker_cancel = parent_cancel.clone();
    let cwd_path = cwd.path().to_path_buf();
    let (result_tx, result_rx) = mpsc::channel();

    let worker = thread::spawn(move || {
        let result = execute_hosted_batch_for_test(
            config,
            cwd_path,
            requests,
            worker_cancel,
            worker_registry,
            activity_ingress,
            controller,
        );
        let _ = result_tx.send(result);
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    while task_registry.list().len() < 3 || task_registry.active_subagent_lease_count() != 1 {
        assert!(
            Instant::now() < deadline,
            "the batch never reached one running child: {:?}",
            task_registry.list()
        );
        thread::sleep(Duration::from_millis(10));
    }
    parent_cancel.cancel();

    let execution = match result_rx.recv_timeout(Duration::from_secs(10)) {
        Ok(execution) => execution,
        Err(error) => panic!("cancelled batch did not finish: {error}"),
    };
    worker.join().expect("join hosted batch");
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(execution.results.len(), 3, "every child answers");
    assert!(
        execution
            .results
            .iter()
            .all(|(status, _)| *status == RunStatus::Cancelled),
        "a cancelled turn cancels the children it accepted: {:?}",
        execution
            .results
            .iter()
            .map(|(status, result)| (status.clone(), result.status.clone()))
            .collect::<Vec<_>>()
    );
    let statuses = task_registry
        .list()
        .into_iter()
        .map(|task| task.status)
        .collect::<Vec<_>>();
    assert!(
        statuses
            .iter()
            .all(|status| !deepanvil_core::task_types::TaskStatus::is_active(*status)),
        "no child is left live after the batch: {statuses:?}"
    );
    assert_eq!(task_registry.active_subagent_lease_count(), 0);
}

/// A synchronous batch is one caller, not one pool.
///
/// The children compete for the same leases as everything else: past the
/// limit they are accepted and recorded as waiting, no worker is spawned
/// for them, and each freed lease admits exactly one more.
#[test]
fn a_sync_batch_beyond_the_running_limit_queues_children_until_a_lease_frees() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 2;
    subagents.limits.max_queued = 16;
    let config = config_in(cwd.path(), subagents);
    let markers = (0..4)
        .map(|index| cwd.path().join(format!("release-{index}")))
        .collect::<Vec<_>>();
    let requests = (0..4)
        .map(|index| {
            hosted_request(
                &format!("queued-{index}"),
                &format!("queued child {index}"),
                &format!("mock_stream_release_marker {}", markers[index].display()),
            )
        })
        .collect::<Vec<_>>();
    let task_registry = TaskRegistry::new("hosted-batch-queue".to_string());
    let worker_registry = task_registry.clone();
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "hosted-batch-queue".to_string(),
        "hosted-batch-queue".to_string(),
        0,
    ));
    let activity_ingress = Arc::new(CapturingActivityIngress::default());
    let parent_cancel = CancelToken::new();
    let worker_cancel = parent_cancel.clone();
    let cwd_path = cwd.path().to_path_buf();
    let (result_tx, result_rx) = mpsc::channel();

    let worker = thread::spawn(move || {
        let result = execute_hosted_batch_for_test(
            config,
            cwd_path,
            requests,
            worker_cancel,
            worker_registry,
            activity_ingress,
            controller,
        );
        let _ = result_tx.send(result);
    });

    let statuses = |registry: &TaskRegistry| {
        registry
            .list()
            .into_iter()
            .map(|task| task.status)
            .collect::<Vec<_>>()
    };
    let running = |registry: &TaskRegistry| {
        statuses(registry)
            .into_iter()
            .filter(|status| *status == deepanvil_core::task_types::TaskStatus::Running)
            .count()
    };
    let completed = |registry: &TaskRegistry| {
        statuses(registry)
            .into_iter()
            .filter(|status| *status == deepanvil_core::task_types::TaskStatus::Completed)
            .count()
    };
    let wait_until = |condition: &dyn Fn() -> bool, what: &str| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !condition() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(10));
        }
    };

    // Two children hold the two leases; the other two are accepted and
    // waiting, with nothing started for them.
    wait_until(
        &|| running(&task_registry) == 2 && task_registry.list().len() == 4,
        "two running children and two accepted ones",
    );
    // The in-memory registry publishes insertion before the arbiter records
    // its decision. Take the same lock used by submit_subagent_with_intent.
    let queued = task_registry.scope_arbiter().serialize(|| {
        task_registry
            .list()
            .into_iter()
            .filter(|task| task.status == deepanvil_core::task_types::TaskStatus::Queued)
            .collect::<Vec<_>>()
    });
    assert_eq!(queued.len(), 2, "the rest wait instead of failing");
    for task in &queued {
        let record = task_registry.get(&task.id).expect("record");
        assert_eq!(
            record.wait_reason,
            Some(crate::task_view::WaitReason::ExecutionCapacity),
            "a queued child says why it waits"
        );
        assert!(
            record.started_at_ms.is_none(),
            "queued work must not have started: {record:?}"
        );
    }
    assert_eq!(
        task_registry.active_subagent_lease_count(),
        2,
        "accepted work that has not started holds no lease"
    );

    // Each released child returns exactly one lease to the queue.
    for (index, marker) in markers.iter().enumerate() {
        std::fs::write(marker, "release\n").expect("release child");
        let settled = index + 1;
        wait_until(
            &|| completed(&task_registry) >= settled,
            "a released child to finish",
        );
        assert!(
            task_registry.active_subagent_lease_count() <= 2,
            "the batch never exceeds the scope's running limit"
        );
    }

    let execution = match result_rx.recv_timeout(Duration::from_secs(10)) {
        Ok(execution) => execution,
        Err(error) => {
            parent_cancel.cancel();
            panic!("queued batch did not finish: {error}");
        }
    };
    worker.join().expect("join hosted batch");
    host.shutdown().expect("shutdown runtime host");

    assert!(
        execution
            .results
            .iter()
            .all(|(status, _)| *status == RunStatus::Success),
        "every accepted child eventually ran: {:?}",
        execution
            .results
            .iter()
            .map(|(status, result)| (status.clone(), result.status.clone()))
            .collect::<Vec<_>>()
    );
    assert_eq!(completed(&task_registry), 4);
    assert_eq!(task_registry.active_subagent_lease_count(), 0);
}

#[test]
fn parent_cancellation_propagates_to_every_hosted_child() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let mut subagents = SubagentConfig::default();
    subagents.limits.max_running = 2;
    let config = config_in(cwd.path(), subagents);
    let requests = vec![
        hosted_request("cancel-a", "cancel child a", "mock_stream_delay_ms 10000"),
        hosted_request("cancel-b", "cancel child b", "mock_stream_delay_ms 10000"),
    ];
    let task_registry = TaskRegistry::new("hosted-parent-cancel".to_string());
    let worker_registry = task_registry.clone();
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "hosted-parent-cancel".to_string(),
        "hosted-parent-cancel".to_string(),
        0,
    ));
    let activity_ingress = Arc::new(CapturingActivityIngress::default());
    let parent_cancel = CancelToken::new();
    let worker_cancel = parent_cancel.clone();
    let cwd_path = cwd.path().to_path_buf();
    let (result_tx, result_rx) = mpsc::channel();

    let worker = thread::spawn(move || {
        let result = execute_hosted_batch_for_test(
            config,
            cwd_path,
            requests,
            worker_cancel,
            worker_registry,
            activity_ingress,
            controller,
        );
        let _ = result_tx.send(result);
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let tasks = task_registry.list();
        if tasks.len() == 2
            && tasks
                .iter()
                .all(|task| task.status == deepanvil_core::task_types::TaskStatus::Running)
        {
            break;
        }
        assert!(Instant::now() < deadline, "children never reached running");
        thread::sleep(Duration::from_millis(10));
    }
    parent_cancel.cancel();

    let execution = result_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("parent cancellation must settle every child");
    worker.join().expect("join hosted batch");
    host.shutdown().expect("shutdown runtime host");

    assert!(execution.results.iter().all(|(status, result)| {
        *status == RunStatus::Cancelled && result.status == tool_types::ToolStatus::Cancelled
    }));
}

#[test]
fn hosted_sync_schema_request_uses_the_observable_runtime_route() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config_in(cwd.path(), SubagentConfig::default());
    let mut events = EventFactory::new("hosted-schema-route".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({"mode": "sync",
                "description": "schema child",
                "prompt": "mock_silent_final",
                "schema": { "type": "number" }
            })
            .to_string(),
        ),
        ..subagent_request("hosted-schema-route")
    };
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("hosted-schema-route".to_string());
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "hosted-schema-route".to_string(),
        "hosted-schema-route".to_string(),
        0,
    ));
    let activity_ingress = Arc::new(CapturingActivityIngress::default());
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool_with_activity_ingress(
        None,
        &config,
        cwd.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        false,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        unexpected_child_executor::<io::Sink>,
        None,
        Some(activity_ingress.clone()),
        Some(controller),
        &mut event_error,
        None,
        None,
    )
    .expect("hosted schema result");
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(result.status, tool_types::ToolStatus::Failed);
    assert_eq!(
        result.terminal().started,
        tool_types::ToolInvocationStarted::Yes
    );
    let activity = activity_ingress.events.lock().unwrap();
    assert!(activity.iter().any(|event| {
        matches!(
            event.payload,
            SubagentActivityPayload::ChildThreadBound { .. }
        )
    }));
    assert_eq!(
        activity
            .iter()
            .filter_map(|event| match event.payload {
                SubagentActivityPayload::Completed { ref status, .. } => Some(status),
                _ => None,
            })
            .collect::<Vec<_>>(),
        vec![&crate::runtime_surface::SurfaceSubagentTerminalStatus::Failed]
    );
    assert_eq!(
        task_registry.list()[0].status,
        deepanvil_core::task_types::TaskStatus::Failed
    );
}

#[test]
fn invalid_hosted_resume_is_rejected_before_admission() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config_in(cwd.path(), SubagentConfig::default());
    let mut events = EventFactory::new("hosted-resume-rejection".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = tool_types::ToolRequest {
        raw_arguments: Some(
            serde_json::json!({"mode": "sync",
                "description": "resume child",
                "prompt": "mock_silent_final",
                "resume_from": "missing-continuation"
            })
            .to_string(),
        ),
        ..subagent_request("hosted-resume-rejection")
    };
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("hosted-resume-rejection".to_string());
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "hosted-resume-rejection".to_string(),
        "hosted-resume-rejection".to_string(),
        0,
    ));
    let activity_ingress = Arc::new(CapturingActivityIngress::default());
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool_with_activity_ingress(
        None,
        &config,
        cwd.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        false,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        unexpected_child_executor::<io::Sink>,
        None,
        Some(activity_ingress.clone()),
        Some(controller),
        &mut event_error,
        None,
        None,
    )
    .expect("hosted resume rejection");
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(result.status, tool_types::ToolStatus::Failed);
    assert_eq!(
        result.terminal().started,
        tool_types::ToolInvocationStarted::No
    );
    assert!(result.error.as_deref().is_some_and(|error| {
        error.contains("failed to validate child continuation before admission")
    }));
    let tasks = task_registry.list();
    assert!(
        tasks.is_empty(),
        "invalid continuation must never be accepted: {tasks:?}"
    );
    assert!(task_registry.active_subagent_lease_count() == 0);
    assert!(activity_ingress.events.lock().unwrap().is_empty());
}

#[test]
fn hosted_surface_terminal_observes_committed_continuation_terminal() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config(SubagentConfig::default());
    let mut events = EventFactory::new("hosted-terminal-order".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = hosted_request(
        "hosted-terminal-order",
        "ordered terminal child",
        "mock_silent_final",
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("hosted-terminal-order".to_string());
    let activity_ingress = Arc::new(ContinuationCheckingActivityIngress::new(
        task_registry.clone(),
    ));
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool_with_activity_ingress(
        None,
        &config,
        cwd.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        false,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        silent_child_executor::<io::Sink>,
        None,
        Some(activity_ingress.clone()),
        None,
        &mut event_error,
        None,
        None,
    )
    .expect("ordered terminal result");
    assert_eq!(result.status, tool_types::ToolStatus::Completed);
    assert_eq!(
        activity_ingress
            .terminal_continuation_statuses
            .lock()
            .unwrap()
            .as_slice(),
        &[Some(ContinuationStatus::Completed)]
    );
    assert_eq!(
        activity_ingress
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| {
                matches!(event.payload, SubagentActivityPayload::Completed { .. })
            })
            .count(),
        1
    );
}

#[test]
fn hosted_terminal_commit_failure_returns_indeterminate_result() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config_in(cwd.path(), SubagentConfig::default());
    let mut events = EventFactory::new("hosted-terminal-failure".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = hosted_request(
        "hosted-terminal-failure",
        "terminal failure child",
        "mock_silent_final",
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("hosted-terminal-failure".to_string());
    let host = crate::runtime_host::RuntimeHost::start().expect("start runtime host");
    let controller = Arc::new(crate::agent_controller::AgentController::new(
        host.handle(),
        "hosted-terminal-failure".to_string(),
        "hosted-terminal-failure".to_string(),
        0,
    ));
    let activity_ingress = Arc::new(FailingTerminalActivityIngress::default());
    let mut event_error = None;

    let (result, _receipt) = super::execute_subagent_tool_with_activity_ingress(
        None,
        &config,
        cwd.path(),
        &mut events,
        &mut sink,
        &request,
        0,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        false,
        &mut cost_tracker,
        &cancel,
        &task_registry,
        None,
        None,
        unexpected_child_executor::<io::Sink>,
        None,
        Some(activity_ingress.clone()),
        Some(controller),
        &mut event_error,
        None,
        None,
    )
    .expect("hosted terminal failure result");
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(result.status, tool_types::ToolStatus::Indeterminate);
    assert!(result.error.as_deref().is_some_and(|error| {
        error.contains("surface terminal commit failed")
            && error.contains("Inspect external state before retrying")
    }));
    assert_eq!(
        activity_ingress
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| matches!(event.payload, SubagentActivityPayload::Completed { .. }))
            .count(),
        0
    );
}

#[test]
fn hosted_child_thread_binding_uses_the_canonical_task_identity() {
    let cwd = tempfile::tempdir().expect("temp cwd");
    let config = config_in(cwd.path(), SubagentConfig::default());
    let mut events = EventFactory::new("hosted-canonical-binding".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let request = hosted_request(
        "tool-call-is-not-task-id",
        "canonical binding child",
        "mock_silent_final",
    );
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let mut cost_tracker = CostTracker::new(None);
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("hosted-canonical-binding".to_string());
