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
