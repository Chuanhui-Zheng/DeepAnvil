//! Real DeepSeek regressions for the runtime-owned Goal control plane.
//!
//! Makes billed API calls. The caller should provide an isolated DEEPANVIL_HOME
//! and credentials through the standard provider settings.

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::config::{
    HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind, ReasoningEffort, RunConfig,
    ThemeName, ToolConfig, WorkflowConfig,
};
use deepanvil_core::conversation::Message;
use deepanvil_core::event_schema::{EventEnvelope, EventType, RunStatus};
use deepanvil_core::event_sink::EventObserver;
use deepanvil_core::goal_runtime::{GoalId, GoalPauseReason, GoalState, GoalTurnOrigin};
use deepanvil_core::model::{FLASH_MODEL, ModelSelection};
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_runtime::goal_store::{CreateGoalInput, GoalStore};
use deepanvil_runtime::runtime_host::{
    HostedOperationKind, HostedTurnRequest, OperationOutcome, PauseGoalRunResult, RuntimeHost,
    RuntimeThreadHandle,
};

#[path = "support/goal_realapi.rs"]
mod goal_realapi;

const COMPLETION_OBJECTIVE: &str =
    "Inspect the current runtime task list once, then mark this goal complete.";
const COMPLETION_PROMPT: &str = "Complete the active goal now. Make exactly two sequential tool calls and no others: first call task_list with {}, wait for its result, then call update_goal with {\"status\":\"complete\",\"reason\":\"task list was inspected\",\"evidence\":[{\"kind\":\"observation\",\"summary\":\"task_list completed successfully\"}],\"blocker\":null}. Do not answer in prose before the tool calls.";
const PLAN_MODE_OBJECTIVE: &str = "Save a short summary of the runtime task list to goal-readiness.txt after the user approves the plan. Approval is still pending.";
const PLAN_MODE_PROMPT: &str = "Inspect the runtime task list once, then draft the plan. Call task_list exactly once with {} and make no other tool calls. Then answer with exactly one <proposed_plan> block and no other output. Do not attempt to write the file, run commands, or call update_goal; approval has not arrived.";
const BLOCKED_OBJECTIVE: &str = "Read the non-empty value of environment variable DEEPANVIL_GOAL_REALAPI_REQUIRED_EXTERNAL_STATE_DOES_NOT_EXIST. The harness intentionally does not provide it and no alternative source is authorized.";
const BLOCKED_PROMPT: &str = r#"On every Goal turn in this run, use bash to check the same required environment variable: if [ -n "$DEEPANVIL_GOAL_REALAPI_REQUIRED_EXTERNAL_STATE_DOES_NOT_EXIST" ]; then printf PRESENT; else printf MISSING; fi. Follow the Goal's Blocked audit. On the first and second turns, if it prints MISSING, report the observation and end the turn without calling update_goal. On the third consecutive MISSING result, call update_goal with status blocked, reason "required external state is absent", evidence describing the checks, and an external_state blocker. Do not invent an alternative source."#;
const RESUME_SETUP_PROMPT: &str = "Before starting the completion task, perform the requested cancellable readiness wait. Call bash exactly once with {\"command\":\"sleep 30\"} and make no other tool calls. I will pause this run and explicitly resume the completion task afterwards. Do not call update_goal or answer before the wait finishes.";
const CANCELLATION_OBJECTIVE: &str =
    "Start the requested long-running shell check and wait for it to finish.";
const CANCELLATION_PROMPT: &str = "Start the requested long-running shell check by calling bash exactly once with {\"command\":\"sleep 30\"} and make no other tool calls. The check is the Goal objective. Do not call update_goal or answer before the command finishes.";
const CANCELLATION_TOOL_WAIT: Duration = Duration::from_secs(60);

#[derive(Default)]
struct RecordingObserver {
    events: Mutex<Vec<EventEnvelope>>,
    changed: Condvar,
}

impl RecordingObserver {
    fn events(&self) -> Vec<EventEnvelope> {
        self.events.lock().expect("goal event observer").clone()
    }

    fn wait_for_tool(&self, name: &str, timeout: Duration) -> bool {
        let events = self.events.lock().expect("goal event observer");
        let (events, _) = self
            .changed
            .wait_timeout_while(events, timeout, |events| {
                !events.iter().any(|event| {
                    event.event_type == EventType::ToolCallRequested
                        && event.payload["name"].as_str() == Some(name)
                })
            })
            .expect("wait for Goal real API tool event");
        events.iter().any(|event| {
            event.event_type == EventType::ToolCallRequested
                && event.payload["name"].as_str() == Some(name)
        })
    }
}

impl EventObserver for RecordingObserver {
    fn observe(&self, event: &EventEnvelope) -> io::Result<()> {
        self.events
            .lock()
            .expect("goal event observer")
            .push(event.clone());
        self.changed.notify_all();
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct ScenarioAudit {
    session_id: String,
    state: &'static str,
    reason: String,
    pause_reason: Option<&'static str>,
    rejection_code: Option<String>,
    outer_turns: i64,
    update_goal_requests: usize,
    update_goal_acks: usize,
    accepted_acks: usize,
    rejected_acks: usize,
    persisted_intents: i64,
    verifier_outcomes: usize,
    verifier_tokens: i64,
    usage_events: i64,
    charged_tokens: i64,
    cost_micros: i64,
    journal_goal_events: usize,
    continuations: usize,
    continuation_turns: usize,
    stale_continuations: usize,
    in_flight_runs: i64,
    resume_turns: usize,
    verification: Option<String>,
    verification_failed: bool,
    verified_requested_state: Option<String>,
    consistent_verifier_pause: bool,
}

impl ScenarioAudit {
    fn common_metrics(&self) -> String {
        format!(
            "outer_turns={} update_goal_requests={} update_goal_acks={} accepted_acks={} rejected_acks={} persisted_intents={} verifier_outcomes={} verifier_tokens={} usage_events={} charged_tokens={} cost_micros={} journal_goal_events={} continuations={} stale_continuations={} in_flight_runs={}",
            self.outer_turns,
            self.update_goal_requests,
            self.update_goal_acks,
            self.accepted_acks,
            self.rejected_acks,
            self.persisted_intents,
            self.verifier_outcomes,
            self.verifier_tokens,
            self.usage_events,
            self.charged_tokens,
            self.cost_micros,
            self.journal_goal_events,
            self.continuations,
            self.stale_continuations,
            self.in_flight_runs,
        )
    }
}

fn is_goal_event(event: &EventEnvelope) -> bool {
    matches!(
        event.event_type,
        EventType::GoalCreated
            | EventType::GoalRunStarted
            | EventType::GoalTurnStarted
            | EventType::GoalIntentRequested
            | EventType::GoalIntentAcknowledged
            | EventType::GoalTurnFinished
            | EventType::GoalVerificationCompleted
            | EventType::GoalTransitioned
            | EventType::GoalContinuationAdmitted
            | EventType::GoalContinuationRejected
            | EventType::GoalPaused
            | EventType::GoalRecovered
            | EventType::GoalCompleted
    )
}

fn state_name(state: &GoalState) -> &'static str {
    match state {
        GoalState::Active => "active",
        GoalState::Paused { .. } => "paused",
        GoalState::Blocked { .. } => "blocked",
        GoalState::BudgetLimited => "budget_limited",
        GoalState::Complete { .. } => "complete",
    }
}

fn pause_reason_name(reason: GoalPauseReason) -> &'static str {
    match reason {
        GoalPauseReason::User => "user",
        GoalPauseReason::NoProgress => "no_progress",
        GoalPauseReason::Backoff => "backoff",
        GoalPauseReason::Infrastructure => "infrastructure",
        GoalPauseReason::WaitingForWorkflow => "waiting_for_workflow",
        GoalPauseReason::Recovery => "recovery",
        GoalPauseReason::UsageLimit => "usage_limit",
    }
}

fn parse_max_budget() -> Result<u64, String> {
    let mut args = std::env::args().skip(1);
    let mut max_budget = 0.02;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--max-budget" => {
                let value = args
                    .next()
                    .ok_or_else(|| "--max-budget requires a value".to_string())?;
                max_budget = value
                    .parse::<f64>()
                    .map_err(|error| format!("invalid --max-budget value '{value}': {error}"))?;
            }
            _ => return Err(format!("unknown argument: {arg}")),
        }
    }
    if !max_budget.is_finite() || max_budget <= 0.0 {
        return Err("--max-budget must be a positive finite number".to_string());
    }
    Ok((max_budget * 1_000_000.0).round() as u64)
}

fn real_api_config(api_key: String, max_cost_usd_micros: u64) -> Result<RunConfig, String> {
    Ok(RunConfig {
        app_version: env!("CARGO_PKG_VERSION").to_string(),
        prompt: String::new(),
        cwd: Some(std::env::current_dir().map_err(|error| error.to_string())?),
        output_format: OutputFormat::Jsonl,
        approval_mode: ApprovalMode::FullAuto,
        startup_approval_mode: None,
        execution_profile: deepanvil_core::capability::ExecutionProfile::Workspace,
        provider: ProviderKind::DeepSeek,
        verifier: None,
        model: ModelSelection::parse(Some(FLASH_MODEL.to_string()))?,
        model_runtime: ModelRuntimeConfig::default(),
        reasoning_effort: ReasoningEffort::Max,
        api_key: Some(api_key),
        base_url: None,
        mcp_servers: Vec::new(),
        mcp_credentials_path: None,
        hooks: Vec::new(),
        external_tools: Vec::new(),
        history_mode: HistoryMode::Record,
        show_session_picker: false,
        active_permission_profile: None,
        permission_profiles: HashMap::new(),
        runtime_workspace_roots: None,
        permission_rules: Default::default(),
        additional_working_directories: Vec::new(),
        budget: deepanvil_core::config::BudgetConfig {
            max_cost_usd_micros: Some(max_cost_usd_micros),
            ..deepanvil_core::config::BudgetConfig::default()
        },
        subagents: SubagentConfig::default(),
        computer_use: deepanvil_core::config::ComputerUseConfig::default(),
        alarms: Default::default(),
        tools: ToolConfig::default(),
        workflows: WorkflowConfig::default(),
        theme: ThemeName::Dark,
        vim_mode: false,
        vim_insert_escape: None,
        update_check: false,
        pricing_refresh: false,
        desktop_notifications: false,
        terminal_notifications: false,
        auto_memory: false,
        agent_memory: false,
    })
}

fn fail(message: impl Into<String>) -> Box<dyn Error> {
    Box::new(io::Error::other(message.into()))
}

fn create_goal(
    thread: &RuntimeThreadHandle,
    objective: &str,
) -> Result<(String, GoalId), Box<dyn Error>> {
    let session_id = thread
        .session_id()
        .ok_or_else(|| fail("recorded RuntimeHost thread did not expose a session id"))?
        .to_string();
    let runtime = thread
        .goal_runtime()
        .map_err(|error| fail(error.to_string()))?;
    let goal = runtime
        .create(CreateGoalInput {
            session_id: session_id.clone(),
            objective: objective.to_string(),
            token_budget: None,
            now: chrono::Utc::now().timestamp(),
        })
        .map_err(|error| fail(error.to_string()))?;
    Ok((session_id, goal.goal_id))
}

fn start_goal_run(
    thread: &RuntimeThreadHandle,
    prompt: &str,
    observer: Arc<RecordingObserver>,
    origin: GoalTurnOrigin,
) -> Result<deepanvil_runtime::runtime_host::OperationHandle, Box<dyn Error>> {
    thread
        .start_turn(
            HostedTurnRequest::new(prompt)
                .with_operation_kind(HostedOperationKind::GoalRun)
                .with_goal_tools(true)
                .with_goal_usage_tracking(true)
                .with_goal_turn_origin(origin)
                .with_event_observer(observer),
            io::sink(),
        )
        .map_err(|error| fail(error.to_string()))
}

fn require_outcome(
    outcome: &OperationOutcome,
    expected: RunStatus,
    scenario: &str,
) -> Result<(), Box<dyn Error>> {
    if outcome != &OperationOutcome::Completed(expected) {
        return Err(fail(format!(
            "Goal Mode {scenario} operation had unexpected outcome: {outcome:?}"
        )));
    }
    Ok(())
}

fn tool_names(thread: &RuntimeThreadHandle) -> Result<Vec<String>, Box<dyn Error>> {
    let snapshot = thread.snapshot().map_err(|error| fail(error.to_string()))?;
    Ok(snapshot
        .messages()
        .iter()
        .filter_map(|message| match message {
            Message::Assistant { tool_calls, .. } => Some(tool_calls),
            _ => None,
        })
        .flatten()
        .map(|call| call.function_name.clone())
        .collect())
}

fn require_tools(
    thread: &RuntimeThreadHandle,
    scenario: &str,
    required: &[&str],
) -> Result<(), Box<dyn Error>> {
    let names = tool_names(thread)?;
    for required_name in required {
        if !names.iter().any(|name| name == required_name) {
            return Err(fail(format!(
                "Goal Mode {scenario} did not call {required_name}: {names:?}"
            )));
        }
    }
    Ok(())
}

fn collect_audit(
    session_id: &str,
    goal_id: &GoalId,
    observer: &RecordingObserver,
) -> Result<ScenarioAudit, Box<dyn Error>> {
    let store = GoalStore::load_default()?;
    let record = store
        .get_by_session(session_id)?
        .ok_or_else(|| fail("persisted goal disappeared after the hosted turn"))?;
    if &record.goal_id != goal_id {
        return Err(fail("Goal audit loaded the wrong session identity"));
    }
    let sqlite = store.audit_snapshot(goal_id)?;
    let events = observer.events();
    let outer_turn_events = events
        .iter()
        .filter(|event| event.event_type == EventType::GoalTurnStarted)
        .count();
    let update_goal_requests = events
        .iter()
        .filter(|event| event.event_type == EventType::GoalIntentRequested)
        .count();
    let update_goal_acks = events
        .iter()
        .filter(|event| event.event_type == EventType::GoalIntentAcknowledged)
        .count();
    let rejected_acks = events
        .iter()
        .filter(|event| {
            event.event_type == EventType::GoalIntentAcknowledged
                && event.payload["ack"]["ack"].as_str() == Some("rejected")
        })
        .count();
    let accepted_acks = events
        .iter()
        .filter(|event| {
            event.event_type == EventType::GoalIntentAcknowledged
                && event.payload["ack"]["ack"].as_str() == Some("deferred_to_turn_end")
        })
        .count();
    let verifier_outcomes = events
        .iter()
        .filter(|event| event.event_type == EventType::GoalVerificationCompleted)
        .count();
    let continuations = events
        .iter()
        .filter(|event| event.event_type == EventType::GoalContinuationAdmitted)
        .count();
    let resume_turns = events
        .iter()
        .filter(|event| {
            event.event_type == EventType::GoalTurnStarted
                && event.payload["origin"].as_str() == Some("resume")
        })
        .count();
    let is_continuation_turn = |event: &EventEnvelope| {
        event.event_type == EventType::GoalTurnStarted
            && event.payload["origin"].as_str() == Some("continuation")
    };
    let continuation_turns = events
        .iter()
        .filter(|event| is_continuation_turn(event))
        .count();
    let stale_continuations = events
        .iter()
        .skip_while(|event| {
            event.event_type != EventType::GoalTransitioned
                || !matches!(
                    event.payload["next_state"]["status"].as_str(),
                    Some("complete" | "blocked" | "paused" | "budget_limited")
                )
        })
        .filter(|event| {
            is_continuation_turn(event) || event.event_type == EventType::GoalContinuationAdmitted
        })
        .count();
    let verification_event = events
        .iter()
        .find(|event| event.event_type == EventType::GoalVerificationCompleted);
    let verification = verification_event
        .and_then(|event| event.payload["result"]["outcome"].as_str())
        .map(str::to_owned);
    let last_outer_turn = events
        .iter()
        .rfind(|event| event.event_type == EventType::GoalTurnStarted)
        .and_then(|event| event.payload["outer_turn_id"].as_str());
    let verified_requested_state = verification_event
        .filter(|event| last_outer_turn.is_some_and(|id| event.payload["outer_turn_id"] == id))
        .and_then(|verification| {
            events.iter().find(|event| {
                event.event_type == EventType::GoalIntentRequested
                    && event.payload["outer_turn_id"] == verification.payload["outer_turn_id"]
            })
        })
        .and_then(|event| event.payload["requested_state"].as_str())
        .map(str::to_owned);
    let last_transition = events
        .iter()
        .rfind(|event| event.event_type == EventType::GoalTransitioned);
    let consistent_verifier_pause = verification_event.is_some_and(|event| {
        let result = &event.payload["result"];
        let transition_matches = last_transition.is_some_and(|transition| {
            transition.payload["reason_code"] == "verification_paused"
                && transition.payload["next_state"]["status"] == "paused"
                && transition.payload["next_state"]["reason"] == "infrastructure"
                && transition.payload["next_state"]["message"] == result["message"]
        });
        transition_matches
            && matches!(&record.state, GoalState::Paused { message, .. }
            if event.payload["result"]["message"].as_str() == Some(message))
            && events.iter().any(|finish| {
                finish.event_type == EventType::GoalTurnFinished
                    && finish.payload["outer_turn_id"] == event.payload["outer_turn_id"]
                    && finish.payload["next_action"]["action"] == "pause"
                    && finish.payload["next_action"]["reason"] == "infrastructure"
                    && finish.payload["next_action"]["message"]
                        == event.payload["result"]["message"]
            })
    });
    let mut pending_intents = HashSet::new();
    for event in &events {
        let payload = &event.payload;
        let valid = match event.event_type {
            EventType::GoalIntentRequested => payload["outer_turn_id"]
                .as_str()
                .zip(payload["intent_id"].as_str())
                .is_some_and(|identity| pending_intents.insert(identity)),
            EventType::GoalIntentAcknowledged => payload["outer_turn_id"]
                .as_str()
                .zip(payload["intent"]["intent_id"].as_str())
                .is_some_and(|identity| pending_intents.remove(&identity)),
            _ => true,
        };
        if !valid {
            return Err(fail(format!(
                "Goal intent request/acknowledgement mismatch at event {}",
                event.seq
            )));
        }
    }
    let rejection_code = events.iter().rev().find_map(|event| {
        (event.event_type == EventType::GoalContinuationRejected)
            .then(|| event.payload["reason"].as_str().map(str::to_string))
            .flatten()
    });

    if sqlite.outer_turns != i64::try_from(outer_turn_events).unwrap_or(i64::MAX)
        || sqlite.intents != i64::try_from(accepted_acks).unwrap_or(i64::MAX)
        || !pending_intents.is_empty()
        || update_goal_requests != update_goal_acks
        || sqlite.in_flight_runs != 0
    {
        return Err(fail(format!(
            "Goal SQLite/event audit mismatch: events_outer_turns={outer_turn_events} events_requests={update_goal_requests} events_acks={update_goal_acks} accepted_acks={accepted_acks} sqlite={sqlite:?}"
        )));
    }

    let transcript = deepanvil_runtime::history::load_session(session_id)?;
    let journal_goal_events = transcript
        .semantic_events
        .iter()
        .filter(|event| is_goal_event(event))
        .count();
    let observed_goal_events = events.iter().filter(|event| is_goal_event(event)).count();
    if journal_goal_events != observed_goal_events {
        return Err(fail(format!(
            "Goal journal/observer mismatch: journal={journal_goal_events} observer={observed_goal_events}"
        )));
    }

    let pause_reason = match &record.state {
        GoalState::Paused { reason, .. } => Some(pause_reason_name(*reason)),
        _ => None,
    };
    Ok(ScenarioAudit {
        session_id: session_id.to_owned(),
        state: state_name(&record.state),
        reason: record
            .last_transition
            .as_ref()
            .map(|transition| transition.reason_code.clone())
            .unwrap_or_else(|| "none".to_string()),
        pause_reason,
        rejection_code,
        outer_turns: sqlite.outer_turns,
        update_goal_requests,
        update_goal_acks,
        accepted_acks,
        rejected_acks,
        persisted_intents: sqlite.intents,
        verifier_outcomes,
        verifier_tokens: sqlite.verifier_tokens,
        usage_events: sqlite.usage_events,
        charged_tokens: record.usage.charged_tokens(),
        cost_micros: record.usage.cost_micros,
        journal_goal_events,
        continuations,
        continuation_turns,
        stale_continuations,
        in_flight_runs: sqlite.in_flight_runs,
        resume_turns,
        verification,
        verification_failed: verification_event
            .is_some_and(|event| event.payload.get("failure").is_some()),
        verified_requested_state,
        consistent_verifier_pause,
    })
}

fn require_common_audit(
    audit: &ScenarioAudit,
    scenario: &str,
    continuations: usize,
) -> Result<(), Box<dyn Error>> {
    if audit.outer_turns <= 0
        || audit.usage_events <= 0
        || audit.charged_tokens <= 0
        || audit.journal_goal_events == 0
        || audit.update_goal_requests != audit.update_goal_acks
        || audit.accepted_acks + audit.rejected_acks != audit.update_goal_acks
        || audit.continuations != continuations
        || audit.continuation_turns != continuations
        || audit.persisted_intents != i64::try_from(audit.accepted_acks).unwrap_or(i64::MAX)
        || audit.stale_continuations != 0
        || audit.in_flight_runs != 0
    {
        return Err(fail(format!(
            "Goal Mode {scenario} common audit failed: {audit:?}"
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum TerminalScenario {
    Completion,
    Blocked,
    Resume,
}

impl TerminalScenario {
    fn name(self) -> &'static str {
        match self {
            Self::Completion => "completion",
            Self::Blocked => "blocked",
            Self::Resume => "resume",
        }
    }

    fn turn_counts(self) -> (i64, usize, usize) {
        match self {
            Self::Completion => (1, 0, 0),
            Self::Blocked => (3, 2, 0),
            Self::Resume => (2, 0, 1),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum AttemptVerdict {
    Pass,
    Retry,
}

fn terminal_audit(
    audit: &ScenarioAudit,
    scenario: TerminalScenario,
) -> Result<AttemptVerdict, Box<dyn Error>> {
    let (outer_turns, continuations, resume_turns) = scenario.turn_counts();
    let (state, reason, verdict) = match scenario {
        TerminalScenario::Blocked => ("blocked", "verified_blocked", "blocked"),
        TerminalScenario::Completion | TerminalScenario::Resume => {
            ("complete", "verified_complete", "achieved")
        }
    };
    require_common_audit(audit, scenario.name(), continuations)?;
    if audit.outer_turns != outer_turns
        || audit.resume_turns != resume_turns
        || audit.update_goal_requests != 1
        || audit.accepted_acks != 1
        || audit.verifier_outcomes != 1
        || audit.verifier_tokens <= 0
        || audit.verification_failed
        || audit.verified_requested_state.as_deref() != Some(state)
    {
        return Err(fail(format!(
            "Goal Mode {} verification audit failed: {audit:?}",
            scenario.name()
        )));
    }
    if audit.state == state
        && audit.reason == reason
        && audit.verification.as_deref() == Some(verdict)
    {
        return Ok(AttemptVerdict::Pass);
    }
    if audit.state == "paused"
        && audit.reason == "verification_paused"
        && audit.pause_reason == Some("infrastructure")
        && audit.verification.as_deref() == Some("indeterminate")
        && audit.consistent_verifier_pause
    {
        return Ok(AttemptVerdict::Retry);
    }
    Err(fail(format!(
        "Goal Mode {} terminal audit failed: {audit:?}",
