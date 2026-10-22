use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use deepanvil_core::approval_types::{
    ApprovalDecision, ApprovalMode, ApprovalRequest, ApprovalResolution,
};
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{
    HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind, RunConfig, ThemeName, ToolConfig,
    WorkflowConfig,
};
use deepanvil_core::conversation::Message;
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::event_schema::{
    EVENT_SEQUENCE_RESERVATION_SIZE, EventEnvelope, EventFactory, EventPublicationStore, EventType,
    RunStatus,
};
use deepanvil_core::event_sink::{EventObserver, EventSink};
use deepanvil_core::hook_types::{HookConfig, HookEvent};
use deepanvil_core::mcp_types::McpServerConfig;
use deepanvil_core::model::ModelSelection;
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::task_types::TaskStatus;
use deepanvil_core::thread_identity::TurnId;
use deepanvil_mcp::McpRegistry;
use deepanvil_runtime::controller::{ThreadTurnOutcome, ThreadTurnRequest};
use deepanvil_runtime::history::{self, SessionTranscript};
use deepanvil_runtime::lifecycle::{RuntimeApprovalHandler, RuntimeTaskStatus};
use deepanvil_runtime::provider_stream::{
    RuntimeProviderSuspensionControl, RuntimeProviderSuspensionEvent,
};
use deepanvil_runtime::runtime_host::{
    GenerationAdmissionResult, GenerationContext, GenerationFence, HostedGenerationHandlers,
    HostedOperationKind, HostedOperationWriter, HostedTurnRequest, HostedWorkflowRequest,
    InterruptOperationResult, OperationOutcome, ResumeOperationResult, RuntimeHost,
    RuntimeHostError, RuntimeThreadMutation, RuntimeThreadStartRequest, RuntimeThreadState,
    SteerOperationResult, ThreadOperationExecutor, ThreadOperationOutcome,
};
use deepanvil_runtime::surface::{
    AttachResult, CompactionState, FreshAttachRequest, MutationReply, OperationPatch,
    OperationTerminal as SurfaceOperationTerminal, SurfaceAttachmentRole, SurfaceCapability,
    SurfaceEvent, SurfaceInteractionKind, SurfaceRequestId, SurfaceSubscriptionItem,
    WaitOperationTerminalResult,
};
use deepanvil_runtime::thread::RuntimeThread;

#[cfg(windows)]
const TEST_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg(not(windows))]
const TEST_TIMEOUT: Duration = Duration::from_secs(3);
const WORKFLOW_CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);
// Background completion includes starting worker threads (and, for saved
// workflows, Node), durable state publication and the fixture's provider work.
// These are liveness waits; keep the shorter cancellation contracts separate.
const BACKGROUND_WORK_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
struct OneShotProviderSuspension {
    requested: AtomicBool,
}

impl OneShotProviderSuspension {
    fn new() -> Self {
        Self {
            requested: AtomicBool::new(true),
        }
    }
}

impl RuntimeProviderSuspensionControl for OneShotProviderSuspension {
    fn take_suspension_request(&self) -> bool {
        self.requested.swap(false, Ordering::AcqRel)
    }
}

#[derive(Clone)]
struct ManualGate {
    state: Arc<(Mutex<GateState>, Condvar)>,
}

#[derive(Default)]
struct GateState {
    entered: bool,
    released: bool,
}

#[derive(Clone)]
struct CancelJoinGate {
    state: Arc<(Mutex<CancelJoinState>, Condvar)>,
}

#[derive(Default)]
struct CancelJoinState {
    entered: bool,
    cancel_seen: bool,
    released: bool,
    exited: bool,
}

impl CancelJoinGate {
    fn new() -> Self {
        Self {
            state: Arc::new((Mutex::new(CancelJoinState::default()), Condvar::new())),
        }
    }

    fn enter_wait_for_cancel_and_release(&self, cancel: &CancelToken) {
        let deadline = Instant::now() + TEST_TIMEOUT;
        let (state, changed) = &*self.state;
        let mut state = state.lock().unwrap();
        state.entered = true;
        changed.notify_all();
        while !cancel.is_cancelled() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "generation was not cancelled");
            let (next, _) = changed
                .wait_timeout(state, remaining.min(Duration::from_millis(5)))
                .unwrap();
            state = next;
        }
        state.cancel_seen = true;
        changed.notify_all();
        while !state.released {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "cancelled generation was not released"
            );
            let (next, timed_out) = changed.wait_timeout(state, remaining).unwrap();
            state = next;
            assert!(
                !timed_out.timed_out(),
                "cancelled generation was not released"
            );
        }
        state.exited = true;
        changed.notify_all();
    }

    fn wait_until_entered(&self) {
        self.wait_until(|state| state.entered, "generation did not enter executor");
    }

    fn wait_until_cancel_seen(&self) {
        self.wait_until(
            |state| state.cancel_seen,
            "generation did not observe cancellation",
        );
    }

    fn release(&self) {
        let (state, changed) = &*self.state;
        let mut state = state.lock().unwrap();
        state.released = true;
        changed.notify_all();
    }

    fn exited(&self) -> bool {
        self.state.0.lock().unwrap().exited
    }

    fn wait_until(&self, predicate: impl Fn(&CancelJoinState) -> bool, message: &str) {
        let deadline = Instant::now() + TEST_TIMEOUT;
        let (state, changed) = &*self.state;
        let mut state = state.lock().unwrap();
        while !predicate(&state) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "{message}");
            let (next, timed_out) = changed.wait_timeout(state, remaining).unwrap();
            state = next;
            assert!(!timed_out.timed_out(), "{message}");
        }
    }
}

impl ManualGate {
    fn new() -> Self {
        Self {
            state: Arc::new((Mutex::new(GateState::default()), Condvar::new())),
        }
    }

    fn enter_and_wait(&self) {
        let (state, changed) = &*self.state;
        let mut state = state.lock().unwrap();
        state.entered = true;
        changed.notify_all();
        while !state.released {
            state = changed.wait(state).unwrap();
        }
    }

    fn wait_until_entered(&self) {
        let deadline = Instant::now() + TEST_TIMEOUT;
        let (state, changed) = &*self.state;
        let mut state = state.lock().unwrap();
        while !state.entered {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "operation did not enter executor");
            let (next, timed_out) = changed.wait_timeout(state, remaining).unwrap();
            state = next;
            assert!(!timed_out.timed_out(), "operation did not enter executor");
        }
    }

    fn release(&self) {
        let (state, changed) = &*self.state;
        let mut state = state.lock().unwrap();
        state.released = true;
        changed.notify_all();
    }
}

enum TestBehavior {
    WaitForCancel {
        finished: Arc<AtomicBool>,
    },
    WaitForCancelAndRelease {
        gate: CancelJoinGate,
    },
    RecordUsageThenWaitForCancelAndRelease {
        gate: CancelJoinGate,
        input_tokens: u64,
        output_tokens: u64,
    },
    WaitForRelease {
        gate: ManualGate,
        status: RunStatus,
    },
    WaitForReleaseWithoutDrainingSteer {
        gate: ManualGate,
        status: RunStatus,
    },
    EmitEvent {
        message: String,
        status: RunStatus,
    },
    EmitSemanticAndTransient {
        message: String,
        status: RunStatus,
    },
    RecordUsage {
        input_tokens: u64,
        output_tokens: u64,
        status: RunStatus,
    },
    Panic,
}

struct ScriptedExecutor {
    behaviors: Mutex<VecDeque<TestBehavior>>,
    calls: AtomicUsize,
    generations: Mutex<Vec<(GenerationFence, bool)>>,
    turn_ids: Mutex<Vec<TurnId>>,
    prompts: Mutex<Vec<String>>,
    steer_inputs: Mutex<Vec<Vec<String>>>,
    task_states: Mutex<Vec<(String, RuntimeTaskStatus)>>,
    cancelled_on_entry: Mutex<Vec<bool>>,
    approval_modes: Mutex<Vec<ApprovalMode>>,
    workspace_read_roots: Mutex<Vec<Option<PathBuf>>>,
}

impl ScriptedExecutor {
    fn new(behaviors: impl IntoIterator<Item = TestBehavior>) -> Self {
        Self {
            behaviors: Mutex::new(behaviors.into_iter().collect()),
            calls: AtomicUsize::new(0),
            generations: Mutex::new(Vec::new()),
            turn_ids: Mutex::new(Vec::new()),
            prompts: Mutex::new(Vec::new()),
            steer_inputs: Mutex::new(Vec::new()),
            task_states: Mutex::new(Vec::new()),
            cancelled_on_entry: Mutex::new(Vec::new()),
            approval_modes: Mutex::new(Vec::new()),
            workspace_read_roots: Mutex::new(Vec::new()),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::Acquire)
    }

    fn generations(&self) -> Vec<(GenerationFence, bool)> {
        self.generations.lock().unwrap().clone()
    }

    fn turn_ids(&self) -> Vec<TurnId> {
        self.turn_ids.lock().unwrap().clone()
    }

    fn prompts(&self) -> Vec<String> {
        self.prompts.lock().unwrap().clone()
    }

    fn steer_inputs(&self) -> Vec<Vec<String>> {
        self.steer_inputs.lock().unwrap().clone()
    }

    fn task_states(&self) -> Vec<(String, RuntimeTaskStatus)> {
        self.task_states.lock().unwrap().clone()
    }

    fn cancelled_on_entry(&self) -> Vec<bool> {
        self.cancelled_on_entry.lock().unwrap().clone()
    }

    fn approval_modes(&self) -> Vec<ApprovalMode> {
        self.approval_modes.lock().unwrap().clone()
    }
}

impl ThreadOperationExecutor for ScriptedExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        events: &mut EventFactory,
        writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        self.workspace_read_roots
            .lock()
            .unwrap()
            .push(generation.config().tools.workspace_read_root.clone());
        self.cancelled_on_entry
            .lock()
            .unwrap()
            .push(cancel.is_cancelled());
        self.approval_modes
            .lock()
            .unwrap()
            .push(generation.config().approval_mode);
        self.generations
            .lock()
            .unwrap()
            .push((generation.fence(), generation.resumes_existing_turn()));
        self.turn_ids
            .lock()
            .unwrap()
            .push(request.turn_id().clone());
        self.prompts
            .lock()
            .unwrap()
            .push(request.prompt().to_string());
        let task = thread
            .lifecycle()
            .active_task()
            .expect("active generation task");
        self.task_states
            .lock()
            .unwrap()
            .push((task.id().to_string(), task.status()));
        let behavior = self
            .behaviors
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted executor behavior");
        match behavior {
            TestBehavior::WaitForCancel { finished } => {
                let deadline = Instant::now() + TEST_TIMEOUT;
                while !cancel.is_cancelled() {
                    assert!(Instant::now() < deadline, "operation was not cancelled");
                    std::thread::sleep(Duration::from_millis(5));
                }
                finished.store(true, Ordering::Release);
                Ok(RunStatus::Cancelled.into())
            }
            TestBehavior::WaitForCancelAndRelease { gate } => {
                gate.enter_wait_for_cancel_and_release(cancel);
                self.steer_inputs
                    .lock()
                    .unwrap()
                    .push(generation.drain_steer_inputs());
                thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
                Ok(RunStatus::Cancelled.into())
            }
            TestBehavior::RecordUsageThenWaitForCancelAndRelease {
                gate,
                input_tokens,
                output_tokens,
            } => {
                thread.session_mut().cost_tracker_mut().add_usage(
                    deepanvil_core::provider_types::Usage {
                        input_tokens,
                        output_tokens,
                        cache_tokens: 0,
                    },
                );
                gate.enter_wait_for_cancel_and_release(cancel);
                thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
                Ok(RunStatus::Cancelled.into())
            }
            TestBehavior::WaitForRelease { gate, status } => {
                gate.enter_and_wait();
                self.steer_inputs
                    .lock()
                    .unwrap()
                    .push(generation.drain_steer_inputs());
                Ok(status.into())
            }
            TestBehavior::WaitForReleaseWithoutDrainingSteer { gate, status } => {
                gate.enter_and_wait();
                Ok(status.into())
            }
            TestBehavior::EmitEvent { message, status } => {
                EventSink::new(writer, generation.config().output_format)
                    .emit(events.error(&message))?;
                Ok(status.into())
            }
            TestBehavior::EmitSemanticAndTransient { message, status } => {
                let mut sink = EventSink::new(writer, generation.config().output_format);
                let identity = deepanvil_core::thread_item_projection::ModelResponseIdentity::new(
                    deepanvil_core::thread_identity::TurnId::new(),
                );
                sink.emit(events.assistant_reasoning_delta(&identity, "transient reasoning"))?;
                sink.emit(events.assistant_message_delta(&identity, "transient message"))?;
                sink.emit(events.tool_output_delta("tool-1", "transient output"))?;
                sink.emit(events.error(&message))?;
                Ok(status.into())
            }
            TestBehavior::RecordUsage {
                input_tokens,
                output_tokens,
                status,
            } => {
                thread.session_mut().cost_tracker_mut().add_usage(
                    deepanvil_core::provider_types::Usage {
                        input_tokens,
                        output_tokens,
                        cache_tokens: 0,
                    },
                );
                Ok(status.into())
            }
            TestBehavior::Panic => panic!("scripted operation panic"),
        }
    }
}

#[derive(Clone, Default)]
struct SharedWriter {
    output: Arc<Mutex<Vec<u8>>>,
}

#[derive(Clone, Default)]
struct RecordingEventObserver {
    events: Arc<Mutex<Vec<EventEnvelope>>>,
}

impl RecordingEventObserver {
    fn count(&self, event_type: EventType) -> usize {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.event_type == event_type)
            .count()
    }

    fn events(&self) -> Vec<EventEnvelope> {
        self.events.lock().unwrap().clone()
    }
}

impl EventObserver for RecordingEventObserver {
    fn observe(&self, event: &EventEnvelope) -> io::Result<()> {
        self.events.lock().unwrap().push(event.clone());
        Ok(())
    }
}

fn assert_one_thread_event_sequence(
    observer: &RecordingEventObserver,
    thread_id: &str,
) -> Vec<EventEnvelope> {
    let events = observer.events();
    assert!(
        events.iter().all(|event| event.run_id == thread_id),
        "observer must receive events on the owning thread stream"
    );
    let sequences = events.iter().map(|event| event.seq).collect::<Vec<_>>();
    assert_eq!(
        sequences,
        (0..sequences.len() as u64).collect::<Vec<_>>(),
        "thread events must arrive in one unique contiguous sequence"
    );
    events
}

impl SharedWriter {
    fn json_events(&self) -> Vec<serde_json::Value> {
        let output = self.output.lock().unwrap();
        String::from_utf8(output.clone())
            .expect("utf8 event output")
            .lines()
            .map(|line| serde_json::from_str(line).expect("json event"))
            .collect()
    }
}

#[derive(Clone)]
struct ReservationCheckingWriter {
    output: SharedWriter,
    thread_id: String,
    expected_next_seq: u64,
}

#[derive(Clone)]
struct SemanticJournalCheckingWriter {
    output: SharedWriter,
    thread_id: String,
    expected_seq: u64,
    expected_message: String,
}

impl SemanticJournalCheckingWriter {
    fn new(
        output: SharedWriter,
        thread_id: impl Into<String>,
        expected_seq: u64,
        expected_message: impl Into<String>,
    ) -> Self {
        Self {
            output,
            thread_id: thread_id.into(),
            expected_seq,
            expected_message: expected_message.into(),
        }
    }
}

impl ReservationCheckingWriter {
    fn new(output: SharedWriter, thread_id: impl Into<String>, expected_next_seq: u64) -> Self {
        Self {
            output,
            thread_id: thread_id.into(),
            expected_next_seq,
        }
    }
}

impl Write for ReservationCheckingWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let transcript = history::load_session(&self.thread_id)?;
        assert_eq!(
            transcript.next_event_seq, self.expected_next_seq,
            "event sequence reservation must be durable before output delivery"
        );
        self.output.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

impl Write for SemanticJournalCheckingWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let transcript = history::load_session(&self.thread_id)?;
        let semantic_events = semantic_event_records(&transcript);
        assert!(
            semantic_events.iter().any(|event| {
                event["seq"] == self.expected_seq
                    && event["type"] == "error"
                    && event["payload"]["message"] == self.expected_message
            }),
            "semantic envelope must be durable before output delivery"
        );
        self.output.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

fn event_sequence_reservation_count(transcript: &SessionTranscript) -> usize {
    fs::read_to_string(&transcript.path)
        .expect("read plaintext transcript")
        .lines()
        .filter(|line| {
            serde_json::from_str::<serde_json::Value>(line)
                .is_ok_and(|record| record["type"] == "event.sequence.reserved")
        })
        .count()
}

fn semantic_event_records(transcript: &SessionTranscript) -> Vec<serde_json::Value> {
    fs::read_to_string(&transcript.path)
        .expect("read plaintext transcript")
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|record| record["type"] == "event.semantic")
        .filter_map(|record| record.get("event").cloned())
        .collect()
}

impl Write for SharedWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.output.lock().unwrap().extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Default)]
struct RecordingOutput {
    output: SharedWriter,
    generation_commits: Arc<Mutex<Vec<bool>>>,
}

impl RecordingOutput {
    fn generation_commits(&self) -> Vec<bool> {
        self.generation_commits.lock().unwrap().clone()
    }
}

impl Write for RecordingOutput {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.output.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

impl HostedOperationWriter for RecordingOutput {
    fn finish_generation(&mut self, commit_terminal: bool) -> io::Result<()> {
        self.generation_commits
            .lock()
            .unwrap()
            .push(commit_terminal);
        Ok(())
    }
}

struct DisconnectedWriter;

impl io::Write for DisconnectedWriter {
    fn write(&mut self, _buffer: &[u8]) -> io::Result<usize> {
        Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "event subscriber disconnected",
        ))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
struct AllowApprovalHandler {
    calls: Arc<AtomicUsize>,
}

impl RuntimeApprovalHandler for AllowApprovalHandler {
    fn resolve_interactive(
        &self,
        approval: &ApprovalRequest,
        _request: &deepanvil_core::tool_types::ToolRequest,
    ) -> io::Result<ApprovalResolution> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        Ok(ApprovalResolution {
            id: approval.id.clone(),
            decision: ApprovalDecision::Allow,
            reason: "generation-scoped approval allowed".to_string(),
        })
    }
}

#[derive(Clone)]
struct CancelledApprovalHandler {
    cancel: CancelToken,
    entered: Arc<AtomicBool>,
}

impl RuntimeApprovalHandler for CancelledApprovalHandler {
    fn resolve_interactive(
        &self,
        _approval: &ApprovalRequest,
        _request: &deepanvil_core::tool_types::ToolRequest,
    ) -> io::Result<ApprovalResolution> {
        self.entered.store(true, Ordering::Release);
        let deadline = Instant::now() + TEST_TIMEOUT;
        while !self.cancel.is_cancelled() {
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "approval generation was not cancelled",
                ));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "approval generation interrupted",
        ))
    }
}

fn wait_until_true(flag: &AtomicBool, message: &str) {
    let deadline = Instant::now() + TEST_TIMEOUT;
    while !flag.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "{message}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn test_config(cwd: PathBuf) -> RunConfig {
    let _ = isolated_deepanvil_home();
    RunConfig {
        app_version: "test".to_string(),
        prompt: String::new(),
        cwd: Some(cwd),
        output_format: OutputFormat::Jsonl,
        approval_mode: ApprovalMode::Suggest,
        startup_approval_mode: None,
        execution_profile: deepanvil_core::capability::ExecutionProfile::Workspace,
        provider: ProviderKind::Mock,
        verifier: None,
        model: ModelSelection::parse(None).unwrap(),
        model_runtime: ModelRuntimeConfig::default(),
        reasoning_effort: deepanvil_core::config::ReasoningEffort::Max,
        api_key: None,
        base_url: None,
        mcp_servers: Vec::new(),
        mcp_credentials_path: None,
        hooks: Vec::new(),
        external_tools: Vec::new(),
        history_mode: HistoryMode::Disabled,
        show_session_picker: false,
        active_permission_profile: None,
        permission_profiles: HashMap::new(),
        runtime_workspace_roots: None,
        permission_rules: Default::default(),
        additional_working_directories: Vec::new(),
        budget: Default::default(),
        subagents: SubagentConfig::default(),
        computer_use: deepanvil_core::config::ComputerUseConfig::default(),
        alarms: Default::default(),
        tools: ToolConfig {
            shell_enforcement_decision: Some(
                deepanvil_core::capability::SandboxEnforcementDecision::new(
                    deepanvil_core::capability::EnforcementState::Enforced,
                    "test-sandbox",
                    Vec::new(),
                ),
            ),
            ..ToolConfig::default()
        },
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

fn start_scripted_thread(
    executor: Arc<ScriptedExecutor>,
) -> (
    tempfile::TempDir,
    RuntimeHost,
    deepanvil_runtime::runtime_host::RuntimeThreadHandle,
) {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start_with_executor(executor).expect("start runtime host");
    let thread = host
        .start_thread(test_config(cwd.path().to_path_buf()), "runtime host test")
        .expect("start runtime thread");
    (cwd, host, thread)
}

fn wait_for_call_count(executor: &ScriptedExecutor, expected: usize) {
    let deadline = Instant::now() + TEST_TIMEOUT;
    while executor.call_count() != expected {
        assert!(
            Instant::now() < deadline,
            "executor did not reach {expected} calls"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn actor_owned_events_keep_one_contiguous_sequence_across_operations() {
    let executor = Arc::new(ScriptedExecutor::new([
        TestBehavior::EmitEvent {
            message: "first operation".to_string(),
