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
            status: RunStatus::Success,
        },
        TestBehavior::EmitEvent {
            message: "second operation".to_string(),
            status: RunStatus::Success,
        },
    ]));
    let (_cwd, host, thread) = start_scripted_thread(executor);
    let writer = SharedWriter::default();

    let first = thread
        .start_turn(HostedTurnRequest::new("first"), writer.clone())
        .expect("start first operation");
    assert_eq!(
        first
            .wait_timeout(TEST_TIMEOUT)
            .expect("first terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    let second = thread
        .start_turn(HostedTurnRequest::new("second"), writer.clone())
        .expect("start second operation");
    assert_eq!(
        second
            .wait_timeout(TEST_TIMEOUT)
            .expect("second terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );

    let events = writer.json_events();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["seq"], 0);
    assert_eq!(events[1]["seq"], 1);
    assert_eq!(events[0]["run_id"], events[1]["run_id"]);
    assert!(
        events[0]["run_id"]
            .as_str()
            .is_some_and(|run_id| !run_id.is_empty())
    );

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn recorded_event_sequence_is_reserved_once_and_restored_across_resume() {
    with_deepanvil_home(|_home| {
        let cwd = tempfile::tempdir().unwrap();
        let executor = Arc::new(ScriptedExecutor::new([
            TestBehavior::EmitEvent {
                message: "first recorded event".to_string(),
                status: RunStatus::Success,
            },
            TestBehavior::EmitEvent {
                message: "second recorded event".to_string(),
                status: RunStatus::Success,
            },
        ]));
        let host = RuntimeHost::start_with_executor(executor).expect("start runtime host");
        let mut config = test_config(cwd.path().to_path_buf());
        config.history_mode = HistoryMode::Record;
        let thread = host
            .start_thread(config, "record durable event sequence")
            .expect("start recorded thread");
        let thread_id = thread
            .session_id()
            .expect("recorded session id")
            .to_string();
        let output = SharedWriter::default();

        for prompt in ["first", "second"] {
            let operation = thread
                .start_turn(
                    HostedTurnRequest::new(prompt),
                    ReservationCheckingWriter::new(
                        output.clone(),
                        thread_id.clone(),
                        EVENT_SEQUENCE_RESERVATION_SIZE,
                    ),
                )
                .expect("start recorded turn");
            assert_eq!(
                operation
                    .wait_timeout(TEST_TIMEOUT)
                    .expect("recorded terminal")
                    .outcome(),
                &OperationOutcome::Completed(RunStatus::Success)
            );
        }

        let events = output.json_events();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["seq"], 0);
        assert_eq!(events[1]["seq"], 1);
        assert!(events.iter().all(|event| event["run_id"] == thread_id));
        let transcript = history::load_session(&thread_id).expect("load recorded transcript");
        assert_eq!(transcript.next_event_seq, EVENT_SEQUENCE_RESERVATION_SIZE);
        assert_eq!(event_sequence_reservation_count(&transcript), 1);
        assert_eq!(semantic_event_records(&transcript), events);
        host.shutdown().expect("shutdown first runtime host");

        let executor = Arc::new(ScriptedExecutor::new([TestBehavior::EmitEvent {
            message: "event after process resume".to_string(),
            status: RunStatus::Success,
        }]));
        let host = RuntimeHost::start_with_executor(executor).expect("restart runtime host");
        let mut config = test_config(cwd.path().to_path_buf());
        config.history_mode = HistoryMode::Resume(thread_id.clone());
        let resumed = host
            .start_thread(config, "resume durable event sequence")
            .expect("resume recorded thread");
        assert_eq!(resumed.thread_id(), thread_id);
        let resumed_output = SharedWriter::default();
        let operation = resumed
            .start_turn(
                HostedTurnRequest::new("resume"),
                ReservationCheckingWriter::new(
                    resumed_output.clone(),
                    thread_id.clone(),
                    EVENT_SEQUENCE_RESERVATION_SIZE * 2,
                ),
            )
            .expect("start resumed turn");
        assert_eq!(
            operation
                .wait_timeout(TEST_TIMEOUT)
                .expect("resumed terminal")
                .outcome(),
            &OperationOutcome::Completed(RunStatus::Success)
        );

        let events = resumed_output.json_events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["seq"], EVENT_SEQUENCE_RESERVATION_SIZE);
        assert_eq!(events[0]["run_id"], thread_id);
        let transcript = history::load_session(&thread_id).expect("reload resumed transcript");
        assert_eq!(
            transcript.next_event_seq,
            EVENT_SEQUENCE_RESERVATION_SIZE * 2
        );
        assert_eq!(event_sequence_reservation_count(&transcript), 2);
        let journal = semantic_event_records(&transcript);
        assert_eq!(journal.len(), 3);
        assert_eq!(journal[2], events[0]);

        host.shutdown().expect("shutdown resumed runtime host");
    });
}

#[test]
fn recorded_semantic_envelope_is_durable_before_output_delivery() {
    with_deepanvil_home(|_home| {
        let cwd = tempfile::tempdir().unwrap();
        let executor = Arc::new(ScriptedExecutor::new([TestBehavior::EmitEvent {
            message: "durable before visible".to_string(),
            status: RunStatus::Success,
        }]));
        let host = RuntimeHost::start_with_executor(executor).expect("start runtime host");
        let mut config = test_config(cwd.path().to_path_buf());
        config.history_mode = HistoryMode::Record;
        let thread = host
            .start_thread(config, "semantic event durability")
            .expect("start recorded thread");
        let thread_id = thread
            .session_id()
            .expect("recorded session id")
            .to_string();
        let output = SharedWriter::default();

        let operation = thread
            .start_turn(
                HostedTurnRequest::new("journal this event"),
                SemanticJournalCheckingWriter::new(
                    output.clone(),
                    thread_id.clone(),
                    0,
                    "durable before visible",
                ),
            )
            .expect("start recorded turn");
        assert_eq!(
            operation
                .wait_timeout(TEST_TIMEOUT)
                .expect("recorded terminal")
                .outcome(),
            &OperationOutcome::Completed(RunStatus::Success)
        );

        let output_events = output.json_events();
        assert_eq!(output_events.len(), 1);
        let transcript = history::load_session(&thread_id).expect("load recorded transcript");
        let semantic_events = semantic_event_records(&transcript);
        assert_eq!(semantic_events.len(), 1);
        assert_eq!(semantic_events[0], output_events[0]);

        host.shutdown().expect("shutdown runtime host");
    });
}

#[test]
fn recorded_transient_deltas_do_not_enter_the_semantic_journal() {
    with_deepanvil_home(|_home| {
        let cwd = tempfile::tempdir().unwrap();
        let executor = Arc::new(ScriptedExecutor::new([
            TestBehavior::EmitSemanticAndTransient {
                message: "only semantic terminal".to_string(),
                status: RunStatus::Success,
            },
        ]));
        let host = RuntimeHost::start_with_executor(executor).expect("start runtime host");
        let mut config = test_config(cwd.path().to_path_buf());
        config.history_mode = HistoryMode::Record;
        let thread = host
            .start_thread(config, "transient journal exclusion")
            .expect("start recorded thread");
        let thread_id = thread
            .session_id()
            .expect("recorded session id")
            .to_string();
        let output = SharedWriter::default();

        let operation = thread
            .start_turn(HostedTurnRequest::new("stream then finish"), output.clone())
            .expect("start recorded turn");
        assert_eq!(
            operation
                .wait_timeout(TEST_TIMEOUT)
                .expect("recorded terminal")
                .outcome(),
            &OperationOutcome::Completed(RunStatus::Success)
        );

        let output_events = output.json_events();
        assert_eq!(output_events.len(), 4);
        assert_eq!(output_events[0]["type"], "assistant.reasoning.delta");
        assert_eq!(output_events[1]["type"], "assistant.message.delta");
        assert_eq!(output_events[2]["type"], "tool.output.delta");
        assert_eq!(output_events[3]["type"], "error");
        let transcript = history::load_session(&thread_id).expect("load recorded transcript");
        assert_eq!(
            semantic_event_records(&transcript),
            [output_events[3].clone()]
        );

        host.shutdown().expect("shutdown runtime host");
    });
}

#[test]
fn forked_event_sequence_resets_for_the_new_thread_identity() {
    with_deepanvil_home(|_home| {
        let cwd = tempfile::tempdir().unwrap();
        let parent_writer = history::SessionWriter::start(
            cwd.path(),
            "mock",
            None,
            "parent with reserved sequence",
        )
        .expect("start parent transcript");
        parent_writer
            .reserve_through(EVENT_SEQUENCE_RESERVATION_SIZE)
            .expect("reserve parent event sequence");
        let parent = history::load_session("latest").expect("load parent transcript");
        let parent_id = parent.meta.session_id;

        let executor = Arc::new(ScriptedExecutor::new([TestBehavior::EmitEvent {
            message: "first fork event".to_string(),
            status: RunStatus::Success,
        }]));
        let host = RuntimeHost::start_with_executor(executor).expect("start runtime host");
        let mut config = test_config(cwd.path().to_path_buf());
        config.history_mode = HistoryMode::Fork(parent_id.clone());
        let fork = host
            .start_thread(config, "fork durable event sequence")
            .expect("start forked thread");
        let fork_id = fork.session_id().expect("forked session id").to_string();
        assert_ne!(fork_id, parent_id);
        let output = SharedWriter::default();
        let operation = fork
            .start_turn(
                HostedTurnRequest::new("fork"),
                ReservationCheckingWriter::new(
                    output.clone(),
                    fork_id.clone(),
                    EVENT_SEQUENCE_RESERVATION_SIZE,
                ),
            )
            .expect("start fork turn");
        assert_eq!(
            operation
                .wait_timeout(TEST_TIMEOUT)
                .expect("fork terminal")
                .outcome(),
            &OperationOutcome::Completed(RunStatus::Success)
        );

        let events = output.json_events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["seq"], 0);
        assert_eq!(events[0]["run_id"], fork_id);
        let fork_transcript = history::load_session(&fork_id).expect("load fork transcript");
        assert_eq!(
            fork_transcript.next_event_seq,
            EVENT_SEQUENCE_RESERVATION_SIZE
        );
        assert_eq!(event_sequence_reservation_count(&fork_transcript), 1);
        assert_eq!(semantic_event_records(&fork_transcript), events);
        assert_eq!(
            history::load_session(&parent_id)
                .expect("reload parent transcript")
                .next_event_seq,
            EVENT_SEQUENCE_RESERVATION_SIZE
        );

        host.shutdown().expect("shutdown runtime host");
    });
}

#[test]
fn legacy_recorded_thread_without_reservation_starts_at_zero() {
    with_deepanvil_home(|_home| {
        let cwd = tempfile::tempdir().unwrap();
        let _legacy_writer =
            history::SessionWriter::start(cwd.path(), "mock", None, "legacy transcript")
                .expect("start legacy transcript");
        let legacy = history::load_session("latest").expect("load legacy transcript");
        assert_eq!(legacy.next_event_seq, 0);
        assert!(semantic_event_records(&legacy).is_empty());
        let thread_id = legacy.meta.session_id;

        let executor = Arc::new(ScriptedExecutor::new([TestBehavior::EmitEvent {
            message: "first legacy event".to_string(),
            status: RunStatus::Success,
        }]));
        let host = RuntimeHost::start_with_executor(executor).expect("start runtime host");
        let mut config = test_config(cwd.path().to_path_buf());
        config.history_mode = HistoryMode::Resume(thread_id.clone());
        let thread = host
            .start_thread(config, "resume legacy transcript")
            .expect("resume legacy thread");
        let output = SharedWriter::default();
        let operation = thread
            .start_turn(HostedTurnRequest::new("legacy"), output.clone())
            .expect("start legacy turn");
        assert_eq!(
            operation
                .wait_timeout(TEST_TIMEOUT)
                .expect("legacy terminal")
                .outcome(),
            &OperationOutcome::Completed(RunStatus::Success)
        );

        let events = output.json_events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["seq"], 0);
        assert_eq!(events[0]["run_id"], thread_id);
        let transcript = history::load_session(&thread_id).expect("reload legacy transcript");
        assert_eq!(transcript.next_event_seq, EVENT_SEQUENCE_RESERVATION_SIZE);
        assert_eq!(event_sequence_reservation_count(&transcript), 1);
        assert_eq!(semantic_event_records(&transcript), events);

        host.shutdown().expect("shutdown runtime host");
    });
}

#[test]
fn headless_session_envelope_owns_events_and_hooks_once_in_order() {
    let cwd = tempfile::tempdir().unwrap();
    let hook_log = cwd.path().join("session-hooks.log");
    let quoted_hook_log = format!(
        "'{}'",
        hook_log.display().to_string().replace('\'', "'\\''")
    );
    let mut config = test_config(cwd.path().to_path_buf());
    config.hooks = vec![
        HookConfig {
            event: HookEvent::SessionStart,
            command: format!("printf 'session_start\\n' >> {quoted_hook_log}"),
            tool: None,
        },
        HookConfig {
            event: HookEvent::SessionEnd,
            command: format!("printf 'session_end\\n' >> {quoted_hook_log}"),
            tool: None,
        },
    ];
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::EmitEvent {
        message: "turn event".to_string(),
        status: RunStatus::Success,
    }]));
    let host = RuntimeHost::start_with_executor(executor).expect("start runtime host");
    let thread = host
        .start_thread(config, "headless session")
        .expect("start runtime thread");
    let writer = SharedWriter::default();

    let operation = thread
        .start_turn(
            HostedTurnRequest::headless_session("inspect repo"),
            writer.clone(),
        )
        .expect("start headless session");
    assert_eq!(
        operation
            .wait_timeout(TEST_TIMEOUT)
            .expect("headless terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );

    let events = writer.json_events();
    assert_eq!(
        events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["session.started", "error", "session.completed"]
    );
    assert_eq!(
        events
            .iter()
            .map(|event| event["seq"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert!(
        events
            .iter()
            .all(|event| event["run_id"] == events[0]["run_id"])
    );
    assert_eq!(
        std::fs::read_to_string(hook_log).expect("session hook log"),
        "session_start\nsession_end\n"
    );

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn headless_session_writer_failure_is_typed_before_turn_execution() {
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::EmitEvent {
        message: "must not execute".to_string(),
        status: RunStatus::Success,
    }]));
    let (_cwd, host, thread) = start_scripted_thread(Arc::clone(&executor));

    let operation = thread
        .start_turn(
            HostedTurnRequest::headless_session("inspect repo"),
            DisconnectedWriter,
        )
        .expect("start failing headless session");
    assert_eq!(
        operation
            .wait_timeout(TEST_TIMEOUT)
            .expect("writer failure terminal")
            .outcome(),
        &OperationOutcome::ExecutionFailed {
            kind: io::ErrorKind::BrokenPipe,
            message: "event subscriber disconnected".to_string(),
        }
    );
    assert_eq!(executor.call_count(), 0);

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn goal_tools_require_persistent_session_before_turn_execution() {
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::EmitEvent {
        message: "must not execute".to_string(),
        status: RunStatus::Success,
    }]));
    let (_cwd, host, thread) = start_scripted_thread(Arc::clone(&executor));
    assert!(thread.session_id().is_none());

    let result = thread.start_turn(
        HostedTurnRequest::new("goal").with_goal_tools(true),
        SharedWriter::default(),
    );
    let error = match result {
        Err(error) => error,
        Ok(operation) => {
            let terminal = operation
                .wait_timeout(TEST_TIMEOUT)
                .expect("unexpected goal turn terminal");
            host.shutdown().expect("shutdown runtime host");
            panic!("goal tools without a persistent session reached the executor: {terminal:?}");
        }
    };

    assert!(
        matches!(
            &error,
            RuntimeHostError::ThreadStartFailed { message }
                if message.contains("goal tools") && message.contains("persistent session")
        ),
        "unexpected admission error: {error:?}"
    );
    assert_eq!(executor.call_count(), 0);
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn host_shutdown_joins_headless_session_before_terminal_completion() {
    let finished = Arc::new(AtomicBool::new(false));
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::WaitForCancel {
        finished: Arc::clone(&finished),
    }]));
    let (_cwd, host, thread) = start_scripted_thread(executor);
    let writer = SharedWriter::default();
    let operation = thread
        .start_turn(
            HostedTurnRequest::headless_session("long headless session"),
            writer.clone(),
        )
        .expect("start headless session");

    host.shutdown().expect("shutdown runtime host");

    assert!(finished.load(Ordering::Acquire));
    assert_eq!(
        operation
            .wait_timeout(TEST_TIMEOUT)
            .expect("shutdown terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Cancelled)
    );
    let events = writer.json_events();
    assert_eq!(
        events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["session.started", "session.completed"]
    );
    assert_eq!(events[1]["payload"]["status"], "cancelled");
    assert_eq!(events[0]["seq"], 0);
    assert_eq!(events[1]["seq"], 1);
}

#[test]
fn operation_completion_is_independent_of_handle_lifetime() {
    let gate = ManualGate::new();
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::WaitForRelease {
        gate: gate.clone(),
        status: RunStatus::Success,
    }]));
    let (_cwd, host, thread) = start_scripted_thread(executor);

    let operation = thread
        .start_turn(HostedTurnRequest::new("inspect repo"), io::sink())
        .expect("start turn");
    gate.wait_until_entered();
    let operation_id = operation.id();
    let completion = operation.completion();
    drop(operation);
    drop(thread);

    gate.release();
    let terminal = completion
        .wait_timeout(TEST_TIMEOUT)
        .expect("operation terminal");
    assert_eq!(terminal.operation_id(), operation_id);
    assert_eq!(
        terminal.outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn concurrent_start_is_rejected_without_replacing_active_operation() {
    let gate = ManualGate::new();
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::WaitForRelease {
        gate: gate.clone(),
        status: RunStatus::Success,
    }]));
    let (_cwd, host, thread) = start_scripted_thread(Arc::clone(&executor));

    let active = thread
        .start_turn(HostedTurnRequest::new("first"), io::sink())
        .expect("start first turn");
    gate.wait_until_entered();

    let error = thread
        .start_turn(HostedTurnRequest::new("second"), io::sink())
        .expect_err("second turn must be rejected");
    assert_eq!(
        error,
        RuntimeHostError::OperationActive {
            operation_id: active.id(),
        }
    );
    assert_eq!(executor.call_count(), 1);

    gate.release();
    assert_eq!(
        active
            .wait_timeout(TEST_TIMEOUT)
            .expect("first operation terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn stale_interrupt_cannot_cancel_a_newer_operation() {
    let first_finished = Arc::new(AtomicBool::new(false));
    let second_gate = ManualGate::new();
    let executor = Arc::new(ScriptedExecutor::new([
        TestBehavior::WaitForCancel {
            finished: Arc::clone(&first_finished),
        },
        TestBehavior::WaitForRelease {
            gate: second_gate.clone(),
            status: RunStatus::Success,
        },
    ]));
    let (_cwd, host, thread) = start_scripted_thread(executor);

    let first = thread
        .start_turn(HostedTurnRequest::new("first"), io::sink())
        .expect("start first turn");
    assert_eq!(
        thread
            .interrupt_operation(first.id())
            .expect("interrupt first operation"),
        InterruptOperationResult::Requested {
            generation: first.initial_generation(),
        }
    );
    assert_eq!(
        first
            .wait_timeout(TEST_TIMEOUT)
            .expect("cancelled first terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Cancelled)
    );
    assert!(first_finished.load(Ordering::Acquire));

    let second = thread
        .start_turn(HostedTurnRequest::new("second"), io::sink())
        .expect("start second turn");
    second_gate.wait_until_entered();
    assert_eq!(
        thread
            .interrupt_operation(first.id())
            .expect("reject stale interrupt"),
        InterruptOperationResult::Stale {
            requested_operation_id: first.id(),
            active: second.initial_generation(),
        }
    );
    assert!(second.completion().try_terminal().is_none());

    second_gate.release();
    assert_eq!(
        second
            .wait_timeout(TEST_TIMEOUT)
            .expect("second operation terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn interrupt_waits_for_sync_subagent_cleanup_before_accepting_next_turn() {
    let cwd = tempfile::tempdir().unwrap();
    let config = test_config(cwd.path().to_path_buf());
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread(config, "sync subagent interrupt")
        .expect("start runtime thread");
    let observer = Arc::new(RecordingEventObserver::default());
    let operation = thread
        .start_turn(
            HostedTurnRequest::new("subagent mock_stream_delay_ms 5000")
                .with_event_observer(observer.clone()),
            io::sink(),
        )
        .expect("start sync subagent turn");

    assert_eq!(
        operation.interrupt().expect("interrupt sync subagent"),
        InterruptOperationResult::Requested {
            generation: operation.initial_generation(),
        }
    );
    assert_eq!(
        operation
            .wait_timeout(TEST_TIMEOUT)
            .expect("cancelled sync subagent terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Cancelled)
    );
    assert_eq!(observer.count(EventType::SubagentStarted), 0);
    assert_eq!(observer.count(EventType::SubagentCompleted), 0);
    let next = thread
        .start_turn(HostedTurnRequest::new("mock_usage"), io::sink())
        .expect("accept next turn after sync child join");
    assert_eq!(
        next.wait_timeout(TEST_TIMEOUT)
            .expect("next turn terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn parent_waits_for_async_agent_while_child_thread_remains_addressable() {
    let cwd = tempfile::tempdir().unwrap();
    let release_marker = cwd.path().join("release-async-agent");
    let mut config = test_config(cwd.path().to_path_buf());
    config.approval_mode = ApprovalMode::FullAuto;
    let host = RuntimeHost::start().expect("start runtime host");
    let host_handle = host.handle();
    let thread = host
        .start_thread(config, "async agent thread")
        .expect("start runtime thread");
    let observer = Arc::new(RecordingEventObserver::default());
    let operation = thread
        .start_turn(
            HostedTurnRequest::new(format!(
                "subagent async mock_stream_release_marker {}",
                release_marker.display()
            ))
            .with_event_observer(observer.clone()),
            io::sink(),
        )
        .expect("start parent turn");

    let deadline = Instant::now() + TEST_TIMEOUT;
    let registry_agent = loop {
        let registry = host_handle.agent_registry_snapshot(thread.thread_id());
        if let Some(agent) = registry
            .agents
            .into_iter()
            .find(|agent| !agent.thread_id.is_empty())
        {
            break agent;
        }
        assert!(
            Instant::now() < deadline,
            "launched child never published its thread binding"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    let child_thread_id = registry_agent.thread_id.clone();
    assert_ne!(child_thread_id, thread.thread_id());
    assert!(
        host_handle.resolve_live_thread(&child_thread_id).is_ok(),
        "child thread must remain live while the parent waits"
    );
    std::fs::write(&release_marker, b"release").expect("release async child");
    let parent_completion_timeout = if cfg!(windows) {
        Duration::from_secs(30)
    } else {
        Duration::from_secs(10)
    };
    assert_eq!(
        operation
            .wait_timeout(parent_completion_timeout)
            .expect("parent turn terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn an_agent_launched_after_a_finished_turn_starts_its_child_thread() {
    let cwd = tempfile::tempdir().unwrap();
    let release_marker = cwd.path().join("release-async-agent");
    let mut config = test_config(cwd.path().to_path_buf());
    config.approval_mode = ApprovalMode::FullAuto;
    let host = RuntimeHost::start().expect("start runtime host");
    let host_handle = host.handle();
    let thread = host
        .start_thread(config, "agent after a finished turn")
        .expect("start runtime thread");
    // A finished user turn leaves a completed main-session task in the
    // session's registry, which the agent's child thread shares.
    let first = thread
        .start_turn(
            HostedTurnRequest::new("mock_usage").with_task_description("first turn"),
            io::sink(),
        )
        .expect("start the first turn");
    assert_eq!(
        first
            .wait_timeout(TEST_TIMEOUT)
            .expect("first turn terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );

    // A queued prompt or a background-agent wake starts its turn without a
    // surface operation, so its async agent runs on a child thread.
    let operation = thread
        .start_turn(
            HostedTurnRequest::new(format!(
                "subagent async mock_stream_release_marker {}",
                release_marker.display()
            )),
            io::sink(),
        )
        .expect("start the agent turn");
    let deadline = Instant::now() + BACKGROUND_WORK_TIMEOUT;
    loop {
        let failed = thread
            .task_registry()
            .list()
            .into_iter()
            .find(|task| task.status == TaskStatus::Failed);
        assert!(
            failed.is_none(),
            "the agent failed to start: {:?}",
            failed.and_then(|task| thread.task_registry().get(&task.id)?.error)
        );
        if host_handle
            .agent_registry_snapshot(thread.thread_id())
            .agents
            .iter()
            .any(|agent| !agent.thread_id.is_empty())
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the agent never published its child thread"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    std::fs::write(&release_marker, b"release").expect("release the agent");
    assert_eq!(
        operation
            .wait_timeout(BACKGROUND_WORK_TIMEOUT)
            .expect("agent turn terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    host.shutdown().expect("shutdown runtime host");
}

#[cfg(unix)]
#[test]
fn foreground_interrupt_does_not_stop_registered_async_subagent_worker() {
    let finished = Arc::new(AtomicBool::new(false));
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::WaitForCancel {
        finished: Arc::clone(&finished),
    }]));
    let (_cwd, host, thread) = start_scripted_thread(Arc::clone(&executor));
    let registry = thread.task_registry();
    let task = registry.create_subagent("durable async child".to_string(), None);
    let mut child = std::process::Command::new("sh")
        .arg("-c")
        .arg("exec sleep 5")
        .spawn()
        .expect("spawn async worker fixture");
    let pid = child.id();
    registry.mark_worker_spawned(&task.id, pid).unwrap();
    registry.mark_running(&task.id).unwrap();

    let foreground = thread
        .start_turn(HostedTurnRequest::new("foreground"), io::sink())
        .expect("start foreground turn");
    wait_for_call_count(&executor, 1);
    foreground.interrupt().expect("interrupt foreground turn");
    assert_eq!(
        foreground
            .wait_timeout(TEST_TIMEOUT)
            .expect("foreground terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Cancelled)
    );
    assert!(finished.load(Ordering::Acquire));
    let background = registry.get(&task.id).expect("async task survives");
    assert_eq!(background.status, TaskStatus::Running);
    assert_eq!(background.worker_pid, Some(pid));
    assert!(child.try_wait().expect("inspect async worker").is_none());

    child.kill().expect("stop async worker fixture");
    child.wait().expect("reap async worker fixture");
    registry
        .fail(&task.id, "test cleanup".to_string())
        .expect("mark fixture terminal");
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn hosted_turn_selects_its_own_workspace_for_reads() {
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::EmitEvent {
        message: "done".into(),
        status: RunStatus::Success,
    }]));
    let (parent, host, thread) = start_scripted_thread(Arc::clone(&executor));
    let other = tempfile::tempdir().unwrap();
    let mut config = test_config(other.path().to_path_buf());
    config.tools.workspace_read_root = Some(parent.path().canonicalize().unwrap());
    thread
        .start_turn_with_config(
            HostedTurnRequest::new("read in other workspace"),
            io::sink(),
            config,
        )
        .unwrap()
        .wait_timeout(TEST_TIMEOUT)
        .unwrap();
    assert_eq!(
        *executor.workspace_read_roots.lock().unwrap(),
        vec![Some(other.path().canonicalize().unwrap())]
    );
    host.shutdown().unwrap();
}

#[test]
fn hosted_turn_uses_per_turn_config_task_id_and_idle_snapshot() {
    let gate = ManualGate::new();
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::WaitForRelease {
        gate: gate.clone(),
        status: RunStatus::Success,
    }]));
    let (_cwd, host, thread) = start_scripted_thread(Arc::clone(&executor));
    let initial = thread.snapshot().expect("read idle snapshot");
    assert_eq!(initial.thread_id(), thread.thread_id());
    assert_eq!(
        initial.active_task_id(),
        Some(format!("{}:task-1", initial.thread_id()).as_str())
    );

    let mut turn_config = test_config(PathBuf::from("."));
    turn_config.approval_mode = ApprovalMode::FullAuto;
    let operation = thread
        .start_turn_with_config(
            HostedTurnRequest::new("configured turn").with_task_id("turn-42"),
            io::sink(),
            turn_config,
        )
        .expect("start configured turn");
    gate.wait_until_entered();
    assert_eq!(
        thread
            .snapshot()
            .expect_err("running snapshot must be rejected"),
        RuntimeHostError::OperationActive {
            operation_id: operation.id(),
        }
    );

    gate.release();
    operation
        .wait_timeout(TEST_TIMEOUT)
        .expect("configured turn terminal");
    assert_eq!(executor.approval_modes(), vec![ApprovalMode::FullAuto]);
    assert_eq!(executor.task_states()[0].0, "turn-42");
    assert_eq!(
        thread
            .snapshot()
            .expect("read completed snapshot")
            .active_task_id(),
        Some("turn-42")
    );

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn actor_owned_start_preserves_preloaded_session_usage_and_injected_mcp_registry() {
    let cwd = tempfile::tempdir().unwrap();
    let transcript_path = cwd.path().join("resume.jsonl");
    let mut meta = history::create_meta(cwd.path(), "mock", None, "resumed thread");
    meta.session_id = "actor-resume-session".to_string();
    let mut meta_json = serde_json::to_value(&meta).expect("serialize session meta");
    meta_json
        .as_object_mut()
        .expect("session meta object")
        .insert(
            "type".to_string(),
            serde_json::Value::String("session.meta".to_string()),
        );
    // The file holds the conversation the thread resumes: Esc takes back
    // what the file holds, so that a later resume agrees with it.
    let saved_prompt = serde_json::json!({
        "type": "conversation.message",
        "id": format!("item_{}", uuid::Uuid::now_v7()),
        "turn_id": format!("turn_{}", uuid::Uuid::now_v7()),
        "message": { "role": "user", "content": "resumed prompt" },
    });
    std::fs::write(&transcript_path, format!("{meta_json}\n{saved_prompt}\n"))
        .expect("write resume transcript");
    let baseline = UsageTotals {
        input_tokens: 120,
        output_tokens: 30,
        cache_tokens: 40,
        estimated_cost_usd: 0.25,
        service: Default::default(),
    };
    let transcript = SessionTranscript {
        meta,
        messages: vec![
            Message::system("original system".to_string()),
            Message::user("resumed prompt".to_string()),
        ],
        deliveries: Vec::new(),
        repeat_tool_streak: None,
        compactions: Vec::new(),
        summaries: Vec::new(),
        usage: Some(baseline),
        plan: None,
        completion_status: Some("success".to_string()),
        completion_error: None,
        next_event_seq: 0,
        semantic_events: Vec::new(),
        nested_instructions: Vec::new(),
        written_instruction_sources: Vec::new(),
        path: transcript_path,
    };
    let mut config = test_config(cwd.path().to_path_buf());
    config.history_mode = HistoryMode::Resume("actor-resume-session".to_string());
    config.mcp_servers.push(McpServerConfig {
        name: "must-not-start".to_string(),
        command: Some("deepanvil-missing-mcp-command".to_string()),
        ..Default::default()
    });
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread_with_request(
            RuntimeThreadStartRequest::new(config, "ignored title")
                .with_preloaded(transcript)
                .with_mcp_registry(McpRegistry::default()),
        )
        .expect("start resumed actor thread");

    assert_eq!(thread.thread_id(), "actor-resume-session");
    assert!(
        thread
            .startup_warnings()
            .iter()
            .all(|warning| !warning.contains("must-not-start")),
        "the injected registry must bypass config-time MCP startup: {:?}",
        thread.startup_warnings()
    );
    let snapshot = thread.snapshot().expect("read resumed snapshot");
    assert_eq!(snapshot.usage_totals(), baseline);
    assert!(snapshot.messages().iter().any(
        |message| matches!(message, Message::User { content, .. } if content == "resumed prompt")
    ));
    let typed_history = thread
        .read_surface_history()
        .expect("read runtime-owned typed history");
    assert!(typed_history.iter().any(|message| matches!(
        message,
        deepanvil_runtime::surface::SurfaceHistoryMessage::User { content, .. }
            if content.as_str() == "resumed prompt"
    )));
    assert_eq!(
        thread
            .backtrack_last_user()
            .expect("backtrack actor-owned session")
            .map(|prompt| prompt.text),
        Some("resumed prompt".to_string())
    );
    assert!(
        !thread
            .snapshot()
            .expect("read backtracked snapshot")
            .messages()
            .iter()
            .any(|message| matches!(message, Message::User { .. }))
    );

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn typed_idle_session_commands_mutate_only_actor_owned_state() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread(test_config(cwd.path().to_path_buf()), "idle mutation")
        .expect("start runtime thread");

    thread
        .mutate(RuntimeThreadMutation::SetModel(Some(
            "deepseek-v4-pro".to_string(),
        )))
        .expect("set actor model");
    thread
        .mutate(RuntimeThreadMutation::AddPinnedContext(
            "remember this".to_string(),
        ))
        .expect("add pinned context");
    thread
        .mutate(RuntimeThreadMutation::ReplaceSkillContext(Some(
            "skill context".to_string(),
        )))
        .expect("replace skill context");

    let snapshot = thread.snapshot().expect("read mutated snapshot");
    assert!(
        snapshot
            .conversation()
            .internal_context
            .get(deepanvil_core::conversation::SKILL_CONTEXT_FRAGMENT_ID)
            .map(|fragment| fragment.content.as_str())
            .is_some_and(|context| context.contains("skill context"))
    );
    assert!(snapshot.messages().iter().any(|message| {
        matches!(message, Message::User { content, pinned: true, .. } if content == "remember this")
    }));

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn idle_session_commands_are_rejected_while_operation_owns_thread() {
    let gate = ManualGate::new();
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::WaitForRelease {
        gate: gate.clone(),
        status: RunStatus::Success,
    }]));
    let (_cwd, host, thread) = start_scripted_thread(executor);
    let operation = thread
        .start_turn(HostedTurnRequest::new("active turn"), io::sink())
        .expect("start active turn");
    gate.wait_until_entered();

    assert_eq!(
        thread
            .mutate(RuntimeThreadMutation::AddPinnedContext(
                "must not race".to_string(),
            ))
            .expect_err("running mutation must be rejected"),
        RuntimeHostError::OperationActive {
            operation_id: operation.id(),
        }
    );
    assert_eq!(
        thread
            .backtrack_last_user()
            .expect_err("running backtrack must be rejected"),
        RuntimeHostError::OperationActive {
            operation_id: operation.id(),
        }
    );

    gate.release();
    operation
        .wait_timeout(TEST_TIMEOUT)
        .expect("active turn terminal");
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn logical_turn_resume_waits_for_join_and_publishes_one_terminal() {
    let first_gate = CancelJoinGate::new();
    let second_gate = ManualGate::new();
    let executor = Arc::new(ScriptedExecutor::new([
        TestBehavior::WaitForCancelAndRelease {
            gate: first_gate.clone(),
        },
        TestBehavior::WaitForRelease {
            gate: second_gate.clone(),
            status: RunStatus::Success,
        },
    ]));
    let (_cwd, host, thread) = start_scripted_thread(Arc::clone(&executor));

    let factory_generations = Arc::new(Mutex::new(Vec::new()));
    let observed_generations = Arc::clone(&factory_generations);
    let output = RecordingOutput::default();
    let turn_id = TurnId::new();
    let operation = thread
        .start_turn_with_output(
            HostedTurnRequest::new("one logical turn")
                .with_turn_id(turn_id.clone())
                .with_generation_handlers(move |generation, cancel| {
                    observed_generations
                        .lock()
                        .unwrap()
                        .push((generation, cancel.is_cancelled()));
                    HostedGenerationHandlers::default()
                }),
            output.clone(),
        )
        .expect("start logical turn");
    first_gate.wait_until_entered();
    let first_generation = operation.initial_generation();
    assert_eq!(first_generation.operation_id(), operation.id());
    assert_eq!(first_generation.generation_id().as_u64(), 0);
    assert_eq!(
        thread
            .admit_generation(first_generation)
            .expect("admit first generation"),
        GenerationAdmissionResult::Accepted {
            generation: first_generation,
        }
    );
    assert_eq!(
        operation.resume().expect("reject uninterrupted resume"),
        ResumeOperationResult::NotInterrupted {
            generation: first_generation,
        }
    );

    assert_eq!(
        operation.interrupt().expect("interrupt first generation"),
        InterruptOperationResult::Requested {
            generation: first_generation,
        }
    );
    first_gate.wait_until_cancel_seen();
    assert_eq!(
        thread
            .admit_generation(first_generation)
            .expect("reject cancelled generation"),
        GenerationAdmissionResult::Rejected {
            requested: first_generation,
            active: Some(first_generation),
        }
    );
    assert_eq!(
        operation.steer("too late").expect("reject cancelled steer"),
        SteerOperationResult::Rejected {
            requested_operation_id: operation.id(),
            active: Some(first_generation),
        }
    );
    assert_eq!(
        operation.resume().expect("queue resume"),
        ResumeOperationResult::Queued {
            generation: first_generation,
        }
    );
    assert_eq!(
        operation.resume().expect("coalesce duplicate resume"),
        ResumeOperationResult::AlreadyQueued {
            generation: first_generation,
        }
    );
    assert_eq!(executor.call_count(), 1);
    assert!(operation.completion().try_terminal().is_none());

    first_gate.release();
    wait_for_call_count(&executor, 2);
    second_gate.wait_until_entered();
    assert!(first_gate.exited());
    let second_generation = match thread.state().expect("read resumed state") {
        RuntimeThreadState::Running { generation, .. } => generation,
        state => panic!("expected running generation, got {state:?}"),
    };
    assert_eq!(second_generation.operation_id(), operation.id());
    assert_eq!(second_generation.generation_id().as_u64(), 1);
    assert_eq!(
        thread
            .admit_generation(first_generation)
            .expect("reject replaced generation"),
        GenerationAdmissionResult::Rejected {
            requested: first_generation,
            active: Some(second_generation),
        }
    );
    assert_eq!(
        thread
            .admit_generation(second_generation)
            .expect("admit resumed generation"),
        GenerationAdmissionResult::Accepted {
            generation: second_generation,
        }
    );
    assert_eq!(
        operation
            .steer("steer resumed generation")
            .expect("steer resumed generation"),
        SteerOperationResult::Accepted {
            generation: second_generation,
        }
    );

    second_gate.release();
    let terminal = operation
        .wait_timeout(TEST_TIMEOUT)
        .expect("logical turn terminal");
    assert_eq!(terminal.operation_id(), operation.id());
    assert_eq!(
        terminal.outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    assert_eq!(operation.completion().try_terminal(), Some(terminal));
    assert_eq!(
        thread
            .admit_generation(second_generation)
            .expect("reject completed generation"),
        GenerationAdmissionResult::Rejected {
            requested: second_generation,
            active: None,
        }
    );
    assert_eq!(
        executor.generations(),
        vec![(first_generation, false), (second_generation, true)]
    );
    assert_eq!(executor.turn_ids(), vec![turn_id.clone(), turn_id]);
    let task_states = executor.task_states();
    assert_eq!(task_states.len(), 2);
    assert_eq!(task_states[0].0, task_states[1].0);
    assert_eq!(task_states[0].1, RuntimeTaskStatus::Running);
    assert_eq!(task_states[1].1, RuntimeTaskStatus::Running);
    assert_eq!(executor.cancelled_on_entry(), vec![false, false]);
    assert_eq!(
        executor.steer_inputs(),
        vec![
            Vec::<String>::new(),
            vec!["steer resumed generation".to_string()]
        ]
    );
    assert_eq!(
        *factory_generations.lock().unwrap(),
        vec![(first_generation, false), (second_generation, false)]
    );
    assert_eq!(output.generation_commits(), vec![false, true]);

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn actor_owned_steer_is_operation_fenced_and_drained_once() {
    let first_gate = ManualGate::new();
    let second_gate = ManualGate::new();
    let executor = Arc::new(ScriptedExecutor::new([
        TestBehavior::WaitForRelease {
            gate: first_gate.clone(),
            status: RunStatus::Success,
        },
        TestBehavior::WaitForRelease {
            gate: second_gate.clone(),
            status: RunStatus::Success,
        },
    ]));
    let (_cwd, host, thread) = start_scripted_thread(Arc::clone(&executor));

    let first = thread
        .start_turn(HostedTurnRequest::new("first"), io::sink())
        .expect("start first turn");
    first_gate.wait_until_entered();
    let first_generation = first.initial_generation();
    assert_eq!(
        first.steer("steer once").expect("admit steer"),
        SteerOperationResult::Accepted {
            generation: first_generation,
        }
    );
    first_gate.release();
    assert_eq!(
        first
            .wait_timeout(TEST_TIMEOUT)
            .expect("first terminal")
            .outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    assert_eq!(
        executor.steer_inputs(),
        vec![vec!["steer once".to_string()]]
    );

    let second = thread
        .start_turn(HostedTurnRequest::new("second"), io::sink())
        .expect("start second turn");
    second_gate.wait_until_entered();
    let second_generation = second.initial_generation();
    assert_eq!(
        first.steer("stale steer").expect("reject stale steer"),
        SteerOperationResult::Rejected {
            requested_operation_id: first.id(),
            active: Some(second_generation),
        }
    );
    second_gate.release();
    second.wait_timeout(TEST_TIMEOUT).expect("second terminal");
    assert_eq!(executor.steer_inputs().len(), 2);
    assert!(executor.steer_inputs()[1].is_empty());

    host.shutdown().expect("shutdown runtime host");
}

/// A background agent that finished and still owes the main conversation its
/// result, as the task tool leaves one it launched without waiting.
fn finish_background_agent(
    thread: &deepanvil_runtime::runtime_host::RuntimeThreadHandle,
    description: &str,
) {
    let registry = thread.task_registry();
    let agent = registry.create_subagent(description.to_string(), None);
    registry.mark_subagent_result_pending(&agent.id);
    registry
        .complete(&agent.id, format!("{description}: done"))
        .expect("finish the agent");
}

/// What an interactive surface does when it attaches: bind the prompt queue
/// and observe the turns the thread starts on its own.
fn attach_interactive_surface(thread: &deepanvil_runtime::runtime_host::RuntimeThreadHandle) {
    thread
        .prompt_queue(deepanvil_runtime::prompt_queue::PromptQueueAction::List)
        .expect("bind the prompt queue");
    thread.set_prompt_queue_event_observer(Arc::new(|_: &EventEnvelope| Ok(())));
}

#[test]
fn a_finished_background_agent_wakes_the_idle_main_thread() {
    let gate = ManualGate::new();
    let executor = Arc::new(ScriptedExecutor::new([TestBehavior::WaitForRelease {
        gate: gate.clone(),
        status: RunStatus::Success,
    }]));
    let (_cwd, host, thread) = start_scripted_thread(Arc::clone(&executor));
    attach_interactive_surface(&thread);

    finish_background_agent(&thread, "survey the crate");

    gate.wait_until_entered();
    let prompts = executor.prompts();
    assert_eq!(prompts.len(), 1, "{prompts:?}");
    assert!(
        prompts[0].starts_with("[Background agents finished"),
        "{prompts:?}"
    );
    gate.release();

    host.shutdown().expect("shutdown runtime host");
}

mod alarm_firing {
    use super::*;
    use deepanvil_runtime::prompt_queue::{PromptQueueAction, PromptQueueInput};
    use deepanvil_runtime::runtime_host::{
        ALARM_WAKE_PROMPT, AlarmControl, CHILD_RESULTS_WAKE_PROMPT, RuntimeThreadHandle,
        RuntimeWake,
    };
    use deepanvil_runtime::{Alarm, AlarmHold, AlarmStore, alarm_notice};
    use serde_json::{Value, json};
    use std::io::{BufRead, BufReader, Read};
    use std::net::{TcpListener, TcpStream};
    use std::sync::mpsc::{self, Receiver, RecvTimeoutError};

    pub(super) const START: i64 = 1_800_000_000_000;
    pub(super) const MINUTE: i64 = 60_000;
    const PASS: Duration = Duration::from_millis(50);
    pub(super) const LIVENESS: Duration = Duration::from_secs(30);
    pub(super) const AGENT_LIVENESS: Duration = LIVENESS;

    pub(super) struct Provider {
        requests: Receiver<Request>,
        _stop: mpsc::Sender<()>,
    }

    pub(super) struct Request {
        body: Value,
        socket: TcpStream,
    }

    impl Request {
        fn messages(&self) -> &[Value] {
            self.body["messages"].as_array().unwrap()
        }

        pub(super) fn body(&self) -> &Value {
            &self.body
        }

        pub(super) fn has_context(&self, text: &str) -> bool {
            self.messages().iter().any(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_str()
                        .is_some_and(|content| content.contains(text))
            })
        }

        fn alarm_notices(&self) -> Vec<&str> {
            self.messages()
                .iter()
                .filter(|message| message["role"] == "system")
                .filter_map(|message| message["content"].as_str())
                .filter(|text| text.starts_with("<alarm id=\""))
                .collect()
        }

        pub(super) fn last_tool(&self) -> &str {
            self.messages()
                .iter()
                .rev()
                .find(|message| message["role"] == "tool")
                .expect("tool response")["content"]
                .as_str()
                .unwrap()
        }

        pub(super) fn last_user(&self) -> &str {
            self.messages()
                .iter()
                .rev()
                .find(|message| message["role"] == "user")
                .unwrap()["content"]
                .as_str()
                .unwrap()
        }

        pub(super) fn reply(mut self, response: Value) {
            let body = format!("data: {response}\n\ndata: [DONE]\n\n");
            write!(self.socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }

        pub(super) fn finish(self) {
            self.reply(
                json!({"choices": [{"delta": {"content": "done"}, "finish_reason": "stop"}]}),
            );
        }

        pub(super) fn reject(mut self, message: &str) {
            write!(self.socket, "HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{message}", message.len()).unwrap();
        }

        pub(super) fn call(self, id: &str, name: &str, arguments: Value) {
            self.reply(json!({"choices": [{
                "delta": {"reasoning_content": "Call the tool.", "tool_calls": [{
                    "index": 0, "id": id, "type": "function",
                    "function": {"name": name, "arguments": arguments.to_string()}
                }]}, "finish_reason": "tool_calls"
            }]}));
        }
    }

    impl Provider {
        pub(super) fn new(config: &mut RunConfig) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            config.provider = ProviderKind::DeepSeek;
            config.api_key = Some("test-only".into());
            config.base_url = Some(format!("http://{}", listener.local_addr().unwrap()));
            listener.set_nonblocking(true).unwrap();
            let (requests, received) = mpsc::channel();
            let (stop, stopped) = mpsc::channel();
            std::thread::spawn(move || {
                loop {
                    match listener.accept() {
                        Ok((socket, _)) => {
                            socket.set_nonblocking(false).unwrap();
                            socket.set_read_timeout(Some(LIVENESS)).unwrap();
                            let mut reader = BufReader::new(&socket);
                            let mut length = None;
                            loop {
                                let mut line = String::new();
                                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                                if line == "\r\n" {
                                    break;
                                }
                                if let Some((key, value)) = line.split_once(':')
                                    && key.eq_ignore_ascii_case("content-length")
                                {
                                    length = Some(value.trim().parse().unwrap());
                                }
                            }
                            let mut body = vec![0; length.unwrap()];
                            reader.read_exact(&mut body).unwrap();
                            if requests
                                .send(Request {
                                    body: serde_json::from_slice(&body).unwrap(),
                                    socket,
                                })
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            if !matches!(stopped.recv_timeout(PASS), Err(RecvTimeoutError::Timeout))
                            {
                                break;
                            }
                        }
                        Err(error) => panic!("accept provider request: {error}"),
                    }
                }
            });
            Self {
                requests: received,
                _stop: stop,
            }
        }

        pub(super) fn next(&self) -> Request {
            self.next_with_timeout(LIVENESS)
        }

        pub(super) fn next_with_timeout(&self, timeout: Duration) -> Request {
            self.requests.recv_timeout(timeout).expect("model request")
        }

        pub(super) fn quiet_for(&self, passes: usize) {
            for _ in 0..passes {
                assert!(
                    matches!(
                        self.requests.recv_timeout(PASS),
                        Err(RecvTimeoutError::Timeout)
                    ),
                    "unexpected model request"
                );
            }
