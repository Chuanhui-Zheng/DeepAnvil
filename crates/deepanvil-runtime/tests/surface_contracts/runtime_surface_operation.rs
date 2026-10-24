use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{
    HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind, RunConfig, ThemeName, ToolConfig,
    WorkflowConfig,
};
#[cfg(unix)]
use deepanvil_core::cost_types::UsageTotals as RecordedUsageTotals;
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::model::ModelSelection;
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_runtime::runtime_host::{
    GenerationContext, HostedTurnRequest, RuntimeHost, RuntimeThreadHandle,
    ThreadOperationExecutor, ThreadOperationOutcome,
};
#[cfg(unix)]
use deepanvil_runtime::runtime_host::RuntimeHostError;
use deepanvil_runtime::surface::*;
use deepanvil_runtime::thread::RuntimeThread;
use deepanvil_runtime::thread_store::SessionStore;
#[cfg(unix)]
use deepanvil_runtime::thread_store::ThreadStore;

use crate::test_home_guard;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);
const RESTART_CHILD_ENV: &str = "DEEPANVIL_SURFACE_OPERATION_RESTART_CHILD";
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
struct ExecutionGate {
    inner: Arc<(Mutex<ExecutionGateState>, Condvar)>,
}

#[derive(Default)]
struct ExecutionGateState {
    entered: bool,
    cancel_seen: bool,
    released: bool,
}

impl ExecutionGate {
    fn new() -> Self {
        Self {
            inner: Arc::new((Mutex::new(ExecutionGateState::default()), Condvar::new())),
        }
    }

    fn enter(&self) {
        let (state, changed) = &*self.inner;
        let mut state = state.lock().unwrap();
        state.entered = true;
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

    fn has_entered(&self) -> bool {
        let (state, _) = &*self.inner;
        state.lock().unwrap().entered
    }

    fn wait_for_release(&self) {
        let deadline = Instant::now() + TEST_TIMEOUT;
        let (state, changed) = &*self.inner;
        let mut state = state.lock().unwrap();
        while !state.released {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "generation was not released");
            let (next, timed_out) = changed.wait_timeout(state, remaining).unwrap();
            state = next;
            assert!(!timed_out.timed_out(), "generation was not released");
        }
    }

    fn wait_for_cancel_and_release(&self, cancel: &CancelToken) {
        let deadline = Instant::now() + TEST_TIMEOUT;
        while !cancel.is_cancelled() {
            assert!(Instant::now() < deadline, "generation was not cancelled");
            std::thread::sleep(Duration::from_millis(5));
        }
        {
            let (state, changed) = &*self.inner;
            let mut state = state.lock().unwrap();
            state.cancel_seen = true;
            changed.notify_all();
        }
        self.wait_for_release();
    }

    fn release(&self) {
        let (state, changed) = &*self.inner;
        let mut state = state.lock().unwrap();
        state.released = true;
        changed.notify_all();
    }

    fn wait_until(&self, predicate: impl Fn(&ExecutionGateState) -> bool, message: &str) {
        let deadline = Instant::now() + TEST_TIMEOUT;
        let (state, changed) = &*self.inner;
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

struct ExecutionReleaseGuard(ExecutionGate);

impl Drop for ExecutionReleaseGuard {
    fn drop(&mut self) {
        self.0.release();
    }
}

enum ExecutionBehavior {
    HoldSuccess(ExecutionGate),
    HoldSuccessAfterPermit {
        permit: ExecutionGate,
        gate: ExecutionGate,
    },
    HoldUntilCancelled(ExecutionGate),
    PanicIfCalled,
}

struct ScriptedExecutor {
    behaviors: Mutex<VecDeque<ExecutionBehavior>>,
    calls: AtomicUsize,
}

impl ScriptedExecutor {
    fn new(behaviors: impl IntoIterator<Item = ExecutionBehavior>) -> Self {
        Self {
            behaviors: Mutex::new(behaviors.into_iter().collect()),
            calls: AtomicUsize::new(0),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::Acquire)
    }
}

impl ThreadOperationExecutor for ScriptedExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        let behavior = self
            .behaviors
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted execution behavior");
        let status = match behavior {
            ExecutionBehavior::HoldSuccess(gate) => {
                gate.enter();
                gate.wait_for_release();
                RunStatus::Success
            }
            ExecutionBehavior::HoldSuccessAfterPermit { permit, gate } => {
                permit.wait_for_release();
                gate.enter();
                gate.wait_for_release();
                RunStatus::Success
            }
            ExecutionBehavior::HoldUntilCancelled(gate) => {
                gate.enter();
                gate.wait_for_cancel_and_release(cancel);
                RunStatus::Cancelled
            }
            ExecutionBehavior::PanicIfCalled => {
                panic!("operation must not reach the executor")
            }
        };
        thread.lifecycle_mut().finish_task(status.clone());
        Ok(status.into())
    }
}

struct ForegroundHarness {
    _cwd: tempfile::TempDir,
    host: Option<RuntimeHost>,
    thread: RuntimeThreadHandle,
    surface: RuntimeSurfaceHandle,
    client: RuntimeSurfaceClientHandle,
    subscription: SurfaceSubscriptionReceiver,
    baseline: Arc<SurfaceSnapshot>,
    executor: Arc<ScriptedExecutor>,
}

impl ForegroundHarness {
    fn recorded(behavior: ExecutionBehavior) -> Self {
        let cwd = tempfile::tempdir().unwrap();
        let executor = Arc::new(ScriptedExecutor::new([behavior]));
        let host = RuntimeHost::start_with_executor(executor.clone()).expect("start runtime host");
        let thread = host
            .start_thread(
                test_config(cwd.path().to_path_buf(), HistoryMode::Record),
                "surface operation test",
            )
            .expect("start runtime thread");
        let surface = thread.surface();
        let attachment = fresh_attachment(&surface);
        let subscription = surface
            .claim_subscription(&attachment.subscription)
            .expect("claim surface subscription once");
        Self {
            _cwd: cwd,
            host: Some(host),
            thread,
            surface,
            client: attachment.client,
            subscription,
            baseline: attachment.baseline.snapshot,
            executor,
        }
    }

    fn reserve(&mut self, text: &str) -> ReservedOperationOutput {
        let intent = user_turn_intent(&self.baseline, text);
        committed_value(
            self.client
                .reserve_operation(request_id(), intent)
                .expect("reserve foreground operation"),
        )
    }

    fn admit(&mut self, reserved: &ReservedOperationOutput) -> SurfaceOperationFence {
        let output = committed_value(
            self.client
                .admit_reserved(
                    request_id(),
                    reserved.operation_id.clone(),
                    reserved.lease.lease_id.clone(),
                )
                .expect("admit foreground operation"),
        );
        match output {
            AdmissionOutput::Admitted {
                operation_id,
                first_generation,
                ..
            } => {
                assert_eq!(operation_id, reserved.operation_id);
                first_generation
            }
            AdmissionOutput::Queued { .. } => panic!("idle foreground operation was queued"),
        }
    }

    fn cancel(&self, operation_id: SurfaceOperationId) -> CancelOperationOutput {
        committed_value(
            self.client
                .cancel_operation(request_id(), operation_id)
                .expect("cancel foreground operation"),
        )
    }

    fn collect_until(
        &mut self,
        predicate: impl Fn(&[SurfaceCommitBatch]) -> bool,
    ) -> Vec<SurfaceCommitBatch> {
        collect_until(&mut self.subscription, predicate)
    }

    fn wait_terminal(&self, operation_id: SurfaceOperationId) -> OperationTerminalAtCursor {
        terminal_value(
            self.client
                .wait_operation_terminal(request_id(), operation_id)
                .expect("wait for operation terminal"),
        )
    }

    fn shutdown_host(&mut self) {
        if let Some(host) = self.host.take() {
            host.shutdown().expect("shutdown runtime host");
        }
    }
}

fn test_config(cwd: PathBuf, history_mode: HistoryMode) -> RunConfig {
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
        history_mode,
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

fn user_turn_intent(snapshot: &SurfaceSnapshot, text: &str) -> OperationRequestIntent {
    OperationRequestIntent {
        correlation: OperationIngressCorrelation::TuiUser,
        kind: OperationKind::UserTurn,
        input: Some(SurfaceInputRequest {
            blocks: NonEmptyVec::try_new(vec![SurfaceInputRequestBlock::Text {
                text: DisplayText::new(text),
            }])
            .unwrap(),
            typed: None,
        }),
        replayability: ReplayabilityRequest::CaptureReplayableCapsule,
        settings_preparation: OperationSettingsPreparation::UseCurrent {
            expected_settings_revision: snapshot.settings.thread_revision,
            expected_policy_epoch: snapshot.settings.effective.policy_epoch,
        },
    }
}

fn fresh_attachment(surface: &RuntimeSurfaceHandle) -> FreshSurfaceAttachment {
    match surface.attach_fresh(FreshAttachRequest {
        request_id: request_id(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::SubmitOperation,
            SurfaceCapability::ControlBoundOperation,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("fresh TUI attachment failed"),
    }
}

fn request_id() -> SurfaceRequestId {
    let value = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    SurfaceRequestId::try_from_bytes(uuid_v7_bytes(value)).unwrap()
}

fn uuid_v7_bytes(value: u64) -> [u8; 16] {
    let mut bytes = [0_u8; 16];
    bytes[..8].copy_from_slice(&value.to_be_bytes());
    bytes[8..].copy_from_slice(&value.rotate_left(17).to_be_bytes());
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    bytes
}

fn committed_value<T>(reply: MutationReply<T>) -> T {
    match reply {
        MutationReply::Committed { value, .. } => value,
        MutationReply::Deferred { .. } => panic!("operation mutation was deferred"),
        MutationReply::Uncommitted { .. } => panic!("operation mutation was not committed"),
    }
}

fn terminal_value(result: WaitOperationTerminalResult) -> OperationTerminalAtCursor {
    match result {
        WaitOperationTerminalResult::Terminal { value } => value,
        WaitOperationTerminalResult::TerminalCommitFailure { .. } => {
            panic!("terminal commit requires repair")
        }
        WaitOperationTerminalResult::TerminalProjectionFailure { .. } => {
            panic!("terminal projection requires repair")
        }
        WaitOperationTerminalResult::UnknownOperation { .. } => panic!("unknown operation"),
        WaitOperationTerminalResult::WrongThread { .. } => {
            panic!("operation belongs to another thread")
        }
        WaitOperationTerminalResult::WaitCancelled { .. } => panic!("terminal wait was cancelled"),
    }
}

fn collect_until(
    receiver: &mut SurfaceSubscriptionReceiver,
    predicate: impl Fn(&[SurfaceCommitBatch]) -> bool,
) -> Vec<SurfaceCommitBatch> {
    let deadline = Instant::now() + TEST_TIMEOUT;
    let mut batches = Vec::new();
    loop {
        while let Some(item) = receiver.try_recv() {
            match item {
                SurfaceSubscriptionItem::Batch { batch } => {
                    batches.push(batch);
                    if predicate(&batches) {
                        return batches;
                    }
                }
                SurfaceSubscriptionItem::ProviderRetry { .. } => continue,
                SurfaceSubscriptionItem::Gap { required } => {
                    panic!("surface subscription gapped: {:?}", required.reason)
                }
                SurfaceSubscriptionItem::Sealed { reason } => {
                    panic!("surface subscription sealed before predicate: {reason:?}")
                }
            }
        }
        if predicate(&batches) {
            return batches;
        }
        assert!(
            Instant::now() < deadline,
            "expected surface batch was not published"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn operation_owner_attachment_controls_admit_and_cancel() {
    let gate = ExecutionGate::new();
    let mut harness = ForegroundHarness::recorded(ExecutionBehavior::HoldSuccess(gate.clone()));
    let other = fresh_attachment(&harness.surface);
    let reserved = harness.reserve("owner-bound operation");

    assert!(matches!(
        other.client.admit_reserved(
            request_id(),
            reserved.operation_id.clone(),
            reserved.lease.lease_id.clone(),
        ),
        Err(SurfaceClientCommandError::Unauthorized)
    ));
    assert!(matches!(
        other
            .client
            .cancel_operation(request_id(), reserved.operation_id.clone()),
        Err(SurfaceClientCommandError::Unauthorized)
    ));

    harness.admit(&reserved);
    gate.wait_until_entered();
    assert!(matches!(
        other
            .client
            .cancel_operation(request_id(), reserved.operation_id.clone()),
        Err(SurfaceClientCommandError::Unauthorized)
    ));
    harness.cancel(reserved.operation_id.clone());
    gate.release();
    harness.wait_terminal(reserved.operation_id);
    harness.shutdown_host();
}

#[test]
fn use_current_settings_requires_exact_revision_before_requested() {
    let mut harness = ForegroundHarness::recorded(ExecutionBehavior::PanicIfCalled);
    let snapshot = harness.baseline.as_ref();
    let stale_revision = SettingsRevision::try_new(snapshot.settings.thread_revision.get() + 1)
        .expect("next settings revision is valid");
    let intent = OperationRequestIntent {
        correlation: OperationIngressCorrelation::TuiUser,
        kind: OperationKind::UserTurn,
        input: Some(SurfaceInputRequest {
            blocks: NonEmptyVec::try_new(vec![SurfaceInputRequestBlock::Text {
                text: DisplayText::new("stale settings"),
            }])
            .unwrap(),
            typed: None,
        }),
        replayability: ReplayabilityRequest::CaptureReplayableCapsule,
        settings_preparation: OperationSettingsPreparation::UseCurrent {
            expected_settings_revision: stale_revision,
            expected_policy_epoch: snapshot.settings.effective.policy_epoch,
        },
    };

    let result = harness
        .client
        .reserve_operation(request_id(), intent)
        .expect("stale settings is a committed surface response");
    match result {
        MutationReply::Uncommitted {
            mutation: UncommittedMutation::Stale { error, .. },
        } => assert_eq!(
            error.error().code,
            SurfaceMutationErrorCode::StaleRevision,
            "settings CAS mismatch must be classified as stale"
        ),
        MutationReply::Committed { .. } => {
            panic!("stale settings unexpectedly requested operation")
        }
        MutationReply::Deferred { .. } => panic!("stale settings unexpectedly deferred"),
        MutationReply::Uncommitted { mutation } => {
            panic!("wrong stale mutation classification: {mutation:?}")
        }
    }
    harness.shutdown_host();
}

#[test]
fn unsupported_thread_overrides_are_rejected_before_requested() {
    let mut harness = ForegroundHarness::recorded(ExecutionBehavior::PanicIfCalled);
    let snapshot = harness.baseline.as_ref();
    let intent = OperationRequestIntent {
        correlation: OperationIngressCorrelation::TuiUser,
        kind: OperationKind::UserTurn,
        input: Some(SurfaceInputRequest {
            blocks: NonEmptyVec::try_new(vec![SurfaceInputRequestBlock::Text {
                text: DisplayText::new("unsupported settings"),
            }])
            .unwrap(),
            typed: None,
        }),
        replayability: ReplayabilityRequest::CaptureReplayableCapsule,
        settings_preparation: OperationSettingsPreparation::ApplyThreadOverridesBeforeRequested {
            expected_settings_revision: snapshot.settings.thread_revision,
            expected_policy_epoch: snapshot.settings.effective.policy_epoch,
            patches: NonEmptyVec::try_new(vec![RuntimeSettingsPatch::ApplyPermissionUpdate {
                update: SurfacePermissionUpdate::SetMode {
                    destination: SurfaceSettingsDestination::UserSettings,
                    mode: SurfaceApprovalMode::AutoEdit,
                },
            }])
            .unwrap(),
        },
    };

    assert_eq!(
        harness.client.reserve_operation(request_id(), intent).err(),
        Some(SurfaceClientCommandError::Unauthorized)
    );
    let snapshot = fresh_attachment(&harness.surface).baseline.snapshot;
    assert!(snapshot.foreground_operation.is_none());
    assert!(snapshot.queued_operations.is_empty());
    assert!(snapshot.operation_history.is_empty());
    harness.shutdown_host();
}

fn operation_patches<'a>(
    batches: &'a [SurfaceCommitBatch],
    operation_id: &SurfaceOperationId,
) -> Vec<(&'a SurfaceCommitBatch, &'a OperationPatch)> {
    let mut patches = Vec::new();
    for batch in batches {
        for envelope in batch.events.as_slice() {
            let SurfaceEvent::Operation(patch) = &envelope.event else {
                continue;
            };
            let matches_operation = match patch {
                OperationPatch::Requested { operation } => &operation.operation_id == operation_id,
                OperationPatch::ReservationQueueChanged {
                    operation_id: id, ..
                }
                | OperationPatch::Admitted {
                    operation_id: id, ..
                }
                | OperationPatch::ControlIntentCommitted {
                    operation_id: id, ..
                }
                | OperationPatch::Suspended {
                    operation_id: id, ..
                }
                | OperationPatch::SuspensionRebasedAfterUnstartedResume {
                    operation_id: id, ..
                }
                | OperationPatch::RecoveryRequired {
                    operation_id: id, ..
                }
                | OperationPatch::FinalizationStarted {
                    operation_id: id, ..
                }
                | OperationPatch::FinalizationSettlementRecorded {
                    operation_id: id, ..
                }
                | OperationPatch::FinalizationDegraded {
                    operation_id: id, ..
                } => id == operation_id,
                OperationPatch::InputBindingsResolved { fence, .. }
                | OperationPatch::InputBindingsFailed { fence, .. }
                | OperationPatch::GenerationStarted { fence, .. }
                | OperationPatch::AgentLoopTurnStarted {
                    turn: SurfaceAgentLoopTurn { fence, .. },
                }
                | OperationPatch::ModelRouteSelected { fence, .. }
                | OperationPatch::VerificationStarted { fence, .. }
                | OperationPatch::VerificationCompleted { fence, .. }
                | OperationPatch::GenerationStopped { fence, .. }
                | OperationPatch::GenerationTransferred { fence, .. } => {
                    &fence.operation_id == operation_id
                }
                OperationPatch::GenerationReserved { generation } => {
                    &generation.fence.operation_id == operation_id
                }
                OperationPatch::Terminal { record } => &record.operation_id == operation_id,
            };
            if matches_operation {
                patches.push((batch, patch));
            }
        }
    }
    patches
}

fn has_patch(
    batches: &[SurfaceCommitBatch],
    operation_id: &SurfaceOperationId,
    predicate: impl Fn(&OperationPatch) -> bool,
) -> bool {
    operation_patches(batches, operation_id)
        .into_iter()
        .any(|(_, patch)| predicate(patch))
}

fn assert_recorded_contiguous(batches: &[SurfaceCommitBatch]) {
    for batch in batches {
        assert!(matches!(batch.commit_class, CommitClass::Recorded { .. }));
    }
    for pair in batches.windows(2) {
        assert_eq!(pair[0].cursor_after, pair[1].cursor_before);
    }
}

fn operation_in_snapshot<'a>(
    snapshot: &'a SurfaceSnapshot,
    operation_id: &SurfaceOperationId,
) -> &'a OperationRecord {
    snapshot
        .foreground_operation
        .iter()
        .chain(snapshot.queued_operations.iter())
        .chain(snapshot.operation_history.iter())
        .find(|operation| &operation.operation_id == operation_id)
        .expect("operation is visible in snapshot")
}

fn assert_one_finalizer_and_terminal<'a>(
    batches: &'a [SurfaceCommitBatch],
    operation_id: &SurfaceOperationId,
) -> (
    SurfaceFinalizeIntentId,
    SurfaceCommitId,
    &'a SurfaceCommitBatch,
) {
    let patches = operation_patches(batches, operation_id);
    let finalizers = patches
        .iter()
        .filter_map(|(_, patch)| match patch {
            OperationPatch::FinalizationStarted {
                finalize_intent_id,
                terminal_commit_id,
                ..
            } => Some((finalize_intent_id.clone(), terminal_commit_id.clone())),
            _ => None,
        })
        .collect::<Vec<_>>();
    let terminals = patches
        .iter()
        .filter_map(|(batch, patch)| match patch {
            OperationPatch::Terminal { record } => Some((*batch, record)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(finalizers.len(), 1, "operation must have one finalizer");
    assert_eq!(terminals.len(), 1, "operation must have one terminal batch");
    assert_eq!(terminals[0].1.finalize_intent_id, finalizers[0].0);
    match &terminals[0].0.commit_class {
        CommitClass::Recorded { commit_id, .. } => assert_eq!(commit_id, &finalizers[0].1),
        CommitClass::Ephemeral { .. } => panic!("recorded operation used ephemeral terminal"),
    }
    (
        finalizers[0].0.clone(),
        finalizers[0].1.clone(),
        terminals[0].0,
    )
}

fn assert_generation_stop_and_finalizer_are_atomic(
    batches: &[SurfaceCommitBatch],
    operation_id: &SurfaceOperationId,
) -> (
    SurfaceOperationFence,
    SurfaceFinalizeIntentId,
    SurfaceCommitId,
) {
    let matching = batches
        .iter()
        .filter_map(|batch| {
            let stop = batch
                .events
                .as_slice()
                .iter()
                .find_map(|envelope| match &envelope.event {
                    SurfaceEvent::Operation(OperationPatch::GenerationStopped {
                        fence, ..
                    }) if &fence.operation_id == operation_id => Some(fence),
                    _ => None,
                });
            let finalizer =
                batch
                    .events
                    .as_slice()
                    .iter()
                    .find_map(|envelope| match &envelope.event {
                        SurfaceEvent::Operation(OperationPatch::FinalizationStarted {
                            operation_id: patch_operation_id,
                            finalize_intent_id,
                            terminal_commit_id,
                            ..
                        }) if patch_operation_id == operation_id => {
                            Some((finalize_intent_id, terminal_commit_id))
                        }
                        _ => None,
                    });
            stop.zip(finalizer)
                .map(|(fence, finalizer)| (batch, fence, finalizer))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        matching.len(),
        1,
        "one durable batch must atomically pair the generation stop with its selected finalizer"
    );

    let (_, fence, (finalize_intent_id, terminal_commit_id)) = matching[0];
    (
        (*fence).clone(),
        (*finalize_intent_id).clone(),
        (*terminal_commit_id).clone(),
    )
}

/// Runs `body` with the DeepAnvil home the hosts in this process resolve: the
/// process's `DEEPANVIL_HOME`, which in a test build is the process-wide temporary
/// home deepanvil-core publishes there on first use. Every test shares it, and
/// nothing here ever points `DEEPANVIL_HOME` elsewhere: when a test switched it to
/// a home of its own, the hosts other tests were starting in parallel saw it
/// change or vanish under them ("task was not found", "no saved session
/// matches", or a terminal wait that never returned). A restart child is
/// given the same home explicitly.
fn with_deepanvil_home<T>(body: impl FnOnce(&Path) -> T) -> T {
    let home = deepanvil_core::home::deepanvil_home().expect("a test build always resolves an DeepAnvil home");
    body(&home)
}

#[cfg(unix)]
#[test]
fn duplicate_surface_owner_rejects_resume_before_transcript_append_or_materialization() {
    with_deepanvil_home(|_| {
        let cwd = tempfile::tempdir().unwrap();
        let store = SessionStore::default();
        let mut seed = store
            .create_live_thread(cwd.path(), "mock", None, "duplicate owner fixture")
            .expect("create seed transcript");
        seed.writer_mut()
            .append_usage(RecordedUsageTotals {
                input_tokens: 1,
                output_tokens: 1,
                cache_tokens: 0,
                estimated_cost_usd: 0.0,
                service: Default::default(),
            })
            .expect("seed usage so an erroneous resume append changes transcript bytes");
        let thread_id = seed.thread_id().to_string();
        drop(seed);

        let transcript_path = store
            .load_session(&thread_id)
            .expect("load seed transcript")
            .path;
        let owner_executor = Arc::new(ScriptedExecutor::new(Vec::<ExecutionBehavior>::new()));
        let owner_host =
            RuntimeHost::start_with_executor(owner_executor).expect("start owner runtime host");
        let owner_thread = owner_host
            .start_thread(
                test_config(
                    cwd.path().to_path_buf(),
                    HistoryMode::Resume(thread_id.clone()),
                ),
                "active transcript owner",
            )
            .expect("resume transcript as active owner");
        assert_eq!(owner_thread.thread_id(), thread_id);

        let epoch_path = transcript_path.with_extension("surface-owner.epoch");
        let transcript_before = fs::read(&transcript_path).expect("read owned transcript baseline");
        let epoch_before = fs::read(&epoch_path).expect("read owned epoch baseline");

        let contender_executor = Arc::new(ScriptedExecutor::new(Vec::<ExecutionBehavior>::new()));
        let contender_host = RuntimeHost::start_with_executor(contender_executor)
            .expect("start contender runtime host");
        let error = contender_host
            .start_thread(
                test_config(
                    cwd.path().to_path_buf(),
                    HistoryMode::Resume(thread_id.clone()),
                ),
                "duplicate transcript owner",
            )
            .expect_err("duplicate owner must fail before runtime materialization");
        match error {
            RuntimeHostError::ThreadStartFailed { message } => assert_eq!(
                message, "failed to acquire typed surface owner lease: AlreadyOwned",
                "duplicate owner must fail closed at lease acquisition"
            ),
            other => panic!("unexpected duplicate owner failure: {other:?}"),
        }

        assert_eq!(
            fs::read(&transcript_path).expect("reread transcript after rejected contender"),
            transcript_before,
            "rejected owner appended or materialized transcript records"
        );
        assert_eq!(
            fs::read(&epoch_path).expect("reread epoch after rejected contender"),
            epoch_before,
            "rejected owner advanced the durable owner epoch"
        );

        contender_host.shutdown().expect("shutdown contender host");
        owner_host.shutdown().expect("shutdown owner host");
    });
}

#[test]
fn tui_foreground_reserve_admit_starts_exact_fence_before_execution() {
    with_deepanvil_home(|_| {
        const INPUT_TEXT: &str = "inspect the repository";
        let gate = ExecutionGate::new();
        let entry_permit = ExecutionGate::new();
