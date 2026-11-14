use deepanvil_core::conversation::ConversationTarget;
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::task_types::{BackgroundTaskSummary, TaskStatus, TaskType};

use deepanvil_runtime::surface::{
    CanonicalPath, CompactionState, ContextRevision, CursorSourceRevision, DisplayText,
    DurableRevision, McpCatalogRevision, NonEmptyText, PinnedContextRevision, PlanRevision,
    PolicyEpoch, ProviderReplayHealth, SequenceNumber, SessionHealthRevision,
    SessionMetadataRevision, SettingsRevision, Sha256Digest, SubagentRevision,
    SurfaceApprovalMode, SurfaceCommitId, SurfaceContextSnapshot, SurfaceCursor,
    SurfaceGenerationId, SurfaceIncarnation, SurfaceMcpCatalogSnapshot,
    SurfaceNetworkPermissions, SurfaceOperationFence, SurfaceOperationId,
    SurfacePermissionRuleSet, SurfacePinnedContextSnapshot, SurfacePlanSnapshot,
    SurfaceReasoningEffort, SurfaceRuntimeSettings, SurfaceSessionHealth,
    SurfaceSettingsSnapshot, SurfaceSnapshot, SurfaceSubagent, SurfaceSubagentId,
    SurfaceSubagentOwner, SurfaceSubagentSource, SurfaceSubagentStatus, SurfaceTask,
    SurfaceTaskAttemptId, SurfaceTaskId, SurfaceTaskStatus, SurfaceTaskType, SurfaceThreadId,
    SurfaceThreadSnapshot, SurfaceTurnId, SurfaceUsageSnapshot, TaskRevision, ThreadOwnerEpoch,
    ThreadPersistence, UnixMillis, UsageRevision, UsageTotals as SurfaceUsageTotals,
};

use super::{ChildBinding, project_hosted_child_attached};
use crate::attachment_routing::accept_attached_tui_event;
use crate::protocol::SessionAttachmentId;
use crate::surface_projection::SurfaceProjectionState;
use crate::types::AppState;

fn task(id: &str, task_type: TaskType) -> BackgroundTaskSummary {
    BackgroundTaskSummary {
        id: id.to_string(),
        parent_task_id: None,
        task_type,
        status: TaskStatus::Running,
        is_backgrounded: false,
        lifetime: deepanvil_core::task_types::TaskLifetime::Task,
        description: id.to_string(),
        created_at_ms: 1,
        sequence: 0,
        started_at_ms: Some(1),
        completed_at_ms: None,
        command: None,
        agent_type: None,
        server: None,
        tool: None,
        pending_tool_call: None,
        name: Some(id.to_string()),
        workflow_run_id: None,
        phase_count: None,
        workflow_progress: None,
        workflow_phases: Vec::new(),
        workflow_agents: Vec::new(),
        workflow_script_path: None,
        workflow_launch_input: None,
        workflow_final_summary: None,
        workflow_failure_count: 0,
        usage: None,
        subagent_current_activity: None,
        subagent_activity_history: Vec::new(),
        subagent_child_thread_id: None,
        subagent_batch_id: None,
        subagent_batch_size: None,
        subagent_turn: None,
        last_activity_at_ms: None,
        continuation: None,
        result: None,
        error: None,
        retry_count: 0,
        output_truncated: false,
        publication_revision: Some(1),
    }
}

fn uuid_v7_bytes(seed: u8) -> [u8; 16] {
    let mut bytes = [seed; 16];
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}

/// A parent snapshot holding one running subagent task, `child`, at
/// `revision`, bound to the hosted thread `child_thread_seed`.
pub(crate) fn snapshot_with_child(revision: u64, child_thread_seed: u8) -> SurfaceSnapshot {
    let path = CanonicalPath::try_new(std::env::temp_dir().join("deepanvil-tui-child-binding"))
        .expect("canonical test path");
    let task_id = SurfaceTaskId::try_new("child").unwrap();
    let subagent_id = SurfaceSubagentId::try_new("agent-child").unwrap();
    let thread_id = SurfaceThreadId::try_from_bytes(uuid_v7_bytes(1)).unwrap();
    SurfaceSnapshot {
        cursor: SurfaceCursor {
            thread_id: thread_id.clone(),
            incarnation: SurfaceIncarnation::try_from_bytes(uuid_v7_bytes(2)).unwrap(),
            next_seq: SequenceNumber::new(0),
            source_revision: CursorSourceRevision::Recorded {
                durable_revision: DurableRevision::try_new(1).unwrap(),
            },
        },
        thread: SurfaceThreadSnapshot {
            thread_id,
            owner_epoch: ThreadOwnerEpoch::new(1),
            persistence: ThreadPersistence::RecordedCatalogued,
            title: DisplayText::new("Parent"),
            metadata_revision: SessionMetadataRevision::try_new(1).unwrap(),
            created_at: UnixMillis::new(1),
            updated_at: UnixMillis::new(1),
            cwd: path.clone(),
            workspace_roots: vec![path.clone()],
            closed: false,
        },
        foreground_operation: None,
        queued_operations: Vec::new(),
        background_operations: Vec::new(),
        operation_history: Vec::new(),
        items: Vec::new(),
        transcript_positions: Default::default(),
        background_reply_items: Default::default(),
        assistant_streams: Vec::new(),
        tools: Vec::new(),
        plan: SurfacePlanSnapshot {
            revision: PlanRevision::try_new(1).unwrap(),
            explanation: None,
            items: Vec::new(),
            causative_generation: None,
        },
        usage: SurfaceUsageSnapshot {
            revision: UsageRevision::try_new(1).unwrap(),
            thread_total: SurfaceUsageTotals::default(),
            active_operation: None,
            goal: None,
            workflow: Vec::new(),
        },
        context: SurfaceContextSnapshot {
            revision: ContextRevision::try_new(1).unwrap(),
            window_id: deepanvil_runtime::surface::ContextWindowId::new(),
            used_tokens: 0,
            limit_tokens: 128_000,
            compaction: CompactionState::Idle,
            fragments: Vec::new(),
            provider_replay: ProviderReplayHealth::None,
        },
        interactions: Vec::new(),
        tasks: vec![SurfaceTask {
            task_id: task_id.clone(),
            revision: TaskRevision::try_new(revision).unwrap(),
            task_type: SurfaceTaskType::Subagent,
            status: SurfaceTaskStatus::Running,
            backgrounded: false,
            description: DisplayText::new("child"),
            created_at: UnixMillis::new(1),
            started_at: Some(UnixMillis::new(1)),
            completed_at: None,
            parent_operation: None,
            parent_task_id: None,
            background_fence: None,
            workflow_run_id: None,
            subagent_id: Some(subagent_id.clone()),
            pending_interaction_id: None,
            usage: None,
            result: None,
            error: None,
            retry_count: 0,
            output_truncated: false,
        }],
        workflows: Vec::new(),
        subagents: vec![SurfaceSubagent {
            subagent_id,
            task_id,
            revision: SubagentRevision::try_new(1).unwrap(),
            description: DisplayText::new("child"),
            child_thread_id: Some(
                SurfaceThreadId::try_from_bytes(uuid_v7_bytes(child_thread_seed)).unwrap(),
            ),
            batch_id: NonEmptyText::try_new("batch-child").unwrap(),
            batch_size: 1,
            status: SurfaceSubagentStatus::Running,
            activity: None,
            subagent_activity_history: Vec::new(),
            turn: Some(1),
            usage: None,
            output: None,
            error: None,
            continuation: None,
            owner: SurfaceSubagentOwner::Generation {
                fence: SurfaceOperationFence {
                    thread_id: SurfaceThreadId::try_from_bytes(uuid_v7_bytes(1)).unwrap(),
                    thread_owner_epoch: ThreadOwnerEpoch::new(1),
                    operation_id: SurfaceOperationId::try_from_bytes(uuid_v7_bytes(3)).unwrap(),
                    generation_id: SurfaceGenerationId::new(3),
                },
            },
            source: SurfaceSubagentSource::new(
                SurfaceTaskAttemptId::try_new("attempt-child").unwrap(),
                SurfaceTurnId::new(),
                1,
                UnixMillis::new(1),
                SurfaceCommitId::try_from_bytes(uuid_v7_bytes(4)).unwrap(),
                Sha256Digest::new([4; 32]),
            ),
        }],
        goal: None,
        settings: SurfaceSettingsSnapshot {
            host_revision: SettingsRevision::try_new(1).unwrap(),
            thread_revision: SettingsRevision::try_new(1).unwrap(),
            effective: SurfaceRuntimeSettings {
                model: NonEmptyText::try_new("deepseek-v4").unwrap(),
                reasoning_effort: SurfaceReasoningEffort::High,
                approval_mode: SurfaceApprovalMode::AutoEdit,
                cwd: path.clone(),
                workspace_roots: vec![path],
                active_permission_profile: None,
                permission_rules: SurfacePermissionRuleSet {
                    ordered_rules: Vec::new(),
                    digest: Sha256Digest::new([1; 32]),
                },
                additional_working_directories: Vec::new(),
                network_permissions: SurfaceNetworkPermissions {
                    enabled: Some(true),
                    domains: Vec::new(),
                },
                policy_epoch: PolicyEpoch::try_new(1).unwrap(),
            },
            pending: None,
            frozen_generation_revision: None,
        },
        mcp_catalog: SurfaceMcpCatalogSnapshot {
            revision: McpCatalogRevision::try_new(1).unwrap(),
            servers: Vec::new(),
            tools: Vec::new(),
            prompts: Vec::new(),
            resources: Vec::new(),
            resource_templates: Vec::new(),
            diagnostics: Vec::new(),
        },
        pinned_context: SurfacePinnedContextSnapshot {
            revision: PinnedContextRevision::try_new(1).unwrap(),
            entries: Vec::new(),
        },
        session_health: SurfaceSessionHealth {
            revision: SessionHealthRevision::try_new(1).unwrap(),
            accepting_admission: true,
            issues: Vec::new(),
            closing: false,
            closed: false,
        },
    }
}

#[test]
fn a_child_whose_revision_moved_on_is_still_the_one_selected() {
    let snapshot = snapshot_with_child(7, 9);
    let binding =
        super::child_binding(&snapshot, "child", 3).expect("a newer revision is the same task");
    assert_eq!(
        binding.child_thread_id,
        uuid::Uuid::from_bytes(uuid_v7_bytes(9)).to_string()
    );
}

#[test]
fn a_snapshot_older_than_what_was_seen_is_refused() {
    let snapshot = snapshot_with_child(2, 9);
    let error =
        super::child_binding(&snapshot, "child", 3).expect_err("older than what was seen");
    assert_eq!(
        error,
        "the selected child task is stale (expected revision 3)"
    );
}

#[test]
fn child_open_uses_the_ended_tasks_current_revision() {
    let mut snapshot = snapshot_with_child(7, 9);
    snapshot.tasks[0].status = SurfaceTaskStatus::Completed;
    snapshot.subagents[0].status = SurfaceSubagentStatus::Completed;
    let (binding, open) = super::resolve_child_open(&snapshot, "child", 3).unwrap();
    assert_eq!(
        binding,
        super::child_binding(&snapshot, "child", 3).unwrap()
    );
    assert_eq!(open, super::ChildOpen::Finished { revision: 7 });
}

#[test]
fn child_open_is_interactive_for_a_running_agent() {
    let snapshot = snapshot_with_child(7, 9);
    let (binding, open) = super::resolve_child_open(&snapshot, "child", 3).unwrap();
    assert_eq!(
        binding,
        super::child_binding(&snapshot, "child", 3).unwrap()
    );
    assert_eq!(open, super::ChildOpen::Interactive);
}

fn assert_child_open_refused(status: SurfaceSubagentStatus) {
    let mut snapshot = snapshot_with_child(7, 9);
    snapshot.subagents[0].status = status;
    assert_eq!(
        super::resolve_child_open(&snapshot, "child", 3).unwrap_err(),
        "the selected child is no longer running"
    );
}

#[test]
fn child_open_refuses_a_completed_agent_before_its_task_ends() {
    assert_child_open_refused(SurfaceSubagentStatus::Completed);
}

#[test]
fn child_open_refuses_a_failed_agent_before_its_task_ends() {
    assert_child_open_refused(SurfaceSubagentStatus::Failed);
}

#[test]
fn child_open_refuses_a_cancelled_agent_before_its_task_ends() {
    assert_child_open_refused(SurfaceSubagentStatus::Cancelled);
}

#[test]
fn child_open_refuses_a_blocked_agent_before_its_task_ends() {
    assert_child_open_refused(SurfaceSubagentStatus::Blocked);
}

#[test]
fn binding_identity_is_only_the_runtime_resolved_child_id() {
    let left = ChildBinding {
        child_thread_id: "child-a".to_string(),
    };
    let right = ChildBinding {
        child_thread_id: "child-a".to_string(),
    };
    assert_eq!(left, right);
}

#[test]
fn hosted_child_projection_sets_target_before_merging_child_tasks() {
    let (action_tx, _action_rx) = crossbeam_channel::unbounded();
    let mut state = AppState::new(
        action_tx,
        "test".to_string(),
        "mock".to_string(),
        "/tmp".to_string(),
    );
    let parent_task = task("parent-task", TaskType::Workflow);
    let child_task = task("child-task", TaskType::Subagent);
    state.apply_workflow_tasks_for_test(vec![parent_task.clone()]);

    let attachment = SessionAttachmentId::new(2);
    state.active_session_attachment = Some(attachment);
    let projection = SurfaceProjectionState {
        cursor: crate::surface_projection::test_surface_cursor(2),
        session_id: Some("child-session".to_string()),
        title: "Child".to_string(),
        usage_revision: 1,
        usage: UsageTotals::default(),
        context_revision: 1,
        context_used_tokens: 0,
        context_limit_tokens: 128_000,
        workflow_tasks: vec![child_task.clone()],
        current_goal: None,
        foreground_operation_id: None,
        recoverable_operation_id: None,
        goal_presentation: None,
        session_presentation: None,
        mcp_catalog: Default::default(),
    };
    let (root_tx, root_rx) = crossbeam_channel::unbounded();

    project_hosted_child_attached(
        child_task.id.clone(),
        &snapshot_with_child(1, 5),
        projection,
        super::HostedConversation {
            agent_lines: Default::default(),
            messages: Vec::new(),
            plan: None,
        },
        attachment,
        &root_tx,
        None,
    )
    .expect("project child");
    for index in 0..2 {
        let event = root_rx.recv().expect("hosted child event");
        if let Some(event) =
            accept_attached_tui_event(&mut state, event).expect("active attachment")
        {
            if index == 1 {
                assert!(matches!(
                    event,
                    super::TuiEvent::ConversationReprojected { .. }
                ));
            }
            state.update(event);
        }
    }

    assert_eq!(
        state.conversation_target(),
        &ConversationTarget::subagent(child_task.id.clone())
    );
    assert_eq!(
        state
            .background_workflow_tasks
            .iter()
            .map(|task| task.id.as_str())
            .collect::<Vec<_>>(),
        vec![parent_task.id.as_str()]
    );
    assert!(
        state
            .workflow_tasks()
            .iter()
            .any(|task| task.id == parent_task.id)
    );
    assert!(
        state
            .workflow_tasks()
            .iter()
            .any(|task| task.id == child_task.id)
    );
}

/// A thread of a runtime host standing in for a child kept in the
/// process: the bridge reads nothing but the thread's surface, and a turn
/// run here is an operation of that surface, as a delegated turn is.
struct ChildThread {
    config: deepanvil_core::config::RunConfig,
    thread: deepanvil_runtime::runtime_host::RuntimeThreadHandle,
    host: deepanvil_runtime::runtime_host::RuntimeHost,
    home: crate::test_support::DeepAnvilHomeGuard,
}

impl ChildThread {
    fn start() -> Self {
        Self::configured(|_| {})
    }

    fn configured(configure: impl FnOnce(&mut deepanvil_core::config::RunConfig)) -> Self {
        Self::with_host(
            || deepanvil_runtime::runtime_host::RuntimeHost::start().expect("runtime host"),
            configure,
        )
    }

    fn with_host(
        start_host: impl FnOnce() -> deepanvil_runtime::runtime_host::RuntimeHost,
        configure: impl FnOnce(&mut deepanvil_core::config::RunConfig),
    ) -> Self {
        let home = crate::test_support::isolate_deepanvil_home();
        let mut config = crate::test_support::test_run_config();
        config.cwd = Some(home.path().to_path_buf());
        config.history_mode = deepanvil_core::config::HistoryMode::Record;
        configure(&mut config);
        let host = start_host();
        let thread = host
            .start_thread(config.clone(), "child")
            .expect("child thread");
        Self {
            config,
            thread,
            host,
            home,
        }
    }

    /// Attaches a bridge the way a focus does and lets it read.
    fn open_view(
        &self,
        control: &crate::operation_controller::TuiSurfaceTaskControl,
    ) -> (
        super::HostedChildEventBridge,
        SurfaceProjectionState,
        crossbeam_channel::Receiver<crate::protocol::TuiEvent>,
    ) {
        let (event_tx, events) = crossbeam_channel::unbounded();
        let (bridge, projection, _messages, _interactions) =
            super::HostedChildEventBridge::prepare(
                &self.thread,
                super::FocusedAgent {
                    task_id: "child".to_string(),
                    started_at_ms: None,
                },
                SessionAttachmentId::new(2),
                event_tx,
                control,
            )
            .expect("attach the child's view");
        bridge.start();
        (bridge, projection, events)
    }

    fn shutdown(self) {
        self.thread.shutdown().expect("child thread shutdown");
        self.host.shutdown().expect("host shutdown");
        drop(self.home);
    }
}

/// Runs one turn on `thread`'s surface through a client of its own: it is
/// reserved and then admitted there, as a delegated turn is. Returns once
/// the turn has ended.
fn run_child_turn(
    thread: &deepanvil_runtime::runtime_host::RuntimeThreadHandle,
    config: deepanvil_core::config::RunConfig,
    prompt: &str,
    event_tx: &crossbeam_channel::Sender<crate::protocol::TuiEvent>,
) {
    let status = child_turn_status(thread, config, prompt, event_tx);
    assert_eq!(
        status,
        "success",
        "child turn: {prompt}; terminal: {:?}",
        super::read_parent_snapshot(thread)
            .unwrap()
            .operation_history
            .last()
            .and_then(|op| op.terminal.as_ref())
    );
}

fn child_turn_status(
    thread: &deepanvil_runtime::runtime_host::RuntimeThreadHandle,
    config: deepanvil_core::config::RunConfig,
    prompt: &str,
    event_tx: &crossbeam_channel::Sender<crate::protocol::TuiEvent>,
) -> String {
    let request = deepanvil_runtime::runtime_host::HostedTurnRequest::new(prompt);
    let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();
    let outcome = crate::surface_actions::TuiSurfaceActions::new(thread.typed_surface())
        .run_turn(request, config, &control, event_tx)
        .expect("the child's turn");
    let crate::hosted_runtime::TuiHostedOperationOutcome::Turn { status } = outcome else {
        panic!("expected a turn")
    };
    status
}

pub(crate) fn with_streaming_main<T>(
    read: impl FnOnce(&super::RuntimeThreadHandle, SurfaceSnapshot) -> T,
) -> T {
    let main = ChildThread::start();
    let marker = main.home.path().join("release-streaming-main");
    let (sender, events) = crossbeam_channel::unbounded();
    let turn = {
        let thread = main.thread.clone();
        let config = main.config.clone();
        let prompt = format!("mock_stream_release_marker {}", marker.display());
        std::thread::spawn(move || run_child_turn(&thread, config, &prompt, &sender))
    };
    while !matches!(
        events
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap(),
        crate::protocol::TuiEvent::MessageDelta(_)
    ) {}
    let snapshot = super::read_parent_snapshot(&main.thread).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        read(&main.thread, snapshot)
    }));
    std::fs::write(&marker, b"").unwrap();
    turn.join().unwrap();
    main.shutdown();
    result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

struct AgentVisit {
    view: crate::hosted_view::HostedView,
    control: super::TuiSurfaceTaskControl,
    events: crossbeam_channel::Receiver<super::TuiEvent>,
    state: AppState,
}

impl AgentVisit {
    fn new(parent: &ChildThread) -> Self {
        let (root, events) = crossbeam_channel::unbounded();
        let attachment = SessionAttachmentId::new(1);
        let view = crate::hosted_view::HostedView::new(
            parent.host.handle(),
            root.clone(),
            super::Arc::new(super::Mutex::new(super::AttachmentRouting::new(attachment))),
            root,
            attachment,
        );
        view.note_main_thread(&parent.thread);
        let control = super::TuiSurfaceTaskControl::isolated_for_test();
        control.bind_view(view.clone());
        let mut state = AppState::new(
            crossbeam_channel::unbounded().0,
            "test".into(),
            "mock".into(),
            "/tmp".into(),
        );
        state.active_session_attachment = Some(attachment);
        Self {
            view,
            control,
            events,
            state,
        }
    }

    fn apply(&mut self) {
        for event in self.events.try_iter() {
            if let Ok(Some(payload)) = accept_attached_tui_event(&mut self.state, event) {
                self.state.update(payload);
            }
        }
    }

    fn open(&mut self, row: &BackgroundTaskSummary) {
        self.view.handle(
            super::HostedChildAction::Focus {
                task_id: row.id.clone(),
                expected_revision: row.publication_revision.unwrap(),
            },
            &self.control,
        );
        self.apply();
        assert_eq!(
            self.state.conversation_target().task_id(),
            Some(row.id.as_str())
        );
    }

    fn assert_reopen_stays_in_conversation(&mut self, task_id: &str) {
        let (actions, sent) = crossbeam_channel::unbounded();
        assert!(crate::agent_workspace_actions::open_agent_task(
            &mut self.state,
            &actions,
            task_id,
        ));
        assert!(sent.is_empty());
        assert_eq!(self.state.conversation_target().task_id(), Some(task_id));
    }

    fn assert_finished(&mut self, main: &str) {
        use crate::transcript_state::ChatMessage;
        assert!(self.state.finished_child);
        assert!(
            matches!(self.state.transcript.messages.last(),Some(ChatMessage::System{text,..}) if text==super::READ_ONLY)
        );
        let frame = crate::test_support::frame_string(&mut self.state, 120, 40);
        assert_eq!(frame.matches(super::READ_ONLY).count(), 1, "{frame}");
        assert!(
            frame.contains(main) && !frame.contains("Esc interrupt"),
            "{frame}"
        );
    }
}

fn parent_with_kept_agents() -> ChildThread {
    let parent = ChildThread::configured(|config| {
        config.approval_mode = deepanvil_core::approval_types::ApprovalMode::FullAuto;
        config.subagents.max_depth = 3;
    });
    parent.host.handle().keep_subagents_in_process();
    parent
}

struct HeldAgent {
    child_marker: ReleaseOnDrop,
    other_marker: ReleaseOnDrop,
    parent_marker: ReleaseOnDrop,
    parent: ChildThread,
    worker: Option<std::thread::JoinHandle<String>>,
}

impl HeldAgent {
    fn start(case: &str, batch: bool, idle: bool) -> Self {
        let parent = parent_with_kept_agents();
        let child_marker = parent.home.path().join("release-child");
        let other_marker = parent.home.path().join("release-sibling");
        let parent_marker = parent.home.path().join("release-main");
        let prompt = if batch {
            format!(
                "subagent batch async mock_stage3 {case} {}\nmock_second_child mock_stage3 {case} {}",
                child_marker.display(),
                other_marker.display()
            )
        } else if idle {
            format!(
                "mock_stage3_textless_parent {} mock_stage3 {case} {}",
                parent_marker.display(),
                child_marker.display()
            )
        } else {
            format!(
                "subagent async mock_stage3 {case} {}",
                child_marker.display()
            )
        };
        let mut test = Self {
            parent,
            child_marker: ReleaseOnDrop(child_marker),
            other_marker: ReleaseOnDrop(other_marker),
            parent_marker: ReleaseOnDrop(parent_marker),
            worker: None,
        };
        test.start_main(prompt);
        test.agents(if batch { 2 } else { 1 });
        test
    }

    fn start_main(&mut self, prompt: String) {
        let main = self.parent.thread.clone();
        let config = self.parent.config.clone();
        self.worker = Some(std::thread::spawn(move || {
            let (send, _events) = crossbeam_channel::unbounded();
            child_turn_status(&main, config, &prompt, &send)
        }));
    }

    fn agents(&self, count: usize) -> Vec<BackgroundTaskSummary> {
        wait_for_surface(&self.parent.thread, |snapshot| {
            let rows: Vec<_> = SurfaceProjectionState::from_surface_snapshot(snapshot)
                .workflow_tasks
                .into_iter()
                .filter(|row| {
                    row.status == TaskStatus::Running && row.subagent_child_thread_id.is_some()
                })
                .collect();
            (rows.len() == count).then_some(rows)
        })
    }

    fn child(&self, row: &BackgroundTaskSummary) -> super::RuntimeThreadHandle {
        self.parent
            .host
            .handle()
            .resolve_live_thread(row.subagent_child_thread_id.as_deref().unwrap())
            .unwrap()
    }

    fn finish_main(&mut self) {
        std::fs::write(&*self.parent_marker, b"").unwrap();
        if let Some(worker) = self.worker.take() {
            worker.join().unwrap();
        }
    }
}

struct ReleaseOnDrop(std::path::PathBuf);

impl std::ops::Deref for ReleaseOnDrop {
    type Target = std::path::Path;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, b"");
    }
}

pub(crate) fn with_bound_agent(
    exercise: impl FnOnce(
        super::TuiSurfaceTaskControl,
        crate::protocol::SubmissionTarget,
        super::RuntimeThreadHandle,
    ),
) {
    let mut test = HeldAgent::start("hold", false, false);
    let row = test.agents(1).pop().unwrap();
    let child = test.child(&row);
    let mut visit = AgentVisit::new(&test.parent);
    visit.open(&row);
    let target = visit.state.submission_target(false);
    assert!(matches!(
        target.destination,
        crate::protocol::MessageTarget::Agent { .. }
    ));
    exercise(visit.control.clone(), target, child);
    std::fs::write(&*test.child_marker, b"").unwrap();
    test.finish_main();
    drop(visit);
    test.parent.shutdown();
}

pub(crate) fn with_progressing_agent_view(
    exercise: impl FnOnce(&mut AppState, &BackgroundTaskSummary),
