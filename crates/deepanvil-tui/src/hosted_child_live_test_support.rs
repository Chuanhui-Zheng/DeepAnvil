use crate::hosted_view::HostedView;
use crate::operation_controller::TuiSurfaceTaskControl;
use crate::protocol::{SessionAttachmentId, TuiEvent};

pub(crate) struct ViewOnChild {
    pub(crate) view: HostedView,
    pub(crate) control: TuiSurfaceTaskControl,
    pub(crate) events: crossbeam_channel::Receiver<TuiEvent>,
    host: deepanvil_runtime::runtime_host::RuntimeHost,
    parent: deepanvil_runtime::runtime_host::RuntimeThreadHandle,
    child: deepanvil_runtime::runtime_host::RuntimeThreadHandle,
    _home: crate::test_support::DeepAnvilHomeGuard,
}

impl ViewOnChild {
    /// The view is bound to `control` and shows the child.
    pub(crate) fn start() -> Self {
        Self::configured(|_| {})
    }

    fn configured(configure: impl FnOnce(&mut deepanvil_core::config::RunConfig)) -> Self {
        Self::with_host(
            || deepanvil_runtime::runtime_host::RuntimeHost::start().unwrap(),
            configure,
        )
    }

    fn with_host(
        start_host: impl FnOnce() -> deepanvil_runtime::runtime_host::RuntimeHost,
        configure: impl FnOnce(&mut deepanvil_core::config::RunConfig),
    ) -> Self {
        let home = crate::test_support::isolate_deepanvil_home();
        let host = start_host();
        let mut config = crate::test_support::test_run_config();
        config.cwd = Some(home.path().to_path_buf());
        config.history_mode = deepanvil_core::config::HistoryMode::Record;
        host.handle().keep_subagents_in_process();
        let child_config = config.clone();
        configure(&mut config);
        let parent = host
            .start_thread(config.clone(), "parent")
            .expect("parent thread");
        let child = host
            .handle()
            .start_side_thread(&parent, child_config, "child")
            .expect("child thread");
        assert_eq!(child.parent_thread_id(), Some(parent.thread_id()));
        let control = TuiSurfaceTaskControl::isolated_for_test();
        let (event_tx, events) = crossbeam_channel::unbounded();
        let main_attachment = SessionAttachmentId::new(1);
        let child_attachment = SessionAttachmentId::new(2);
        let view = HostedView::new(
            host.handle(),
            event_tx.clone(),
            std::sync::Arc::new(std::sync::Mutex::new(
                crate::attachment_routing::AttachmentRouting::new(main_attachment),
            )),
            event_tx.clone(),
            main_attachment,
        );
        let (event_bridge, _projection, _messages, _interactions) =
            super::HostedChildEventBridge::prepare(
                &child,
                super::FocusedAgent {
                    task_id: "child".to_string(),
                    started_at_ms: None,
                },
                child_attachment,
                event_tx.clone(),
                &control,
            )
            .expect("attach the child's view");
        view.show_child_for_test(super::HostedChildFocus {
            parent_thread: parent.clone(),
            parent_event_tx: event_tx.clone(),
            parent_attachment: main_attachment,
            task_id: "child".into(),
            bound_thread_id: child.thread_id().to_owned(),
            child_event_tx: event_tx,
            child_attachment,
            interactive: Some((child.clone(), event_bridge)),
            schedule_run: None,
        });
        control.bind_view(view.clone());
        Self {
            view,
            control,
            events,
            host,
            parent,
            child,
            _home: home,
        }
    }

    pub(crate) fn shutdown(self) {
        self.control.unbind_view();
        drop(self.view.close());
        self.child.shutdown().expect("child thread shutdown");
        self.parent.shutdown().expect("parent thread shutdown");
        self.host.shutdown().expect("host shutdown");
    }

    fn bind_main_controller(&self) {
        let sender = self.view.main_sender();
        self.view.record_controller_binding(
            Some(&self.parent),
            &sender,
            SessionAttachmentId::new(1),
            false,
        );
        if self.control.runtime_thread().is_none() {
            crate::hosted_session::announce_runtime_ready(&self.parent, &sender, &self.control);
        }
        assert_eq!(
            self.control.runtime_thread().unwrap().thread_id(),
            self.parent.thread_id()
        );
    }

    fn enqueue(&self, prompt: impl Into<String>) -> crossbeam_channel::Receiver<TuiEvent> {
        let (sender, events) = crossbeam_channel::unbounded();
        crate::hosted_session::announce_runtime_ready(&self.parent, &sender, &self.control);
        self.parent
            .prompt_queue(deepanvil_runtime::prompt_queue::PromptQueueAction::Add {
                input: deepanvil_runtime::prompt_queue::PromptQueueInput::text(prompt),
            })
            .unwrap();
        events
    }

    fn wait_for<T>(&self, mut find: impl FnMut(super::SurfaceSnapshot) -> Option<T>) -> T {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if let Some(result) = find(super::read_parent_snapshot(&self.parent).unwrap()) {
                return result;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "expected change on main's surface; registry: {:?}",
                self.parent
                    .task_registry()
                    .list()
                    .iter()
                    .map(|task| (&task.description, &task.status, &task.error))
                    .collect::<Vec<_>>()
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
}

#[test]
fn a_reply_interrupted_during_a_child_visit_is_kept_once_on_return() {
    use deepanvil_core::conversation::CutShort;

    let fixture = ViewOnChild::start();
    let marker = fixture._home.path().join("keep-interrupted-reply");
    let events = fixture.enqueue(format!("mock_stream_release_marker {}", marker.display()));
    let prefix = "Mock release-marker stream started.";
    let deadline = std::time::Instant::now() + super::Duration::from_secs(10);
    let mut live = MainDisplay::new();
    let mut kept = 0;
    let mut completed = 0;
    let completion = loop {
        let event = events.recv_deadline(deadline).unwrap();
        let started = matches!(&event, TuiEvent::SurfaceDelivery(delivery)
            if matches!(&delivery.1, TuiEvent::MessageDelta(text) if text.contains(prefix)));
        live.send(event);
        if started {
            break fixture
                .parent
                .interrupt_active_with_completion()
                .unwrap()
                .unwrap();
        }
    };
    loop {
        let event = events.recv_deadline(deadline).unwrap();
        let (is_kept, is_completion) = match &event {
            TuiEvent::SurfaceDelivery(delivery) => (
                matches!(
                    delivery.1,
                    TuiEvent::AssistantReplyKept(CutShort::Interrupted)
                ),
                delivery.2.is_some()
                    && matches!(&delivery.1, TuiEvent::SessionCompleted { .. }),
            ),
            _ => (false, false),
        };
        let accepted = live.send(event);
        kept += usize::from(is_kept && accepted);
        completed += usize::from(is_completion && accepted);
        if is_completion {
            break;
        }
    }
    completion
        .wait_timeout(super::Duration::from_secs(10))
        .expect("interrupted main settles");
    assert_eq!((kept, completed), (1, 1));
    let mut returned = fresh_state();
    returned.active_session_attachment = Some(SessionAttachmentId::new(2));
    fixture
        .view
        .handle(super::HostedChildAction::Return, &fixture.control);
    for event in fixture.events.try_iter() {
        if let Some(event) =
            crate::attachment_routing::accept_attached_tui_event(&mut returned, event).unwrap()
        {
            returned.update(event);
        }
    }
    for mut state in [live.state, returned, returned_state(&fixture)] {
        let frame = crate::test_support::frame_string(&mut state, 120, 40);
        assert_eq!(state.status, crate::types::AppStatus::Idle, "{frame}");
        assert_eq!(frame.matches(prefix).count(), 1, "{frame}");
        assert_eq!(frame.matches("(interrupted)").count(), 1, "{frame}");
        assert!(
            !frame.contains("Mock release-marker stream completed."),
            "{frame}"
        );
    }
    assert!(
        events.try_iter().all(|event| !matches!(
            event.into_test_payload(),
            TuiEvent::SessionCompleted { .. }
        ))
    );
    fixture.shutdown();
}

pub(super) struct StagedRetry {
    prompt: &'static str,
    started: crossbeam_channel::Sender<()>,
    publish: crossbeam_channel::Receiver<()>,
    finish: crossbeam_channel::Receiver<()>,
}

pub(super) struct RetryControls {
    pub(super) started: crossbeam_channel::Receiver<()>,
    pub(super) publish: crossbeam_channel::Sender<()>,
    pub(super) finish: crossbeam_channel::Sender<()>,
}

impl StagedRetry {
    pub(super) fn new(prompt: &'static str) -> (Self, RetryControls) {
        let (started, observed) = crossbeam_channel::bounded(1);
        let (publish, publishing) = crossbeam_channel::bounded(1);
        let (finish, finishing) = crossbeam_channel::bounded(1);
        (
            Self {
                prompt,
                started,
                publish: publishing,
                finish: finishing,
            },
            RetryControls {
                started: observed,
                publish,
                finish,
            },
        )
    }
}

impl deepanvil_runtime::runtime_host::ThreadOperationExecutor for StagedRetry {
    fn run_turn(
        &self,
        thread: &mut deepanvil_runtime::thread::RuntimeThread,
        request: &deepanvil_runtime::runtime_host::HostedTurnRequest,
        generation: &deepanvil_runtime::runtime_host::GenerationContext,
        events: &mut deepanvil_core::event_schema::EventFactory,
        writer: &mut (dyn std::io::Write + Send),
        cancel: &deepanvil_core::cancel::CancelToken,
    ) -> std::io::Result<deepanvil_runtime::runtime_host::ThreadOperationOutcome> {
        use deepanvil_core::provider_types::{ProviderErrorKind, ProviderRetry, ProviderStep};
        use deepanvil_core::thread_item_projection::ModelResponseIdentity;
        use deepanvil_runtime::runtime_host::RuntimeHost;

        if request.prompt() == self.prompt {
            let timeout = super::Duration::from_secs(10);
            self.started.send(()).unwrap();
            self.publish.recv_timeout(timeout).unwrap();
            request
                .thread_turn_request(generation)
                .provider_response_ingress()
                .unwrap()
                .commit_provider_step(
                    &ModelResponseIdentity::new(request.turn_id().clone()),
                    &ProviderStep::Retry(Some(ProviderRetry {
                        attempt: 1,
                        max_attempts: 3,
                        delay_ms: 30_000,
                        kind: ProviderErrorKind::Transport,
                        reason: "controlled test retry".into(),
                    })),
                )?;
            self.finish.recv_timeout(timeout).unwrap();
        }
        RuntimeHost::default_executor_for_test()
            .run_turn(thread, request, generation, events, writer, cancel)
    }
}

#[test]
fn a_self_started_retry_changes_neither_cursor_nor_lifecycle() {
    let prompt = "retry on a queued main turn";
    let (executor, retry) = StagedRetry::new(prompt);
    let fixture = ViewOnChild::with_host(
        || {
            deepanvil_runtime::runtime_host::RuntimeHost::start_with_executor(std::sync::Arc::new(
                executor,
            ))
            .unwrap()
        },
        |_| {},
    );
    let events = fixture.enqueue(prompt);
    let timeout = super::Duration::from_secs(10);
    retry.started.recv_timeout(timeout).unwrap();
    let mut live = MainDisplay::new();
    let deadline = std::time::Instant::now() + timeout;
    while live.state.status != crate::types::AppStatus::Running {
        live.send(events.recv_deadline(deadline).unwrap());
    }
    let before = super::read_parent_snapshot(&fixture.parent).unwrap();
    let lifecycle = live.state.lifecycle_cursor.as_ref().unwrap().clone();
    retry.publish.send(()).unwrap();
    loop {
        let event = events.recv_deadline(deadline).unwrap();
        let is_retry = matches!(&event, TuiEvent::ProviderRetry(Some(report)) if report.reason == "controlled test retry");
        assert!(
            !matches!(&event, TuiEvent::SurfaceDelivery(delivery) if matches!(delivery.1, TuiEvent::ProviderRetry(_)))
        );
        live.send(event);
        if is_retry {
            break;
        }
    }
    let after = super::read_parent_snapshot(&fixture.parent).unwrap();
    assert_eq!(before.cursor, after.cursor);
    assert!(before.tasks == after.tasks);
    let current = live.state.lifecycle_cursor.as_ref().unwrap();
    assert_eq!(
        (
            &current.owner,
            &current.cursor,
            current.delivered,
            current.live
        ),
        (
            &lifecycle.owner,
            &lifecycle.cursor,
            lifecycle.delivered,
            lifecycle.live
        )
    );
    assert_eq!(live.state.status, crate::types::AppStatus::Running);
    assert!(live.state.provider_retry.is_some());
    retry.finish.send(()).unwrap();
    fixture.wait_for(|snapshot| {
        crate::surface_client::snapshot_operation_is_terminal(&snapshot, &lifecycle.owner)
            .then_some(())
    });
    fixture.shutdown();
}

#[test]
fn queued_text_tool_text_and_terminal_follow_one_cursor() {
    let fixture = ViewOnChild::start();
    let marker = fixture._home.path().join("release-tool");
    let events = fixture.enqueue(format!(
        "mock_stream_tool_release_marker {}",
        serde_json::json!({"marker":marker,"toolPrompt":"task_list"})
    ));
    let mut observed = Vec::new();
    let mut last = 0;
    loop {
        let delivery = events
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
        let (cursor, event) = match delivery {
            TuiEvent::SurfaceDelivery(pair) => (Some(pair.0.next_seq.get()), pair.1),
            other => (None, other),
        };
        let kind = match event {
            TuiEvent::MessageDelta(ref text)
                if text.contains("Mock slow tool stream started.") =>
            {
                std::fs::write(&marker, "").unwrap();
                "prefix"
            }
            TuiEvent::ToolRequested { .. } => "tool",
            TuiEvent::MessageDelta(ref text)
                if text.contains("Mock completed after tool execution.") =>
            {
                "tail"
            }
            TuiEvent::SessionCompleted { .. } => "terminal",
            _ => continue,
        };
        let cursor =
            cursor.unwrap_or_else(|| panic!("{kind} did not come from a committed batch"));
        assert!(cursor >= last);
        last = cursor;
        observed.push(kind);
        if kind == "terminal" {
            break;
        }
    }
    assert_eq!(observed, ["prefix", "tool", "tail", "terminal"]);
    fixture.shutdown();
}

#[test]
fn settings_after_return_target_main_while_the_child_keeps_running() {
    let fixture = ViewOnChild::start();
    fixture.bind_main_controller();
    fixture
        .control
        .bind_hosted_settings_config(std::sync::Arc::new(std::sync::Mutex::new(
            crate::test_support::test_run_config(),
        )));
    let marker = fixture._home.path().join("hold-settings-child");
    let operation = fixture
        .child
        .start_turn(
            deepanvil_runtime::runtime_host::HostedTurnRequest::new(format!(
                "mock_stream_release_marker {}",
                marker.display()
            )),
            std::io::sink(),
        )
        .unwrap();
    fixture
        .view
        .handle(super::HostedChildAction::Return, &fixture.control);
    let encoded = crate::slash_command_actions::encode_confirmed_full_access_intent(None, None);
    let stamped = fixture.control.stamp_settings_action(encoded);
    assert!(fixture.child.is_busy());
    assert!(!fixture.control.try_apply_active_settings(&stamped));
    let queued = crate::hosted_settings::QueuedSettings::decode(&stamped).unwrap();
    assert_eq!(
        queued.thread_id.as_deref(),
        Some(fixture.parent.thread_id())
    );
    assert_eq!(
        fixture.control.runtime_thread().unwrap().thread_id(),
        fixture.parent.thread_id()
    );
    std::fs::write(marker, "").unwrap();
    operation
        .wait_timeout(std::time::Duration::from_secs(5))
        .expect("child finished");
    fixture.shutdown();
}

#[derive(Clone, Copy)]
enum RequestTiming {
    BeforeVisit,
    BeforeControllerBindingCheck,
    AfterControllerBindingCheck,
    Cancelled,
    LegacyTerminal,
}

fn queued_approval(timing: RequestTiming) {
    use crate::attachment_routing::AttachmentRouting;
    let fixture = ViewOnChild::start();
    let parent = SessionAttachmentId::new(1);
    let routing = std::sync::Arc::new(std::sync::Mutex::new(AttachmentRouting::new(parent)));
    let (root, displayed) = crossbeam_channel::unbounded();
    let visit = || {
        AttachmentRouting::switch_attachment(
            &routing,
            &root,
            parent.next(),
            Some(parent),
            false,
        )
    };
    let marker = fixture._home.path().join("ask");
    let witness = fixture._home.path().join("witness.txt");
    std::fs::write(&witness, "before").unwrap();
    let events = fixture.enqueue(format!(
        "mock_stream_tool_release_marker {}",
        serde_json::json!({"marker":marker,"toolPrompt":"edit witness.txt :: before => after"})
    ));
    if !matches!(timing, RequestTiming::BeforeVisit) {
        visit();
    }
    if matches!(timing, RequestTiming::AfterControllerBindingCheck) {
        fixture.bind_main_controller();
    }
    std::fs::write(marker, "").unwrap();
    let request = loop {
        let event = events
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("request on main's relay");
        if matches!(&event, TuiEvent::SurfaceDelivery(delivery) if matches!(delivery.1, TuiEvent::ApprovalNeeded { .. }))
        {
            break event;
        }
    };
    routing
        .lock()
        .unwrap()
        .route(&root, parent, request.clone());
    let before = displayed.try_iter().collect::<Vec<_>>();
    if matches!(timing, RequestTiming::BeforeVisit) {
        assert!(before.iter().any(|event| matches!(event, TuiEvent::Attached(item) if item.attachment == Some(parent) && matches!(&item.event, TuiEvent::SurfaceDelivery(delivery) if matches!(delivery.1, TuiEvent::ApprovalNeeded { .. })))));
        visit();
        let (projection, conversation) = crate::hosted_session::read_hosted_projection_batch(
            &fixture.child,
            super::HistoryTarget::Conversation,
        )
        .unwrap();
        super::project_hosted_child_attached(
            "child".into(),
            &super::read_parent_snapshot(&fixture.parent).unwrap(),
            projection,
            conversation,
            parent.next(),
            &root,
            None,
        )
        .unwrap();
        let mut entering = fresh_state();
        for event in displayed.try_iter() {
            if let Some(event) =
                crate::attachment_routing::accept_attached_tui_event(&mut entering, event)
                    .unwrap()
            {
                entering.update(event);
            }
        }
        assert_eq!(
            entering.main_behind_child,
            Some(super::SideParentStatus::NeedsApproval)
        );
    } else {
        assert!(before.iter().any(|event| matches!(
            event,
            TuiEvent::SideParentStatusChanged(super::SideParentStatus::NeedsApproval)
        )));
        assert!(!before.iter().any(|event| matches!(event,TuiEvent::Attached(item) if matches!(item.event,TuiEvent::ApprovalNeeded{..}))));
    }
    if matches!(timing, RequestTiming::Cancelled) {
        assert!(fixture.control.interrupt_current().unwrap());
        fixture.wait_for(|snapshot| snapshot.operation_history.iter().any(|operation| matches!(&operation.terminal, Some(record) if matches!(record.terminal, deepanvil_runtime::surface::OperationTerminal::Cancelled { .. }))).then_some(()));
    }
    let mut snapshot = super::snapshot_for_return(&routing, &root, parent, || {
        super::read_parent_snapshot(&fixture.parent)
    })
    .unwrap();
    if matches!(timing, RequestTiming::LegacyTerminal) {
        use deepanvil_runtime::surface::{
            CancelReason, OperationPhase, OperationTerminal, OperationTerminalRecord,
            SurfaceFinalizeIntentId, UnixMillis,
        };
        let mut ended = snapshot.foreground_operation.take().unwrap();
        assert!(
            snapshot
                .interactions
                .iter()
                .any(|request| request.fence.operation_id == ended.operation_id
                    && request.lifecycle
                        == deepanvil_runtime::surface::SurfaceInteractionLifecycle::Requested)
        );
        ended.phase = OperationPhase::Terminal;
        ended.terminal = Some(OperationTerminalRecord {
            operation_id: ended.operation_id.clone(),
            finalize_intent_id: SurfaceFinalizeIntentId::try_from_bytes(
                *ended.operation_id.as_bytes(),
            )
            .unwrap(),
            terminal: OperationTerminal::Cancelled {
                reason: CancelReason::User,
            },
            usage: Default::default(),
            source_diagnostic_digest: None,
            settlement_receipts: vec![],
            completion_proof: Default::default(),
            committed_at: UnixMillis::new(1),
        });
        snapshot.operation_history.push(ended);
    }
    super::project_returned_main(
        &fixture.parent,
        &snapshot,
        parent,
        &root,
        &fixture.control,
        &routing,
    )
    .unwrap();
    AttachmentRouting::release_deferred_parent_events(&routing, &root);
    let displayed_keys = || {
        displayed
            .try_iter()
            .filter_map(|event| match event {
                TuiEvent::Attached(item) => match item.event {
                    TuiEvent::ApprovalNeeded { key, .. } => Some(key),
                    TuiEvent::SurfaceDelivery(delivery) => match delivery.1 {
                        TuiEvent::ApprovalNeeded { key, .. } => Some(key),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let keys = displayed_keys();
    routing
        .lock()
        .unwrap()
        .route(&root, parent, request.clone());
    let repeats = displayed_keys();
    let TuiEvent::SurfaceDelivery(delivery) = &request else {
        unreachable!()
    };
    let key = match &delivery.1 {
        TuiEvent::ApprovalNeeded { key, .. } => key,
        _ => unreachable!(),
    };
    if matches!(timing, RequestTiming::Cancelled) {
        assert!(
            keys.is_empty() && repeats.is_empty(),
            "cancelled request reopened"
        );
        assert_eq!(std::fs::read_to_string(witness).unwrap(), "before");
        fixture.shutdown();
        return;
    }
    assert!(
        fixture
            .control
            .respond_surface_interaction(
                key,
                &crate::protocol::TuiInteractionResponse::Approval(false)
            )
            .unwrap()
    );
    fixture.wait_for(|snapshot| {
        snapshot
            .operation_history
            .iter()
            .any(|operation| operation.terminal.is_some())
            .then_some(())
    });
    assert_eq!(std::fs::read_to_string(witness).unwrap(), "before");
    fixture.shutdown();
    if matches!(timing, RequestTiming::LegacyTerminal) {
        assert!(
            keys.is_empty() && repeats.is_empty(),
            "returned view offered an approval for a terminal operation: {keys:?}"
        );
        return;
    }
    assert_eq!(keys, [key.clone()], "restore, before any redelivery");
    assert!(repeats.is_empty(), "original request delivered again");
}

#[test]
fn queued_approval_before_visit_is_restored() {
    queued_approval(RequestTiming::BeforeVisit);
}
#[test]
fn queued_approval_before_adoption_stays_on_main() {
    queued_approval(RequestTiming::BeforeControllerBindingCheck);
}
#[test]
fn queued_approval_after_adoption_stays_on_main() {
    queued_approval(RequestTiming::AfterControllerBindingCheck);
}

#[test]
fn cancelled_queued_approval_is_not_restored() {
    queued_approval(RequestTiming::Cancelled);
}

#[test]
fn return_ignores_requested_interaction_of_a_terminal_operation() {
    queued_approval(RequestTiming::LegacyTerminal);
}

fn fresh_state() -> crate::types::AppState {
    crate::types::AppState::new(
        crossbeam_channel::unbounded().0,
        "test".into(),
        "mock".into(),
        "/tmp".into(),
    )
}

fn returned_state(fixture: &ViewOnChild) -> crate::types::AppState {
    use crate::attachment_routing::{AttachmentRouting, accept_attached_tui_event};
    let parent = SessionAttachmentId::new(1);
    let routing = std::sync::Arc::new(std::sync::Mutex::new(AttachmentRouting::new(parent)));
    let (root, displayed) = crossbeam_channel::unbounded();
    AttachmentRouting::switch_attachment(&routing, &root, parent.next(), Some(parent), false);
    let snapshot = super::snapshot_for_return(&routing, &root, parent, || {
        super::read_parent_snapshot(&fixture.parent)
    })
    .unwrap();
    super::project_returned_main(
        &fixture.parent,
        &snapshot,
        parent,
        &root,
        &fixture.control,
        &routing,
    )
    .unwrap();
    AttachmentRouting::release_deferred_parent_events(&routing, &root);
    let mut state = fresh_state();
    for event in displayed.try_iter() {
        if let Some(event) = accept_attached_tui_event(&mut state, event).unwrap() {
            state.update(event);
        }
    }
    state
}

#[test]
fn returning_to_main_restores_a_delivery_in_typed_order_and_deduplicates_its_event() {
    use crate::attachment_routing::{AttachmentRouting, accept_attached_tui_event};
    use crate::test_support::{DELIVERY_REPORT_NOTICE, append_saved_delivery, delivery};
    use crate::transcript_state::ChatMessage;
    use deepanvil_runtime::surface::{
        DisplayText, SequenceNumber, SurfaceItem, SurfaceItemId, SurfaceTurnId,
    };

    let fixture = ViewOnChild::start();
    let store = deepanvil_runtime::history::SessionStore::new();
    let path = store
        .load_session(fixture.parent.session_id().unwrap())
        .unwrap()
        .path;
    let mut report = delivery("r1", "Report while visiting a child", Some("Findings"));
    report.surface_seq = Some(10);
    append_saved_delivery(&path, &report, DELIVERY_REPORT_NOTICE);

    let parent = SessionAttachmentId::new(1);
    let routing = std::sync::Arc::new(std::sync::Mutex::new(AttachmentRouting::new(parent)));
    let (root, displayed) = crossbeam_channel::unbounded();
    AttachmentRouting::switch_attachment(&routing, &root, parent.next(), Some(parent), false);
    let mut state = fresh_state();
    for event in displayed.try_iter() {
        if let Some(event) = accept_attached_tui_event(&mut state, event).unwrap() {
            state.update(event);
        }
    }
    routing
        .lock()
        .unwrap()
        .route(&root, parent, TuiEvent::Delivery(report.clone()));
    assert!(displayed.is_empty());
    assert!(!state.delivery_already_visible(&report.id));

    let snapshot = super::snapshot_for_return(&routing, &root, parent, || {
        routing
            .lock()
            .unwrap()
            .route(&root, parent, TuiEvent::Delivery(report.clone()));
        let mut snapshot = super::read_parent_snapshot(&fixture.parent)?;
        let turn_id = SurfaceTurnId::new();
        let earlier = SurfaceItemId::new();
        let later = SurfaceItemId::new();
        snapshot.items = [(&earlier, "earlier reply"), (&later, "later reply")]
            .into_iter()
            .map(|(id, text)| SurfaceItem::AssistantMessage {
                id: id.clone(),
                turn_id: turn_id.clone(),
                text: DisplayText::new(text),
                cut_short: None,
                pinned: false,
            })
            .collect();
        snapshot.transcript_positions = [(&earlier, 9), (&later, 11)]
            .into_iter()
            .map(|(id, seq)| (format!("item:{}", id.as_str()), SequenceNumber::new(seq)))
            .collect::<std::collections::BTreeMap<_, _>>()
            .into();
        Ok(snapshot)
    })
    .unwrap();
    super::project_returned_main(
        &fixture.parent,
        &snapshot,
        parent,
        &root,
        &fixture.control,
        &routing,
    )
    .unwrap();
    AttachmentRouting::release_deferred_parent_events(&routing, &root);
    let later = delivery("r2", "Report after returning", None);
    routing
        .lock()
        .unwrap()
        .route(&root, parent, TuiEvent::Delivery(later));
    for event in displayed.try_iter() {
        if let Some(event) = accept_attached_tui_event(&mut state, event).unwrap() {
            state.update(event);
        }
    }
    let rows = state.transcript.messages.as_slice();
    assert!(
        matches!(rows, [ChatMessage::Assistant(earlier), ChatMessage::Delivery(report), ChatMessage::Assistant(later), ChatMessage::Delivery(after)]
        if earlier == "earlier reply" && report.id == "r1" && later == "later reply" && after.id == "r2"),
        "{rows:?}"
    );
    fixture.shutdown();
}

#[test]
fn queued_tool_committed_during_a_visit_is_rebuilt_in_order() {
    let fixture = ViewOnChild::start();
    let marker = fixture._home.path().join("release-read");
    std::fs::write(fixture._home.path().join("witness.txt"), "before").unwrap();
    let events = fixture.enqueue(format!(
        "mock_stream_tool_release_marker {}",
        serde_json::json!({"marker":marker,"toolPrompt":"read witness.txt","retainText":true})
    ));
    std::fs::write(marker, "").unwrap();
    while !matches!(events.recv_timeout(std::time::Duration::from_secs(10)).unwrap(), TuiEvent::SurfaceDelivery(item) if matches!(item.1, TuiEvent::SessionCompleted { .. }))
    {
    }
    let frame = crate::test_support::frame_string(&mut returned_state(&fixture), 120, 40);
    let (_, after) = frame
        .split_once("Mock slow tool stream started.")
        .expect(&frame);
    let (between, _) = after
        .split_once("Mock completed after tool execution.")
        .expect(&frame);
    assert!(
        between
            .lines()
            .any(|row| row.contains("✓ read") && row.contains("witness.txt")),
        "{frame}"
    );
    assert_eq!(frame.matches("✓ read").count(), 1, "{frame}");
    fixture.shutdown();
}

#[test]
fn a_gap_on_a_running_follow_cancels_its_request_and_ends_the_row() {
    use deepanvil_runtime::{
        history::SessionStore,
        prompt_queue::{PromptQueueAction, PromptQueueInput},
        runtime_host::RuntimeHost,
        surface::{self, InteractionPatch, OperationPatch, SurfaceEvent},
    };
    use std::{
        sync::{Arc, mpsc},
        time::{Duration, Instant},
    };
    let timeout = Duration::from_secs(10);
    let home = crate::test_support::isolate_deepanvil_home();
    let witness = home.path().join("witness.txt");
    std::fs::write(&witness, "before").unwrap();
    let host = RuntimeHost::start_with_subscriber_limit_for_test(32).unwrap();
    let mut config = crate::test_support::test_run_config();
    config.cwd = Some(home.path().to_owned());
    config.history_mode = deepanvil_core::config::HistoryMode::Record;
    config.approval_mode = deepanvil_core::approval_types::ApprovalMode::Suggest;
    let thread = host.start_thread(config, "gap during approval").unwrap();
    let (send, follows) = mpsc::channel();
    thread.set_prompt_queue_surface_observer(
        Arc::new(|_: &deepanvil_core::event_schema::EventEnvelope| Ok(())),
        send,
    );
    thread
        .prompt_queue(PromptQueueAction::Add {
            input: PromptQueueInput::text("edit witness.txt :: before => after"),
        })
        .unwrap();
    let follow = follows.recv_timeout(timeout).unwrap();
    let operation = follow.operation.clone();
    let deadline = Instant::now() + timeout;
    let request = loop {
        let snapshot = super::read_parent_snapshot(&thread).unwrap();
