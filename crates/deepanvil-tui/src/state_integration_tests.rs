use super::*;
use crate::protocol::{
    PendingWorkflowNotification, TuiEvent, TuiInteractionKey, TuiInteractionKind, UserAction,
};
use crate::surface_projection::SurfaceProjectionState;
use crate::transcript_state::ChatMessage;
use crate::viewport_state::CopyNotice;
use deepanvil_core::conversation::ConversationTarget;
use deepanvil_core::plan_types::PlanStatus;
use deepanvil_core::task_types::{TaskLifetime, TaskStatus, TaskType};

fn inserted_source_line<'a>(
    lines: &'a [ratatui::text::Line<'static>],
    source: &str,
) -> &'a ratatui::text::Line<'static> {
    lines
        .iter()
        .find(|line| {
            line.to_string().contains(source)
                // The diff rail (`    │ `) always leads a diff line now, so the
                // "+ " added-line gutter marker can be any later span, not just the first.
                && line.spans.iter().any(|span| span.content.ends_with("+ "))
        })
        .unwrap_or_else(|| panic!("inserted source line containing {source:?}"))
}

fn normalized_source_spans(
    spans: &[ratatui::text::Span<'_>],
) -> crate::syntax_highlight::StyledSourceLine {
    let mut output: crate::syntax_highlight::StyledSourceLine = Vec::new();
    for span in spans {
        let mut style = span.style;
        style.bg = None;
        if let Some(previous) = output.last_mut()
            && previous.style == style
        {
            previous.content.to_mut().push_str(span.content.as_ref());
            continue;
        }
        output.push(ratatui::text::Span::styled(span.content.to_string(), style));
    }
    output
}

fn state() -> AppState {
    let (tx, _rx) = mpsc::unbounded();
    AppState::new(
        tx,
        "0.0.0-test".to_string(),
        "mock".to_string(),
        "/tmp".to_string(),
    )
}

#[test]
fn shift_tab_refusal_preserves_the_running_side_and_agent() {
    for visiting in [false, true] {
        let fixture = crate::hosted_child::live_child_for_test::ViewOnChild::start();
        if !visiting {
            fixture.view.handle(
                crate::hosted_child::HostedChildAction::Return,
                &fixture.control,
            );
            fixture.view.set_side_active(true);
        }
        let (actions, source) = mpsc::unbounded();
        let (sender, events) = mpsc::unbounded();
        let (_dispatcher, _commands) = crate::action_dispatcher::TuiActionDispatcher::spawn(
            source,
            sender,
            fixture.control.clone(),
            4,
            4,
        )
        .unwrap();
        let mut state = state();
        if visiting {
            state.set_conversation_target(ConversationTarget::subagent("agent"));
        }
        state.approval_mode = deepanvil_core::approval_types::ApprovalMode::Suggest;
        state.enter_running();
        state.update(TuiEvent::MessageDelta("still writing\n".into()));
        let tail = state.transcript.assistant_stream_tail.expect("open tail");
        let dialog = crate::user_input_dialog::UserInputDialog::new(
            crate::protocol::TuiUserInputQuestionnaire::single("which?", vec![]),
        );
        crate::key_event_actions::handle_key_event_preflight(
            crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::BackTab,
                crossterm::event::KeyModifiers::SHIFT,
            ),
            &mut state,
            &crate::test_support::test_run_config(),
            &actions,
            &mut crate::vim::VimState::new(false),
            false,
            || Ok(()),
        )
        .unwrap();
        state.user_input_dialog = Some(dialog.clone());
        state.update(
            events
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap(),
        );
        assert_eq!(state.status, AppStatus::Running);
        assert_eq!(state.user_input_dialog, Some(dialog));
        state.update(TuiEvent::MessageDelta("more\n".into()));
        assert!(
            matches!(&state.transcript.messages[tail], ChatMessage::Assistant(text) if text.contains("still writing\nmore"))
        );
        assert_eq!(state.transcript.assistant_stream_tail, Some(tail));
        let place = if visiting {
            "an agent's conversation"
        } else {
            "a side conversation"
        };
        let sentence = format!("this command is unavailable in {place}; return to main first");
        assert!(format!("{:?}", state.transcript.messages.last()).contains(&sentence));
        fixture.shutdown();
    }
}

/// Matches `ui.rs`'s test `tool_call` helper field-for-field.
fn tool_call(
    name: &str,
    target: Option<&str>,
    status: &str,
    output: Option<&str>,
    expanded: bool,
) -> ChatMessage {
    ChatMessage::ToolCall {
        id: "call-1".to_string(),
        name: name.to_string(),
        target: target.map(str::to_string),
        status: status.to_string(),
        output: output.map(str::to_string),
        diff: None,
        kind: None,
        memory_heading: None,
        expanded,
    }
}

fn recap_source(next_seq: u64) -> deepanvil_runtime::recap::RecapSourceFence {
    let cursor = crate::surface_projection::test_surface_cursor(next_seq);
    deepanvil_runtime::recap::RecapSourceFence {
        marker: deepanvil_runtime::recap::RecapContentMarker {
            thread_id: cursor.thread_id.clone(),
            incarnation: cursor.incarnation.clone(),
            completed_user_operations: 1,
            evidence_digest: deepanvil_runtime::surface::Sha256Digest::digest(format!("{next_seq}")),
        },
        cursor,
    }
}

#[test]
fn child_focus_is_not_eligible_for_automatic_recap() {
    let mut state = state();
    let now = std::time::Instant::now();
    state.status = AppStatus::Idle;
    state.last_completed_at = Some(now - AppState::AUTO_RECAP_QUIET_PERIOD);
    assert!(state.can_request_auto_recap(now));

    state.set_conversation_target(ConversationTarget::subagent("child-1"));
    assert!(!state.can_request_auto_recap(now));
}

#[test]
fn recap_accepts_only_the_matching_attachment_and_content_marker() {
    let mut state = state();
    let attachment = crate::protocol::SessionAttachmentId::new(1);
    state.active_session_attachment = Some(attachment);
    let source = recap_source(1);
    state.update(TuiEvent::RecapPending {
        request_id: deepanvil_runtime::recap::RecapRequestId(7),
        attachment,
        source: source.clone(),
        trigger: deepanvil_runtime::recap::RecapTrigger::Manual,
    });
    state.update(TuiEvent::RecapReady {
        request_id: deepanvil_runtime::recap::RecapRequestId(7),
        attachment,
        source: source.clone(),
        text: "ready".to_string(),
        usage: deepanvil_runtime::recap::RecapUsage::Cached,
    });
    assert!(matches!(
        state.recap,
        crate::types::RecapState::Ready { .. }
    ));

    state.update(TuiEvent::SettingsUpdated {
        model: "model".to_string(),
        reasoning_effort: deepanvil_core::config::ReasoningEffort::High,
        approval_mode: ApprovalMode::FullAuto,
    });
    assert!(matches!(
        state.recap,
        crate::types::RecapState::Ready { .. }
    ));

    state.update(TuiEvent::RecapPending {
        request_id: deepanvil_runtime::recap::RecapRequestId(8),
        attachment,
        source: source.clone(),
        trigger: deepanvil_runtime::recap::RecapTrigger::Manual,
    });
    let mut stale = source;
    stale.marker.evidence_digest = deepanvil_runtime::surface::Sha256Digest::digest("new");
    state.update(TuiEvent::RecapReady {
        request_id: deepanvil_runtime::recap::RecapRequestId(8),
        attachment,
        source: stale,
        text: "stale".to_string(),
        usage: deepanvil_runtime::recap::RecapUsage::Cached,
    });
    assert!(matches!(
        state.recap,
        crate::types::RecapState::Pending { .. }
    ));
}

#[test]
fn recap_failure_is_visible_only_for_manual_trigger_and_never_enters_transcript() {
    let mut state = state();
    let attachment = crate::protocol::SessionAttachmentId::new(1);
    state.active_session_attachment = Some(attachment);
    let source = recap_source(2);
    state.update(TuiEvent::RecapPending {
        request_id: deepanvil_runtime::recap::RecapRequestId(9),
        attachment,
        source: source.clone(),
        trigger: deepanvil_runtime::recap::RecapTrigger::Automatic,
    });
    state.update(TuiEvent::RecapFailed {
        request_id: deepanvil_runtime::recap::RecapRequestId(9),
        attachment,
        source: source.clone(),
        message: "quiet failure".to_string(),
    });
    assert!(matches!(state.recap, crate::types::RecapState::Hidden));
    assert!(state.transcript.messages.is_empty());

    state.update(TuiEvent::RecapPending {
        request_id: deepanvil_runtime::recap::RecapRequestId(10),
        attachment,
        source: source.clone(),
        trigger: deepanvil_runtime::recap::RecapTrigger::Manual,
    });
    state.update(TuiEvent::RecapFailed {
        request_id: deepanvil_runtime::recap::RecapRequestId(10),
        attachment,
        source,
        message: "manual failure".to_string(),
    });
    assert!(matches!(
        state.recap,
        crate::types::RecapState::Failed { .. }
    ));
    assert!(state.transcript.messages.is_empty());
}

fn pending_recap(
    state: &mut AppState,
    request_id: u64,
    trigger: deepanvil_runtime::recap::RecapTrigger,
) -> deepanvil_runtime::recap::RecapSourceFence {
    let attachment = crate::protocol::SessionAttachmentId::new(1);
    state.active_session_attachment = Some(attachment);
    let source = recap_source(request_id);
    state.update(TuiEvent::RecapPending {
        request_id: deepanvil_runtime::recap::RecapRequestId(request_id),
        attachment,
        source: source.clone(),
        trigger,
    });
    source
}

#[test]
fn a_manual_recap_opens_in_full_and_an_automatic_one_stays_in_the_strip() {
    for (trigger, opened) in [
        (deepanvil_runtime::recap::RecapTrigger::Manual, true),
        (deepanvil_runtime::recap::RecapTrigger::Automatic, false),
    ] {
        let mut state = state();
        let source = pending_recap(&mut state, 3, trigger);
        state.update(TuiEvent::RecapReady {
            request_id: deepanvil_runtime::recap::RecapRequestId(3),
            attachment: crate::protocol::SessionAttachmentId::new(1),
            source,
            text: "done".to_string(),
            usage: deepanvil_runtime::recap::RecapUsage::Cached,
        });
        assert_eq!(
            state.transcript.messages.len(),
            usize::from(opened),
            "{trigger:?}"
        );
    }
}

#[test]
fn a_skipped_manual_recap_says_why_and_a_skipped_automatic_one_goes_away() {
    let skipped = |reason| TuiEvent::RecapSkipped {
        request_id: deepanvil_runtime::recap::RecapRequestId(4),
        attachment: crate::protocol::SessionAttachmentId::new(1),
        reason,
    };

    let mut app = state();
    app.recap = crate::types::RecapState::Requested;
    app.update(skipped(deepanvil_runtime::recap::RecapSkipReason::EmptyEvidence));
    assert_eq!(
        app.recap,
        crate::types::RecapState::Notice("nothing to recap yet".to_string())
    );

    let mut app = state();
    pending_recap(&mut app, 4, deepanvil_runtime::recap::RecapTrigger::Manual);
    app.update(skipped(deepanvil_runtime::recap::RecapSkipReason::Cancelled));
    assert_eq!(app.recap, crate::types::RecapState::Hidden);

    let mut app = state();
    pending_recap(&mut app, 4, deepanvil_runtime::recap::RecapTrigger::Automatic);
    app.update(skipped(deepanvil_runtime::recap::RecapSkipReason::EmptyEvidence));
    assert_eq!(app.recap, crate::types::RecapState::Hidden);

    // A skip for some other request leaves the one in flight alone.
    let mut app = state();
    pending_recap(&mut app, 5, deepanvil_runtime::recap::RecapTrigger::Manual);
    app.update(skipped(deepanvil_runtime::recap::RecapSkipReason::EmptyEvidence));
    assert!(matches!(
        app.recap,
        crate::types::RecapState::Pending { .. }
    ));
    assert!(app.transcript.messages.is_empty());
}

#[test]
fn switching_between_main_and_a_side_conversation_drops_the_recap() {
    let mut state = state();
    pending_recap(&mut state, 6, deepanvil_runtime::recap::RecapTrigger::Manual);
    let side = |active| TuiEvent::SideConversationChanged {
        active,
        available: true,
        parent_thread_id: "main-thread".to_string(),
        parent_title: "Main".to_string(),
        parent_status: crate::types::SideParentStatus::Idle,
    };
    state.update(side(false));
    assert!(matches!(
        state.recap,
        crate::types::RecapState::Pending { .. }
    ));
    state.update(side(true));
    assert_eq!(state.recap, crate::types::RecapState::Hidden);
}

#[test]
fn automatic_recap_waits_for_background_work_and_an_empty_strip() {
    let mut state = state();
    let now = std::time::Instant::now();
    state.status = AppStatus::Idle;
    state.last_completed_at = Some(now - AppState::AUTO_RECAP_QUIET_PERIOD);
    assert!(state.can_request_auto_recap(now));

    state.apply_workflow_tasks_for_test(vec![workflow_task_summary("wf-1", "running")]);
    assert!(!state.can_request_auto_recap(now));
    state.apply_workflow_tasks_for_test(Vec::new());
    assert!(state.can_request_auto_recap(now));

    state.recap = crate::types::RecapState::Notice("shown".to_string());
    assert!(!state.can_request_auto_recap(now));
    state.recap = crate::types::RecapState::Hidden;

    state.side_conversation_visible = true;
    assert!(!state.can_request_auto_recap(now));
}

#[test]
fn startup_warnings_are_announced_once_per_session() {
    let mut state = state();
    let warning = "Shell unavailable in auto-edit mode".to_string();

    state.update(TuiEvent::StartupWarning(warning.clone()));
    state.update(TuiEvent::StartupWarning(warning.clone()));

    let frame = crate::test_support::frame_string(&mut state, 100, 40);
    assert!(frame.contains("DeepAnvil  v"), "{frame}");
    assert!(frame.contains(&format!("ℹ {warning}")), "{frame}");

    assert_eq!(
        state
            .transcript
            .messages
            .iter()
            .filter(
                |message| matches!(message, ChatMessage::System { text, .. } if text == &warning)
            )
            .count(),
        1
    );

    state.reset_session_projection();
    state.update(TuiEvent::StartupWarning(warning.clone()));
    assert!(
        matches!(state.transcript.messages.as_slice(), [ChatMessage::System { text, .. }] if text == &warning)
    );
}

fn queued(text: &str) -> crate::queued_input::QueuedUserMessage {
    crate::queued_input::QueuedUserMessage::from_composer(
        text.to_string(),
        Vec::new(),
        deepanvil_runtime::mentions::MentionBindings::default(),
    )
    .unwrap()
}

#[test]
#[ignore = "runtime queue projection replaces local lifecycle reset"]
fn conversation_replacement_resets_all_queued_follow_up_state() {
    for clear in [false, true] {
        let mut state = state();
        state.enqueue_user_message(queued("in flight")).unwrap();
        state.set_status(AppStatus::Idle);
        state
            .begin_next_queued_message()
            .expect("seed in-flight queued submission");
        state.enqueue_user_message(queued("queued")).unwrap();
        state.suspend_queued_follow_up_autosend();
        state.report_queued_input_error("full".to_string());

        if clear {
            state.clear_messages();
        } else {
            state.replace_messages([ChatMessage::System {
                text: "replacement".to_string(),
                expanded: false,
            }]);
        }

        assert!(state.queued_pending_visible_text().is_empty());
        assert!(!state.queued_submission_in_flight());
        assert!(state.queued_autosend_enabled());
        assert!(state.queued_input_error().is_none());
        assert!(!state.queued_follow_up_pending_or_in_flight());

        state.enqueue_user_message(queued("after reset")).unwrap();
        state.set_status(AppStatus::Idle);
        state.begin_next_queued_message().unwrap();
        assert_eq!(state.queued_in_flight_id(), Some(1));
    }
}

#[test]
fn approval_closes_search_but_preserves_query() {
    let mut state = state();
    state.open_transcript_search();
    state.replace_transcript_search_query("target");
    state.update(TuiEvent::ApprovalNeeded {
        key: interaction_key(TuiInteractionKind::Approval, "approval"),
        tool: "bash".to_string(),
        target: None,
        preview: None,
        mcp_definition_changed: false,
    });

    assert!(!state.transcript.search.open);
    assert_eq!(state.transcript.search.query(), "target");
}

#[test]
fn fresh_app_state_has_default_syntax_highlight_state() {
    let state = state();

    assert!(state.workspace_git.is_none());
    assert!(state.syntax_workspace_root_for_test().is_none());
    assert_eq!(
        state.syntax_theme_for_test(),
        crate::syntax_highlight::SyntaxTheme::OneHalfDark
    );
    assert_eq!(
        state.syntax_color_level_for_test(),
        crate::terminal_capabilities::TerminalColorLevel::TrueColor
    );
    assert!(!state.edit_highlight_runtime_started_for_test());
    assert!(state.edit_highlights.applied().is_empty());
}

fn interaction_key(kind: TuiInteractionKind, id: &str) -> TuiInteractionKey {
    TuiInteractionKey::new(
        deepanvil_core::cancel::OperationIdAllocator::new().allocate(),
        id,
        kind,
    )
}

fn dummy_selection() -> crate::selection::TranscriptSelection {
    let pos = crate::selection::SelectionPos { row: 0, col: 0 };
    let end = crate::selection::SelectionPos { row: 1, col: 3 };
    crate::selection::TranscriptSelection {
        anchor: pos,
        head: end,
        dragging: false,
        granularity: crate::selection::SelectionGranularity::Cell,
        origin: (pos, end),
    }
}

#[test]
fn transcript_mutations_invalidate_the_selection_only_when_rows_can_shift() {
    let mut state = state();
    state.push_message(ChatMessage::System {
        text: "one".to_string(),
        expanded: false,
    });
    state.push_message(ChatMessage::System {
        text: "two".to_string(),
        expanded: false,
    });
    state.push_message(ChatMessage::System {
        text: "three".to_string(),
        expanded: false,
    });

    // Appending and rewriting the TAIL keep the selection: earlier rows
    // cannot move.
    state.viewport.selection = Some(dummy_selection());
    state.push_message(ChatMessage::System {
        text: "four".to_string(),
        expanded: false,
    });
    assert!(state.viewport.selection.is_some());
    state.touch_message(state.transcript.messages.len() - 1);
    assert!(state.viewport.selection.is_some());

    // Rewriting a non-tail message can change its height: cleared.
    state.touch_message(1);
    assert_eq!(state.viewport.selection, None);

    // Removing messages shifts rows: cleared.
    state.viewport.selection = Some(dummy_selection());
    state.truncate_messages(3);
    assert_eq!(state.viewport.selection, None);

    state.viewport.selection = Some(dummy_selection());
    state.retain_messages(
        |message| !matches!(message, ChatMessage::System { text, .. } if text == "two"),
    );
    assert_eq!(state.viewport.selection, None);

    // A retain that keeps everything moves nothing: selection survives.
    state.viewport.selection = Some(dummy_selection());
    state.retain_messages(|_| true);
    assert!(state.viewport.selection.is_some());

    state.viewport.selection = Some(dummy_selection());
    state.clear_messages();
    assert_eq!(state.viewport.selection, None);
}

#[test]
fn history_loaded_replaces_legacy_prefix_and_freezes_snapshot() {
    let mut state = state();
    state.push_message(ChatMessage::User("legacy".to_string()));

    state.update(TuiEvent::HistoryLoaded {
        agent_lines: Default::default(),
        messages: vec![
            ChatMessage::User("restored".to_string()),
            ChatMessage::Assistant("answer".to_string()),
        ],
        plan: Some((
            Some("resume plan".to_string()),
            vec![PlanItem {
                step: "continue".to_string(),
                status: PlanStatus::InProgress,
            }],
        )),
        label: "Resumed saved conversation.".to_string(),
    });

    assert!(matches!(
        state.transcript.messages.as_slice(),
        [
            ChatMessage::User(prompt),
            ChatMessage::Assistant(answer),
            ChatMessage::System { text: label, .. },
        ] if prompt == "restored"
            && answer == "answer"
            && label == "Resumed saved conversation."
    ));
    assert_eq!(
        state.transcript.finalized_count,
        state.transcript.messages.len()
    );
    // `flushed_count` must stay 0 in the fullscreen TUI: it counts messages
    // omitted from the live renderer, so setting it to the message count made
    // `live_start` skip the whole transcript and blanked the pane on switch.
    assert_eq!(state.transcript.flushed_count, 0);
    assert_eq!(
        state.current_plan().unwrap().0.as_deref(),
        Some("resume plan")
    );
    assert_eq!(state.status, AppStatus::Idle);
}

#[test]
fn new_session_started_resets_conversation_state_and_preserves_runtime_settings() {
    let mut state = state();
    state.push_message(ChatMessage::User("old prompt".to_string()));
    state.replace_plan_for_test(Some((
        Some("old plan".to_string()),
        vec![PlanItem {
            step: "old step".to_string(),
            status: PlanStatus::InProgress,
        }],
    )));
    state.update(TuiEvent::SurfaceProjectionSynced(Box::new(
        SurfaceProjectionState {
            cursor: crate::surface_projection::test_surface_cursor(1),
            session_id: Some("old-session".to_string()),
            title: "Old session".to_string(),
            usage_revision: 1,
            usage: UsageTotals {
                input_tokens: 42,
                ..UsageTotals::default()
            },
            context_revision: 1,
            context_used_tokens: 21,
            context_limit_tokens: 100,
            workflow_tasks: Vec::new(),
            current_goal: None,
            foreground_operation_id: None,
            recoverable_operation_id: None,
            goal_presentation: None,
            session_presentation: None,
            mcp_catalog: Default::default(),
        },
    )));
    state.approval_allowlist.insert("bash".to_string());
    state.model_name = "deepseek-v4-pro".to_string();
    state.reasoning_effort = deepanvil_core::config::ReasoningEffort::High;
    state.approval_mode = ApprovalMode::FullAuto;
    state.history_cursor = Some(0);
    state.draft_before_history = Some("old draft".to_string());
    state.last_ctrl_c = Some(Instant::now());
    state.viewport.pending_clipboard_copy = Some("old selection".to_string());
    state.viewport.copy_notice = Some(CopyNotice {
        chars: 13,
        at: Instant::now(),
        local_only: false,
    });
    state.viewport.last_left_click = Some((Instant::now(), 1, 1, 1));
    state.viewport.composer_mouse_selecting = true;
    state.enter_running();

    state.update(TuiEvent::SessionProjectionReset(Box::new(
        SurfaceProjectionState {
            cursor: crate::surface_projection::test_surface_cursor(2),
            session_id: Some("019f8a00-0000-7000-8000-000000000123".to_string()),
            title: "New conversation".to_string(),
            usage_revision: 1,
            usage: UsageTotals::default(),
            context_revision: 1,
            context_used_tokens: 0,
            context_limit_tokens: 0,
            workflow_tasks: Vec::new(),
            current_goal: None,
            foreground_operation_id: None,
            recoverable_operation_id: None,
            goal_presentation: None,
            session_presentation: None,
            mcp_catalog: Default::default(),
        },
    )));
    state.update(TuiEvent::NewSessionStarted);

    assert!(state.transcript.messages.is_empty());
    assert!(state.current_plan().is_none());
    assert_eq!(state.usage(), &UsageTotals::default());
    assert_eq!(state.context_used_tokens(), 0);
    assert_eq!(state.context_limit_tokens(), 0);
    assert!(state.approval_allowlist.is_empty());
    assert_eq!(state.status, AppStatus::Idle);
    assert_eq!(state.model_name, "deepseek-v4-pro");
    assert_eq!(
        state.reasoning_effort,
        deepanvil_core::config::ReasoningEffort::High
    );
    assert_eq!(state.approval_mode, ApprovalMode::FullAuto);
    assert!(state.history_cursor.is_none());
    assert!(state.draft_before_history.is_none());
    assert!(state.last_ctrl_c.is_none());
    assert!(state.viewport.pending_clipboard_copy.is_none());
    assert!(state.viewport.copy_notice.is_none());
    assert!(state.viewport.last_left_click.is_none());
    assert!(!state.viewport.composer_mouse_selecting);
}

#[test]
fn surface_session_projection_updates_current_identity() {
    let mut state = state();

    state.update(TuiEvent::SurfaceProjectionSynced(Box::new(
        SurfaceProjectionState {
            cursor: crate::surface_projection::test_surface_cursor(1),
            session_id: Some("session-1".to_string()),
            title: "Auth investigation".to_string(),
            usage_revision: 1,
            usage: UsageTotals::default(),
            context_revision: 1,
            context_used_tokens: 0,
            context_limit_tokens: 0,
            workflow_tasks: Vec::new(),
            current_goal: None,
            foreground_operation_id: None,
            recoverable_operation_id: None,
            goal_presentation: None,
            session_presentation: None,
            mcp_catalog: Default::default(),
        },
    )));

    assert_eq!(state.current_session_id(), Some("session-1"));
    assert_eq!(state.current_session_title(), Some("Auth investigation"));
}

fn workflow_task_summary(id: &str, name: &str) -> BackgroundTaskSummary {
    BackgroundTaskSummary {
        id: id.to_string(),
        parent_task_id: None,
        task_type: TaskType::Workflow,
        status: TaskStatus::Running,
        is_backgrounded: false,
        lifetime: TaskLifetime::Task,
        description: name.to_string(),
        created_at_ms: 1_000,
        sequence: 0,
        started_at_ms: Some(1_000),
        completed_at_ms: None,
        command: None,
        agent_type: None,
        server: None,
        tool: None,
        pending_tool_call: None,
        name: Some(name.to_string()),
        workflow_run_id: Some(format!("run-{id}")),
        phase_count: Some(1),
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
        publication_revision: None,
    }
}

mod agent_visit {
    use super::*;
    use crate::hosted_child::tests::{snapshot_with_child, with_streaming_main};
    use deepanvil_runtime::runtime_host::RuntimeThreadHandle;
    use deepanvil_runtime::surface::{SurfaceSnapshot, SurfaceTaskType, UnixMillis};

    fn parent_of_child() -> SurfaceSnapshot {
        let mut snapshot = snapshot_with_child(1, 5);
        snapshot.tasks[0].started_at = Some(UnixMillis::new(
            chrono::Utc::now().timestamp_millis() - 30_000,
