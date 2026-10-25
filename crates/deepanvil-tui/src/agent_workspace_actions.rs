use crossbeam_channel as mpsc;
use crossterm::event::KeyCode;
use deepanvil_core::task_types::{BackgroundTaskSummary, TaskStatus, TaskType};

use crate::agent_workspace::AgentWorkspaceRow;
use crate::protocol::{TaskTranscriptRequest, UserAction};
use crate::types::{AppState, PanelMode};

/// Opens a bound child's conversation, or an unbound task's transcript
/// in the Agents panel. `false` when there is nothing to open yet,
/// because the surface has not published the task.
pub(crate) fn open_agent_task(
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    task_id: &str,
) -> bool {
    let Some(task) = state
        .agent_display_tasks()
        .iter()
        .find(|task| task.id == task_id && task.task_type == TaskType::Subagent)
    else {
        return false;
    };
    let same_view = if state.finished_child {
        crate::hosted_child::ended(task.status)
    } else {
        task.status.is_active()
            && state.child_input.as_ref().is_some_and(|input| {
                task.subagent_child_thread_id.as_deref() == Some(input.thread_id.as_str())
            })
    };
    if state.conversation_target().task_id() == Some(task_id) && same_view {
        state.show_conversation();
        return true;
    }
    let Some(expected_revision) = task.publication_revision else {
        return false;
    };
    if deepanvil_runtime::tasks::TaskRecord::is_scheduled_run_id(task_id)
        || agent_open_target(state, task) != AgentOpenTarget::Panel
    {
        let _ = action_tx.send(UserAction::FocusChildThread {
            task_id: task_id.to_string(),
            expected_revision,
        });
        return true;
    }
    let request = TaskTranscriptRequest {
        task_id: task_id.to_string(),
        expected_revision,
    };
    state.show_agents();
    state.select_agent_workspace_task(task_id);
    state.begin_task_transcript_request(request.clone());
    let _ = action_tx.send(UserAction::ReadTaskTranscript(request));
    true
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AgentOpenTarget {
    Panel,
    Interactive,
    Finished,
}

pub(crate) fn agent_open_target(state: &AppState, task: &BackgroundTaskSummary) -> AgentOpenTarget {
    if task.subagent_child_thread_id.is_none()
        || (state.conversation_target().task_id().is_some()
            && state
                .focused_workflow_tasks
                .iter()
                .any(|nested| nested.id == task.id))
    {
        AgentOpenTarget::Panel
    } else if task.status.is_active() {
        AgentOpenTarget::Interactive
    } else if crate::hosted_child::ended(task.status) {
        AgentOpenTarget::Finished
    } else {
        AgentOpenTarget::Panel
    }
}

/// Leaves whatever agent is open for the main conversation: a focused child
/// thread hands the view back to its parent and the Agents panel closes.
pub(crate) fn return_to_main(state: &mut AppState, action_tx: &mpsc::Sender<UserAction>) {
    if state.conversation_target().task_id().is_some() {
        let _ = action_tx.send(UserAction::ReturnToParentThread);
    }
    if state.panel_mode == PanelMode::Agents {
        state.clear_task_transcript();
        state.show_conversation();
    }
    state.agent_dock_selected_task_id = None;
}

pub(crate) fn handle_agent_workspace_key(
    key_code: KeyCode,
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
) -> bool {
    if state.panel_mode != PanelMode::Agents {
        return false;
    }

    if state.task_transcript().is_some() {
        match key_code {
            KeyCode::Up => state.scroll_task_transcript_up(),
            KeyCode::Down => state.scroll_task_transcript_down(),
            KeyCode::Home => {
                while state.task_transcript_scroll() > 0 {
                    state.scroll_task_transcript_up();
                }
            }
            KeyCode::Enter | KeyCode::Char('s') => {}
            _ => return false,
        }
        return true;
    }

    match key_code {
        KeyCode::Up => {
            state.select_previous_agent();
            true
        }
        KeyCode::Down => {
            state.select_next_agent();
            true
        }
        KeyCode::Enter => {
            if let Some(AgentWorkspaceRow::Subagent { task, .. }) = state.selected_agent_row() {
                let task_id = task.id.clone();
                open_agent_task(state, action_tx, &task_id);
            }
            true
        }
        KeyCode::Char('s') => {
            let task_id = match state.selected_agent_row() {
                Some(AgentWorkspaceRow::Subagent { task, .. })
                    if !matches!(
                        task.status,
                        TaskStatus::Completed
                            | TaskStatus::Failed
                            | TaskStatus::Blocked
                            | TaskStatus::Cancelled
                            | TaskStatus::Stopped
                    ) =>
                {
                    Some(task.id.clone())
                }
                Some(AgentWorkspaceRow::BackgroundTask { task, .. })
                    if task.task_type != TaskType::Workflow
                        && !matches!(
                            task.status,
                            TaskStatus::Completed
                                | TaskStatus::Failed
                                | TaskStatus::Blocked
                                | TaskStatus::Cancelled
                                | TaskStatus::Stopped
                        ) =>
                {
                    Some(task.id.clone())
                }
                Some(AgentWorkspaceRow::WorkflowAgent { .. })
                | Some(AgentWorkspaceRow::Subagent { .. })
                | Some(AgentWorkspaceRow::BackgroundTask { .. }) => None,
                None => None,
            };
            if let Some(task_id) = task_id {
                let _ = action_tx.send(UserAction::stop_task(task_id));
            }
            true
        }
        KeyCode::Char('r') | KeyCode::Char('R') => {
            let action = state.selected_agent_row().and_then(|row| match row {
                AgentWorkspaceRow::Subagent { task, .. }
                    if task.continuation.as_ref().is_some_and(|continuation| {
                        continuation.resumable && !continuation.indeterminate
                    }) =>
                {
                    Some(if key_code == KeyCode::Char('R') {
                        UserAction::RetryTask {
                            task_id: task.id.clone(),
                        }
                    } else {
                        UserAction::ResumeTask {
                            task_id: task.id.clone(),
                        }
                    })
                }
                AgentWorkspaceRow::BackgroundTask { .. }
                | AgentWorkspaceRow::WorkflowAgent { .. }
                | AgentWorkspaceRow::Subagent { .. } => None,
            });
            if let Some(action) = action {
                let _ = action_tx.send(action);
            }
            true
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use crossbeam_channel as mpsc;
    use crossterm::event::KeyCode;
    use deepanvil_core::task_types::TaskLifetime;
    use deepanvil_core::task_types::{
        BackgroundTaskSummary, TaskStatus, TaskType, WorkflowAgentTaskSummary,
    };
    use deepanvil_core::workflow_types::WorkflowAgentStatus;

    use super::{handle_agent_workspace_key, open_agent_task, return_to_main};
    use crate::agent_workspace::AgentHitTarget;
    use crate::input_event_actions::MouseFlow;
    use crate::protocol::{TaskTranscriptRequest, UserAction};
    use crate::types::{AppState, PanelMode};

    fn task(id: &str, created_at_ms: i64) -> BackgroundTaskSummary {
        BackgroundTaskSummary {
            id: id.to_string(),
            parent_task_id: None,
            task_type: TaskType::Subagent,
            status: TaskStatus::Running,
            is_backgrounded: false,
            lifetime: TaskLifetime::Task,
            description: id.to_string(),
            created_at_ms,
            sequence: 0,
            started_at_ms: Some(created_at_ms),
            completed_at_ms: None,
            command: None,
            agent_type: Some("general".to_string()),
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
            publication_revision: Some(7),
        }
    }

    fn state(tasks: Vec<BackgroundTaskSummary>) -> (AppState, mpsc::Receiver<UserAction>) {
        let (tx, rx) = mpsc::unbounded();
        let mut state = AppState::new(
            tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.replace_workflow_tasks_for_test(tasks);
        state.show_agents();
        (state, rx)
    }

    #[test]
    fn arrows_select_agents_and_enter_requests_the_selected_typed_transcript() {
        let (tx, rx) = mpsc::unbounded();
        let mut state = AppState::new(
            tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.replace_workflow_tasks_for_test(vec![task("first", 1_000), task("second", 2_000)]);
        state.show_agents();

        assert!(handle_agent_workspace_key(KeyCode::Down, &mut state, &tx));
        assert_eq!(state.agent_selected_index(), 1);
        assert!(handle_agent_workspace_key(KeyCode::Up, &mut state, &tx));
        assert_eq!(state.agent_selected_index(), 0);
        assert!(handle_agent_workspace_key(KeyCode::Down, &mut state, &tx));
        assert!(handle_agent_workspace_key(KeyCode::Enter, &mut state, &tx));

        assert!(matches!(
            rx.try_recv(),
            Ok(UserAction::ReadTaskTranscript(TaskTranscriptRequest {
                task_id,
                expected_revision: 7,
            })) if task_id == "second"
        ));
    }

    #[test]
    fn enter_focuses_a_live_child_instead_of_opening_a_static_transcript() {
        let (mut state, rx) = state(vec![{
            let mut task = task("child", 1_000);
            task.subagent_child_thread_id = Some("thread-child".to_string());
            task
        }]);

        let action_tx = state.event_tx.clone();
        assert!(handle_agent_workspace_key(
            KeyCode::Enter,
            &mut state,
            &action_tx,
        ));
        assert!(matches!(
            rx.try_recv(),
            Ok(UserAction::FocusChildThread {
                task_id,
                expected_revision: 7,
            }) if task_id == "child"
        ));
        assert!(state.task_transcript().is_none());
    }

    #[test]
    fn stop_targets_only_the_selected_live_ordinary_subagent() {
        let (tx, rx) = mpsc::unbounded();
        let mut state = AppState::new(
            tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.replace_workflow_tasks_for_test(vec![task("child", 1_000)]);
        state.show_agents();

        assert!(handle_agent_workspace_key(
            KeyCode::Char('s'),
            &mut state,
            &tx,
        ));
        assert!(matches!(
            rx.try_recv(),
            Ok(UserAction::StopTask { task_id, .. }) if task_id == "child"
        ));

        let mut completed = task("completed", 2_000);
        completed.status = TaskStatus::Completed;
        state.replace_workflow_tasks_for_test(vec![completed]);
        assert!(handle_agent_workspace_key(
            KeyCode::Char('s'),
            &mut state,
            &tx,
        ));
        assert!(rx.try_recv().is_err());
    }

    /// An agent the TUI keeps on a thread of its own process is stopped by
    /// the same key as one that runs in a worker process.
    #[test]
    fn stop_targets_a_running_agent_kept_on_a_thread_of_this_process() {
        let (mut state, rx) = state(vec![{
            let mut kept = task("kept", 1_000);
            kept.subagent_child_thread_id = Some("thread-kept".to_string());
            kept
        }]);
        let tx = state.event_tx.clone();

        assert!(handle_agent_workspace_key(
            KeyCode::Char('s'),
            &mut state,
            &tx,
        ));
        assert!(matches!(
            rx.try_recv(),
            Ok(UserAction::StopTask { task_id, .. }) if task_id == "kept"
        ));
    }

    /// A kept agent that ended with its parent's turn is shown cancelled, its
    /// last report still "thinking"; there is nothing left for `s` to stop.
    #[test]
    fn a_kept_agent_ended_with_its_parents_turn_is_not_offered_a_stop() {
        let (mut state, rx) = state(vec![{
            let mut kept = task("kept", 1_000);
            kept.status = TaskStatus::Cancelled;
            kept.completed_at_ms = Some(2_000);
            kept.subagent_child_thread_id = Some("thread-kept".to_string());
            kept.subagent_current_activity = Some("thinking".to_string());
            kept
        }]);
        let tx = state.event_tx.clone();

        assert!(handle_agent_workspace_key(
            KeyCode::Char('s'),
            &mut state,
            &tx,
        ));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn workflow_agent_rows_do_not_emit_unsupported_task_actions() {
        let mut workflow = task("workflow", 1_000);
        workflow.task_type = TaskType::Workflow;
        workflow.publication_revision = None;
        workflow.workflow_agents = vec![WorkflowAgentTaskSummary {
            call_id: "child".to_string(),
            call_path: "root:child".to_string(),
            team: Some("review".to_string()),
            status: WorkflowAgentStatus::Running,
            attempt: 1,
            max_attempts: 1,
            previous_errors: Vec::new(),
            error: None,
            transcript_path: Some("/tmp/must-not-read-directly.jsonl".to_string()),
            started_at_ms: Some(1_000),
            completed_at_ms: None,
            usage: None,
            continuation: None,
        }];
        let (mut state, rx) = state(vec![workflow]);
        let tx = state.event_tx.clone();

        assert!(handle_agent_workspace_key(KeyCode::Enter, &mut state, &tx));
        assert!(handle_agent_workspace_key(
            KeyCode::Char('s'),
            &mut state,
            &tx,
        ));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn resumable_subagent_rows_emit_resume_and_retry_actions() {
        let mut stopped = task("stopped-child", 1_000);
        stopped.status = TaskStatus::Stopped;
        stopped.continuation = Some(deepanvil_core::task_types::TaskContinuationSummary {
            continuation_id: "continuation-1".to_string(),
            attempt_id: "attempt-1".to_string(),
            checkpoint_id: Some("checkpoint-1".to_string()),
            revision: 2,
            resumable: true,
            indeterminate: false,
        });
        let (mut state, rx) = state(vec![stopped]);
        let tx = state.event_tx.clone();

        assert!(handle_agent_workspace_key(
            KeyCode::Char('r'),
            &mut state,
            &tx
        ));
        assert!(matches!(
            rx.try_recv(),
            Ok(UserAction::ResumeTask { task_id }) if task_id == "stopped-child"
        ));

        assert!(handle_agent_workspace_key(
            KeyCode::Char('R'),
            &mut state,
            &tx
        ));
        assert!(matches!(
            rx.try_recv(),
            Ok(UserAction::RetryTask { task_id }) if task_id == "stopped-child"
        ));
    }

    #[test]
    fn handler_ignores_keys_outside_the_agent_workspace() {
        let (mut state, _rx) = state(vec![task("child", 1_000)]);
        state.panel_mode = PanelMode::Conversation;
        let tx = state.event_tx.clone();

        assert!(!handle_agent_workspace_key(KeyCode::Down, &mut state, &tx));
    }

    #[test]
    fn open_transcript_owns_navigation_and_blocks_agent_controls() {
        let (mut state, rx) = state(vec![task("child", 1_000)]);
        let request = TaskTranscriptRequest {
            task_id: "child".to_string(),
            expected_revision: 7,
        };
        state.begin_task_transcript_request(request.clone());
        state.update(crate::protocol::TuiEvent::TaskTranscriptResult {
            request,
            result: crate::protocol::TaskTranscriptResult::unavailable("not ready"),
        });
        let tx = state.event_tx.clone();

        assert!(handle_agent_workspace_key(KeyCode::Down, &mut state, &tx));
        assert_eq!(state.task_transcript_scroll(), 1);
        assert!(handle_agent_workspace_key(KeyCode::Up, &mut state, &tx));
        assert_eq!(state.task_transcript_scroll(), 0);
        assert!(handle_agent_workspace_key(
            KeyCode::Char('s'),
            &mut state,
            &tx,
        ));
        assert!(rx.try_recv().is_err());
    }

    /// Draws one frame, as the render loop does, so the click targets are
    /// the ones on screen.
    fn render_once(state: &mut AppState) {
        let theme = crate::theme::Theme::named(deepanvil_core::config::ThemeName::Dark);
        let textarea = ratatui_textarea::TextArea::default();
        let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(100, 30))
            .expect("test backend");
        terminal
            .draw(|frame| crate::ui::render(frame, state, &textarea, &theme))
            .expect("draw");
    }

    fn clicks_on(state: &AppState, target: &AgentHitTarget) -> Vec<(u16, u16)> {
        state
            .agent_hit_areas
            .iter()
            .filter(|hit| hit.target == *target)
            .map(|hit| (hit.rect.x + 2, hit.rect.y))
            .collect()
    }

    fn click(state: &mut AppState, (column, row): (u16, u16)) -> MouseFlow {
        let mut textarea = ratatui_textarea::TextArea::default();
        crate::input_event_actions::handle_mouse_event(
            &crossterm::event::Event::Mouse(crossterm::event::MouseEvent {
                kind: crossterm::event::MouseEventKind::Down(crossterm::event::MouseButton::Left),
                column,
                row,
                modifiers: crossterm::event::KeyModifiers::NONE,
            }),
            state,
            &mut textarea,
            std::time::Instant::now(),
        )
    }

    fn conversation_with(
        tasks: Vec<BackgroundTaskSummary>,
    ) -> (AppState, mpsc::Receiver<UserAction>) {
        let (mut state, rx) = state(tasks);
        state.show_conversation();
        (state, rx)
    }

    fn dock_visit() -> (
        AppState,
        mpsc::Receiver<UserAction>,
        Vec<BackgroundTaskSummary>,
    ) {
        let tasks: Vec<_> = ["first", "second", "third"]
            .into_iter()
            .enumerate()
            .map(|(index, id)| {
                let mut agent = task(id, index as i64 + 1);
                agent.subagent_child_thread_id = Some(format!("thread-{id}"));
                agent
            })
            .collect();
        let (mut state, events) = conversation_with(Vec::new());
        state.update(crate::protocol::TuiEvent::BackgroundTasksUpdated(
            tasks.clone(),
        ));
        project_agent(&mut state, "first");
        (state, events, tasks)
    }

    fn project_agent(state: &mut AppState, id: &str) {
        let mut snapshot = crate::hosted_child::tests::snapshot_with_child(1, 5);
        snapshot.tasks.clear();
        snapshot.subagents.clear();
        state.update(crate::protocol::TuiEvent::ChildProjectionReset {
            task_id: id.into(),
            main_status: Some(crate::types::SideParentStatus::Running),
            input_context: None,
            projection: Box::new(
                crate::surface_projection::SurfaceProjectionState::from_surface_snapshot(&snapshot),
            ),
        });
    }

    #[test]
    fn a_bound_attention_row_opens_only_its_transcript() {
        let mut row = task("bound", 1);
        row.subagent_child_thread_id = Some("child".into());
        row.publication_revision = Some(3);
        for (status, conversation) in [
            (TaskStatus::Running, true),
            (TaskStatus::Completed, true),
            (TaskStatus::ApprovalRequired, false),
        ] {
            row.status = status;
            let (mut state, rx) = state(vec![row.clone()]);
            let actions = state.event_tx.clone();
            assert!(open_agent_task(&mut state, &actions, &row.id));
            match rx.try_recv().unwrap() {
                UserAction::FocusChildThread { .. } => assert!(conversation),
                UserAction::ReadTaskTranscript(_) => assert!(!conversation),
                _ => panic!("unexpected open action"),
            }
        }
    }

    fn dock_key(
        state: &mut AppState,
        key: crossterm::event::KeyEvent,
        draft: bool,
    ) -> crate::key_event_actions::KeyEventFlow {
        let actions = state.event_tx.clone();
        crate::key_event_actions::handle_key_event_preflight(
            key,
            state,
            &crate::test_support::test_run_config(),
            &actions,
            &mut crate::vim::VimState::new(false),
            draft,
            || Ok(()),
        )
        .unwrap()
    }

    #[derive(Clone, Copy, Debug)]
    enum ReopenVia {
        DockEnter,
        DockClick,
        PanelEnter,
    }

    fn reopen_visible_agent(
        state: &mut AppState,
        actions: &mpsc::Sender<UserAction>,
        task_id: &str,
        via: ReopenVia,
    ) {
        use crate::input_event_actions::BatchedInputEvent;
        use crate::terminal_presentation::{TerminalPresentation, TerminalPresentationProfile};
        use crossterm::event::{
            Event, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
        };
        use std::sync::{Arc, Mutex};

        let finished = state.finished_child;
        state.push_message(crate::transcript_state::ChatMessage::System {
            text: "already visible in the child".into(),
            expanded: false,
