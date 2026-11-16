use super::*;
use crate::protocol::{TuiEvent, TuiInteractionKey, TuiInteractionKind};
use crate::surface_projection::SurfaceProjectionState;
use crate::test_support::{assert_golden, frame_string, golden_state, test_state};
use crate::types::{ApprovalDialog, PlanApprovalDialog, RewindState, SlashMenu, SlashMenuItem};
use crossbeam_channel as mpsc;
use deepanvil_core::config::ThemeName;
use deepanvil_core::goal_types::{ThreadGoal, ThreadGoalStatus};
use deepanvil_core::plan_types::{PlanItem, PlanStatus};
use deepanvil_core::task_types::TaskLifetime;
use ratatui::backend::Backend;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

std::thread_local! {
    // Count actual marker classification work, without elapsed-time thresholds.
    pub(super) static TOOL_IMAGE_MARKER_CHECKS: std::cell::Cell<usize> = const {
        std::cell::Cell::new(0)
    };
}

fn alarm_dock_fixture() -> (AlarmsView, i64) {
    use chrono::TimeZone;
    let now = chrono::Utc
        .with_ymd_and_hms(2026, 12, 1, 14, 30, 0)
        .unwrap()
        .timestamp_millis();
    let alarm = deepanvil_runtime::Alarm {
        id: "a1".into(),
        note: "look at CI run 123".into(),
        set_at_ms: now,
        due_at_ms: now + 120_000,
    };
    (
        AlarmsView {
            alarms: vec![alarm],
            ..AlarmsView::default()
        },
        now,
    )
}

#[test]
fn recurring_dock_combines_pending_held_and_failure_paused_tasks() {
    use deepanvil_runtime::schedules::{PausedBy, ScheduleStore};
    let (mut alarms, now) = alarm_dock_fixture();
    alarms.alarms[0].due_at_ms = now + 360_000;
    let store = ScheduleStore::restore(None, None);
    store.set_clock(Arc::new(move || now));
    let task =
        crate::surfaces::schedule::tests::create_task(&store, "Weekly dependency digest", 5);
    let failed = crate::surfaces::schedule::tests::create_task(&store, "Tests", 10);
    store.pause(&failed.id, PausedBy::Person).unwrap();
    let theme = Theme::named(ThemeName::Dark);
    let row = |alarms: Option<&AlarmsView>, width| {
        schedule_activity_row(
            alarms.map(|view| (view, now)),
            Some((&store.view(), now)),
            &chrono::Utc,
            width,
            &theme,
        )
        .map(|line| line.to_string())
    };
    assert_eq!(
        row(None, 120).unwrap(),
        " ◷ 14:35 · Weekly dependency digest"
    );
    assert_eq!(
        row(Some(&alarms), 120).unwrap(),
        " ◷ 14:35 · Weekly dependency digest · 1 more"
    );
    let narrow = row(Some(&alarms), 25).unwrap();
    assert!(
        narrow.starts_with(" ◷ 14:35 · Week") && narrow.ends_with("… · 1 more"),
        "{narrow}"
    );
    alarms.alarms[0].due_at_ms = now + 300_000;
    assert_eq!(
        row(Some(&alarms), 120).unwrap(),
        " ◷ 14:35 · look at CI run 123 · 1 more"
    );
    alarms.hold = Some(AlarmHold::Interrupted);
    assert_eq!(
        row(Some(&alarms), 120).unwrap(),
        " ◷ 1 alarm waiting for your next message · next task 14:35 · Weekly dependency digest"
    );
    store.pause(&failed.id, PausedBy::Failures).unwrap();
    assert_eq!(
        row(Some(&alarms), 120).unwrap(),
        " ◷ 1 alarm waiting for your next message · next task 14:35 · Weekly dependency digest · 1 task paused after failed runs"
    );
    store.pause(&task.id, PausedBy::Person).unwrap();
    assert_eq!(
        row(None, 120).unwrap(),
        " ◷ 1 task paused after failed runs · /schedule"
    );
    store.pause(&failed.id, PausedBy::Person).unwrap();
    assert!(row(None, 120).is_none());
}

#[test]
fn recurring_dock_ignores_active_tasks_without_a_due_time() {
    let (alarms, now) = alarm_dock_fixture();
    let store = deepanvil_runtime::schedules::ScheduleStore::restore(None, None);
    crate::surfaces::schedule::tests::create_task(&store, "No dates", 10);
    let mut schedules = store.view();
    schedules.tasks[0].next_due_at_ms = None;
    let theme = Theme::named(ThemeName::Dark);
    let render = |alarm_view| {
        schedule_activity_row(
            alarm_view,
            Some((&schedules, now)),
            &chrono::Utc,
            80,
            &theme,
        )
    };
    assert!(render(None).is_none());
    assert_eq!(
        render(Some((&alarms, now))).unwrap().to_string(),
        " ◷ 14:32 · look at CI run 123"
    );
}

#[test]
fn the_dock_shows_the_nearest_alarm_and_a_count() {
    use chrono::TimeZone;
    let (mut view, now) = alarm_dock_fixture();
    let theme = Theme::named(ThemeName::Dark);
    let row = |view: &AlarmsView| {
        alarm_activity_row(view, now, &chrono::Utc, 100, &theme)
            .unwrap()
            .to_string()
    };
    assert_eq!(row(&view), " ◷ 14:32 · look at CI run 123");
    for offset in 1..=2 {
        let mut alarm = view.alarms[0].clone();
        alarm.due_at_ms += offset * 60_000;
        view.alarms.push(alarm);
    }
    assert_eq!(row(&view), " ◷ 14:32 · look at CI run 123 · 2 more");
    view.alarms.truncate(1);
    view.alarms[0].due_at_ms = chrono::Utc
        .with_ymd_and_hms(2026, 12, 3, 9, 0, 0)
        .unwrap()
        .timestamp_millis();
    assert_eq!(row(&view), " ◷ Dec 3 09:00 · look at CI run 123");
    assert!(
        alarm_activity_row(&AlarmsView::default(), now, &chrono::Utc, 40, &theme).is_none()
    );
}

#[test]
fn the_dock_says_when_alarms_are_held_or_waiting() {
    let (mut view, now) = alarm_dock_fixture();
    let theme = Theme::named(ThemeName::Dark);
    view.hold = Some(AlarmHold::Interrupted);
    for width in [40, 100] {
        let row = alarm_activity_row(&view, now, &chrono::Utc, width, &theme).unwrap();
        assert_eq!(row.to_string(), " ◷ 1 alarm waiting for your next message");
    }
    view.alarms.resize(3, view.alarms[0].clone());
    view.hold = Some(AlarmHold::Limit);
    let limit = alarm_activity_row(&view, now, &chrono::Utc, 100, &theme).unwrap();
    assert_eq!(
        limit.to_string(),
        " ◷ 3 alarms held after 20 wakes without you · /schedule to continue"
    );
    let narrow = alarm_activity_row(&view, now, &chrono::Utc, 40, &theme).unwrap();
    assert_eq!(
        narrow.to_string(),
        " ◷ 3 alarms held after 20 wakes without…"
    );
    assert!(narrow.width() <= 40);
}

#[test]
fn the_dock_row_fits_the_console_centre() {
    let (mut view, now) = alarm_dock_fixture();
    let theme = Theme::named(ThemeName::Dark);
    view.alarms[0].note = "確認します CI check ".repeat(10);
    view.alarms.resize(3, view.alarms[0].clone());
    for width in [40, 68, 72, 100] {
        let row = alarm_activity_row(&view, now, &chrono::Utc, width, &theme).unwrap();
        let text = row.to_string();
        assert!(row.width() <= width as usize, "{text}");
        assert!(text.starts_with(" ◷ 14:32 · 確認"), "{text}");
        assert!(text.ends_with("… · 2 more"), "{text}");
    }
}

#[test]
fn an_agents_view_shows_no_alarm_row() {
    let (view, now) = alarm_dock_fixture();
    let theme = Theme::named(ThemeName::Dark);
    let mut state = test_state();
    state.alarm_now_ms = Some(Box::new(move || Some(now)));
    state.alarms = Some(view.clone());
    let has_alarm = |state: &AppState| {
        activity_lines(state, &theme, 80)
            .iter()
            .any(|row| row.to_string().contains('◷'))
    };
    assert!(has_alarm(&state));
    state.panel_mode = PanelMode::Agents;
    assert!(!has_alarm(&state));
    state.panel_mode = PanelMode::Conversation;
    state.set_conversation_target(deepanvil_core::conversation::ConversationTarget::subagent(
        "agent",
    ));
    assert!(!has_alarm(&state));
    state.set_conversation_target(deepanvil_core::conversation::ConversationTarget::Main);
    state.alarms = Some(view);
    state.side_conversation_visible = true;
    assert!(!has_alarm(&state));
}

fn set_surface_metrics(
    state: &mut AppState,
    used_tokens: usize,
    limit_tokens: usize,
    usage: deepanvil_core::cost_types::UsageTotals,
) {
    state.update(TuiEvent::SurfaceProjectionSynced(Box::new(
        SurfaceProjectionState {
            cursor: crate::surface_projection::test_surface_cursor(1),
            session_id: Some(
                state
                    .current_session_id()
                    .unwrap_or("metrics-test")
                    .to_string(),
            ),
            title: state
                .current_session_title()
                .unwrap_or("Metrics test")
                .to_string(),
            usage_revision: 1,
            usage,
            context_revision: 1,
            context_used_tokens: used_tokens,
            context_limit_tokens: limit_tokens,
            workflow_tasks: state.workflow_tasks().to_vec(),
            current_goal: state.current_goal().cloned(),
            foreground_operation_id: None,
            recoverable_operation_id: None,
            goal_presentation: None,
            session_presentation: None,
            mcp_catalog: Default::default(),
        },
    )));
}

fn set_surface_context(state: &mut AppState, used_tokens: usize, limit_tokens: usize) {
    set_surface_metrics(
        state,
        used_tokens,
        limit_tokens,
        deepanvil_core::cost_types::UsageTotals::default(),
    );
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CursorEvent {
    Show,
    Hide,
    Move(Position),
}

struct RecordingBackend {
    inner: ratatui::backend::TestBackend,
    events: Arc<Mutex<Vec<CursorEvent>>>,
}

impl RecordingBackend {
    fn new(width: u16, height: u16) -> (Self, Arc<Mutex<Vec<CursorEvent>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                inner: ratatui::backend::TestBackend::new(width, height),
                events: Arc::clone(&events),
            },
            events,
        )
    }
}

/// `TestBackend` cannot fail, so its results pass through unchanged.
fn infallible<T>(result: Result<T, std::convert::Infallible>) -> std::io::Result<T> {
    result.map_err(|never| match never {})
}

impl Backend for RecordingBackend {
    type Error = std::io::Error;

    fn draw<'a, I>(&mut self, content: I) -> std::io::Result<()>
    where
        I: Iterator<Item = (u16, u16, &'a ratatui::buffer::Cell)>,
    {
        infallible(self.inner.draw(content))
    }

    fn hide_cursor(&mut self) -> std::io::Result<()> {
        self.events.lock().unwrap().push(CursorEvent::Hide);
        infallible(self.inner.hide_cursor())
    }

    fn show_cursor(&mut self) -> std::io::Result<()> {
        self.events.lock().unwrap().push(CursorEvent::Show);
        infallible(self.inner.show_cursor())
    }

    fn get_cursor_position(&mut self) -> std::io::Result<Position> {
        infallible(self.inner.get_cursor_position())
    }

    fn set_cursor_position<P: Into<Position>>(&mut self, position: P) -> std::io::Result<()> {
        let position = position.into();
        self.events
            .lock()
            .unwrap()
            .push(CursorEvent::Move(position));
        infallible(self.inner.set_cursor_position(position))
    }

    fn clear(&mut self) -> std::io::Result<()> {
        infallible(self.inner.clear())
    }

    fn clear_region(&mut self, clear_type: ratatui::backend::ClearType) -> std::io::Result<()> {
        infallible(self.inner.clear_region(clear_type))
    }

    fn append_lines(&mut self, line_count: u16) -> std::io::Result<()> {
        infallible(self.inner.append_lines(line_count))
    }

    fn size(&self) -> std::io::Result<ratatui::layout::Size> {
        infallible(self.inner.size())
    }

    fn window_size(&mut self) -> std::io::Result<ratatui::backend::WindowSize> {
        infallible(self.inner.window_size())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        infallible(self.inner.flush())
    }

    fn scroll_region_up(&mut self, region: Range<u16>, line_count: u16) -> std::io::Result<()> {
        infallible(self.inner.scroll_region_up(region, line_count))
    }

    fn scroll_region_down(
        &mut self,
        region: Range<u16>,
        line_count: u16,
    ) -> std::io::Result<()> {
        infallible(self.inner.scroll_region_down(region, line_count))
    }
}

fn take_cursor_events(events: &Arc<Mutex<Vec<CursorEvent>>>) -> Vec<CursorEvent> {
    std::mem::take(&mut *events.lock().unwrap())
}

fn foregrounds(line: &Line<'static>) -> HashSet<Color> {
    line.spans.iter().filter_map(|span| span.style.fg).collect()
}

fn rendered_text(lines: &[Line<'static>]) -> Vec<String> {
    lines.iter().map(ToString::to_string).collect()
}

#[test]
fn errors_render_cause_next_step_and_stable_diagnostic_code() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let lines = build_lines_for_message(
        &ChatMessage::Error("DeepSeek provider error: 429 rate limit exceeded".to_string()),
        &theme,
        100,
        0,
        false,
        None,
    );
    let rendered = rendered_text(&lines);

    assert_eq!(
        rendered,
        [
            "    ✗ Provider limit reached  [provider.rate_limit]",
            "      cause  DeepSeek provider error: 429 rate limit exceeded",
            "      next   Wait before retrying and check the provider account quota if the error persists.",
        ]
    );
    assert_eq!(lines[0].spans[1].style.fg, Some(theme.error));
    assert_eq!(lines[0].spans[2].style.fg, Some(theme.error));
    assert_eq!(lines[1].spans[0].style.fg, Some(theme.muted));
    assert_eq!(lines[1].spans[1].style.fg, Some(theme.muted));
}

const REFINED_TOOL_DIFF: &str = "\
--- a/item.py
+++ b/item.py
@@ -1,2 +1,2 @@
-value = 1
+value = 2
 print(value)
";

fn refined_tool_message() -> ChatMessage {
    ChatMessage::ToolCall {
        id: "edit-1".to_string(),
        name: "edit".to_string(),
        target: Some("item.py".to_string()),
        status: "completed".to_string(),
        output: None,
        diff: Some(REFINED_TOOL_DIFF.to_string()),
        kind: None,
        memory_heading: None,
        expanded: false,
    }
}

#[test]
fn live_subagent_progress_label_leads_with_activity() {
    let mut task = workflow_task_for_agent_dashboard(
        "auth audit",
        "auth",
        deepanvil_core::workflow_types::WorkflowAgentStatus::Running,
    );
    task.task_type = TaskType::Subagent;
    task.workflow_agents.clear();
    task.agent_type = Some("general".to_string());
    task.subagent_turn = Some(3);
    task.subagent_current_activity = Some("bash: cargo test auth".to_string());

    let label = subagent_progress_label_with_activity_limit(&task, None);

    assert!(label.starts_with("bash: cargo test auth"));
    assert!(label.contains("general"));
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
fn queued_preview_uses_two_three_and_exactly_three_rows() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    for (count, expected_rows) in [(1, 2), (2, 3), (3, 3), (10, 3), (64, 3)] {
        let mut state = test_state();
        for index in 0..count {
            state
                .enqueue_user_message(queued(&format!("item {index}")))
                .unwrap();
        }
        let lines = queued_preview_lines(&state, 80, &theme);
        assert_eq!(lines.len(), expected_rows, "count={count}");
        assert!(lines[0].to_string().contains(&format!("Queued {count}")));
        assert!(lines[1].to_string().contains("item 0"));
        if count > 2 {
            assert!(
                lines[2]
                    .to_string()
                    .contains(&format!("item {}", count - 1))
            );
        }
    }
}

#[test]
fn a_closed_agent_queue_keeps_its_unsent_snapshot_without_showing_rows() {
    use deepanvil_runtime::prompt_queue::{
        PromptQueueAction, PromptQueueClosed, PromptQueueState, QueueCloseReason,
    };

    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut state = test_state();
    state.set_conversation_target(deepanvil_core::conversation::ConversationTarget::subagent(
        "agent",
    ));
    let mut queue = PromptQueueState::from_snapshot(Default::default());
    let snapshot = queue
        .apply(
            PromptQueueAction::Add {
                input: "unsent agent input".into(),
            },
            1,
        )
        .unwrap();
    let paused = queue
        .apply(
            PromptQueueAction::Pause {
                expected_revision: snapshot.revision,
            },
            2,
        )
        .unwrap();
    state
        .child_queue
        .replace_runtime_projection(paused.clone(), None);
    let lines = queued_preview_lines(&state, 80, &theme);
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[1].to_string(), " ↳ unsent agent input");

    let mut closed = paused;
    closed.closed = Some(PromptQueueClosed {
        reason: QueueCloseReason::Stopped,
    });
    state.child_queue.replace_runtime_projection(closed, None);
    assert!(queued_preview_lines(&state, 80, &theme).is_empty());
    assert_eq!(
        state.child_queue.snapshot().items[0].input.text,
        "unsent agent input"
    );
}

#[test]
fn held_messages_are_listed_above_the_composer_until_the_conversation_starts() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut state = test_state();
    state.startup_history_pending = true;
    for text in ["first", "second", "third"] {
        state
            .held_submissions
            .push(crate::queued_input::HeldSubmission::FollowUp(
                queued(text),
                Default::default(),
                crate::queued_input_actions::FollowUp::Queue,
            ));
    }

    let lines = queued_preview_lines(&state, 80, &theme)
        .iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>();

    assert_eq!(
        lines,
        [
            " Held until the conversation starts · 3",
            " ↳ first",
            " … 2 more · latest: third",
        ]
    );
    // Not under the runtime's header: its keys act on its queue.
    assert!(!lines.iter().any(|line| line.contains("Ctrl+Enter")));
    // Running as far as the TUI knows, as it is once the prompt is sent.
    state.enter_running();
    assert_eq!(queued_preview_lines(&state, 80, &theme).len(), 3);
}

/// The queued message the runtime has sent is the turn under way, shown
/// in the conversation as the user's message: the strip lists only the
/// ones still waiting, as the queue it is.
#[test]
fn a_sent_queued_message_leaves_the_strip() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut state = test_state();
    state.update(TuiEvent::PromptQueueUpdated(
        crate::test_support::runtime_queue_running_the_first(&["sent", "waiting"]),
    ));

    let lines = queued_preview_lines(&state, 80, &theme)
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();

    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[0].contains("Queued 1"), "{lines:?}");
    assert!(lines[1].contains("waiting"), "{lines:?}");
    assert!(!lines.iter().any(|line| line.contains("sent")), "{lines:?}");
}

#[test]
fn held_messages_leave_the_strip_to_the_runtimes_queue_once_it_has_them() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut state = test_state();
    state.awaited_turn = Some(crate::protocol::SubmitToken::new(1));
    state
        .held_submissions
        .push(crate::queued_input::HeldSubmission::FollowUp(
            queued("held"),
            Default::default(),
            crate::queued_input_actions::FollowUp::Queue,
        ));
    assert!(
        queued_preview_lines(&state, 80, &theme)[0]
            .to_string()
            .contains("Held until")
    );

    // Released: the runtime's queue lists it, and the held list does not.
    state.awaited_turn = None;
    state.held_submissions.clear();
    state.enqueue_user_message(queued("held")).unwrap();
    let lines = queued_preview_lines(&state, 80, &theme);

    assert_eq!(lines.len(), 2);
    assert!(lines[0].to_string().contains("Queued 1"));
    assert!(lines[1].to_string().contains("held"));
}

/// Held messages stay on screen until the conversation starts, whatever
/// runs before it: a `/compact` typed before the history, or a turn that
/// waits for an approval or an answer in a panel that takes the
/// composer's place. The strip lists them above what holds the input.
#[test]
fn held_messages_stay_listed_while_a_command_or_a_prompt_runs_before_the_history() {
    let compacting: fn(&mut AppState) = |state| state.status = AppStatus::Compacting;
    let waiting_for_approval: fn(&mut AppState) = |state| {
        state.status = AppStatus::WaitingApproval;
        state.approval_dialog = Some(ApprovalDialog {
            id: "1".into(),
            interaction: None,
            tool: "bash".into(),
            target: Some("cargo test".into()),
            permission_kind: None,
            background_task_id: None,
            shown_mcp_definition_digest: None,
            selected: 0,
            options: ApprovalDialog::options_for("bash", Some("cargo test")),
            diff: None,
            diff_scroll: 0,
        });
    };
    let waiting_for_an_answer: fn(&mut AppState) = |state| {
        state.status = AppStatus::WaitingUserInput;
        state.user_input_dialog = Some(UserInputDialog::new(
            crate::protocol::TuiUserInputQuestionnaire {
                questions: vec![crate::protocol::TuiUserInputQuestion {
                    id: "question-1".to_string(),
                    header: "Task".to_string(),
                    question: "Which path?".to_string(),
                    options: vec![crate::protocol::TuiUserInputOption {
                        label: "Audit".to_string(),
                        description: "Run existing checks".to_string(),
                        preview: None,
                    }],
                    multi_select: false,
                }],
            },
        ));
    };
    for (running, enter) in [
        ("a /compact", compacting),
        ("an approval prompt", waiting_for_approval),
        ("a question", waiting_for_an_answer),
    ] {
        let mut state = test_state();
        state.startup_history_pending = true;
        state
            .held_submissions
            .push(crate::queued_input::HeldSubmission::FollowUp(
                queued("typed before the history"),
                Default::default(),
                crate::queued_input_actions::FollowUp::Queue,
            ));
        enter(&mut state);

        let frame = frame_string(&mut state, 80, 24);
        let rows = frame.lines().collect::<Vec<_>>();

        let header = rows
            .iter()
            .position(|row| row.contains("Held until the conversation starts · 1"))
            .unwrap_or_else(|| panic!("no held messages during {running}:\n{frame}"));
        assert!(
            rows[header + 1].contains("typed before the history"),
            "during {running}:\n{frame}"
        );
        let input = state.viewport.input_area.expect("what holds the input");
        assert!(
            header + 2 <= usize::from(input.y),
            "the strip runs into {input:?} during {running}:\n{frame}"
        );
    }
}

#[test]
fn nothing_is_listed_when_nothing_is_held() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut state = test_state();
    state.startup_history_pending = true;

    assert!(queued_preview_lines(&state, 80, &theme).is_empty());
}

#[test]
fn queued_preview_projects_exact_error_header_and_style() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut state = test_state();
    state.enqueue_user_message(queued("first")).unwrap();
    state.report_queued_input_error("follow-up action queue is full".to_string());

    let lines = queued_preview_lines(&state, 80, &theme);

    assert_eq!(
        lines[0].to_string(),
        " Queue error · follow-up action queue is full"
    );
    assert_eq!(lines[0].spans[0].style.fg, Some(theme.error));
}

#[test]
#[ignore = "runtime queue persists normalized input rather than widget placeholders"]
fn queued_preview_keeps_unicode_clusters_and_paste_placeholders() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut state = test_state();
    let visible = "e\u{301} 👍🏽 👨‍👩‍👧‍👦 1️⃣ 中文 [Pasted Content 1001 chars]";
    state
        .enqueue_user_message(
            crate::queued_input::QueuedUserMessage::from_composer(
                visible.to_string(),
                vec![(
                    "[Pasted Content 1001 chars]".to_string(),
                    "secret payload".repeat(100),
                )],
                deepanvil_runtime::mentions::MentionBindings::default(),
            )
            .unwrap(),
        )
        .unwrap();
    let rendered = queued_preview_lines(&state, 80, &theme)
        .into_iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    for cluster in ["e\u{301}", "👍🏽", "👨‍👩‍👧‍👦", "1️⃣", "中文"] {
        assert!(rendered.contains(cluster), "{cluster:?}: {rendered:?}");
    }
    assert!(rendered.contains("[Pasted Content 1001 chars]"));
    assert!(!rendered.contains("secret payload"));
}

#[test]
fn queued_preview_is_hidden_outside_conversation_idle_or_running() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut state = test_state();
    state.enqueue_user_message(queued("queued")).unwrap();
    for (status, panel, visible) in [
        (AppStatus::Idle, PanelMode::Conversation, true),
        (AppStatus::Running, PanelMode::Conversation, true),
        (AppStatus::WaitingUserInput, PanelMode::Conversation, false),
        (AppStatus::WaitingApproval, PanelMode::Conversation, false),
        (AppStatus::Compacting, PanelMode::Conversation, false),
        (AppStatus::Idle, PanelMode::Agents, false),
    ] {
        state.status = status;
        state.panel_mode = panel;
        assert_eq!(
            !queued_preview_lines(&state, 80, &theme).is_empty(),
            visible,
            "{status:?} {panel:?}"
        );
    }
}

#[test]
fn queued_preview_never_overlaps_search_composer_status_or_cursor() {
    let mut state = test_state();
    state.enter_running();
    state
        .enqueue_user_message(queued("queued follow up"))
        .unwrap();
    state.open_transcript_search();
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let textarea = TextArea::from(["draft"]);
    let (backend, events) = RecordingBackend::new(40, 10);
    let mut terminal = ratatui::Terminal::new(backend).unwrap();

    terminal
        .draw(|frame| render(frame, &mut state, &textarea, &theme))
        .unwrap();

    let rendered = format!("{:?}", terminal.backend().inner.buffer());
    assert!(rendered.contains("Queued 1"));
    let search = state.viewport.search_area.unwrap();
    let input = state.viewport.input_area.unwrap();
    assert!(search.bottom() <= input.y);
    let cursor = terminal.backend_mut().get_cursor_position().unwrap();
    assert!(search.contains(cursor));
    assert!(
        take_cursor_events(&events)
            .iter()
            .any(|event| matches!(event, CursorEvent::Move(_)))
    );
}

#[test]
fn compact_queued_preview_frames_never_panic_or_escape_bounds() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    for width in [0, 1, 2, 8] {
        for height in 1..=8 {
            let mut state = test_state();
            state.enter_running();
            state.enqueue_user_message(queued("queued")).unwrap();
            let textarea = TextArea::from(["draft"]);
            let mut terminal =
                ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height))
                    .unwrap();

            terminal
                .draw(|frame| render(frame, &mut state, &textarea, &theme))
                .unwrap();

            if let Some(input) = state.viewport.input_area {
                assert!(input.bottom() <= height, "{width}x{height}: {input:?}");
            }
            assert_eq!(terminal.backend().buffer().area.width, width);
            assert_eq!(terminal.backend().buffer().area.height, height);
        }
    }
}

fn line_containing<'a>(lines: &'a [Line<'static>], needle: &str) -> &'a Line<'static> {
    let (marker, source) = needle
        .strip_prefix('+')
        .map(|source| (Some('+'), source))
        .or_else(|| needle.strip_prefix('-').map(|source| (Some('-'), source)))
        .unwrap_or((None, needle));
    lines
        .iter()
        .find(|line| {
            line.to_string().contains(source)
                // The diff rail (`    │ `) always leads a diff line now, so the
                // marker (e.g. "+ "/"- ") can be any later span, not just the first.
                && marker.is_none_or(|marker| {
                    line.spans
                        .iter()
                        .any(|span| span.content.ends_with(&format!("{marker} ")))
                })
        })
        .unwrap_or_else(|| panic!("rendered line containing {needle:?}"))
}

#[test]
fn tool_message_uses_refined_new_side_styles_but_keeps_delete_hunk_styles() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let tool = refined_tool_message();
    let refined = crate::diff_highlight::RefinedDiffStyles::from([
        (
            1,
            vec![Span::styled(
                "value = 2",
                Style::default().fg(Color::Magenta),
            )],
        ),
        (
            2,
            vec![Span::styled(
                "print(value)",
                Style::default().fg(Color::Cyan),
            )],
        ),
    ]);
    let cold = build_lines_for_message(&tool, &theme, 80, 0, false, None);
    let warm = build_lines_for_message(&tool, &theme, 80, 0, false, Some(&refined));

    let cold_delete = line_containing(&cold, "-value = 1");
    let warm_delete = line_containing(&warm, "-value = 1");
    let warm_insert = line_containing(&warm, "+value = 2");
    let warm_context = line_containing(&warm, "print(value)");

    // spans[0] is the `    │ ` output rail; the diff gutter and content follow it.
    assert_eq!(warm_insert.spans[1].content.as_ref(), "  1 + ");
    assert_eq!(warm_insert.spans[2].style.fg, Some(Color::Magenta));
    assert_eq!(warm_context.spans[1].content.as_ref(), "2 2   ");
    assert_eq!(warm_context.spans[2].style.fg, Some(Color::Cyan));
    assert_eq!(cold_delete.spans, warm_delete.spans);
}

#[test]
fn tool_message_rejects_mismatched_refined_text() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let tool = refined_tool_message();
    let refined = crate::diff_highlight::RefinedDiffStyles::from([(
        2,
        vec![Span::styled(
            "different text",
            Style::default().fg(Color::Magenta),
        )],
    )]);
    let cold = build_lines_for_message(&tool, &theme, 80, 0, false, None);
    let warm = build_lines_for_message(&tool, &theme, 80, 0, false, Some(&refined));

    assert_eq!(
        line_containing(&cold, "print(value)").spans,
        line_containing(&warm, "print(value)").spans
    );
}

#[test]
fn single_message_none_and_non_tool_refined_rendering_keep_existing_behavior() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let tool = refined_tool_message();
    let assistant = ChatMessage::Assistant("plain response".to_string());
    let irrelevant = crate::diff_highlight::RefinedDiffStyles::from([(
        1,
        vec![Span::styled(
            "plain response",
            Style::default().fg(Color::Magenta),
        )],
    )]);

    assert_eq!(
        build_lines_for_message(&tool, &theme, 80, 0, false, None),
        build_lines_for_messages(std::slice::from_ref(&tool), &theme, 80, 0, false)
    );
    assert_eq!(
        build_lines_for_message(&assistant, &theme, 80, 0, false, Some(&irrelevant)),
        build_lines_for_message(&assistant, &theme, 80, 0, false, None)
    );
}

#[test]
fn search_overlay_styles_only_visible_matches_and_selection_wins() {
    use crate::selection::{SelectionGranularity, SelectionPos, TranscriptSelection};
    use crate::transcript_search::{
        TranscriptLineIdentity, TranscriptSearchMatch, TranscriptSearchState,
    };

    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let lines = vec![Line::from("alpha beta"), Line::from("tail")];
    let mut search = TranscriptSearchState::default();
    search.open_new();
    search.replace_query("alpha");
    search.refresh_with(1, 0, |_| {
        vec![
            TranscriptSearchMatch::new(
                SelectionPos { row: 0, col: 0 },
                SelectionPos { row: 0, col: 5 },
                TranscriptLineIdentity {
                    message_revision: 1,
                    line_index: 0,
                },
                0..5,
            ),
            TranscriptSearchMatch::new(
                SelectionPos { row: 100, col: 0 },
                SelectionPos { row: 100, col: 4 },
                TranscriptLineIdentity {
                    message_revision: 2,
                    line_index: 0,
                },
                0..4,
            ),
        ]
    });
    let mut selection = TranscriptSelection::unit(
        SelectionGranularity::Cell,
        SelectionPos { row: 0, col: 1 },
        SelectionPos { row: 0, col: 2 },
    );
    selection.dragging = false;

    let overlaid = apply_transcript_overlays(lines, &search, Some(selection), 0, &theme);
    assert_eq!(search.visible_matches(0, 2).count(), 1);
    assert!(
        overlaid[0]
            .spans
            .iter()
            .any(|span| { span.style.bg == theme.search_match_active_style().bg })
    );
    assert!(
        overlaid[0]
            .spans
            .iter()
            .any(|span| { span.style.bg == theme.selection_style().bg })
    );
}

#[test]
fn visible_match_iterator_bounds_overlay_work_to_viewport() {
    use crate::selection::SelectionPos;
    use crate::transcript_search::{
        TranscriptLineIdentity, TranscriptSearchMatch, TranscriptSearchState,
    };

    let mut search = TranscriptSearchState::default();
    search.open_new();
    search.replace_query("needle");
    search.refresh_with(1, 0, |_| {
        (0..10_001)
            .map(|row| {
                TranscriptSearchMatch::new(
                    SelectionPos { row, col: 0 },
                    SelectionPos { row, col: 6 },
                    TranscriptLineIdentity {
                        message_revision: row as u64 + 1,
                        line_index: 0,
                    },
                    0..6,
                )
            })
            .collect()
    });

    assert_eq!(search.visible_matches(5_000, 5_020).count(), 20);
}

#[test]
fn open_search_reserves_one_row_without_squeezing_composer_or_status() {
    let area = Rect::new(0, 0, 80, 20);
    let chunks = main_layout(area, [0, 0, 2, 0, 1, 3, 1]);
    assert_eq!(chunks[5].height, 1);
    assert_eq!(chunks[6].height, 3);
    assert_eq!(chunks[7].height, 1);
    assert_eq!(chunks[5].bottom(), chunks[6].y);
}

#[test]
fn compact_search_layout_preserves_fixed_chrome_before_transcript() {
    let chunks = main_layout(Rect::new(0, 0, 20, 6), [0, 0, 0, 0, 1, 3, 1]);
    assert_eq!(chunks[1].height, 1);
    assert_eq!(chunks[5].height, 1);
    assert_eq!(chunks[6].height, 3);
    assert_eq!(chunks[7].height, 1);
}

#[test]
fn queue_preview_yields_before_search_composer_and_status() {
    let area = Rect::new(0, 0, 20, 5);
    let without_queue = main_layout(area, [0, 0, 0, 0, 1, 3, 1]);
    let with_queue = main_layout(area, [0, 0, 0, 3, 1, 3, 1]);

    assert_eq!(with_queue[4].height, 0);
    assert_eq!(with_queue[5].height, without_queue[5].height);
    assert_eq!(with_queue[6].height, without_queue[6].height);
    assert_eq!(with_queue[7].height, without_queue[7].height);
}

#[test]
fn crowded_bottom_chrome_stays_non_overlapping() {
    let area = Rect::new(0, 0, 50, 14);
    let chunks = main_layout(area, [0, 0, 5, 3, 1, 3, 1]);
    for pair in chunks.windows(2) {
        assert!(
            pair[0].bottom() <= pair[1].y,
            "layout regions overlap: {:?} then {:?}",
            pair[0],
            pair[1]
        );
    }
    assert_eq!(chunks[7].bottom(), area.bottom());
}

#[test]
fn search_frame_shows_query_count_and_hardware_cursor() {
    let mut state = test_state();
    state.push_message(ChatMessage::Assistant("alpha beta alpha".to_string()));
    state.open_transcript_search();
    state.replace_transcript_search_query("alpha");
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let textarea = TextArea::default();
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(50, 12))
        .expect("test backend");

    terminal
        .draw(|frame| render(frame, &mut state, &textarea, &theme))
        .expect("draw");

    let rendered = format!("{:?}", terminal.backend().buffer());
    assert!(rendered.contains("Find:"));
    assert!(rendered.contains("alpha"));
    assert!(rendered.contains("1/2"));
    let cursor = terminal.get_cursor_position().expect("hardware cursor");
    assert!(
        state
            .viewport
            .search_area
            .expect("search area")
            .contains(cursor)
    );
}

#[test]
fn help_in_a_short_window_keeps_its_search_and_navigation_hint() {
    let mut state = test_state();
    crate::surfaces::help::open(&mut state);
    let top = frame_string(&mut state, 90, 20);
    assert!(top.contains("Search shortcuts"), "{top}");
    assert!(top.contains("Esc to close"), "{top}");
    let tx = state.event_tx.clone();
    crate::command_surface_actions::handle_command_surface_key(
        &mut state,
        crossterm::event::KeyEvent::new(
            crossterm::event::KeyCode::End,
            crossterm::event::KeyModifiers::NONE,
        ),
        &tx,
    );
    let bottom = frame_string(&mut state, 90, 20);
    assert!(bottom.contains("ctrl+shift+o"), "{bottom}");
    assert!(bottom.contains("Esc to close"), "{bottom}");
}

#[test]
fn full_access_confirmation_keeps_both_choices_in_a_small_window() {
    // Capped at 14 rows, the dialog cut off "Cancel", the default, and
    // its keys, leaving "Continue with Full Access" alone on screen.
    let mut state = test_state();
    state.full_access_confirmation = Some(crate::types::FullAccessConfirmation {
        reply_id: None,
        selected: 1,
        model: None,
        reasoning_effort: None,
    });
    for (width, height) in [(52, 14), (40, 24), (60, 16), (84, 12)] {
        let screen = frame_string(&mut state, width, height);
        for expected in ["Continue with Full Access", "› Cancel", "Enter confirm"] {
            assert!(
                screen.contains(expected),
                "{width}x{height} lacks {expected:?}\n{screen}"
            );
        }
    }
    let narrow = frame_string(&mut state, 40, 24);
    assert!(narrow.contains("policy they started with."), "{narrow}");
}

#[test]
fn full_access_confirmation_renders_risk_and_defaults_to_cancel() {
    let mut state = test_state();
    state.full_access_confirmation = Some(crate::types::FullAccessConfirmation {
        reply_id: None,
        selected: 1,
        model: None,
        reasoning_effort: None,
    });
    let theme = Theme::named(ThemeName::Dark);
    let textarea = TextArea::from([""]);
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(84, 22))
        .expect("test backend");

    terminal
        .draw(|frame| render(frame, &mut state, &textarea, &theme))
        .expect("draw");

    let rendered = format!("{:?}", terminal.backend().buffer());
    assert!(rendered.contains("Enable Full Access?"));
    assert!(rendered.contains("OS sandbox restrictions"));
    assert!(rendered.contains("next tool call"));
    assert!(rendered.contains("Tools already running keep the policy they started with."));
    assert!(rendered.contains("› Cancel"));
}

#[test]
fn user_input_questionnaire_renders_inline_without_skill_popup() {
    let mut state = test_state();
    state.set_status(AppStatus::WaitingUserInput);
    state.push_message(ChatMessage::System {
        text: "conversation context remains visible".to_string(),
        expanded: false,
    });
    state.user_input_dialog = Some(UserInputDialog::new(
        crate::protocol::TuiUserInputQuestionnaire {
            questions: vec![
                crate::protocol::TuiUserInputQuestion {
                    id: "question-1".to_string(),
                    header: "Task".to_string(),
                    question: "Which path?".to_string(),
                    options: vec![
                        crate::protocol::TuiUserInputOption {
                            label: "Audit".to_string(),
                            description: "Run existing checks".to_string(),
                            preview: Some("cargo test --workspace".to_string()),
                        },
                        crate::protocol::TuiUserInputOption {
                            label: "Improve".to_string(),
                            description: "Replace placeholders".to_string(),
                            preview: None,
                        },
                    ],
                    multi_select: false,
                },
                crate::protocol::TuiUserInputQuestion {
                    id: "question-2".to_string(),
                    header: "Scope".to_string(),
                    question: "Which scope?".to_string(),
                    options: vec![
                        crate::protocol::TuiUserInputOption {
                            label: "Focused".to_string(),
                            description: "Only this feature".to_string(),
                            preview: None,
                        },
                        crate::protocol::TuiUserInputOption {
                            label: "Broad".to_string(),
                            description: "Include related cleanup".to_string(),
                            preview: None,
                        },
                    ],
                    multi_select: false,
                },
            ],
        },
    ));
    state.mention.phase = Some(SearchPhase::Complete);
    let theme = Theme::named(ThemeName::Dark);
    let textarea = TextArea::from(["$harness-creator: reply in Chinese"]);
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(100, 24))
        .expect("test backend");

    terminal
        .draw(|frame| render(frame, &mut state, &textarea, &theme))
        .expect("draw");

    let rendered = format!("{:?}", terminal.backend().buffer());
    assert!(rendered.contains("▸ Task"));
    assert!(rendered.contains("1/2"));
    assert!(rendered.contains("Which path?"));
    assert!(rendered.contains("Audit"));
    assert!(rendered.contains("Improve"));
    assert!(rendered.contains("Scope"));
    assert!(rendered.contains("preview"));
    assert!(rendered.contains("cargo test --workspace"));
    assert!(rendered.contains("conversation context remains visible"));
    assert!(!rendered.contains("No matching skills"));
    let width = terminal.backend().buffer().area.width as usize;
    let task_rows = terminal
        .backend()
        .buffer()
        .content
        .chunks(width)
        .filter(|row| {
            row.iter()
                .map(|cell| cell.symbol())
                .collect::<String>()
                .contains("Task")
        })
        .count();
    assert_eq!(task_rows, 1, "current header must render on one row");
}

#[test]
fn user_input_choice_descriptions_share_one_display_column() {
    let mut state = test_state();
    state.set_status(AppStatus::WaitingUserInput);
    state.user_input_dialog = Some(UserInputDialog::new(
        crate::protocol::TuiUserInputQuestionnaire {
            questions: vec![crate::protocol::TuiUserInputQuestion {
                id: "question-1".to_string(),
                header: "验证安排".to_string(),
                question: "测试怎么安排？".to_string(),
                options: vec![
                    crate::protocol::TuiUserInputOption {
                        label: "我写测试你来跑".to_string(),
                        description: "detail one".to_string(),
                        preview: None,
                    },
                    crate::protocol::TuiUserInputOption {
                        label: "只做静态审查".to_string(),
                        description: "detail two".to_string(),
                        preview: None,
                    },
                    crate::protocol::TuiUserInputOption {
                        label: "附带验证脚本".to_string(),
                        description: "detail three".to_string(),
                        preview: None,
                    },
                ],
                multi_select: false,
            }],
        },
    ));
    let theme = Theme::named(ThemeName::Dark);
    let textarea = TextArea::default();
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(121, 24))
        .expect("test backend");

    terminal
        .draw(|frame| render(frame, &mut state, &textarea, &theme))
        .expect("draw");

    let rendered = format!("{:?}", terminal.backend().buffer());
    assert!(rendered.contains("1-3 pick"));
    assert!(!rendered.contains("1-4 pick"));
    let width = terminal.backend().buffer().area.width as usize;
    let detail_columns = terminal
        .backend()
        .buffer()
        .content
        .chunks(width)
        .filter(|row| {
            row.iter()
                .map(|cell| cell.symbol())
                .collect::<String>()
                .contains("detail")
        })
        .map(|row| {
            row.iter()
                .position(|cell| cell.symbol() == "d")
                .expect("detail column")
        })
        .collect::<Vec<_>>();
    assert_eq!(detail_columns.len(), 3);
    assert!(
        detail_columns
            .iter()
            .all(|column| *column == detail_columns[0]),
        "descriptions must align to one display column: {detail_columns:?}"
    );
}

#[test]
fn narrow_user_input_questionnaire_keeps_context_and_stacks_preview() {
    let mut state = test_state();
    state.set_status(AppStatus::WaitingUserInput);
    state.push_message(ChatMessage::System {
        text: "narrow transcript context".to_string(),
        expanded: false,
    });
    state.user_input_dialog = Some(UserInputDialog::new(
        crate::protocol::TuiUserInputQuestionnaire {
            questions: vec![
                crate::protocol::TuiUserInputQuestion {
                    id: "question-1".to_string(),
                    header: "Architecture".to_string(),
                    question: "Which implementation?".to_string(),
                    options: vec![
                        crate::protocol::TuiUserInputOption {
                            label: "Focused".to_string(),
                            description: "Keep the change local".to_string(),
                            preview: Some("enum InputRegion".to_string()),
                        },
                        crate::protocol::TuiUserInputOption {
                            label: "Broad".to_string(),
                            description: "Refactor related code".to_string(),
                            preview: None,
                        },
                    ],
                    multi_select: false,
                },
                crate::protocol::TuiUserInputQuestion {
                    id: "question-2".to_string(),
                    header: "Verification".to_string(),
                    question: "Which checks?".to_string(),
                    options: vec![
                        crate::protocol::TuiUserInputOption {
                            label: "Focused".to_string(),
                            description: "Feature tests".to_string(),
                            preview: None,
                        },
                        crate::protocol::TuiUserInputOption {
                            label: "Full".to_string(),
                            description: "Workspace tests".to_string(),
                            preview: None,
                        },
                    ],
                    multi_select: true,
                },
                crate::protocol::TuiUserInputQuestion {
                    id: "question-3".to_string(),
                    header: "Compatibility".to_string(),
                    question: "Keep legacy clients?".to_string(),
                    options: vec![
                        crate::protocol::TuiUserInputOption {
                            label: "Keep".to_string(),
                            description: "Preserve old clients".to_string(),
                            preview: None,
                        },
                        crate::protocol::TuiUserInputOption {
                            label: "Break".to_string(),
                            description: "Require new clients".to_string(),
                            preview: None,
                        },
                    ],
                    multi_select: false,
                },
            ],
        },
    ));
    let theme = Theme::named(ThemeName::Dark);
    let textarea = TextArea::default();
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(52, 18))
        .expect("test backend");

    terminal
        .draw(|frame| render(frame, &mut state, &textarea, &theme))
        .expect("draw");

    let rendered = format!("{:?}", terminal.backend().buffer());
    assert!(rendered.contains("Architecture · 1/3"));
    assert!(rendered.contains("0/3 answered"));
    assert!(rendered.contains("narrow transcript context"));
    assert!(rendered.contains("preview"));
    assert!(rendered.contains("enum InputRegion"));
}

#[test]
fn multi_question_confirmation_does_not_duplicate_header_across_border_and_navigation() {
    let mut state = test_state();
    state.set_status(AppStatus::WaitingUserInput);
    state.user_input_dialog = Some(UserInputDialog::new(
        crate::protocol::TuiUserInputQuestionnaire {
            questions: ["本次目标", "重构状态", "验证范围", "交付方式"]
                .into_iter()
                .enumerate()
                .map(|(index, header)| crate::protocol::TuiUserInputQuestion {
                    id: format!("question-{}", index + 1),
                    header: header.to_string(),
                    question: "这次会话你希望我优先做什么？".to_string(),
                    options: vec![
                        crate::protocol::TuiUserInputOption {
                            label: "继续".to_string(),
                            description: "继续当前工作".to_string(),
                            preview: None,
                        },
                        crate::protocol::TuiUserInputOption {
                            label: "停止".to_string(),
                            description: "停止当前工作".to_string(),
                            preview: None,
                        },
                    ],
                    multi_select: false,
                })
                .collect(),
        },
    ));
    let (action_tx, _action_rx) = mpsc::unbounded();
    let textarea = TextArea::default();
    for _ in 0..4 {
        crate::user_input_dialog::handle_user_input_dialog_key(
            &crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Right,
                crossterm::event::KeyModifiers::NONE,
            ),
            &mut state,
            &textarea,
            &action_tx,
        );
    }
    let theme = Theme::named(ThemeName::Dark);
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(121, 31))
        .expect("test backend");

    terminal
        .draw(|frame| render(frame, &mut state, &textarea, &theme))
        .expect("draw");

    let width = terminal.backend().buffer().area.width as usize;
    let rows = terminal
        .backend()
        .buffer()
        .content
        .chunks(width)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>();
    let compact_rows = rows
        .iter()
        .map(|row| row.replace(' ', ""))
        .collect::<Vec<_>>();
    let matching_rows = compact_rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row.contains("本次目标"))
        .collect::<Vec<_>>();
    assert_eq!(
        matching_rows.len(),
        1,
        "the active header must not be duplicated into the border title: {rows:#?}"
    );
    let (navigation_row, navigation) = matching_rows[0];
    assert!(navigation.contains("重构状态"));
    assert!(navigation.contains("验证范围"));
    assert!(navigation.contains("交付方式"));
    assert!(navigation.contains("Submit"));
    assert!(!compact_rows[navigation_row.saturating_sub(1)].contains("本次目标"));
    assert!(
        rows[navigation_row].contains("▸ 本"),
        "the marker must keep a space before the active header: {:?}",
        rows[navigation_row]
    );
    assert!(
        rows[navigation_row].contains("○ 重"),
        "unanswered markers must keep a space before the header: {:?}",
        rows[navigation_row]
    );
}

#[test]
fn search_frame_status_matrix_and_zero_counts_are_stable() {
    for status in [
        AppStatus::Idle,
        AppStatus::Running,
        AppStatus::WaitingUserInput,
    ] {
        let mut state = test_state();
        state.set_status(status);
        state.push_message(ChatMessage::System {
            text: "alpha".to_string(),
            expanded: false,
        });
        state.open_transcript_search();
        let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
        let textarea = TextArea::default();
        let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(24, 8))
            .expect("test backend");

        terminal
            .draw(|frame| render(frame, &mut state, &textarea, &theme))
            .expect("empty query draw");
        let empty = format!("{:?}", terminal.backend().buffer());
        assert!(empty.contains("0/0"), "{status:?}: {empty}");

        state.replace_transcript_search_query("missing");
        terminal
            .draw(|frame| render(frame, &mut state, &textarea, &theme))
            .expect("missing query draw");
        let missing = format!("{:?}", terminal.backend().buffer());
        assert!(missing.contains("0/0"), "{status:?}: {missing}");
        assert!(state.viewport.search_area.is_some());
    }
}

#[test]
fn narrow_search_frame_keeps_count_and_cursor_segment_without_composer_cursor() {
    let mut state = test_state();
    state.push_message(ChatMessage::System {
        text: "long-query-tail long-query-tail".to_string(),
        expanded: false,
    });
    state.open_transcript_search();
    state.replace_transcript_search_query("prefix-long-query-tail");
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let textarea = TextArea::from(["COMPOSER_CURSOR_SENTINEL"]);
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(18, 8))
        .expect("test backend");

    terminal
        .draw(|frame| render(frame, &mut state, &textarea, &theme))
        .expect("narrow draw");

    let rendered = format!("{:?}", terminal.backend().buffer());
    assert!(rendered.contains("0/0"));
    assert!(rendered.contains("tail"));
    let cursor = terminal.get_cursor_position().expect("search cursor");
    assert!(state.viewport.search_area.unwrap().contains(cursor));
    assert!(!state.viewport.input_area.unwrap().contains(cursor));
}

#[test]
fn approval_hides_search_hardware_cursor() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let textarea = TextArea::default();
    let mut approval = test_state();
    approval.open_transcript_search();
    approval.set_status(AppStatus::WaitingApproval);
    // `input_region` now requires both the status *and* the dialog
    // (mirroring `Interaction`'s `user_input_dialog.is_some()` gate) to
    // route into the inline `Approval` slot; `status` alone is no longer
    // enough, matching every real producer of `WaitingApproval`
    // (`ApprovalNeeded`/`PermissionApprovalNeeded` in state_reducer.rs
    // always set both together).
    approval.approval_dialog = Some(ApprovalDialog {
        id: "1".into(),
        interaction: None,
        tool: "bash".into(),
        target: None,
        permission_kind: None,
        background_task_id: None,
        shown_mcp_definition_digest: None,
        selected: 0,
        options: ApprovalDialog::options_for("bash", None),
        diff: None,
        diff_scroll: 0,
    });
    let (backend, events) = RecordingBackend::new(50, 12);
    let mut terminal = ratatui::Terminal::new(backend).expect("test backend");
    terminal
        .draw(|frame| render(frame, &mut approval, &textarea, &theme))
        .expect("approval draw");
    assert_eq!(take_cursor_events(&events), [CursorEvent::Hide]);
}

#[test]
fn adjacent_assistant_chunks_preserve_only_source_blank_rows() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let first = ChatMessage::AssistantChunk {
        text: "first paragraph\n\n".to_string(),
        trailing_blank: true,
    };
    let second = ChatMessage::AssistantChunk {
        text: "```rust\nfn main() {}\n```\n".to_string(),
        trailing_blank: false,
    };
    let tail = ChatMessage::Assistant("tail".to_string());

    let first_lines = build_lines_for_message(&first, &theme, 80, 0, false, None);
    let second_lines = build_lines_for_message(&second, &theme, 80, 0, false, None);
    let tail_lines = build_lines_for_message(&tail, &theme, 80, 0, false, None);

    assert_eq!(
        first_lines.last().map(ToString::to_string),
        Some(String::new())
    );
    assert_ne!(
        second_lines.last().map(ToString::to_string),
        Some(String::new())
    );
    // A standalone `Assistant` message no longer self-appends a trailing
    // blank row: cross-message spacing is `leading_blank`'s job now, and
    // nothing follows this message here.
    assert_eq!(
        tail_lines.last().map(ToString::to_string),
        Some(" ●  tail".to_string())
    );
}

#[test]
fn a_streamed_reply_draws_its_bullet_once_across_chunks_and_the_tail() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let chunk = ChatMessage::AssistantChunk {
        text: "first paragraph\n\n".to_string(),
        trailing_blank: true,
    };
    let tail = ChatMessage::Assistant("closing paragraph".to_string());

    let chunk_lines = build_lines_for_message_after(None, &chunk, &theme, 80, 0, false, None);
    let tail_lines =
        build_lines_for_message_after(Some(&chunk), &tail, &theme, 80, 0, false, None);

    assert_eq!(
        chunk_lines.first().map(ToString::to_string),
        Some(" ●  first paragraph".to_string())
    );
    assert_eq!(
        lines_text(&tail_lines),
        vec!["    closing paragraph".to_string()],
        "the stream tail continues the reply the chunk opened"
    );
}

#[test]
fn an_assistant_reply_after_a_tool_call_opens_with_a_bullet() {
    let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
    let tool = ChatMessage::ToolCall {
        id: "call-1".to_string(),
        name: "read".to_string(),
        target: Some("src/main.rs".to_string()),
        status: "completed".to_string(),
        output: None,
        diff: None,
        kind: None,
        memory_heading: None,
        expanded: false,
    };
    let reply = ChatMessage::Assistant("done".to_string());

