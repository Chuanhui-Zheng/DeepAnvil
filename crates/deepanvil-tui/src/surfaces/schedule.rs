use std::sync::atomic::{AtomicU64, Ordering};

use deepanvil_runtime::runtime_host::AlarmControl;
use deepanvil_runtime::schedules::{
    Cleared, LiveRun, Outcome, PausedBy, RecordsSize, SchedulesView, Task, TaskState,
    display_schedule_time, outcome_word, rule_words, task_details,
};
use deepanvil_runtime::{Alarm, AlarmHold, AlarmsView, MAX_UNATTENDED_ALARM_WAKES};
use ratatui::text::Line;

use super::SurfaceCommand;
use crate::command_surface::{
    CommandSurface, ConfirmRequest, SurfaceData, SurfaceItem, SurfaceKind, SurfaceOutcome,
    SurfaceView, open_surface, single_line,
};
use crate::protocol::{
    ScheduleCommand, ScheduleReadKind, ScheduleReadRequest, ScheduleReadResult, ScheduleRunRequest,
    ScheduleRunRow, UserAction,
};
use crate::types::AppState;

pub(super) const SHORTCUTS: &[(char, &str)] = &[
    ('d', "cancel the alarm"),
    ('s', "pause or resume"),
    ('r', "run now"),
];

pub(crate) fn open(state: &mut AppState) {
    open_surface(
        state,
        SurfaceKind::Schedule,
        0,
        "",
        SurfaceData::Schedule(ScheduleList::default()),
    );
}

pub(crate) const RUN_PAGE_SIZE: usize = 20;

#[derive(Default)]
pub(crate) struct ScheduleList {
    requested: Option<ScheduleReadRequest>,
    size: Option<(String, RecordsSize)>,
}

pub(crate) struct RunsPage {
    task_id: String,
    task_name: String,
    list: Box<CommandSurface>,
    rows: Vec<ScheduleRunRow>,
    size: Option<RecordsSize>,
    requested: Option<ScheduleReadRequest>,
    exhausted: bool,
    clear_preview: Option<ScheduleReadRequest>,
    clearing: Option<ScheduleReadRequest>,
    stayed: usize,
    restore_run: Option<String>,
}

pub(crate) struct RunVisit {
    pub(crate) request: ScheduleRunRequest,
    parent: Option<CommandSurface>,
}

fn request(state: &AppState, task_id: String, kind: ScheduleReadKind) -> ScheduleReadRequest {
    static TOKEN: AtomicU64 = AtomicU64::new(1);
    ScheduleReadRequest {
        token: TOKEN.fetch_add(1, Ordering::Relaxed),
        attachment: state.active_session_attachment,
        owner: state.surface_session.thread_id(),
        task_id,
        kind,
    }
}

fn next_read(state: &AppState, surface: &mut CommandSurface) -> Option<ScheduleReadRequest> {
    match &mut surface.data {
        SurfaceData::Schedule(list) => {
            let rows = matching(
                state.alarms.as_ref(),
                state.schedules.as_ref(),
                &surface.query,
            );
            let Some(Entry::Task(task)) = rows.get(surface.selected) else {
                list.requested = None;
                return None;
            };
            if list
                .requested
                .as_ref()
                .is_some_and(|read| read.task_id == task.id)
            {
                return None;
            }
            let read = request(state, task.id.clone(), ScheduleReadKind::Size);
            list.requested = Some(read.clone());
            Some(read)
        }
        SurfaceData::ScheduleRuns(page)
            if page.clearing.is_none()
                && !page.exhausted
                && page.requested.is_none()
                && surface.selected + 1
                    >= page.rows.len()
                        + usize::from(live_row(&state.schedules, page).is_some()) =>
        {
            let before = page.rows.last().map(|row| row.record.run_id.clone());
            let read = request(
                state,
                page.task_id.clone(),
                ScheduleReadKind::Page { before },
            );
            page.requested = Some(read.clone());
            Some(read)
        }
        _ => None,
    }
}

pub(crate) fn request_records(state: &mut AppState, tx: &crossbeam_channel::Sender<UserAction>) {
    let Some(mut surface) = state.command_surface.take() else {
        return;
    };
    if let Some(request) = next_read(state, &mut surface)
        && tx.try_send(UserAction::ReadSchedule(request)).is_err()
    {
        match &mut surface.data {
            SurfaceData::Schedule(list) => list.requested = None,
            SurfaceData::ScheduleRuns(page) => page.requested = None,
            _ => {}
        }
    }
    state.command_surface = Some(surface);
}

pub(crate) fn apply_read(
    state: &mut AppState,
    read: ScheduleReadRequest,
    result: Result<ScheduleReadResult, String>,
) {
    if read.attachment != state.active_session_attachment
        || read.owner != state.surface_session.thread_id()
    {
        return;
    }
    let Some(surface) = &mut state.command_surface else {
        return;
    };
    match &mut surface.data {
        SurfaceData::Schedule(list) if list.requested.as_ref() == Some(&read) => {
            if let Ok(ScheduleReadResult::Size(size)) = result {
                list.size = Some((read.task_id, size));
            }
        }
        SurfaceData::ScheduleRuns(page) if page.requested.as_ref() == Some(&read) => {
            page.requested = None;
            match result {
                Ok(ScheduleReadResult::Page { rows, size }) => {
                    page.exhausted = rows.len() < RUN_PAGE_SIZE;
                    page.rows.extend(rows);
                    if size.is_some() {
                        page.size = size;
                    }
                    if let Some(id) = page.restore_run.take() {
                        let live = live_for_task(state.schedules.as_ref(), &page.task_id);
                        let offset = usize::from(live.is_some_and(|live| {
                            !page.rows.iter().any(|row| row.record.run_id == live.run_id)
                        }));
                        surface.selected = page
                            .rows
                            .iter()
                            .position(|row| row.record.run_id == id)
                            .map_or(0, |index| index + offset);
                    }
                }
                Err(error) => {
                    page.exhausted = true;
                    surface.notice = Some(error);
                }
                _ => {}
            }
        }
        SurfaceData::ScheduleRuns(page) if page.clear_preview.as_ref() == Some(&read) => {
            page.clear_preview = None;
            match result {
                Ok(ScheduleReadResult::ClearPreview(size)) => {
                    let bytes = size.journal_bytes.saturating_add(size.conversation_bytes);
                    state.confirm = Some(ConfirmRequest {
                        title: format!("Clear the history of {}?", page.task_name),
                        body: vec![format!(
                            "{} and {}, {}. This cannot be undone.",
                            counted(size.runs, "run record"),
                            counted(size.conversations, "conversation"),
                            shown_size(bytes)
                        )],
                        confirm_label: "Clear history".into(),
                        action: UserAction::ScheduleCommand(ScheduleCommand::ClearHistory(read))
                            .into(),
                    });
                    state.confirm_visible = false;
                    state.confirm_body_scroll = 0;
                }
                Err(error) => {
                    surface.notice = Some(error);
                }
                _ => {}
            }
        }
        _ => return,
    }
    state.surface_geometry = None;
}

pub(crate) fn confirm_clear(state: &mut AppState, request: &ScheduleReadRequest) {
    if let Some(surface) = state.command_surface.as_mut()
        && let SurfaceData::ScheduleRuns(page) = &mut surface.data
        && page.task_id == request.task_id
    {
        page.clearing = Some(request.clone());
    }
}

pub(crate) fn apply_clear_result(
    state: &mut AppState,
    request: ScheduleReadRequest,
    result: Result<Cleared, String>,
) {
    if request.attachment != state.active_session_attachment
        || request.owner != state.surface_session.thread_id()
    {
        return;
    }
    let Some(surface) = state.command_surface.as_mut() else {
        return;
    };
    let SurfaceData::ScheduleRuns(page) = &mut surface.data else {
        return;
    };
    if page.clearing.as_ref() != Some(&request) {
        return;
    }
    page.clearing = None;
    match result {
        Ok(cleared) => {
            page.stayed = cleared.stayed;
            page.rows.clear();
            page.size = None;
            page.requested = None;
            page.exhausted = false;
            page.restore_run = None;
            surface.selected = 0;
            surface.scroll = 0;
            surface.detail_scroll = 0;
            surface.notice = None;
        }
        Err(error) => surface.notice = Some(error),
    }
    state.surface_geometry = None;
}

pub(crate) fn begin_visit(state: &mut AppState, request: ScheduleRunRequest) {
    if state.schedule_run_visit.is_some() {
        return;
    }
    let parent = state.command_surface.take_if(|surface| {
        matches!(&surface.data, SurfaceData::ScheduleRuns(page) if page.task_id == request.task_id)
    });
    state.schedule_run_visit = Some(RunVisit { request, parent });
}

pub(crate) fn end_visit(state: &mut AppState, request: ScheduleRunRequest) {
    if request.attachment != state.active_session_attachment
        || request.owner != state.surface_session.thread_id()
        || state.conversation_target().task_id().is_some()
    {
        return;
    }
    if let Some(mut visit) = state
        .schedule_run_visit
        .take_if(|visit| visit.request == request)
        && let Some(mut surface) = visit.parent.take()
        && let SurfaceData::ScheduleRuns(page) = &mut surface.data
    {
        let live = live_row(&state.schedules, page);
        let offset = usize::from(live.is_some());
        let selected = if live.is_some_and(|live| live.run_id == request.run_id) {
            Some(0)
        } else {
            page.rows
                .iter()
                .position(|row| row.record.run_id == request.run_id)
                .map(|index| index + offset)
        };
        if let Some(selected) = selected {
            surface.selected = selected;
            surface.scroll = surface.scroll.min(selected);
        } else {
            page.restore_run = Some(request.run_id);
            page.rows.clear();
            page.size = None;
            page.exhausted = false;
            surface.selected = 0;
            surface.scroll = 0;
        }
        page.requested = None;
        page.clear_preview = None;
        state.command_surface = Some(surface);
        state.surface_geometry = None;
    }
}

pub(crate) fn back_to_tasks(state: &AppState, surface: &mut CommandSurface) -> bool {
    if !matches!(surface.data, SurfaceData::ScheduleRuns(_)) {
        return false;
    }
    let SurfaceData::ScheduleRuns(mut page) =
        std::mem::replace(&mut surface.data, SurfaceData::Help)
    else {
        unreachable!("schedule runs surface checked above");
    };
    if let SurfaceData::Schedule(list) = &mut page.list.data {
        list.requested = None;
        if let Some(size) = page.size {
            list.size = Some((page.task_id.clone(), size));
        }
    }
    let selected = matching(
        state.alarms.as_ref(),
        state.schedules.as_ref(),
        &page.list.query,
    )
    .iter()
    .position(|row| row.id() == page.task_id);
    page.list.selected = selected.unwrap_or_default();
    page.list.scroll = page.list.scroll.min(page.list.selected);
    *surface = *page.list;
    true
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Entry<'a> {
    Alarm(&'a Alarm),
    Task(&'a Task),
}

impl Entry<'_> {
    fn id(&self) -> &str {
        match self {
            Self::Alarm(alarm) => &alarm.id,
            Self::Task(task) => &task.id,
        }
    }

    fn order(&self) -> (u8, i64, u64) {
        match self {
            Self::Alarm(alarm) => (0, alarm.due_at_ms, 0),
            Self::Task(task) => {
                let id = task.id.trim_start_matches('s').parse().unwrap_or(u64::MAX);
                match (task.state, task.next_due_at_ms) {
                    (TaskState::Active, Some(due)) => (0, due, id),
                    (TaskState::Active, None) => (1, 0, id),
                    (
                        TaskState::Paused {
                            by: PausedBy::Person,
                        },
                        _,
                    ) => (2, 0, id),
                    (
                        TaskState::Paused {
                            by: PausedBy::Failures,
                        },
                        _,
                    ) => (3, 0, id),
                    (TaskState::Deleted, _) => {
                        unreachable!("the schedule view omits deleted tasks")
                    }
                }
            }
        }
    }
}

fn matching<'a>(
    alarms: Option<&'a AlarmsView>,
    schedules: Option<&'a SchedulesView>,
    query: &str,
) -> Vec<Entry<'a>> {
    let query = query.to_lowercase();
    let alarms = alarms
        .filter(|view| !view.read_only)
        .into_iter()
        .flat_map(|view| &view.alarms)
        .filter(|alarm| {
            query.is_empty()
                || alarm.id.contains(&query)
                || alarm.note.to_lowercase().contains(&query)
        })
        .map(Entry::Alarm);
    let tasks = schedules
        .into_iter()
        .flat_map(|view| &view.tasks)
        .filter(|task| {
            query.is_empty()
                || task.id.contains(&query)
                || task.name.to_lowercase().contains(&query)
                || rule_words(&task.rule).to_lowercase().contains(&query)
        })
        .map(Entry::Task);
    let mut rows: Vec<_> = alarms.chain(tasks).collect();
    // The stable sort preserves the alarm store order at equal due times.
    rows.sort_by_key(Entry::order);
    rows
}

pub(crate) fn update_selection(
    state: &mut AppState,
    previous_alarms: Option<Option<&AlarmsView>>,
    previous_schedules: Option<Option<&SchedulesView>>,
) {
    if let Some(surface) = state.command_surface.as_mut()
        && let SurfaceData::ScheduleRuns(page) = &mut surface.data
    {
        if let Some(previous) = previous_schedules {
            let old_live = live_for_task(previous, &page.task_id);
            let live = live_row(&state.schedules, page);
            let old_id = old_live.map(|run| run.run_id.as_str());
            let live_id = live.map(|run| run.run_id.as_str());
            if old_id != live_id {
                if let Some(old_id) = old_id
                    && live_for_task(state.schedules.as_ref(), &page.task_id).is_none()
                    && !page.rows.iter().any(|row| row.record.run_id == old_id)
                {
                    page.restore_run = (surface.selected == 0).then(|| old_id.to_owned());
                    page.rows.clear();
                    page.size = None;
                    page.requested = None;
                    page.exhausted = false;
                    surface.selected = 0;
                    surface.scroll = 0;
                } else if old_id.is_none() && !page.rows.is_empty() {
                    surface.selected += 1;
                }
                state.surface_geometry = None;
            }
        }
        return;
    }
    let Some(surface) = state
        .command_surface
        .as_mut()
        .filter(|surface| matches!(surface.data, SurfaceData::Schedule(_)))
    else {
        return;
    };
    let alarms = state.alarms.as_ref();
    let schedules = state.schedules.as_ref();
    let old = matching(
        previous_alarms.unwrap_or(alarms),
        previous_schedules.unwrap_or(schedules),
        &surface.query,
    )
    .get(surface.selected)
    .copied();
    let rows = matching(alarms, schedules, &surface.query);
    let mut new = None;
    for (index, entry) in rows.into_iter().enumerate() {
        new = Some(entry);
        surface.selected = index;
        if old.as_ref().is_none_or(|old| old.id() == entry.id()) {
            break;
        }
    }
    if new.is_none() {
        surface.selected = 0;
        surface.detail_open = false;
    }
    surface.scroll = surface.scroll.min(surface.selected);
    if old != new {
        surface.detail_scroll = 0;
        if let SurfaceData::Schedule(list) = &mut surface.data {
            list.requested = None;
        }
    }
    state.surface_geometry = None;
}

fn alarm_time<Tz: chrono::TimeZone>(due: i64, now_ms: Option<i64>, zone: &Tz) -> String
where
    Tz::Offset: std::fmt::Display,
{
    let time = format_due_time(due, now_ms, zone);
    let Some(now) = now_ms else {
        return time;
    };
    if due >= now {
        let minutes = due.saturating_sub(now).saturating_add(59_999) / 60_000;
        let duration = deepanvil_core::alarm_display::format_alarm_minutes(minutes);
        format!("{time} (in {duration})")
    } else {
        let minutes = now.saturating_sub(due) / 60_000;
        match minutes {
            0 => format!("{time} (on time)"),
            _ => {
                let duration = deepanvil_core::alarm_display::format_alarm_minutes(minutes);
                format!("{time} ({duration} late)")
            }
        }
    }
}

pub(crate) fn format_due_time<Tz: chrono::TimeZone>(
    due_ms: i64,
    now_ms: Option<i64>,
    zone: &Tz,
) -> String
where
    Tz::Offset: std::fmt::Display,
{
    const DAY_MS: u64 = 24 * 60 * 60 * 1000;
    let format = if now_ms.is_some_and(|now| due_ms.abs_diff(now) < DAY_MS) {
        "%H:%M"
    } else {
        "%b %-d %H:%M"
    };
    chrono::DateTime::from_timestamp_millis(due_ms).map_or_else(
        || due_ms.to_string(),
        |due| due.with_timezone(zone).format(format).to_string(),
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::protocol::TuiEvent;
    use deepanvil_runtime::schedules::{
        LiveRun, Outcome, PausedBy, Rule, RunEnd, ScheduleStore, Task, TaskDraft, TaskMode, Unit,
    };
    use std::sync::Arc;

    pub(crate) fn create_task(store: &ScheduleStore, name: &str, minutes: u32) -> Task {
        let draft = TaskDraft {
            name: name.into(),
            prompt: "Check the repository".into(),
            mode: TaskMode::AutoEdit,
            model: None,
            rule: Rule::Every {
                n: minutes,
                unit: Unit::Minutes,
            },
            run_limit_secs: None,
            failure_limit: None,
        };
        store
            .commit(store.normalize(None, draft, &chrono::Utc).unwrap())
            .unwrap()
    }

    #[test]
    fn task_records_load_off_the_render_thread_and_end_the_detail() {
        let store = ScheduleStore::restore(None, None);
        let task = create_task(&store, "Commit digest", 10);
        let mut state = crate::test_support::test_state();
        state.schedules = Some(store.view());
        open(&mut state);
        let mut surface = state.command_surface.take().unwrap();
        let request = next_read(&state, &mut surface).unwrap();
        assert_eq!(request.task_id, task.id);
        assert_eq!(request.kind, ScheduleReadKind::Size);
        state.command_surface = Some(surface);
        for (runs, journal_bytes, conversation_bytes, expected) in [
            (3, 1024, 1126, "Records:   3 runs · 2.1 KiB"),
            (1, 1024, 1126, "Records:   1 run · 2.1 KiB"),
            (0, 2150, 0, "Records:   0 runs · 2.1 KiB"),
            (0, 312, 0, "Records:   0 runs · 312 B"),
            (2, 1024, 1_483_264, "Records:   2 runs · 1.4 MiB"),
        ] {
            state.update(TuiEvent::ScheduleRead {
                request: request.clone(),
                result: Ok(ScheduleReadResult::Size(RecordsSize {
                    runs,
                    journal_bytes,
                    conversation_bytes,
                    conversations: runs.min(2),
                })),
            });
            let view = view(&state, state.command_surface.as_ref().unwrap());
            assert_eq!(view.detail.last().unwrap().to_string(), expected);
        }
    }

    #[test]
    fn runs_page_renders_details_and_loads_twenty_more_at_the_last_row() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

        let store = ScheduleStore::restore(None, None);
        let task = create_task(&store, "Commit digest", 10);
        let mut state = crate::test_support::test_state();
        state.schedules = Some(store.view());
        state.alarm_time_zone = chrono::FixedOffset::east_opt(0);
        open(&mut state);
        let (tx, rx) = crossbeam_channel::unbounded();
        let key = |state: &mut AppState, code| {
            crate::command_surface_actions::handle_command_surface_key(
                state,
                KeyEvent::new(code, KeyModifiers::NONE),
                &tx,
            );
        };
        key(&mut state, KeyCode::Enter);
        let UserAction::ReadSchedule(request) = rx.try_recv().unwrap() else {
            panic!("first page")
        };
        assert_eq!(request.kind, ScheduleReadKind::Page { before: None });
        let rows = (0..20)
            .rev()
            .map(|index| {
                let (tokens, cost) = match index {
                    18 => (19_698, 0.0019078799999999998),
                    17 => (42, 0.001974852),
                    _ => (42, 0.25),
                };
                ScheduleRunRow {
                    record: serde_json::from_value(serde_json::json!({
                        "run_id": format!("run-{index}"), "due_at_ms": index * 60000,
                        "started_at_ms": index * 60000 + 1000, "ended_at_ms": index * 60000 + 3000,
                        "outcome": "failed", "reason": "Fixture failed", "duration_ms": 2000,
                        "tokens": tokens, "cost": cost, "run_session": "gone", "makes_up": true,
                        "task_revision": 1, "background_stopped": if index == 19 { 2 } else { 0 },
                    }))
                    .unwrap(),
                    conversation_bytes: (index == 18).then_some(1_484_288),
                }
            })
            .collect();
        state.update(TuiEvent::ScheduleRead {
            request,
            result: Ok(ScheduleReadResult::Page {
                rows,
                size: Some(RecordsSize {
                    runs: 45,
                    journal_bytes: 1_288_490_189,
                    ..Default::default()
                }),
            }),
        });
        let surface = state.command_surface.as_ref().unwrap();
        let view = view(&state, surface);
        assert_eq!(view.title, "Commit digest · 45 runs · 1.2 GiB");
        assert_eq!(view.items.len(), 20);
        assert_eq!(
            view.items[0].title,
            "1970-01-01 00:19 · failed · 2s · made up · Fixture failed"
        );
        let detail = view
            .detail
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        for text in [
            "Due:",
            "Start:",
            "End:",
            "Outcome:",
            "Reason:",
            "Duration:",
            "Tokens: 42",
            "Cost: $0.25",
            "Made up: Yes",
            "Background commands stopped: 2",
            "removed by deepanvil storage",
        ] {
            assert!(detail.contains(text), "{detail}");
        }
        use ratatui::layout::Rect;
        let wide =
            crate::surface_view::surface_geometry(Rect::new(0, 0, 140, 32), None, &view, surface);
        let narrow =
            crate::surface_view::surface_geometry(Rect::new(0, 0, 90, 32), None, &view, surface);
        assert!(wide.detail_contains(ratatui::layout::Position::new(90, 5)));
        assert!(narrow.detail_contains(ratatui::layout::Position::new(0, 24)));
        let detail_text = |state: &AppState| {
            super::view(state, state.command_surface.as_ref().unwrap())
                .detail
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\n")
        };
        key(&mut state, KeyCode::Down);
        let second = detail_text(&state);
        assert!(second.contains("Made up: Yes"), "{second}");
        assert!(!second.contains("Background commands"), "{second}");
        assert!(
            second.lines().any(|line| line == "Conversation: 1.4 MiB"),
            "{second}"
        );
        key(&mut state, KeyCode::Down);
        let third = detail_text(&state);
        let usage = [&second, &third].map(|detail| {
            detail
                .lines()
                .filter(|line| line.starts_with("Tokens:") || line.starts_with("Cost:"))
                .collect::<Vec<_>>()
        });
        assert_eq!(
            usage,
            [
                ["Tokens: 19.7k", "Cost: $0.0019"],
                ["Tokens: 42", "Cost: $0.0020"],
            ]
        );
        key(&mut state, KeyCode::Up);
        key(&mut state, KeyCode::Up);

        key(&mut state, KeyCode::End);
        let UserAction::ReadSchedule(request) = rx.try_recv().unwrap() else {
            panic!("next page")
        };
        assert_eq!(
            request.kind,
            ScheduleReadKind::Page {
                before: Some("run-0".into())
            }
        );
        for (runs, expected) in [
            (1, "Commit digest · 1 run · 1.2 GiB"),
            (0, "Commit digest · 0 runs · 1.2 GiB"),
        ] {
            let surface = state.command_surface.as_mut().unwrap();
            let SurfaceData::ScheduleRuns(page) = &mut surface.data else {
                panic!("runs page")
            };
            page.size.as_mut().unwrap().runs = runs;
            let surface = state.command_surface.as_ref().unwrap();
            assert_eq!(super::view(&state, surface).title, expected);
        }
        key(&mut state, KeyCode::Esc);
        let surface = state.command_surface.as_ref().unwrap();
        assert_eq!(
            super::view(&state, surface).items[surface.selected].id,
            task.id
        );
    }

    #[test]
    fn clear_preview_can_be_cancelled_and_reports_records_that_stayed() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let store = ScheduleStore::restore(None, None);
        let task = create_task(&store, "Commit digest", 10);
        let mut state = crate::test_support::test_state();
        state.schedules = Some(store.view());
        open(&mut state);
        let (tx, rx) = crossbeam_channel::unbounded();
        let key = |state: &mut AppState, code, modifiers| {
            crate::command_surface_actions::handle_command_surface_key(
                state,
                KeyEvent::new(code, modifiers),
                &tx,
            );
        };
        key(&mut state, KeyCode::Enter, KeyModifiers::NONE);
        let UserAction::ReadSchedule(request) = rx.try_recv().unwrap() else {
            panic!("page read")
        };
        let preview = RecordsSize {
            runs: 2,
            journal_bytes: 1024,
            conversation_bytes: 1126,
            conversations: 1,
        };
        state.update(TuiEvent::ScheduleRead {
            request,
            result: Ok(ScheduleReadResult::Page {
                rows: vec![],
                size: Some(preview),
            }),
        });
        for (confirm, preview, expected) in [
            (
                false,
                RecordsSize { runs: 1, ..preview },
                "1 run record and 1 conversation, 2.1 KiB. This cannot be undone.",
            ),
            (
                true,
                RecordsSize {
                    journal_bytes: 1 << 30,
                    conversation_bytes: 0,
                    conversations: 0,
                    ..preview
                },
                "2 run records and 0 conversations, 1.0 GiB. This cannot be undone.",
            ),
        ] {
            key(&mut state, KeyCode::Char('d'), KeyModifiers::CONTROL);
            let UserAction::ReadSchedule(request) = rx.try_recv().expect("clear preview read")
            else {
                panic!("clear preview read")
            };
            assert_eq!(request.kind, ScheduleReadKind::ClearPreview);
            state.update(TuiEvent::ScheduleRead {
                request,
                result: Ok(ScheduleReadResult::ClearPreview(preview)),
            });
            let dialog = state.confirm.as_ref().unwrap();
            assert_eq!(dialog.title, "Clear the history of Commit digest?");
            assert_eq!(dialog.body, [expected]);
            state.confirm_visible = true;
            let code = if confirm {
                KeyCode::Enter
            } else {
                KeyCode::Esc
            };
            crate::command_surface_actions::handle_confirm_key(
                &mut state,
                KeyEvent::new(code, KeyModifiers::NONE),
                &tx,
            );
            assert!(state.confirm.is_none());
            if !confirm {
                assert!(rx.is_empty());
            }
        }
        let UserAction::ScheduleCommand(ScheduleCommand::ClearHistory(request)) =
            rx.try_recv().unwrap()
        else {
            panic!("clear confirmed")
        };
        assert_eq!(request.task_id, task.id);
        for (stayed, expected) in [
            (1, Some("1 run could not be cleared; try again.")),
            (2, Some("2 runs could not be cleared; try again.")),
            (0, None),
        ] {
            if stayed != 1 {
                confirm_clear(&mut state, &request);
            }
            state.update(TuiEvent::ScheduleHistoryCleared {
                request: request.clone(),
