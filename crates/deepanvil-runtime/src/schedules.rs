use std::collections::HashSet;
use std::fmt;
use std::io;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{
    DateTime, Datelike, LocalResult, NaiveDateTime, NaiveTime, TimeDelta, TimeZone, Utc, Weekday,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::alarms::AlarmClock;
use crate::thread_store::SessionWriter;

pub mod delivery;

mod files;
mod history;
pub mod run;
pub(crate) mod wake;

pub use history::{Cleared, RecordsSize};

pub const MAX_TASKS: usize = 10;
pub const MIN_INTERVAL_MINUTES: u32 = 5;
pub const DEFAULT_RUN_LIMIT_SECS: u64 = 30 * 60;
pub const DEFAULT_FAILURE_LIMIT: u32 = 3;
pub const MAX_NOTES_BYTES: usize = 8 * 1024;
pub const MAX_TASK_NAME_CHARS: usize = 80;
pub const MAX_TASK_PROMPT_CHARS: usize = 4_000;
pub const SCHEDULES_RECORD_VERSION: u32 = 1;

const MINUTE_MS: i64 = 60_000;
const DAY_MS: i64 = 24 * 60 * MINUTE_MS;
const OVERLAP_REASON: &str = "the previous run was still under way";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unit {
    Minutes,
    Hours,
    Days,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Days {
    Every,
    Weekdays,
    Named(Vec<Weekday>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Rule {
    Every { n: u32, unit: Unit },
    At { hour: u8, minute: u8, days: Days },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskMode {
    AutoEdit,
    FullAuto,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PausedBy {
    Person,
    Failures,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "state")]
pub enum TaskState {
    Active,
    Paused { by: PausedBy },
    Deleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Report,
    Nothing,
    Failed,
    Skipped,
    Interrupted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub revision: u64,
    pub name: String,
    pub rule: Rule,
    pub prompt: String,
    pub mode: TaskMode,
    pub model: Option<String>,
    pub run_limit_secs: u64,
    pub failure_limit: u32,
    pub state: TaskState,
    pub created_at_ms: i64,
    pub next_due_at_ms: Option<i64>,
    pub last_started_at_ms: Option<i64>,
    pub last_outcome: Option<Outcome>,
    pub failures_in_a_row: u32,
    pub in_flight: Option<InFlight>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grants: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_scheduled_due_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InFlight {
    pub run_id: String,
    pub due_at_ms: i64,
    pub started_at_ms: i64,
    pub makes_up: bool,
    pub previous_started_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure_limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous_due_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    timetable_changed: bool,
}

/// The writer always marks this record ignorable for older releases.
/// To open read-only in this build, keep `runtime.schedules.snapshot` and use
/// a `version` other than 1. If the task shape changes, store the new entries
/// under another key and leave `tasks` empty or absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulesRecord {
    #[serde(default)]
    pub ignorable: bool,
    pub version: u32,
    #[serde(default = "first_task_id")]
    pub next_id: u64,
    #[serde(default)]
    pub tasks: Vec<Task>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_deliveries: Vec<PendingDelivery>,
}

const fn first_task_id() -> u64 {
    1
}

/// A proposal to normalize for confirmation before committing it.
#[derive(Debug, Clone)]
pub struct TaskDraft {
    pub name: String,
    pub rule: Rule,
    pub prompt: String,
    pub mode: TaskMode,
    pub model: Option<String>,
    pub run_limit_secs: Option<u64>,
    pub failure_limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunNowOutcome {
    Started { run_id: String },
    Skipped { run_id: String },
    Failed { run_id: String, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleError {
    ReadOnly,
    TooMany,
    NotFound(String),
    Deleted(String),
    AlreadyRunning(String),
    NotAttached,
    InvalidRule(String),
    NameTooLong,
    PromptTooLong,
    EmptyName,
    EmptyPrompt,
    Stale { id: String, revision: u64 },
    Io(String),
}

impl fmt::Display for ScheduleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadOnly => f.write_str("This conversation's schedules are read-only."),
            Self::TooMany => write!(
                f,
                "This conversation already has {MAX_TASKS} recurring tasks."
            ),
            Self::NotFound(id) => write!(f, "No recurring task or active run has the id {id}."),
            Self::AlreadyRunning(id) => write!(f, "Recurring task {id} is already running."),
            Self::NotAttached => f.write_str("This conversation is not attached."),
            Self::Deleted(id) => write!(f, "Recurring task {id} has been deleted."),
            Self::InvalidRule(message) | Self::Io(message) => f.write_str(message),
            Self::NameTooLong => write!(
                f,
                "A task name can be at most {MAX_TASK_NAME_CHARS} characters."
            ),
            Self::PromptTooLong => write!(
                f,
                "A task prompt can be at most {MAX_TASK_PROMPT_CHARS} characters."
            ),
            Self::EmptyName => f.write_str("A recurring task needs a name."),
            Self::EmptyPrompt => f.write_str("A recurring task needs a prompt."),
            Self::Stale { id, revision } => {
                write!(f, "Recurring task {id} changed since revision {revision}.")
            }
        }
    }
}

impl std::error::Error for ScheduleError {}

impl From<io::Error> for ScheduleError {
    fn from(error: io::Error) -> Self {
        Self::Io(error.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueRun {
    pub task: Task,
    pub run_id: String,
    pub due_at_ms: i64,
    pub makes_up: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingDelivery {
    pub run_id: String,
    pub task_id: String,
    pub name: String,
    pub due: String,
    pub outcome: Outcome,
    pub run_session: Option<String>,
    pub paused_after: Option<u32>,
    /// What the run, or an agent under it, read from outside the workspace,
    /// redacted as it is saved. Its report is marked with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_read: Option<String>,
}

pub struct Report {
    pub pending: PendingDelivery,
    pub text: String,
}

const UNREADABLE_REPORT: &str =
    "The report could not be read from the task's history. It is in the run's conversation.";

fn cut_report(mut text: String) -> String {
    const LIMIT: usize = 16_384;
    if text.len() > LIMIT {
        text.truncate(text.floor_char_boundary(LIMIT));
        text.push_str("\n\n[Cut here at 16 KiB. The whole report is in the run's conversation.]");
    }
    text
}

#[derive(Debug, Clone)]
pub struct RunEnd {
    pub text: Option<String>,
    pub outcome: Outcome,
    pub reason: Option<String>,
    pub ended_at_ms: i64,
    pub tokens: u64,
    pub cost: f64,
    pub run_session: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    pub run_id: String,
    pub due_at_ms: i64,
    pub started_at_ms: i64,
    pub ended_at_ms: i64,
    pub outcome: Outcome,
    pub reason: Option<String>,
    pub duration_ms: i64,
    pub tokens: u64,
    pub cost: f64,
    pub run_session: Option<String>,
    pub makes_up: bool,
    pub task_revision: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub background_stopped: u32,
    // A coalesced skip is labelled with its first due time. Crash recovery
    // also needs the last due time, even if the local zone has since changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_overlap_at_ms: Option<i64>,
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

impl RunEnd {
    fn without_usage(outcome: Outcome, reason: &str, ended_at_ms: i64) -> Self {
        Self {
            outcome,
            reason: Some(reason.to_owned()),
            text: None,
            ended_at_ms,
            tokens: 0,
            cost: 0.0,
            run_session: None,
        }
    }
}

impl RunRecord {
    fn from_end(task: &Task, flight: &InFlight, end: RunEnd) -> Self {
        Self {
            text: end
                .text
                .filter(|_| end.outcome == Outcome::Report)
                .map(cut_report),
            run_id: flight.run_id.clone(),
            due_at_ms: flight.due_at_ms,
            started_at_ms: flight.started_at_ms,
            ended_at_ms: end.ended_at_ms,
            outcome: end.outcome,
            reason: end.reason,
            duration_ms: end.ended_at_ms.saturating_sub(flight.started_at_ms).max(0),
            tokens: end.tokens,
            cost: end.cost,
            run_session: end.run_session,
            makes_up: flight.makes_up,
            task_revision: flight.task_revision.unwrap_or(task.revision),
            background_stopped: 0,
            last_overlap_at_ms: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveRun {
    pub task_id: String,
    pub task_name: String,
    pub run_id: String,
    pub agent_task_id: String,
    pub thread_id: Option<String>,
    pub started_at_ms: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchedulesView {
    pub tasks: Vec<Task>,
    pub read_only: bool,
    pub live: Vec<LiveRun>,
}

struct StoreState {
    snapshot: SchedulesRecord,
    read_only: bool,
    files: files::TaskFiles,
}

pub struct ScheduleStore {
    state: Mutex<StoreState>,
    clock: Mutex<AlarmClock>,
    monotonic_clock: Mutex<Arc<dyn Fn() -> Instant + Send + Sync>>,
    sleep_counting_clock: Mutex<SleepCountingClock>,
    session_file: Option<PathBuf>,
    updates: watch::Sender<SchedulesView>,
}

type SleepCountingClock = Arc<dyn Fn() -> Option<Duration> + Send + Sync>;

impl ScheduleStore {
    /// `task_dir` is the conversation's `schedules` directory.
    pub fn restore(session_file: Option<&Path>, task_dir: Option<PathBuf>) -> Arc<Self> {
        let loaded = session_file
            .map(SessionWriter::read_schedules_snapshot)
            .transpose();
        let read_only = match &loaded {
            Ok(record) => record
                .as_ref()
                .and_then(Option::as_ref)
                .is_some_and(|record| record.version != SCHEDULES_RECORD_VERSION),
            Err(error) => {
                eprintln!("deepanvil: failed to restore schedules: {error}");
                true
            }
        };
        let snapshot = loaded
            .ok()
            .flatten()
            .flatten()
            .unwrap_or_else(|| SchedulesRecord {
                ignorable: true,
                version: SCHEDULES_RECORD_VERSION,
                next_id: first_task_id(),
                tasks: Vec::new(),
                pending_deliveries: Vec::new(),
            });
        let (updates, _) = watch::channel(snapshot.view(read_only));
        Arc::new(Self {
            state: Mutex::new(StoreState {
                snapshot,
                read_only,
                files: files::TaskFiles::new(task_dir),
            }),
            clock: Mutex::new(Arc::new(|| Utc::now().timestamp_millis())),
            monotonic_clock: Mutex::new(Arc::new(Instant::now)),
            sleep_counting_clock: Mutex::new(Arc::new(wake::sleep_counting_now)),
            session_file: session_file.map(Path::to_path_buf),
            updates,
        })
    }

    pub fn now_ms(&self) -> i64 {
        let clock = Arc::clone(&self.clock.lock().expect("schedule clock lock"));
        clock()
    }

    pub fn set_clock(&self, clock: AlarmClock) {
        *self.clock.lock().expect("schedule clock lock") = clock;
    }

    #[doc(hidden)]
    pub fn set_monotonic_clock(&self, clock: Arc<dyn Fn() -> Instant + Send + Sync>) {
        *self
            .monotonic_clock
            .lock()
            .expect("schedule monotonic clock lock") = clock;
    }

    pub(crate) fn monotonic_now(&self) -> Instant {
        let clock = Arc::clone(
            &self
                .monotonic_clock
                .lock()
                .expect("schedule monotonic clock lock"),
        );
        clock()
    }

    #[doc(hidden)]
    pub fn set_sleep_counting_clock(&self, clock: SleepCountingClock) {
        *self
            .sleep_counting_clock
            .lock()
            .expect("schedule sleep-counting clock lock") = clock;
    }

    pub(crate) fn clock_readings(&self) -> wake::Readings {
        let clock = Arc::clone(
            &self
                .sleep_counting_clock
                .lock()
                .expect("schedule sleep-counting clock lock"),
        );
        wake::Readings {
            wall_ms: self.now_ms(),
            monotonic: self.monotonic_now(),
            sleep_counting: clock(),
        }
    }

    pub fn normalize<Tz: TimeZone>(
        &self,
        id: Option<&str>,
        draft: TaskDraft,
        tz: &Tz,
    ) -> Result<Task, ScheduleError> {
        let now = self.now_ms();
        let state = self.state.lock().expect("schedule state lock");
        state.ensure_writable()?;
        let snapshot = &state.snapshot;
        let mut task = match id {
            Some(id) => snapshot.live_task(id)?.clone(),
            None => {
                snapshot.ensure_room()?;
                Task {
                    id: format!("s{}", snapshot.next_id),
                    revision: 0,
                    name: String::new(),
                    rule: draft.rule.clone(),
                    prompt: String::new(),
                    mode: draft.mode,
                    model: None,
                    run_limit_secs: DEFAULT_RUN_LIMIT_SECS,
                    failure_limit: DEFAULT_FAILURE_LIMIT,
                    state: TaskState::Active,
                    created_at_ms: now,
                    next_due_at_ms: None,
                    last_started_at_ms: None,
                    last_outcome: None,
                    failures_in_a_row: 0,
                    in_flight: None,
                    grants: None,
                    last_scheduled_due_at_ms: None,
                }
            }
        };
        task.revise()?;
        validate_text(&draft.name, &draft.prompt)?;
        draft.rule.validate()?;
        if task.state == TaskState::Active && (id.is_none() || task.rule != draft.rule) {
            task.next_due_at_ms = Some(required_next(&draft.rule, now, tz)?);
        }
        task.name = draft.name;
        task.rule = draft.rule;
        task.prompt = draft.prompt;
        task.mode = draft.mode;
        task.model = draft.model;
        task.run_limit_secs = draft.run_limit_secs.unwrap_or(DEFAULT_RUN_LIMIT_SECS);
        task.failure_limit = draft.failure_limit.unwrap_or(DEFAULT_FAILURE_LIMIT);
        Ok(task)
    }

    pub fn commit(&self, mut task: Task) -> Result<Task, ScheduleError> {
        self.change(|snapshot, _| {
            if let Some(saved) = snapshot.tasks.iter_mut().find(|saved| saved.id == task.id) {
                if saved.state == TaskState::Deleted {
                    return Err(ScheduleError::Deleted(task.id));
                }
                if saved.revision.checked_add(1) != Some(task.revision) {
                    return Err(task.stale());
                }
                // Runtime progress can occur while the person reads the card.
                task.state = saved.state;
                task.in_flight = saved.in_flight.clone();
                if saved.rule == task.rule {
                    task.next_due_at_ms = saved.next_due_at_ms;
                } else {
                    task.mark_timetable_changed();
                }
                task.last_started_at_ms = saved.last_started_at_ms;
                task.last_scheduled_due_at_ms = saved.last_scheduled_due_at_ms;
                task.last_outcome = saved.last_outcome;
                task.failures_in_a_row = saved.failures_in_a_row;
                task.grants = saved.grants.clone();
                *saved = task.clone();
            } else {
                if task.revision != 1 || task_number(&task.id) != Some(snapshot.next_id) {
                    return Err(task.stale());
                }
                snapshot.ensure_room()?;
                snapshot.next_id = snapshot
                    .next_id
                    .checked_add(1)
                    .ok_or_else(|| ScheduleError::Io("Schedule id counter exhausted.".into()))?;
                snapshot.tasks.push(task.clone());
            }
            Ok(task)
        })
    }

    pub fn pause(&self, id: &str, by: PausedBy) -> Result<Task, ScheduleError> {
        self.change_task(id, |task| {
            task.state = TaskState::Paused { by };
            task.next_due_at_ms = None;
            Ok(())
        })
    }

    pub fn resume<Tz: TimeZone>(&self, id: &str, tz: &Tz) -> Result<Task, ScheduleError> {
        let now = self.now_ms();
        self.change_task(id, |task| {
            if task.state
                == (TaskState::Paused {
                    by: PausedBy::Failures,
                })
            {
                task.failures_in_a_row = 0;
            }
            task.state = TaskState::Active;
            task.next_due_at_ms = Some(required_next(&task.rule, now, tz)?);
            task.mark_timetable_changed();
            Ok(())
        })
    }

    pub fn delete(&self, id: &str) -> Result<Task, ScheduleError> {
        self.change_task(id, |task| {
            task.state = TaskState::Deleted;
            task.next_due_at_ms = None;
            Ok(())
        })
    }

    fn change_task(
        &self,
        id: &str,
        change: impl FnOnce(&mut Task) -> Result<(), ScheduleError>,
    ) -> Result<Task, ScheduleError> {
        self.change(|snapshot, _| {
            let index = snapshot.live_index(id)?;
            let task = &mut snapshot.tasks[index];
            task.revise()?;
            change(task)?;
            Ok(task.clone())
        })
    }

    pub(crate) fn task_for_update(&self, id: &str) -> Result<Task, ScheduleError> {
        let state = self.state.lock().expect("schedule state lock");
        state.ensure_writable()?;
        state.snapshot.live_task(id).cloned()
    }

    pub fn list(&self) -> Vec<Task> {
        self.view().tasks
    }

    pub fn view(&self) -> SchedulesView {
        self.updates.borrow().clone()
    }

    pub fn subscribe(&self) -> watch::Receiver<SchedulesView> {
        self.updates.subscribe()
    }

    pub fn set_live(&self, run: LiveRun) {
        self.updates.send_modify(|view| {
            if let Some(previous) = view
                .live
                .iter_mut()
                .find(|entry| entry.run_id == run.run_id)
            {
                *previous = run;
            } else {
                view.live.push(run);
            }
        });
    }

    pub fn clear_live(&self, run_id: &str) {
        self.updates.send_if_modified(|view| {
            let len = view.live.len();
            view.live.retain(|run| run.run_id != run_id);
            view.live.len() != len
        });
    }

    pub fn recompute_at_rules<Tz: TimeZone>(&self, tz: &Tz) -> Result<(), ScheduleError> {
        let now = self.now_ms();
        self.change(|snapshot, _| {
            for task in &mut snapshot.tasks {
                if task.state == TaskState::Active
                    && matches!(task.rule, Rule::At { .. })
                    && task.next_due_at_ms.is_some_and(|due| due > now)
                {
                    let after = now.max(task.last_scheduled_due_at_ms.unwrap_or(now));
                    task.next_due_at_ms = Some(required_next(&task.rule, after, tz)?);
                }
            }
            Ok(())
        })
    }

    pub fn take_due<Tz: TimeZone>(&self, tz: &Tz) -> Vec<DueRun> {
        self.take_due_after_wake(tz, self.now_ms(), None, &HashSet::new())
    }

    pub(crate) fn take_due_after_wake<Tz: TimeZone>(
        &self,
        tz: &Tz,
        now: i64,
        wake_gap: Option<&RangeInclusive<i64>>,
        make_up: &HashSet<String>,
    ) -> Vec<DueRun> {
        let result = self.change(|snapshot, files| {
            let mut due = Vec::new();
            for task in &mut snapshot.tasks {
                if task_number(&task.id).is_none() || task.state != TaskState::Active {
                    continue;
                }
                if make_up.contains(&task.id) {
                    if task.in_flight.is_none() {
                        let previous_due = task.next_due_at_ms;
                        task.next_due_at_ms = next_time(&task.rule, now, tz);
                        if let Some(at) = previous_due.filter(|&at| at <= now) {
                            task.last_scheduled_due_at_ms =
                                task.last_scheduled_due_at_ms.max(Some(at));
                        }
                        let run_id = format!("{}-{now}-{}", task.id, uuid::Uuid::new_v4());
                        due.push(task.start(run_id, now, now, true, previous_due));
                    }
                    continue;
                }
                let Some(mut due_at) = task.next_due_at_ms.filter(|&at| at <= now) else {
                    continue;
                };
                // An edit or resume after a wall-clock reversal can revisit a due instant.
                if let Some(last) = task.last_scheduled_due_at_ms.filter(|&last| due_at <= last) {
                    task.next_due_at_ms = next_occurrence(&task.rule, due_at, last, tz);
                    let Some(next) = task.next_due_at_ms.filter(|&at| at <= now) else {
                        continue;
                    };
                    due_at = next;
                }
                if task.in_flight.is_some() {
                    let (last, later) = if let Some(interval) = task.rule.interval_ms() {
                        let later = (i128::from(now) - i128::from(due_at)) / i128::from(interval);
                        let last = i128::from(due_at) + later * i128::from(interval);
                        (last as i64, later)
                    } else {
                        let mut last = due_at;
                        let mut later = 0;
                        while let Some(at) = next_time(&task.rule, last, tz).filter(|&at| at <= now)
                        {
                            last = at;
                            later += 1;
                        }
                        (last, later)
                    };
                    let reason = match later {
