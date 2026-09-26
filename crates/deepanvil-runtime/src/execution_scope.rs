//! Scope-limited execution capacity with queueing instead of refusal.
//!
//! One root task tree has one execution scope. Every child in that tree — a
//! direct child, a grandchild, a workflow's LLM subtask, a UI-triggered
//! continue, a resumed attempt — competes for the same set of execution
//! leases. Synchronous and background launches differ only in whether the
//! caller waits; they do not each own a pool.
//!
//! Capacity pressure queues. A submitted task is accepted, recorded as
//! `queued`, and started when a lease frees; the caller is never asked to
//! resubmit and never sees a capacity refusal for a legal task.
//!
//! ## Why the limits are separate
//!
//! - `max_running` bounds execution leases. A lease is held while a task can
//!   start, call a model, or run a tool, and stays held through `stopping`
//!   until execution is actually silent.
//! - `max_queued` bounds accepted work that has not started, so a burst cannot
//!   accumulate unbounded pending work.
//! - `max_live_tasks` bounds every non-terminal child. A child that released
//!   its lease while waiting for its own children is neither running nor
//!   queued, so without this limit a tree could free execution capacity and
//!   still accumulate unbounded processes and conversations.

use std::cell::Cell;
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Duration;

use deepanvil_core::cancel::CancelToken;
use deepanvil_core::subagent_config::SubagentLimits;
use deepanvil_core::task_types::{TaskStatus, TaskType};

use crate::task_view::{ExecutionState, WaitReason};
use crate::tasks::{TaskRecord, TaskRegistry};

/// Serialises admission decisions for one execution scope and wakes the
/// callers that are waiting for capacity.
///
/// Counting from a shared atomic is not an admission decision: two threads can
/// both read `running = 31`, both decide they fit, and both start. Every
/// decision that reserves a lease therefore runs while this lock is held, and
/// the count it reads is the same one the decision is recorded against.
///
/// The same lock carries the fairness cursor. Rotation across parent branches
/// is state, not a property of one snapshot, so a branch that was just served
/// starts at the back of the next round even when the scope frees one lease at
/// a time.
///
/// One arbiter belongs to one root task tree, which is why it lives on the
/// [`TaskRegistry`] rather than in a global.
pub struct ScopeArbiter {
    state: Mutex<ArbiterState>,
    signal: Condvar,
    dispatcher: Mutex<Option<std::sync::mpsc::Sender<PendingLaunch>>>,
    scheduled: std::sync::Arc<Mutex<std::collections::HashSet<String>>>,
}

#[derive(Default)]
struct ArbiterState {
    /// Identity survives changes in the pending branch list.
    last_branch: Option<String>,
    /// Bumped on every capacity-relevant change so waiters can tell a real
    /// wakeup from a spurious one.
    generation: u64,
}

impl Default for ScopeArbiter {
    fn default() -> Self {
        Self::new()
    }
}

struct PendingLaunch {
    registry: TaskRegistry,
    task_id: String,
    limits: SubagentLimits,
    launch: Box<dyn FnOnce() + Send>,
}

impl ScopeArbiter {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(ArbiterState::default()),
            signal: Condvar::new(),
            dispatcher: Mutex::new(None),
            scheduled: std::sync::Arc::new(Mutex::new(std::collections::HashSet::new())),
        }
    }

    /// One dispatcher per scope, not one thread/process for every queued job.
    pub(crate) fn enqueue(
        &self,
        registry: TaskRegistry,
        task_id: String,
        limits: SubagentLimits,
        launch: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<()> {
        {
            let mut scheduled = self.scheduled.lock().unwrap_or_else(|p| p.into_inner());
            if !scheduled.insert(task_id.clone()) {
                return Ok(());
            }
        }
        let mut sender = self.dispatcher.lock().unwrap_or_else(|p| p.into_inner());
        if sender.is_none() {
            let (tx, rx) = std::sync::mpsc::channel::<PendingLaunch>();
            let scheduled = std::sync::Arc::clone(&self.scheduled);
            std::thread::Builder::new()
                .name("deepanvil-child-dispatch".into())
                .spawn(move || {
                    let mut pending = Vec::<PendingLaunch>::new();
                    let mut active = Vec::<(TaskRegistry, String)>::new();
                    loop {
                        match rx.recv_timeout(Duration::from_millis(25)) {
                            Ok(job) => pending.push(job),
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
                                if pending.is_empty() && active.is_empty() =>
                            {
                                break;
                            }
                            Err(_) => {}
                        }
                        pending.extend(rx.try_iter());
                        active.retain(|(registry, id)| {
                            let Some(record) = registry.get(id) else {
                                return false;
                            };
                            if !occupies_scope(record.status) {
                                return false;
                            }
                            if record.status != TaskStatus::Stopping
                                && registry.deadline_expired(id)
                            {
                                let _ = registry.request_stop_tree(id);
                            }
                            true
                        });
                        let mut index = 0;
                        while index < pending.len() {
                            let job = &pending[index];
                            let scope = job.registry.execution_scope(&job.limits);
                            scope.stop_expired(chrono::Utc::now().timestamp_millis());
                            let record = job.registry.get(&job.task_id);
                            if record.as_ref().is_none_or(|record| {
                                !occupies_scope(record.status)
                                    || record.control.cancel.is_cancelled()
                            }) {
                                let job = pending.remove(index);
                                scheduled
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .remove(&job.task_id);
                                let _ = job
                                    .registry
                                    .stop(&job.task_id, "cancelled before dispatch".into());
                                continue;
                            }
                            if scope.acquire(&job.task_id, chrono::Utc::now().timestamp_millis())
                                == Admission::Queued
                            {
                                index += 1;
                                continue;
                            }
                            let job = pending.remove(index);
                            let registry = job.registry.clone();
                            let task_id = job.task_id.clone();
                            active.push((registry.clone(), task_id.clone()));
                            let panic_registry = registry.clone();
                            let panic_task = task_id.clone();
                            let completed_scheduled = std::sync::Arc::clone(&scheduled);
                            if let Err(error) = std::thread::Builder::new()
                                .name(format!("deepanvil-child-{task_id}"))
                                .spawn(move || {
                                    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                                        job.launch,
                                    ))
                                    .is_err()
                                    {
                                        let _ = panic_registry.mark_execution_indeterminate(
                                            &panic_task,
                                            "child launch panicked; inspect task before retrying"
                                                .into(),
                                        );
                                    }
                                    completed_scheduled
                                        .lock()
                                        .unwrap_or_else(|p| p.into_inner())
                                        .remove(&panic_task);
                                })
                            {
                                scheduled
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .remove(&task_id);
                                let _ = registry
                                    .fail(&task_id, format!("cannot start child worker: {error}"));
                            }
                        }
                    }
                })?;
            *sender = Some(tx);
        }
        let result = sender
            .as_ref()
            .unwrap()
            .send(PendingLaunch {
                registry,
                task_id: task_id.clone(),
                limits,
                launch: Box::new(launch),
            })
            .map_err(|_| std::io::Error::other("child dispatcher stopped"));
        if result.is_err() {
            self.scheduled
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&task_id);
        }
        result
    }

    fn lock(&self) -> MutexGuard<'_, ArbiterState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Runs an admission decision with this scope's lock held.
    ///
    /// A decision both reads the counts and writes the record they describe,
    /// so a mutation made inside the decision must not take the lock again:
    /// it leaves a wakeup request behind and this epilogue delivers it once
    /// the lock is released. Decisions do not nest.
    fn decide<T>(&self, decide: impl FnOnce(&mut ArbiterState) -> T) -> T {
        let mut state = self.lock();
        let was_deciding = IN_DECISION.with(|flag| flag.replace(true));
        DECISION_DIRTY.with(|dirty| dirty.set(false));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| decide(&mut state)));
        let dirty = DECISION_DIRTY.with(|dirty| dirty.replace(false));
        IN_DECISION.with(|flag| flag.set(was_deciding));
        if dirty {
            state.generation = state.generation.wrapping_add(1);
        }
        drop(state);
        if dirty {
            self.signal.notify_all();
        }
        match result {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    pub(crate) fn serialize<T>(&self, change: impl FnOnce() -> T) -> T {
        self.decide(|_| change())
    }

    /// Announces that a fact admission depends on changed: a task was
    /// submitted, started, stopped, or finished, or a lease was released.
    ///
    /// Called after the registry mutation has been committed and its lock
    /// released, so the arbiter lock is always taken last.
    pub fn announce(&self) {
        if IN_DECISION.with(Cell::get) {
            // This thread already holds the scope lock; the decision that
            // reads these facts delivers the wakeup when it finishes.
            DECISION_DIRTY.with(|dirty| dirty.set(true));
            return;
        }
        {
            let mut state = self.lock();
            state.generation = state.generation.wrapping_add(1);
        }
        self.signal.notify_all();
    }

    /// Waits for the next announcement.
    ///
    /// Returns `true` when something changed and the caller should look again,
    /// `false` when the wait ended without news (timeout) or the caller was
    /// cancelled. The timeout only bounds how long cancellation and a missed
    /// announcement can delay progress; it is not an execution deadline and
    /// never cancels the work itself.
    pub fn wait(&self, cancel: Option<&CancelToken>, timeout: Duration) -> bool {
        if cancel.is_some_and(CancelToken::is_cancelled) {
            return false;
        }
        let state = self.lock();
        let observed = state.generation;
        let (state, _) = self
            .signal
            .wait_timeout_while(state, timeout, |state| state.generation == observed)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.generation != observed
    }
}

thread_local! {
    /// Whether this thread is inside [`ScopeArbiter::decide`].
    static IN_DECISION: Cell<bool> = const { Cell::new(false) };
    /// Whether a mutation inside the current decision asked for a wakeup.
    static DECISION_DIRTY: Cell<bool> = const { Cell::new(false) };
}

/// What happened to a submission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Admission {
    /// The task holds an execution lease and may start.
    Started,
    /// The task is accepted and waiting for a lease.
    Queued,
}

/// An accepted submission: the record exists and the lease question is
/// already answered.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Submission {
    pub task_id: String,
    pub admission: Admission,
    /// The tree was already cancelled, so the record exists but must not run.
    pub cancelled: bool,
}

/// A submission the scope refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionRefusal {
    Unavailable,
    /// The scope already holds its maximum queued work.
    QueueFull {
        queued: usize,
        limit: usize,
    },
    /// The scope already holds its maximum non-terminal children.
    LiveTaskLimit {
        live: usize,
        limit: usize,
    },
}

impl AdmissionRefusal {
    /// A model-facing explanation that says which limit was hit and what still
    /// works. A refusal is terminal for this submission, so the caller must
    /// not retry blindly.
    pub fn message(self) -> String {
        match self {
            Self::Unavailable => {
                "execution scope storage is unavailable; no task was accepted".into()
            }
            Self::QueueFull { queued, limit } => format!(
                "the task queue for this task tree is full ({queued}/{limit} waiting to start). \
                 The task was not accepted. Existing tasks can still be observed with task_list, \
                 waited on with task_wait, and stopped with task_stop; submit again once one of \
                 them finishes."
            ),
            Self::LiveTaskLimit { live, limit } => format!(
                "this task tree already holds its maximum non-terminal child tasks ({live}/{limit}). \
                 The task was not accepted. Existing tasks can still be observed with task_list, \
                 waited on with task_wait, and stopped with task_stop."
            ),
        }
    }
}

/// A scope's live capacity view.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScopeCapacity {
    /// False means counts are conservative reservations, not observed usage.
    pub available: bool,
    pub running: usize,
    pub queued: usize,
    pub live: usize,
    pub limits: SubagentLimits,
}

impl ScopeCapacity {
    pub fn to_json(self) -> serde_json::Value {
        serde_json::json!({
            "available": self.available,
            "running": self.running,
            "limit": self.limits.max_running,
            "queued": self.queued,
            "queued_limit": self.limits.max_queued,
            "live": self.live,
            "live_limit": self.limits.max_live_tasks,
        })
    }
}

/// Counts and ordering for one root task tree.
///
/// The counts are derived from the durable task registry rather than a
/// separate counter, so they survive a restart and cannot drift from the
/// facts the model is shown. The queue order is a projection of the same
/// records: `TaskRecord.created_at_ms` decides first-come order, and the
/// parent branch decides rotation.
pub struct ExecutionScope<'a> {
    registry: &'a TaskRegistry,
    arbiter: &'a ScopeArbiter,
    limits: SubagentLimits,
}

impl<'a> ExecutionScope<'a> {
    pub fn new(registry: &'a TaskRegistry, limits: SubagentLimits) -> Self {
        Self {
            registry,
            arbiter: registry.scope_arbiter(),
            limits: limits.normalized(),
        }
    }

    /// This scope's admission arbiter, for callers that must announce a
    /// capacity change made outside the registry.
    pub fn arbiter(&self) -> &'a ScopeArbiter {
        self.arbiter
    }

    /// Every child task in this scope, including ones that released a lease
    /// while waiting for their own children.
    fn children(&self) -> Vec<TaskRecord> {
        self.snapshot()
            .map(|snapshot| snapshot.0)
            .unwrap_or_default()
    }

    /// One consistent view of the tree: the child records plus the set of
    /// parents that have live children.
    ///
    /// A scope query reads the registry once, so a large tree does not cost a
    /// lookup per task and every count in one query agrees with the others.
    fn snapshot(&self) -> Option<(Vec<TaskRecord>, std::collections::HashSet<String>)> {
        let summaries = self.registry.records_snapshot().ok()?;
        let mut waiting_parents = std::collections::HashSet::new();
        for summary in &summaries {
            let live = !matches!(
                summary.status,
                TaskStatus::Stopped
                    | TaskStatus::Completed
                    | TaskStatus::Failed
                    | TaskStatus::Blocked
                    | TaskStatus::Cancelled
            );
            if live && let Some(parent) = summary.parent_task_id.as_ref() {
                waiting_parents.insert(parent.clone());
            }
        }
        let children = summaries
            .iter()
            .filter(|summary| summary.task_type == TaskType::Subagent)
            .cloned()
            .collect();
        Some((children, waiting_parents))
    }

    /// Whether a parent has live children, from one snapshot.
    fn waits_on_children(
        waiting_parents: &std::collections::HashSet<String>,
        task_id: &str,
    ) -> bool {
        waiting_parents.contains(task_id)
    }

    fn execution_state(
        _waiting_parents: &std::collections::HashSet<String>,
        record: &TaskRecord,
    ) -> ExecutionState {
        if record.continuation_indeterminate {
            return ExecutionState::Indeterminate;
        }
        match record.status {
            TaskStatus::Queued => ExecutionState::Queued,
            TaskStatus::Running => ExecutionState::Running,
            TaskStatus::Paused => ExecutionState::Waiting,
            TaskStatus::Stopping => ExecutionState::Stopping,
            TaskStatus::Stopped
            | TaskStatus::Completed
            | TaskStatus::Failed
            | TaskStatus::Blocked
            | TaskStatus::Cancelled => ExecutionState::Terminal,
            TaskStatus::ApprovalRequired => ExecutionState::Waiting,
        }
    }

    /// Tasks holding an execution lease right now.
    ///
    /// A parent blocked on its own children has released its lease, so it does
    /// not count here; that is what lets its descendants be admitted in the
    /// capacity it returned. `stopping` still counts, because a cancellation
    /// request is not proof that execution stopped.
    pub fn running(&self) -> usize {
        let Some((children, waiting_parents)) = self.snapshot() else {
            return self.limits.max_running;
        };
        children
            .iter()
            .filter(|record| {
                Self::execution_state(&waiting_parents, record).holds_execution_lease()
            })
            .count()
    }

    /// The tree-aware state of one child, from a snapshot.
    fn view(&self, record: &TaskRecord) -> ExecutionState {
        // Lease ownership is explicit in this record. Merely having live
        // descendants never releases it and needs no additional disk scan.
        Self::execution_state(&std::collections::HashSet::new(), record)
    }

    /// Accepted work waiting for a first lease.
    pub fn queued(&self) -> Vec<TaskRecord> {
        let mut queued = self
            .children()
            .into_iter()
            .filter(|record| self.view(record) == ExecutionState::Queued)
            .collect::<Vec<_>>();
        // First come, first served within a branch; branches rotate so one
        // parent that keeps submitting cannot monopolise the scope. Order uses
        // the submission sequence, not the clock: several tasks submitted in
        // one turn share a millisecond.
        queued.sort_by_key(|record| record.sequence);
        queued
    }

    /// Every non-terminal child in this scope.
    pub fn live(&self) -> usize {
        self.children()
            .iter()
            .filter(|record| self.view(record) != ExecutionState::Terminal)
            .count()
    }

    pub fn capacity(&self) -> ScopeCapacity {
        let Some((children, _)) = self.snapshot() else {
            return ScopeCapacity {
                available: false,
                running: self.limits.max_running,
                queued: self.limits.max_queued,
                live: self.limits.max_live_tasks,
                limits: self.limits,
            };
        };
        ScopeCapacity {
            available: true,
            running: children
                .iter()
                .filter(|record| self.view(record).holds_execution_lease())
                .count(),
            queued: children
                .iter()
                .filter(|record| {
                    self.view(record) == ExecutionState::Queued && record.started_at_ms.is_none()
                })
                .count(),
            live: children
                .iter()
                .filter(|record| self.view(record) != ExecutionState::Terminal)
                .count(),
            limits: self.limits,
        }
    }

    /// Test-only view of this scope's child records with their states.
    #[cfg(test)]
    fn running_for_test(&self) -> Vec<String> {
        let (children, waiting_parents) = self.snapshot().expect("test scope snapshot");
        children
            .into_iter()
            .filter(|record| {
                Self::execution_state(&waiting_parents, record).holds_execution_lease()
            })
            .map(|record| record.id)
            .collect()
    }

    /// Stops every accepted task whose deadline has passed.
    ///
    /// A deadline that expires while a task is still queued must not start it
    /// and must not leave it waiting forever: the work is recorded as stopped
    /// with the deadline as the reason. A task that already holds a lease is
    /// left to the stop path, which confirms execution is silent before the
    /// lease is released.
    pub fn stop_expired(&self, now_ms: i64) -> Vec<String> {
        let expired = self
            .children()
            .into_iter()
            .filter(|record| occupies_scope(record.status) && record.status != TaskStatus::Stopping)
            .filter(|record| deadline_expired(record, now_ms))
            .collect::<Vec<_>>();
        for record in &expired {
            if record.started_at_ms.is_none() {
                let _ = self.registry.stop(
                    &record.id,
                    "execution deadline passed before the task started".into(),
                );
            } else {
                let _ = self.registry.request_stop_tree(&record.id);
            }
        }
        expired.into_iter().map(|record| record.id).collect()
    }

    /// Whether another child may be accepted at all.
    pub fn refuses(&self) -> Option<AdmissionRefusal> {
        let Some((children, _)) = self.snapshot() else {
            return Some(AdmissionRefusal::Unavailable);
        };
        let queued = children
            .iter()
            .filter(|record| record.status == TaskStatus::Queued && record.started_at_ms.is_none())
            .count();
        if queued >= self.limits.max_queued {
            return Some(AdmissionRefusal::QueueFull {
                queued,
                limit: self.limits.max_queued,
            });
        }
        let live = children
            .iter()
            .filter(|record| self.view(record) != ExecutionState::Terminal)
            .count();
        if live >= self.limits.max_live_tasks {
            return Some(AdmissionRefusal::LiveTaskLimit {
                live,
                limit: self.limits.max_live_tasks,
            });
        }
        None
    }

    /// Decides how a freshly recorded task proceeds.
    ///
    /// The task record already exists, so this never "fails to start" work
    /// that was accepted: it either holds a lease now or waits for one.
    pub fn classify(&self, task_id: &str) -> Option<Admission> {
        let record = self.registry.get(task_id)?;
        if !occupies_scope(record.status) || record.continuation_indeterminate {
            return None;
        }
        if self.view(&record) != ExecutionState::Queued {
            return Some(Admission::Started);
        }
        // `running` already excludes this task while it is queued.
        if self.running() < self.limits.max_running {
            Some(Admission::Started)
        } else {
            Some(Admission::Queued)
        }
    }

    /// Queued tasks that may start now, in fair order.
    ///
    /// Called after a lease is released. It returns at most the number of
    /// leases that actually freed, so releasing one slot admits one task
    /// rather than draining the whole queue.
    ///
    /// A task whose deadline already passed is not a candidate: starting it
    /// would launch work that is out of time before it begins. It is stopped
    /// by [`ExecutionScope::stop_expired`] instead.
    pub fn ready_to_start(&self, now_ms: i64) -> Vec<String> {
        let free = self.limits.max_running.saturating_sub(self.running());
        if free == 0 {
            return Vec::new();
        }
        let Ok(_lock) = self.registry.execution_scope_lock() else {
            return Vec::new();
        };
        self.arbiter.decide(|state| {
            let Ok(durable) = self.registry.execution_scope_cursor() else {
                return Vec::new();
            };
            self.fair_order(
                durable.as_deref().or(state.last_branch.as_deref()),
                free,
                now_ms,
            )
            .0
        })
    }

    /// The next `free` queued tasks in fair order, and the branch list the
    /// rotation was computed over.
    ///
    /// Branches are the parent task ids in submission order, so one parent
    /// that keeps submitting cannot hold the front of the queue: each round
    /// takes one task per branch, starting the round at `cursor`.
    fn fair_order(
        &self,
        last_branch: Option<&str>,
        free: usize,
        now_ms: i64,
    ) -> (Vec<String>, Vec<String>) {
        // One snapshot for the whole decision: this runs on every wakeup, and
        // a per-task query would make a 512-task tree quadratic.
        let Some((children, waiting_parents)) = self.snapshot() else {
            return (Vec::new(), Vec::new());
        };
        let mut queued = children
            .into_iter()
            .filter(|record| {
                Self::execution_state(&waiting_parents, record) == ExecutionState::Queued
            })
            // A restricted parent still waiting for its own children is not
            // runnable: it is not competing for a lease until they settle.
            .filter(|record| {
                record.wait_reason != Some(WaitReason::Dependency)
                    || (record.pending_wait.is_none()
                        && !Self::waits_on_children(&waiting_parents, &record.id))
            })
            .filter(|record| !deadline_expired(record, now_ms))
            .collect::<Vec<_>>();
        queued.sort_by_key(|record| record.sequence);
        let mut branches: Vec<String> = Vec::new();
        for record in &queued {
            let branch = branch_of(record);
            if !branches.contains(&branch) {
                branches.push(branch);
            }
        }
        if branches.is_empty() {
            return (Vec::new(), branches);
        }
        let rotation = last_branch
            .and_then(|last| branches.iter().position(|branch| branch == last))
            .map(|index| (index + 1) % branches.len())
            .unwrap_or(0);
        let mut remaining = queued;
        let mut admitted = Vec::new();
        while admitted.len() < free {
            let mut progressed = false;
            for offset in 0..branches.len() {
                if admitted.len() >= free {
                    break;
                }
                let branch = &branches[(rotation + offset) % branches.len()];
                if let Some(index) = remaining
                    .iter()
                    .position(|record| branch_of(record) == *branch)
                {
                    let record = remaining.remove(index);
                    admitted.push(record.id);
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }
        (admitted, branches)
    }

    /// Reserves an execution lease for one already-recorded task.
    ///
    /// This is the only way a task starts. It decides and records under one
    /// lock, so the lease it hands out is one the count it read actually had
    /// free: concurrent submissions cannot over-admit.
    ///
    /// A task that is not the next fair candidate stays `queued` with
    /// `execution_capacity` as its wait reason. A task whose deadline passed
    /// while it waited is stopped instead of started.
    pub fn acquire(&self, task_id: &str, now_ms: i64) -> Admission {
        let Ok(_lock) = self.registry.execution_scope_lock() else {
            return Admission::Queued;
        };
        self.arbiter
            .decide(|state| self.acquire_locked(state, task_id, now_ms))
    }

    /// Accepts one new child: validate the bounds, record it, and decide its
    /// lease as a single serialized transaction.
    ///
    /// The three steps have to agree with each other. Reading the counts and
    /// then inserting a record lets two concurrent submissions both see room
    /// for one, and deciding a lease from a count another thread is about to
    /// change hands out a lease that does not exist. Holding the scope lock
    /// across all three makes the record and the reservation describe the same
    /// decision.
    ///
    /// A refusal returns without creating anything: a `queue_full` or
    /// `live_task_limit` answer means the task does not exist, so the caller
    /// cannot later find a half-accepted task.
    pub fn submit_subagent(
        &self,
        description: String,
        agent_type: Option<String>,
        parent_task_id: Option<String>,
        now_ms: i64,
    ) -> Result<Submission, AdmissionRefusal> {
        self.submit_subagent_with_intent(
            description,
            agent_type,
            parent_task_id,
            now_ms,
            None,
            false,
        )
    }

    /// Submits a subagent recorded with `launch_intent`, and as getting a
    /// thread of its own in this process when `gets_a_thread_of_its_own`
    /// (see `TaskRegistry::create_subagent_with_parent_and_intent`).
    pub(crate) fn submit_subagent_with_intent(
        &self,
        description: String,
        agent_type: Option<String>,
        parent_task_id: Option<String>,
        now_ms: i64,
        launch_intent: Option<crate::tasks::QueuedSubagentLaunchIntent>,
        gets_a_thread_of_its_own: bool,
    ) -> Result<Submission, AdmissionRefusal> {
        let _lock = self
            .registry
            .execution_scope_lock()
            .map_err(|_| AdmissionRefusal::Unavailable)?;
        self.arbiter.decide(|state| {
            if let Some(refusal) = self.refuses() {
                return Err(refusal);
            }
            let handle = self.registry.create_subagent_with_parent_and_intent(
                description,
                agent_type,
                parent_task_id,
                launch_intent,
                gets_a_thread_of_its_own,
            );
            let record = self.registry.get(&handle.id);
            // A child submitted into an already-cancelled tree is recorded as
            // stopping: it is accepted work, but it must never start.
            let cancelled = record.as_ref().is_none_or(|record| {
                record.status != TaskStatus::Queued || record.control.cancel.is_cancelled()
            });
            let admission = if cancelled {
                // This child can never run, so its record is settled in the
                // same decision: a `stopping` or `queued` task would otherwise
                // hold capacity or a queue position for work that never began.
                let _ = self.registry.stop(
                    &handle.id,
                    "the task tree was already cancelled when this task was submitted".to_string(),
                );
                Admission::Queued
            } else {
                self.acquire_locked(state, &handle.id, now_ms)
            };
            Ok(Submission {
                task_id: handle.id,
                admission,
                cancelled,
            })
        })
    }

    /// Takes a lease immediately, leaving accepted work first in line.
    pub(crate) fn admit_scheduled_run(
        &self,
        description: String,
    ) -> Result<Option<TaskRecord>, String> {
        let _lock = self
            .registry
            .execution_scope_lock()
            .map_err(|error| error.to_string())?;
        self.arbiter.decide(|_| {
            if self.running() >= self.limits.max_running
                || !self.queued().is_empty()
                || self.refuses().is_some()
            {
                return Ok(None);
            }
            self.registry.insert_scheduled_run(description).map(Some)
        })
    }

    fn acquire_locked(&self, state: &mut ArbiterState, task_id: &str, now_ms: i64) -> Admission {
        let Some(record) = self.registry.get(task_id) else {
            return Admission::Queued;
        };
        if record.status != TaskStatus::Queued {
            return if record.status == TaskStatus::Running && !record.control.cancel.is_cancelled()
            {
                Admission::Started
            } else {
                Admission::Queued
            };
        }
        if deadline_expired(&record, now_ms) {
            let _ = self.registry.stop(
                task_id,
                "execution deadline passed before the task started".to_string(),
            );
            self.arbiter.announce();
            return Admission::Queued;
        }
        // The queue bound and the live-task bound gate new submissions, not
        // recorded ones: a task that already has a record was accepted, so a
        // full new-task queue never keeps it from a freed lease.
        let free = self.limits.max_running.saturating_sub(self.running());
        if free == 0 {
            let _ = self
                .registry
                .set_wait_reason(task_id, Some(WaitReason::ExecutionCapacity));
            return Admission::Queued;
        }
        let branch = branch_of(&record);
        let Ok(durable) = self.registry.execution_scope_cursor() else {
            return Admission::Queued;
        };
        let (admitted, _) = self.fair_order(
            durable.as_deref().or(state.last_branch.as_deref()),
            free,
            now_ms,
        );
        if !admitted.iter().any(|id| id == task_id) {
            let _ = self
                .registry
                .set_wait_reason(task_id, Some(WaitReason::ExecutionCapacity));
            return Admission::Queued;
        }
        // Commit the scheduling hint before the lease. A crash between these
        // writes can rotate a branch early, but can never duplicate execution.
        if self.registry.set_execution_scope_cursor(&branch).is_err()
            || self.registry.mark_running(task_id).is_err()
        {
            // Cancelled or closed between submission and this decision.
            return Admission::Queued;
        }
        // The branch that was served starts the next round at the back.
        state.last_branch = Some(branch);
        self.arbiter.announce();
        Admission::Started
    }

    /// Waits until some capacity-relevant fact changes.
    ///
    /// Returns `true` when the caller should re-check admission, `false` on
    /// timeout or cancellation. Waiting holds no lease and starts no work.
    pub fn wait_for_capacity(&self, cancel: Option<&CancelToken>, timeout: Duration) -> bool {
        self.arbiter.wait(cancel, timeout)
    }
}

/// The branch a task belongs to for fair scheduling: its parent, or itself for
/// a task that has no parent.
fn branch_of(record: &TaskRecord) -> String {
    record
        .parent_task_id
        .clone()
        .unwrap_or_else(|| record.id.clone())
}

#[cfg(test)]
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or_default()
}

/// Whether a record's own deadline has passed.
fn deadline_expired(record: &TaskRecord, now_ms: i64) -> bool {
    record
        .deadline_at_ms
        .is_some_and(|deadline| now_ms >= deadline)
}

/// Records why a task is waiting, so the reason survives a restart.
pub fn mark_queued(
    registry: &TaskRegistry,
    task_id: &str,
    reason: WaitReason,
) -> Option<TaskRecord> {
    registry.set_wait_reason(task_id, Some(reason))
}

/// Marks a task as no longer waiting: it holds a lease.
pub fn mark_started(registry: &TaskRegistry, task_id: &str) -> Option<TaskRecord> {
    registry.set_wait_reason(task_id, None)
}

/// Statuses that still occupy the scope.
pub fn occupies_scope(status: TaskStatus) -> bool {
    !matches!(
        status,
        TaskStatus::Stopped
            | TaskStatus::Completed
            | TaskStatus::Failed
            | TaskStatus::Blocked
            | TaskStatus::Cancelled
    )
}

#[cfg(test)]
