use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use deepanvil_core::config::{PermissionProfileNetworkAccess, RunConfig};
use deepanvil_core::task_types::TaskStatus;
use serde::Serialize;

use crate::lifecycle::TurnPermissionOverlay;
use crate::network_proxy::{
    RuntimeNetworkBlockDecision, RuntimeNetworkBlockReport, RuntimeNetworkBlockRequest,
    RuntimeNetworkPolicy, RuntimeNetworkProxy, runtime_network_permission_gate_channel,
};
use crate::shell_session::{
    RuntimeShellSessionManager, ShellSandboxMode, ShellSessionCommand, ShellSessionFinishError,
    ShellSessionHandle, ShellSessionOutput, ShellSessionTermination, ShellTerminalMode,
};
use crate::tasks::TaskRegistry;

const POLL_INTERVAL: Duration = Duration::from_millis(25);
const TERMINAL_COMMAND_CAPACITY: usize = 32;
const COMPLETION_QUEUE_CAPACITY: usize = 64;
const COMPLETION_OUTPUT_MAX_BYTES: usize = 8 * 1024;
const COMPLETED_SESSION_RETENTION: Duration = Duration::from_secs(10 * 60);
const MAX_COMPLETED_SESSIONS: usize = 256;
/// Command ends the supervisor, and then the thread actor, hold at most;
/// past it the oldest is dropped, as with the model's notifications.
pub(crate) const SHELL_TASK_END_CAPACITY: usize = 256;
/// The longest description a command's task gets, in characters.
const SHELL_TASK_DESCRIPTION_MAX_CHARS: usize = 120;

pub(crate) struct TerminalService {
    sender: SyncSender<TerminalCommand>,
    supervisor: Mutex<Option<thread::JoinHandle<()>>>,
}

struct TerminalServiceState {
    manager: RuntimeShellSessionManager,
    sessions: HashMap<String, TerminalSessionState>,
    completions: VecDeque<TerminalCompletion>,
    /// Where the ends of commands that outlived their calls go, for the
    /// thread's typed surface. Without one they are not reported.
    end_sink: Option<ShellTaskEndSink>,
}

struct TerminalSessionState {
    task_id: String,
    /// What the command's task shows of it; see `shell_task_description`.
    description: String,
    /// When the command started, in Unix milliseconds.
    started_at_ms: i64,
    cursor: usize,
    /// Absolute instant the managed process must not outlive.
    deadline: Option<(Instant, &'static str)>,
    /// The configured limit this deadline was derived from, for reporting.
    deadline_after: Option<Duration>,
    requested_terminal: ShellTerminalMode,
    effective_terminal: ShellTerminalMode,
    terminal: Option<TerminalState>,
    finish_error: Option<String>,
    background_notifiable: bool,
    completion_observed: bool,
    completion_queued: bool,
    /// Whether the command's end went to the end sink.
    end_reported: bool,
    completed_at: Option<Instant>,
    network_proxy: Option<RuntimeNetworkProxy>,
    network_block_receiver: Option<Receiver<RuntimeNetworkBlockRequest>>,
    pending_network_block: Option<RuntimeNetworkBlockRequest>,
}

#[derive(Clone, Copy)]
struct TerminalState {
    status: TaskStatus,
    termination: &'static str,
    exit_code: Option<i32>,
    /// Whether this terminal was produced by an execution deadline.
    deadline_reached: bool,
    deadline_source: Option<&'static str>,
}

enum TerminalCommand {
    Start {
        lifetime: crate::tasks::TaskLifetime,
        command: Box<ShellSessionCommand>,
        metadata_writable_directories: Vec<PathBuf>,
        network_proxy: Option<RuntimeNetworkProxy>,
        network_block_receiver: Option<Receiver<RuntimeNetworkBlockRequest>>,
        /// Absolute deadline armed when the process actually starts.
        deadline: Option<(Instant, &'static str)>,
        /// The configured limit this deadline was derived from.
        deadline_after: Option<Duration>,
        response: SyncSender<io::Result<ShellSessionHandle>>,
    },
    Write {
        session_id: String,
        chars: String,
        response: SyncSender<io::Result<()>>,
    },
    Poll {
        session_id: String,
        max_output_bytes: usize,
        output_offset: Option<usize>,
        observe_completion: bool,
        response: SyncSender<io::Result<TerminalServiceOutput>>,
    },
    MarkBackground {
        session_id: String,
    },
    ResolveTask {
        task_id: String,
        include_archive: bool,
        response: SyncSender<io::Result<String>>,
    },
    CloseInput {
        session_id: String,
        response: SyncSender<io::Result<()>>,
    },
    ResolveNetworkBlock {
        session_id: String,
        decision: RuntimeNetworkBlockDecision,
        response: SyncSender<io::Result<()>>,
    },
    StopTask {
        task_id: String,
        response: SyncSender<io::Result<bool>>,
    },
    ListBackground {
        response: SyncSender<io::Result<Vec<TerminalTaskSummary>>>,
    },
    StopForUser {
        task_id: String,
        response: SyncSender<io::Result<bool>>,
    },
    ObserveCompletions {
        task_ids: Vec<String>,
    },
    ReadCompletions {
        drain: bool,
        response: SyncSender<Vec<TerminalCompletion>>,
    },
    Shutdown {
        response: SyncSender<()>,
    },
}

pub(crate) struct TerminalExecRequest<'a> {
    /// Ownership of the started command. `Workspace` marks a service the user
    /// asked to keep running; it survives its starting task.
    pub(crate) lifetime: crate::tasks::TaskLifetime,
    pub(crate) command: &'a str,
    pub(crate) cwd: &'a Path,
    pub(crate) additional_roots: &'a [PathBuf],
    pub(crate) config: &'a RunConfig,
    pub(crate) permission_overlay: &'a TurnPermissionOverlay,
    pub(crate) terminal: ShellTerminalMode,
    /// Caller-requested execution deadline, measured from process start.
    ///
    /// This is the "how long may the process run" axis, separate from the
    /// yield time that only bounds how long a tool call waits before handing
    /// control back. `None` adds no limit of its own.
    pub(crate) execution_deadline: Option<ExecutionDeadline>,
    /// A `.git` the user allowed this one command to write; see
    /// `crate::git_write_command`.
    pub(crate) git_metadata_grant: Option<&'a Path>,
    #[cfg(test)]
    pub(crate) sandbox_override: Option<ShellSandboxMode>,
}

/// A wall-clock execution limit and where it came from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExecutionDeadline {
    pub(crate) after: Duration,
    pub(crate) source: &'static str,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct TerminalServiceOutput {
    pub(crate) session_id: String,
    pub(crate) task_id: String,
    pub(crate) status: &'static str,
    pub(crate) termination: &'static str,
    pub(crate) output: String,
    pub(crate) exit_code: Option<i32>,
    pub(crate) truncated: bool,
    pub(crate) omitted_prefix_bytes: usize,
    pub(crate) output_offset: usize,
    pub(crate) next_output_offset: usize,
    pub(crate) output_bytes_total: usize,
    pub(crate) eof: bool,
    pub(crate) requested_terminal: &'static str,
    pub(crate) effective_terminal: &'static str,
    /// Whether the effective deadline was reached.
    pub(crate) deadline_reached: bool,
    /// Why a deadline existed, so a caller timeout is distinguishable from an
    /// administrator cap.
    pub(crate) deadline_source: Option<&'static str>,
    /// Wall-clock milliseconds from process start to the effective deadline.
    pub(crate) effective_deadline_ms: Option<u64>,
    #[serde(skip)]
    pub(crate) network_block: Option<RuntimeNetworkBlockReport>,
}

/// A command that outlived its call, as the terminal UI lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TerminalTaskSummary {
    pub(crate) task_id: String,
    pub(crate) description: String,
    pub(crate) started_at_ms: i64,
    pub(crate) status: TaskStatus,
    pub(crate) exit_code: Option<i32>,
    pub(crate) timed_out: bool,
    pub(crate) output_bytes_total: usize,
}

/// One page of a command's output, read at a caller-owned offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TerminalPage {
    pub(crate) task_id: String,
    pub(crate) text: String,
    pub(crate) offset: usize,
    pub(crate) next_offset: usize,
    pub(crate) omitted_before: usize,
    pub(crate) eof: bool,
    pub(crate) status: TaskStatus,
    pub(crate) exit_code: Option<i32>,
    pub(crate) timed_out: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TerminalCompletion {
    pub(crate) session_id: String,
    pub(crate) task_id: String,
    pub(crate) status: &'static str,
    pub(crate) output: String,
    pub(crate) exit_code: Option<i32>,
    pub(crate) omitted_bytes: u64,
    first_retained_cursor: usize,
}

impl TerminalCompletion {
    pub(crate) fn model_notification(&self) -> String {
        let exit_code = self
            .exit_code
            .map(|code| code.to_string())
            .unwrap_or_else(|| "unknown".to_string());
        let output = if self.output.trim().is_empty() {
            "(no output)"
        } else {
            self.output.trim_end()
        };
        let omitted = if self.first_retained_cursor > 0 {
            format!(
                "\n[{} earlier bytes not shown; {} of them are no longer kept. Read the rest with task_read_output using task_id {} and cursor {}]",
                self.omitted_bytes,
                self.first_retained_cursor,
                self.task_id,
                self.first_retained_cursor
            )
        } else if self.omitted_bytes > 0 {
            format!(
                "\n[{} earlier bytes not shown; read them with task_read_output using task_id {} and cursor 0]",
                self.omitted_bytes, self.task_id
            )
        } else {
            String::new()
        };
        format!(
            "<task-notification>Terminal session {} (task {}) finished with status {} and exit code {}.\n{}{}{}</task-notification>",
            self.session_id,
            self.task_id,
            self.status,
            exit_code,
            output,
            omitted,
            if self.status == "completed" {
                ""
            } else {
                "\nInspect the output before continuing."
            },
        )
    }
}

/// How a command that outlived its call ended, as the supervisor recorded
/// it. The thread actor publishes it on the typed surface as the command's
/// task.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ShellTaskEnd {
    pub(crate) task_id: String,
    pub(crate) description: String,
    pub(crate) started_at_ms: i64,
    pub(crate) ended_at_ms: i64,
    pub(crate) status: TaskStatus,
    pub(crate) exit_code: Option<i32>,
    /// Whether its execution deadline stopped the command.
    pub(crate) deadline_reached: bool,
}

/// Where a terminal supervisor leaves the ends of commands that outlived
/// their calls, for the thread actor to publish. Leaving one never waits:
/// the actor may itself be waiting on a tool call that waits on the
/// supervisor. The thread keeps one in its extensions; each terminal
/// service of the thread gets a clone.
#[derive(Clone)]
pub(crate) struct ShellTaskEndSink {
    ends: Arc<Mutex<VecDeque<ShellTaskEnd>>>,
    wake: tokio::sync::mpsc::Sender<()>,
}

/// The thread actor's side of a [`ShellTaskEndSink`].
pub(crate) struct ShellTaskEndInbox {
    ends: Arc<Mutex<VecDeque<ShellTaskEnd>>>,
    wake: tokio::sync::mpsc::Receiver<()>,
}

impl ShellTaskEndSink {
    pub(crate) fn channel() -> (Self, ShellTaskEndInbox) {
        let ends = Arc::new(Mutex::new(VecDeque::new()));
        // One pending wake covers any number of ends: the actor takes them
        // all after each wake.
        let (wake_tx, wake_rx) = tokio::sync::mpsc::channel(1);
        (
            Self {
                ends: Arc::clone(&ends),
                wake: wake_tx,
            },
            ShellTaskEndInbox {
                ends,
                wake: wake_rx,
            },
        )
    }

    fn leave(&self, end: ShellTaskEnd) {
        {
            let mut ends = self.ends.lock().unwrap_or_else(PoisonError::into_inner);
            if ends.len() >= SHELL_TASK_END_CAPACITY {
                ends.pop_front();
            }
            ends.push_back(end);
        }
        let _ = self.wake.try_send(());
    }
}

impl ShellTaskEndInbox {
    /// Waits until an end is left; `None` once no sink is left to leave one.
    pub(crate) async fn wake(&mut self) -> Option<()> {
        self.wake.recv().await
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.wake.is_closed()
    }

    /// The ends left so far, oldest first. Take them after the wake, so an
    /// end left meanwhile wakes the actor again instead of waiting unseen.
    pub(crate) fn take(&self) -> Vec<ShellTaskEnd> {
        self.ends
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
            .collect()
    }
}

impl TerminalService {
    #[cfg(test)]
    pub(crate) fn new(task_registry: TaskRegistry) -> Self {
        Self::with_end_sink(task_registry, None)
    }

    /// A terminal service whose supervisor leaves the ends of commands that
    /// outlive their calls in `end_sink`.
    pub(crate) fn with_end_sink(
        task_registry: TaskRegistry,
        end_sink: Option<ShellTaskEndSink>,
    ) -> Self {
        let (sender, receiver) = mpsc::sync_channel(TERMINAL_COMMAND_CAPACITY);
        let supervisor = thread::Builder::new()
            .name("deepanvil-terminal-supervisor".to_string())
            .spawn(move || {
                run_terminal_supervisor(
                    TerminalServiceState::new(task_registry, end_sink),
                    receiver,
                )
            })
            .expect("terminal supervisor thread must start");
        Self {
            sender,
            supervisor: Mutex::new(Some(supervisor)),
        }
    }

    #[cfg(test)]
    pub(crate) fn exec(
        &self,
        request: TerminalExecRequest<'_>,
        yield_time: Duration,
        max_output_bytes: usize,
        should_cancel: impl Fn() -> bool,
        on_output: &mut dyn FnMut(&str),
    ) -> io::Result<TerminalServiceOutput> {
        self.exec_with_start_hook(
            request,
            yield_time,
            max_output_bytes,
            None,
            should_cancel,
            on_output,
        )
    }

    /// Starts one command, reports its task ID, and observes it for at most
    /// `yield_time`. `on_output` receives output incrementally.
    pub(crate) fn exec_with_start_hook(
        &self,
        request: TerminalExecRequest<'_>,
        yield_time: Duration,
        max_output_bytes: usize,
        on_task_started: Option<&(dyn Fn(&str) + Send + Sync)>,
        should_cancel: impl Fn() -> bool,
        on_output: &mut dyn FnMut(&str),
    ) -> io::Result<TerminalServiceOutput> {
        let requested_deadline = request.execution_deadline;
        let request_lifetime = request.lifetime;
        let (command, metadata_writable_directories, network_proxy, network_block_receiver) =
            prepare_shell_command(request)?;
        let deadline =
            requested_deadline.map(|deadline| (Instant::now() + deadline.after, deadline.source));
        let deadline_after = requested_deadline.map(|deadline| deadline.after);
        let (response, receiver) = mpsc::sync_channel(1);
        self.send(TerminalCommand::Start {
            lifetime: request_lifetime,
            command: Box::new(command),
            metadata_writable_directories,
            network_proxy,
            network_block_receiver,
            deadline,
            deadline_after,
            response,
        })?;
        let handle = receive_response(receiver, "terminal start")??;
        if let Some(on_task_started) = on_task_started {
            on_task_started(&handle.task_id);
        }
        let output = self.poll_until_with_output(
            &handle.id,
            yield_time,
            max_output_bytes,
            false,
            should_cancel,
            on_output,
        )?;
        self.mark_background_if_still_running(&handle.id, &output);
        Ok(output)
    }

    /// A command still running when its call yields, and not waiting on a
    /// network decision, goes on in the background: how it ends is reported
    /// when it does.
    fn mark_background_if_still_running(&self, session_id: &str, output: &TerminalServiceOutput) {
        if output.status == "running" && output.network_block.is_none() {
            let _ = self.send(TerminalCommand::MarkBackground {
                session_id: session_id.to_string(),
            });
        }
    }

    /// Resolves a model-facing `task_id` to its terminal session id.
    ///
    /// The model addresses work by `task_id` only; `session_id` stays an
    /// internal detail so callers never translate between two ids.
    fn session_id_for_task(&self, task_id: &str, include_archive: bool) -> io::Result<String> {
        // Only the supervisor owns the session map, so the lookup always goes
        // through it rather than through a second, possibly stale copy. A
        // read may also resolve completed tasks in the session archive.
        let (response, receiver) = mpsc::sync_channel(1);
        self.send(TerminalCommand::ResolveTask {
            task_id: task_id.to_string(),
            include_archive,
            response,
        })?;
        receive_response(receiver, "terminal resolve")?
    }

    /// Reads the task's output from its own advancing cursor.
    pub(crate) fn read_output(
        &self,
        task_id: &str,
        max_output_bytes: usize,
    ) -> io::Result<Option<TerminalServiceOutput>> {
        self.read_output_at_or_cursor(task_id, None, max_output_bytes)
    }

    /// Reads one idempotent page at an absolute byte offset.
    ///
    /// The offset is caller-owned: it does not advance the task cursor, so
    /// repeated reads return the same bytes and concurrent readers never
    /// consume each other's output. An offset past the retained end is an
    /// explicit error instead of a silent restart from zero.
    pub(crate) fn read_output_at(
        &self,
        task_id: &str,
        cursor: usize,
        max_output_bytes: usize,
    ) -> io::Result<Option<TerminalServiceOutput>> {
        self.read_output_at_or_cursor(task_id, Some(cursor), max_output_bytes)
    }

    /// Samples a task for a wait. The wait acknowledges completions when it
    /// returns them to the model.
    pub(crate) fn peek_output_for_wait(
        &self,
        task_id: &str,
        max_output_bytes: usize,
    ) -> io::Result<Option<TerminalServiceOutput>> {
        self.read_output_at_or_cursor(task_id, Some(0), max_output_bytes)
    }

    pub(crate) fn observe_completions(&self, task_ids: Vec<String>) {
        if !task_ids.is_empty() {
            let _ = self.send(TerminalCommand::ObserveCompletions { task_ids });
        }
    }

    fn read_output_at_or_cursor(
        &self,
        task_id: &str,
        cursor: Option<usize>,
        max_output_bytes: usize,
    ) -> io::Result<Option<TerminalServiceOutput>> {
        let session_id = match self.session_id_for_task(task_id, true) {
            Ok(session_id) => session_id,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let (response, receiver) = mpsc::sync_channel(1);
        self.send(TerminalCommand::Poll {
            session_id,
            max_output_bytes,
            output_offset: cursor,
            observe_completion: false,
            response,
        })?;
        Ok(Some(receive_response(receiver, "terminal read")??))
    }

    /// Writes to a task's stdin, optionally closing it, and observes output.
    pub(crate) fn send_input(
        &self,
        task_id: &str,
        chars: &str,
        eof: bool,
        yield_time: Duration,
        max_output_bytes: usize,
        should_cancel: impl Fn() -> bool,
    ) -> io::Result<Option<TerminalServiceOutput>> {
        let session_id = match self.session_id_for_task(task_id, false) {
            Ok(session_id) => session_id,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if !chars.is_empty() {
            let (response, receiver) = mpsc::sync_channel(1);
            self.send(TerminalCommand::Write {
                session_id: session_id.clone(),
                chars: chars.to_string(),
                response,
            })?;
            receive_response(receiver, "terminal write")??;
        }
        if eof {
            let (response, receiver) = mpsc::sync_channel(1);
            self.send(TerminalCommand::CloseInput {
                session_id: session_id.clone(),
                response,
            })?;
            // A terminal without a stdin pipe cannot be closed; that must not
            // fail the write that already succeeded.
            let _ = receive_response(receiver, "terminal close input");
        }
        self.poll_until(
            &session_id,
            yield_time,
            max_output_bytes,
            true,
            should_cancel,
        )
        .map(Some)
    }

    pub(crate) fn stop_task(&self, task_id: &str) -> io::Result<bool> {
        let (response, receiver) = mpsc::sync_channel(1);
        self.send(TerminalCommand::StopTask {
            task_id: task_id.to_string(),
            response,
        })?;
        receive_response(receiver, "terminal stop")?
    }

    /// Stops a command for the user, from the terminal UI. Unlike the
    /// model's own stop, the model is told the command stopped, and a command
    /// that had already ended keeps the notice of its end.
    pub(crate) fn stop_for_user(&self, task_id: &str) -> io::Result<bool> {
        let (response, receiver) = mpsc::sync_channel(1);
        self.send(TerminalCommand::StopForUser {
            task_id: task_id.to_string(),
            response,
        })?;
        receive_response(receiver, "terminal stop")?
    }

    /// The commands that outlived their call, running or ended, while the
    /// service keeps them.
    pub(crate) fn background_tasks(&self) -> io::Result<Vec<TerminalTaskSummary>> {
        let (response, receiver) = mpsc::sync_channel(1);
        self.send(TerminalCommand::ListBackground { response })?;
        receive_response(receiver, "terminal list")?
    }

    /// One idempotent page of a task's output; `None` when the task is unknown
    /// or no longer kept.
    pub(crate) fn read_page(
        &self,
        task_id: &str,
        offset: usize,
        max_output_bytes: usize,
    ) -> io::Result<Option<TerminalPage>> {
        Ok(self
            .read_output_at(task_id, offset, max_output_bytes)?
            .map(|output| TerminalPage {
                timed_out: output.deadline_reached || output.termination == "timed_out",
                status: task_status_from_label(output.status),
                exit_code: output.exit_code,
                task_id: output.task_id,
                text: output.output,
                offset: output.output_offset,
                next_offset: output.next_output_offset,
                omitted_before: output.omitted_prefix_bytes,
                eof: output.eof,
            }))
    }

    pub(crate) fn resolve_network_permission(
        &self,
        session_id: &str,
        decision: RuntimeNetworkBlockDecision,
    ) -> io::Result<()> {
        let (response, receiver) = mpsc::sync_channel(1);
        self.send(TerminalCommand::ResolveNetworkBlock {
            session_id: session_id.to_string(),
            decision,
            response,
        })?;
        receive_response(receiver, "terminal network permission")?
    }

    /// Goes on observing a command `exec` returned on for a network
    /// decision, for at most `yield_time`, as `exec` would have.
    pub(crate) fn continue_session(
        &self,
        session_id: &str,
        yield_time: Duration,
        max_output_bytes: usize,
        should_cancel: impl Fn() -> bool,
        on_output: &mut dyn FnMut(&str),
    ) -> io::Result<TerminalServiceOutput> {
        let output = self.poll_until_with_output(
            session_id,
            yield_time,
            max_output_bytes,
            false,
            should_cancel,
            on_output,
        )?;
        self.mark_background_if_still_running(session_id, &output);
        Ok(output)
    }

    pub(crate) fn pending_completions(&self) -> Vec<TerminalCompletion> {
        self.read_completions(false)
    }

    #[cfg(test)]
    pub(crate) fn drain_completions(&self) -> Vec<TerminalCompletion> {
        self.read_completions(true)
    }

    fn read_completions(&self, drain: bool) -> Vec<TerminalCompletion> {
        let (response, receiver) = mpsc::sync_channel(1);
        if self
            .send(TerminalCommand::ReadCompletions { drain, response })
            .is_err()
        {
            return Vec::new();
        }
        receiver.recv().unwrap_or_default()
    }

    fn poll_until(
        &self,
        session_id: &str,
        yield_time: Duration,
        max_output_bytes: usize,
        return_on_output: bool,
        should_cancel: impl Fn() -> bool,
    ) -> io::Result<TerminalServiceOutput> {
        self.poll_until_with_output(
            session_id,
            yield_time,
            max_output_bytes,
            return_on_output,
            should_cancel,
            &mut |_chunk: &str| {},
        )
    }

    fn poll_until_with_output(
        &self,
        session_id: &str,
        yield_time: Duration,
        max_output_bytes: usize,
        return_on_output: bool,
        should_cancel: impl Fn() -> bool,
        on_output: &mut dyn FnMut(&str),
    ) -> io::Result<TerminalServiceOutput> {
        let deadline = Instant::now()
            .checked_add(yield_time)
            .unwrap_or_else(Instant::now);
        let mut aggregate: Option<TerminalServiceOutput> = None;
        let mut remaining_output_bytes = max_output_bytes.max(1);
        loop {
            let output = self.poll_once(session_id, remaining_output_bytes, None)?;
            let observed_output = output.output.len();
            let status = output.status;
            let network_blocked = output.network_block.is_some();
            if observed_output > 0 {
                on_output(&output.output);
            }
            merge_terminal_output(&mut aggregate, output);
            remaining_output_bytes = remaining_output_bytes.saturating_sub(observed_output);
            if status != "running" {
                return Ok(aggregate.expect("terminal poll always produces output metadata"));
            }
            if should_cancel() {
                let task_id = aggregate
                    .as_ref()
                    .expect("terminal poll always produces output metadata")
                    .task_id
                    .clone();
                let _ = self.stop_task(&task_id)?;
                let terminal = self.poll_once(session_id, remaining_output_bytes.max(1), None)?;
                merge_terminal_output(&mut aggregate, terminal);
                if let Some(output) = aggregate.as_mut() {
                    output.network_block = None;
                }
                return Ok(aggregate.expect("terminal cancellation produces output metadata"));
            }
            if network_blocked
                || (return_on_output
                    && aggregate
                        .as_ref()
                        .is_some_and(|output| !output.output.is_empty()))
                || remaining_output_bytes == 0
                || Instant::now() >= deadline
            {
                return Ok(aggregate.expect("terminal poll always produces output metadata"));
            }
            std::thread::sleep(
                POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
            );
        }
    }

    fn poll_once(
        &self,
        session_id: &str,
        max_output_bytes: usize,
        output_offset: Option<usize>,
    ) -> io::Result<TerminalServiceOutput> {
        let (response, receiver) = mpsc::sync_channel(1);
        self.send(TerminalCommand::Poll {
            session_id: session_id.to_string(),
            max_output_bytes,
            output_offset,
            observe_completion: true,
            response,
        })?;
        receive_response(receiver, "terminal poll")?
    }

    fn send(&self, command: TerminalCommand) -> io::Result<()> {
        self.sender
            .send(command)
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "terminal supervisor stopped"))
    }
}

impl Drop for TerminalService {
    fn drop(&mut self) {
        let (response, receiver) = mpsc::sync_channel(1);
        let _ = self.sender.send(TerminalCommand::Shutdown { response });
        let _ = receiver.recv_timeout(Duration::from_secs(2));
        if let Some(supervisor) = self
            .supervisor
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = supervisor.join();
        }
    }
}

fn receive_response<T>(receiver: Receiver<T>, operation: &str) -> io::Result<T> {
    receiver.recv().map_err(|_| {
        io::Error::new(
            io::ErrorKind::BrokenPipe,
            format!("{operation} response channel closed"),
        )
    })
}

fn run_terminal_supervisor(mut state: TerminalServiceState, receiver: Receiver<TerminalCommand>) {
    loop {
        match receiver.recv_timeout(POLL_INTERVAL) {
            Ok(TerminalCommand::Start {
                lifetime,
                command,
                metadata_writable_directories,
                network_proxy,
                network_block_receiver,
                deadline,
                deadline_after,
                response,
            }) => {
                let description = shell_task_description(&command.description);
                let result = state.manager.spawn_with_metadata_roots_and_lifetime(
                    *command,
