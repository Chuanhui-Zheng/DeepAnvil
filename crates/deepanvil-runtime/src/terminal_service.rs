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
                    metadata_writable_directories,
                    lifetime,
                );
                if let Ok(handle) = &result {
                    if lifetime == crate::tasks::TaskLifetime::Workspace
                        && !state.manager.mark_task_lifetime(&handle.task_id, lifetime)
                    {
                        // Ownership must be recorded before the caller is told
                        // the service started; otherwise a later cancel could
                        // sweep a service the user asked to keep running.
                        let _ = state.manager.kill_preserving_output(&handle.id);
                        let _ = response.send(Err(io::Error::other(
                            "failed to record workspace ownership for the started service",
                        )));
                        continue;
                    }
                    let mut session = TerminalSessionState::from_handle(
                        handle,
                        description,
                        network_proxy,
                        network_block_receiver,
                    );
                    session.deadline = deadline;
                    session.deadline_after = deadline_after;
                    state.sessions.insert(handle.id.clone(), session);
                }
                let _ = response.send(result);
            }
            Ok(TerminalCommand::Write {
                session_id,
                chars,
                response,
            }) => {
                let result = state.write(&session_id, &chars);
                let _ = response.send(result);
            }
            Ok(TerminalCommand::Poll {
                session_id,
                max_output_bytes,
                output_offset,
                observe_completion,
                response,
            }) => {
                let result = state.poll(
                    &session_id,
                    max_output_bytes,
                    output_offset,
                    observe_completion,
                );
                let _ = response.send(result);
            }
            Ok(TerminalCommand::MarkBackground { session_id }) => {
                state.mark_background(&session_id);
            }
            Ok(TerminalCommand::ResolveTask {
                task_id,
                include_archive,
                response,
            }) => {
                let live = state
                    .sessions
                    .iter()
                    .find(|(_, session)| session.task_id == task_id)
                    .map(|(session_id, _)| session_id.clone());
                let resolved = match live {
                    Some(session_id) => Ok(session_id),
                    None if include_archive => {
                        state.manager.output_store().archived_shell_id(&task_id)
                    }
                    None => Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("unknown terminal task: {task_id}"),
                    )),
                };
                let _ = response.send(resolved);
            }
            Ok(TerminalCommand::CloseInput {
                session_id,
                response,
            }) => {
                let result = state.close_input(&session_id);
                let _ = response.send(result);
            }
            Ok(TerminalCommand::ResolveNetworkBlock {
                session_id,
                decision,
                response,
            }) => {
                let result = state.resolve_network_permission(&session_id, decision);
                let _ = response.send(result);
            }
            Ok(TerminalCommand::StopTask { task_id, response }) => {
                let result = state.stop_task(&task_id);
                let _ = response.send(result);
            }
            Ok(TerminalCommand::ListBackground { response }) => {
                let _ = response.send(state.background_tasks());
            }
            Ok(TerminalCommand::StopForUser { task_id, response }) => {
                let _ = response.send(state.stop_for_user(&task_id));
            }
            Ok(TerminalCommand::ObserveCompletions { task_ids }) => {
                for session in state.sessions.values_mut() {
                    if task_ids.contains(&session.task_id) {
                        session.completion_observed = true;
                    }
                }
                state
                    .completions
                    .retain(|completion| !task_ids.contains(&completion.task_id));
            }
            Ok(TerminalCommand::ReadCompletions { drain, response }) => {
                let _ = state.enforce_deadlines();
                let _ = state.reap();
                let completions = if drain {
                    state.completions.drain(..).collect()
                } else {
                    state.completions.iter().cloned().collect()
                };
                let _ = response.send(completions);
            }
            Ok(TerminalCommand::Shutdown { response }) => {
                state.deny_pending_network_requests();
                state.manager.terminate_task_owned();
                let _ = response.send(());
                break;
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                state.deny_pending_network_requests();
                state.manager.terminate_task_owned();
                break;
            }
        }
        let _ = state.enforce_deadlines();
        let _ = state.reap();
        state.cleanup_completed();
    }
}

impl TerminalServiceState {
    fn new(task_registry: TaskRegistry, end_sink: Option<ShellTaskEndSink>) -> Self {
        Self {
            manager: RuntimeShellSessionManager::new(task_registry),
            sessions: HashMap::new(),
            completions: VecDeque::new(),
            end_sink,
        }
    }

    fn write(&mut self, session_id: &str, chars: &str) -> io::Result<()> {
        let session = self.sessions.get(session_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown terminal session: {session_id}"),
            )
        })?;
        if session.terminal.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("terminal session has already completed: {session_id}"),
            ));
        }
        self.manager.write_stdin(session_id, chars)
    }

    fn poll(
        &mut self,
        session_id: &str,
        max_output_bytes: usize,
        output_offset: Option<usize>,
        observe_completion: bool,
    ) -> io::Result<TerminalServiceOutput> {
        self.reap()?;
        if let Some(error) = self
            .sessions
            .get(session_id)
            .and_then(|session| session.finish_error.clone())
        {
            self.observe_completion(session_id);
            return Err(io::Error::other(error));
        }
        let (task_id, cursor, requested_terminal, effective_terminal, terminal) =
            if let Some(session) = self.sessions.get(session_id) {
                (
                    session.task_id.clone(),
                    session.cursor,
                    session.requested_terminal,
                    session.effective_terminal,
                    session.terminal,
                )
            } else {
                let archived = self.manager.output_store().archived_shell(session_id)?;
                let terminal = TerminalState::from_archive(&archived)?;
                (
                    archived.task_id,
                    archived.cursor,
                    if archived.requested_pty {
                        ShellTerminalMode::pty(None, None)
                    } else {
                        ShellTerminalMode::pipe()
                    },
                    if archived.effective_pty {
                        ShellTerminalMode::pty(None, None)
                    } else {
                        ShellTerminalMode::pipe()
                    },
                    Some(terminal),
                )
            };
        let cursor = output_offset.unwrap_or(cursor);
        let output =
            self.manager
                .output_store()
                .read_delta(&task_id, cursor, max_output_bytes.max(1))?;
        let terminal = terminal.unwrap_or_else(TerminalState::running);
        if output_offset.is_none() {
            if output.next_offset != cursor {
                self.manager
                    .output_store()
                    .set_cursor(session_id, output.next_offset)?;
            }
            if let Some(session) = self.sessions.get_mut(session_id) {
                session.cursor = output.next_offset;
            }
            if observe_completion && terminal.status != TaskStatus::Running {
                self.observe_completion(session_id);
            }
            // A session that reached EOF stays addressable until the retention
            // window expires. Dropping it here made a finished command
            // unreadable by its task_id: the model could see the completion
            // notification but could not page the output it referred to.
            let _ = &task_id;
        }
        // A deadline stop is recorded on the session's terminal state, but the
        // command may have been observed terminal before that stamp existed
        // (the supervisor's next maintenance tick). The session's own deadline
        // is the tiebreaker: a command recorded terminal at or after its
        // deadline was ended by it, and one recorded before it ended on its
        // own, however late it is read.
        let deadline_expired = self
            .sessions
            .get(session_id)
            .and_then(|session| session.deadline.zip(session.completed_at))
            .is_some_and(|((deadline, _source), completed_at)| completed_at >= deadline);
        let deadline_reached = terminal.deadline_reached
            || (deadline_expired && terminal.status != TaskStatus::Running);
        let deadline_source = terminal.deadline_source.or_else(|| {
            self.sessions
                .get(session_id)
                .and_then(|session| session.deadline)
                .map(|(_deadline, source)| source)
        });
        let network_block = self.sessions.get_mut(session_id).and_then(|session| {
            if session.pending_network_block.is_none() {
                session.pending_network_block = session
                    .network_block_receiver
                    .as_ref()
                    .and_then(|receiver| receiver.try_recv().ok());
            }
            session
                .pending_network_block
                .as_ref()
                .map(|request| request.report.clone())
        });
        Ok(TerminalServiceOutput {
            session_id: session_id.to_string(),
            task_id,
            status: if terminal.termination == "interrupted" {
                "interrupted"
            } else {
                task_status_label(terminal.status)
            },
            termination: if deadline_reached {
                "timed_out"
            } else {
                terminal.termination
            },
            output: output.combined,
            exit_code: terminal.exit_code,
            truncated: output.omitted_prefix_bytes > 0 || output.next_offset < output.bytes_total,
            omitted_prefix_bytes: output.omitted_prefix_bytes,
            output_offset: cursor,
            next_output_offset: output.next_offset,
            output_bytes_total: output.bytes_total,
            eof: terminal.status != TaskStatus::Running && output.next_offset >= output.bytes_total,
            requested_terminal: requested_terminal.as_str(),
            effective_terminal: effective_terminal.as_str(),
            deadline_reached,
            deadline_source,
            effective_deadline_ms: self
                .sessions
                .get(session_id)
                .and_then(|session| session.deadline_after)
                .map(|after| after.as_millis() as u64),
            network_block,
        })
    }

    /// Terminates every managed process whose caller deadline has expired.
    ///
    /// A deadline limits execution, not waiting: the process tree is stopped
    /// and recorded as timed out, with partial output preserved.
    fn enforce_deadlines(&mut self) -> io::Result<()> {
        let now = Instant::now();
        let expired = self
            .sessions
            .iter()
            .filter(|(_, session)| {
                session.terminal.is_none()
                    && session
                        .deadline
                        .is_some_and(|(deadline, _source)| now >= deadline)
            })
            .map(|(session_id, _)| session_id.clone())
            .collect::<Vec<_>>();
        for session_id in expired {
            let source = self
                .sessions
                .get(&session_id)
                .and_then(|session| session.deadline)
                .map(|(_deadline, source)| source);
            let mut output = match self.manager.stop_for_deadline(&session_id) {
                Ok(output) => output,
                Err(error) => {
                    if !self.record_finish_failure(&error, source) {
                        return Err(error);
                    }
                    continue;
                }
            };
            output.status = TaskStatus::Failed;
            // Stamp the terminal before it is recorded: the recorded state is
            // what every later poll reports, and the first response the caller
            // sees must already name the deadline that stopped the command.
            self.record_terminal_with_deadline(&output, source);
        }
        Ok(())
    }

    fn close_input(&mut self, session_id: &str) -> io::Result<()> {
        let session = self.sessions.get(session_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown terminal session: {session_id}"),
            )
        })?;
        if session.terminal.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("terminal session has already completed: {session_id}"),
            ));
        }
        self.manager.close_stdin(session_id)
    }

    fn resolve_network_permission(
        &mut self,
        session_id: &str,
        decision: RuntimeNetworkBlockDecision,
    ) -> io::Result<()> {
        let session = self.sessions.get_mut(session_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown terminal session: {session_id}"),
            )
        })?;
        if session.terminal.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("terminal session has already completed: {session_id}"),
            ));
        }
        let request = session.pending_network_block.take().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("terminal session has no pending network permission: {session_id}"),
            )
        })?;
        request.resolve(decision)
    }

    fn deny_pending_network_requests(&mut self) {
        for session in self.sessions.values_mut() {
            if let Some(request) = session.pending_network_block.take() {
                let _ = request.resolve(RuntimeNetworkBlockDecision::Deny);
            }
        }
    }

    fn background_tasks(&mut self) -> io::Result<Vec<TerminalTaskSummary>> {
        self.reap()?;
        let mut tasks = Vec::new();
        for session in self
            .sessions
            .values()
            .filter(|session| session.background_notifiable)
        {
            let terminal = session.terminal.unwrap_or_else(TerminalState::running);
            // As in `poll`: a command recorded terminal at or after its own
            // deadline was ended by it.
            let deadline_expired = session
                .deadline
                .zip(session.completed_at)
                .is_some_and(|((deadline, _source), completed_at)| completed_at >= deadline);
            tasks.push(TerminalTaskSummary {
                task_id: session.task_id.clone(),
                description: session.description.clone(),
                started_at_ms: session.started_at_ms,
                status: terminal.status,
                exit_code: terminal.exit_code,
                timed_out: terminal.status != TaskStatus::Running
                    && (terminal.deadline_reached
                        || terminal.termination == "timed_out"
                        || deadline_expired),
                // A command whose output can't be read is still listed; reading
                // its output reports the error.
                output_bytes_total: self
                    .manager
                    .output_store()
                    .tail(&session.task_id, 0)
                    .map_or(0, |read| read.bytes_total),
            });
        }
        tasks.sort_by(|left, right| {
            (left.started_at_ms, &left.task_id).cmp(&(right.started_at_ms, &right.task_id))
        });
        Ok(tasks)
    }

    /// The user's stop: the end is recorded like any other, so the model's
    /// notice is queued, and nothing already queued is withdrawn.
    fn stop_for_user(&mut self, task_id: &str) -> io::Result<bool> {
        let session = self.sessions.iter().find_map(|(session_id, session)| {
            (session.task_id == task_id).then(|| (session_id.clone(), session.terminal.is_some()))
        });
        let Some((session_id, already_ended)) = session else {
            return Ok(false);
        };
        if already_ended {
            return Ok(false);
        }
        let output = match self.manager.kill_preserving_output(&session_id) {
            Ok(output) => output,
            Err(error) => {
                self.record_finish_failure(&error, None);
                return Err(error);
            }
        };
        self.record_terminal(&output);
        Ok(true)
    }

    fn stop_task(&mut self, task_id: &str) -> io::Result<bool> {
        let session = self.sessions.iter().find_map(|(session_id, session)| {
            (session.task_id == task_id).then(|| (session_id.clone(), session.terminal.is_some()))
        });
        let Some((session_id, already_ended)) = session else {
            return Ok(false);
        };
        if already_ended {
            self.observe_completion(&session_id);
            return Ok(false);
        }
        let output = match self.manager.kill_preserving_output(&session_id) {
            Ok(output) => output,
            Err(error) => {
                if self.record_finish_failure(&error, None) {
                    self.observe_completion(&session_id);
                }
                return Err(error);
            }
        };
        self.observe_completion(&session_id);
        self.record_terminal(&output);
        Ok(true)
    }

    fn reap(&mut self) -> io::Result<()> {
        let stopped = self.manager.reap_requested_stops_preserving_output();
        let (completed, mut poll_error) = match self.manager.reap_completed_preserving_output() {
            Ok(completed) => (completed, None),
            Err(error) => (Vec::new(), Some(error)),
        };
        let mut outputs = Vec::new();
        for result in stopped.into_iter().chain(completed) {
            match result {
                Ok(output) => outputs.push(output),
                Err(error) => {
                    if !self.record_finish_failure(&error, None) {
                        poll_error.get_or_insert(error);
                    }
                }
            }
        }
        let reaped_at = Instant::now();
        outputs.sort_by(|left, right| {
            (left.exited_at.unwrap_or(reaped_at), &left.task_id)
                .cmp(&(right.exited_at.unwrap_or(reaped_at), &right.task_id))
        });
        for output in outputs {
            self.record_terminal(&output);
        }
        poll_error.map_or(Ok(()), Err)
    }

    fn record_finish_failure(
        &mut self,
        error: &io::Error,
        deadline_source: Option<&'static str>,
    ) -> bool {
        let Some(failure) = ShellSessionFinishError::from_io(error) else {
            return false;
        };
        if let Some(session) = self.sessions.get_mut(&failure.session_id) {
            session.finish_error = Some(error.to_string());
            let terminal = TerminalState {
                exit_code: None,
                status: TaskStatus::Failed,
                termination: "finish_failed",
                deadline_reached: deadline_source.is_some(),
                deadline_source,
            };
            self.record_terminal_state(&failure.session_id, terminal, Instant::now());
        }
        true
    }

    fn mark_background(&mut self, session_id: &str) {
        if let Some(session) = self.sessions.get_mut(session_id) {
            session.background_notifiable = true;
        }
        self.queue_completion(session_id);
        self.report_end(session_id);
    }

    fn record_terminal(&mut self, output: &ShellSessionOutput) {
        self.record_terminal_with_deadline(output, None);
    }

    fn record_terminal_with_deadline(
        &mut self,
        output: &ShellSessionOutput,
        deadline_source: Option<&'static str>,
    ) {
        let mut terminal = TerminalState::from_output(output);
        if let Some(source) = deadline_source {
            terminal.deadline_reached = true;
            terminal.deadline_source = Some(source);
        }
        self.record_terminal_state(
            &output.id,
            terminal,
            output.exited_at.unwrap_or_else(Instant::now),
        );
    }

    fn record_terminal_state(
        &mut self,
        session_id: &str,
        terminal: TerminalState,
        exited_at: Instant,
    ) {
        if let Some(session) = self.sessions.get_mut(session_id)
            && session.terminal.is_none()
        {
            session.terminal = Some(terminal);
            session.completed_at = Some(exited_at);
            if let Some(request) = session.pending_network_block.take() {
                let _ = request.resolve(RuntimeNetworkBlockDecision::Deny);
            }
            session.network_block_receiver.take();
            session.network_proxy.take();
        }
        self.queue_completion(session_id);
        self.report_end(session_id);
    }

    /// Leaves the end of a command that outlived its call in the end sink,
    /// once. A command can end before its call marks it background, so this
    /// runs at both. Unlike the model's notification it does not wait on
    /// whether anyone read the end: the typed surface keeps it for good.
    fn report_end(&mut self, session_id: &str) {
        let Some(end_sink) = self.end_sink.as_ref() else {
            return;
        };
        let Some(session) = self.sessions.get_mut(session_id) else {
            return;
        };
        let Some(terminal) = session.terminal else {
            return;
        };
        if !session.background_notifiable || session.end_reported {
            return;
        }
        session.end_reported = true;
        // The end may have been recorded a moment before the call yielded.
        let ended_ago = session
            .completed_at
            .map_or(Duration::ZERO, |at| at.elapsed());
        end_sink.leave(ShellTaskEnd {
            task_id: session.task_id.clone(),
            description: session.description.clone(),
            started_at_ms: session.started_at_ms,
            ended_at_ms: unix_now_ms()
                .saturating_sub(i64::try_from(ended_ago.as_millis()).unwrap_or(i64::MAX)),
            status: terminal.status,
            exit_code: terminal.exit_code,
            deadline_reached: terminal.deadline_reached,
        });
    }

    fn queue_completion(&mut self, session_id: &str) {
        let Some(session) = self.sessions.get(session_id) else {
            return;
        };
        let Some(terminal) = session.terminal else {
            return;
        };
        if !session.background_notifiable
            || session.completion_observed
            || session.completion_queued
        {
            return;
        }
        let task_id = session.task_id.clone();
        let (output, omitted_bytes, first_retained_cursor) =
            if let Some(error) = &session.finish_error {
                (error.clone(), 0, 0)
            } else {
                let store = self.manager.output_store();
                match store.read_delta(&task_id, 0, 0).and_then(|metadata| {
                    let start = metadata
                        .bytes_total
                        .saturating_sub(COMPLETION_OUTPUT_MAX_BYTES);
                    let page = store.read_delta(&task_id, start, COMPLETION_OUTPUT_MAX_BYTES)?;
                    Ok((page, metadata.omitted_prefix_bytes))
                }) {
                    Ok((page, first_retained_cursor)) => {
                        let start = page.next_offset - page.combined.len();
                        (page.combined, start as u64, first_retained_cursor)
                    }
                    Err(error) => (format!("[task output archive unavailable: {error}]"), 0, 0),
                }
            };
        let completion = TerminalCompletion {
            session_id: session_id.to_string(),
            task_id,
            status: task_status_label(terminal.status),
            output,
            exit_code: terminal.exit_code,
            omitted_bytes,
            first_retained_cursor,
        };
        if self.completions.len() >= COMPLETION_QUEUE_CAPACITY {
            self.completions.pop_front();
        }
        self.completions.push_back(completion);
        if let Some(session) = self.sessions.get_mut(session_id) {
            session.completion_queued = true;
        }
    }

    fn observe_completion(&mut self, session_id: &str) {
        if let Some(session) = self.sessions.get_mut(session_id) {
            session.completion_observed = true;
        }
        self.completions
            .retain(|completion| completion.session_id != session_id);
    }

    fn cleanup_completed(&mut self) {
        let mut completed = self
            .sessions
            .iter()
            .filter_map(|(session_id, session)| {
                session
                    .completed_at
                    .map(|at| (at, session_id.clone(), session.task_id.clone()))
            })
            .collect::<Vec<_>>();
        completed.sort_by_key(|(at, _, _)| *at);
        let excess = completed.len().saturating_sub(MAX_COMPLETED_SESSIONS);
        for (index, (at, session_id, task_id)) in completed.into_iter().enumerate() {
            if index < excess || at.elapsed() >= COMPLETED_SESSION_RETENTION {
                self.sessions.remove(&session_id);
                self.manager.remove_output(&task_id);
            }
        }
    }
}

pub(crate) fn merge_terminal_output(
    aggregate: &mut Option<TerminalServiceOutput>,
    next: TerminalServiceOutput,
) {
    let Some(current) = aggregate.as_mut() else {
        *aggregate = Some(next);
        return;
    };
    current.status = next.status;
    current.termination = next.termination;
    current.exit_code = next.exit_code;
    current.output.push_str(&next.output);
    current.truncated |= next.truncated;
    current.omitted_prefix_bytes = current
        .omitted_prefix_bytes
        .saturating_add(next.omitted_prefix_bytes);
    current.next_output_offset = next.next_output_offset;
    current.output_bytes_total = next.output_bytes_total;
    current.eof = next.eof;
    current.requested_terminal = next.requested_terminal;
    current.effective_terminal = next.effective_terminal;
    current.network_block = current.network_block.take().or(next.network_block);
}

impl TerminalSessionState {
    fn from_handle(
        handle: &ShellSessionHandle,
        description: String,
        network_proxy: Option<RuntimeNetworkProxy>,
        network_block_receiver: Option<Receiver<RuntimeNetworkBlockRequest>>,
    ) -> Self {
        Self {
            task_id: handle.task_id.clone(),
            description,
            started_at_ms: unix_now_ms(),
            cursor: 0,
            deadline: None,
            deadline_after: None,
            requested_terminal: handle.requested_terminal,
            effective_terminal: handle.effective_terminal,
            terminal: None,
            finish_error: None,
            background_notifiable: false,
            completion_observed: false,
            completion_queued: false,
            end_reported: false,
            completed_at: None,
            network_proxy,
            network_block_receiver,
            pending_network_block: None,
        }
    }
}

impl TerminalState {
    fn running() -> Self {
        Self {
            deadline_reached: false,
            deadline_source: None,
            status: TaskStatus::Running,
            termination: "running",
            exit_code: None,
        }
    }

    fn from_output(output: &ShellSessionOutput) -> Self {
        Self {
            status: output.status,
            termination: termination_label(output.termination),
            exit_code: output.exit_code,
            deadline_reached: output.termination == ShellSessionTermination::TimedOut,
            deadline_source: None,
        }
    }

    fn from_archive(output: &crate::task_output::ArchivedShell) -> io::Result<Self> {
        let (status, termination) = match output.state.as_str() {
            "running" => (TaskStatus::Running, "running"),
            "exited" => (
                if output.exit_code == Some(0) {
                    TaskStatus::Completed
                } else {
                    TaskStatus::Failed
                },
                "exited",
            ),
            "cancelled" => (TaskStatus::Stopped, "cancelled"),
            "timed_out" => (TaskStatus::Stopped, "timed_out"),
            "interrupted" => (TaskStatus::Failed, "interrupted"),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid archived terminal state",
                ));
            }
        };
        Ok(Self {
            status,
            termination,
            exit_code: output.exit_code,
            // An archived record does not persist the deadline origin, so a
            // recovered timeout reports the fact without inventing a source.
            deadline_reached: termination == "timed_out",
            deadline_source: None,
        })
    }
}

fn prepare_shell_command(
    request: TerminalExecRequest<'_>,
) -> io::Result<(
    ShellSessionCommand,
    Vec<PathBuf>,
    Option<RuntimeNetworkProxy>,
    Option<Receiver<RuntimeNetworkBlockRequest>>,
)> {
    let mut sandbox = crate::server::bash_sandbox_for_cwd(request.config, request.cwd)
        .map_err(io::Error::other)?;
    #[cfg(test)]
    if let Some(sandbox_override) = request.sandbox_override {
        sandbox.mode = sandbox_override;
    }
    for (domain, access) in request.permission_overlay.network_domain_permissions() {
        match access {
            PermissionProfileNetworkAccess::Deny => {
                sandbox
                    .network_policy_domains
                    .insert(domain.clone(), *access);
            }
            PermissionProfileNetworkAccess::Allow => {
                sandbox
                    .network_policy_domains
                    .entry(domain.clone())
                    .or_insert(*access);
            }
        }
    }
    for root in request.permission_overlay.additional_working_directories() {
        push_unique_path(&mut sandbox.additional_writable_roots, root.clone());
    }
    for root in request.permission_overlay.metadata_writable_directories() {
        push_unique_path(&mut sandbox.metadata_writable_roots, root.clone());
    }

    // One command's `.git` grant: it opens `.git` for this launch only and
    // never enters the turn's overlay. A grant is only ever narrowed in the
    // workspace-write sandbox (shell_session.rs applies
    // `metadata_read_only_paths` there); any other mode must not open `.git`
    // at all, so a grant that outlives a folder-trust revocation into
    // read-only or danger-full-access never widens that launch.
    let metadata_read_only_paths = match request.git_metadata_grant {
        Some(git_dir) if matches!(sandbox.mode, ShellSandboxMode::WorkspaceWrite { .. }) => {
            push_unique_path(&mut sandbox.metadata_writable_roots, git_dir.to_path_buf());
