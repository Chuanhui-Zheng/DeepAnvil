//! A client for `deepanvil --mode server` in tests. Its self-tests live in
//! `server_test_client_tests.rs`, which only `tests/session_server_contract.rs`
//! declares, so other binaries that include this file do not run them; the
//! items they reach are `pub(crate)` for that reason.

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, Read};
use std::process::{Child, ChildStdin, Command, ExitStatus, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::process::CommandExt;

use deepanvil_core::capability::{CapabilitySet, EnforcementState};
use deepanvil_core::execution_broker::{BrokerLaunch, ExecutionBroker, LaunchError};
use deepanvil_platform::process::ProcessJob;
use serde_json::Value;
use tempfile::TempDir;

const DEFAULT_EVENT_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_EXIT_TIMEOUT: Duration = Duration::from_secs(30);
const DROP_GRACE_TIMEOUT: Duration = Duration::from_millis(250);
const SIGNAL_GRACE_TIMEOUT: Duration = Duration::from_millis(250);
const READER_EOF_TIMEOUT: Duration = Duration::from_millis(250);
const READER_STOP_TIMEOUT: Duration = Duration::from_secs(2);
const READER_IDLE_POLL: Duration = Duration::from_millis(5);
const MAX_QUEUED_LINES: usize = 4_096;
const MAX_QUEUED_BYTES: usize = 8 * 1024 * 1024;
const MAX_PENDING_EVENTS: usize = 4_096;
const MAX_PENDING_BYTES: usize = 8 * 1024 * 1024;
const MAX_CAPTURE_BYTES: usize = 32 * 1024 * 1024;
const MAX_PROTOCOL_LINE_BYTES: usize = 2 * 1024 * 1024;
const MAX_TRANSCRIPT_LINES: usize = 64;
const MAX_TRANSCRIPT_LINE_CHARS: usize = 2_048;
const MAX_DIAGNOSTIC_STDERR_BYTES: usize = 8 * 1024;

#[cfg(unix)]
const TERMINATE_SIGNAL: i32 = libc::SIGTERM;
#[cfg(not(unix))]
const TERMINATE_SIGNAL: i32 = 0;
#[cfg(unix)]
const KILL_SIGNAL: i32 = libc::SIGKILL;
#[cfg(not(unix))]
const KILL_SIGNAL: i32 = 0;

#[derive(Debug)]
pub struct ServerTestError {
    message: String,
}

impl ServerTestError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ServerTestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ServerTestError {}

#[derive(Clone, Debug)]
enum ReaderTerminal {
    Eof,
    Failure(String),
}

#[derive(Debug, Default)]
struct InboxState {
    lines: VecDeque<Vec<u8>>,
    queued_bytes: usize,
    terminal: Option<ReaderTerminal>,
}

#[derive(Debug, Default)]
pub(crate) struct EventInbox {
    state: Mutex<InboxState>,
    ready: Condvar,
}

impl EventInbox {
    pub(crate) fn push_line(&self, line: Vec<u8>) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.terminal.is_some() {
            return;
        }
        if state.lines.len() >= MAX_QUEUED_LINES
            || state.queued_bytes.saturating_add(line.len()) > MAX_QUEUED_BYTES
        {
            state.lines.clear();
            state.queued_bytes = 0;
            state.terminal = Some(ReaderTerminal::Failure(format!(
                "server event inbox exceeded {MAX_QUEUED_LINES} lines or {MAX_QUEUED_BYTES} bytes"
            )));
            self.ready.notify_all();
            return;
        }
        state.queued_bytes += line.len();
        state.lines.push_back(line);
        self.ready.notify_one();
    }

    fn finish(&self, terminal: ReaderTerminal) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.terminal.is_none() {
            state.terminal = Some(terminal);
        }
        self.ready.notify_all();
    }

    pub(crate) fn fail(&self, message: impl Into<String>) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if !matches!(state.terminal, Some(ReaderTerminal::Failure(_))) {
            state.terminal = Some(ReaderTerminal::Failure(message.into()));
        }
        self.ready.notify_all();
    }

    pub(crate) fn recv_timeout(&self, timeout: Duration) -> Result<Vec<u8>, ReaderReceiveError> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(Instant::now);
        let mut state = self
            .state
            .lock()
            .map_err(|_| ReaderReceiveError::Failure("server event inbox lock poisoned".into()))?;

        loop {
            if let Some(ReaderTerminal::Failure(message)) = state.terminal.clone() {
                return Err(ReaderReceiveError::Failure(message));
            }
            if let Some(line) = state.lines.pop_front() {
                state.queued_bytes = state.queued_bytes.saturating_sub(line.len());
                return Ok(line);
            }
            if let Some(terminal) = state.terminal.clone() {
                return Err(match terminal {
                    ReaderTerminal::Eof => ReaderReceiveError::Eof,
                    ReaderTerminal::Failure(message) => ReaderReceiveError::Failure(message),
                });
            }

            let now = Instant::now();
            if now >= deadline {
                return Err(ReaderReceiveError::Timeout);
            }
            let (next_state, wait_result) = self
                .ready
                .wait_timeout(state, deadline.saturating_duration_since(now))
                .map_err(|_| {
                    ReaderReceiveError::Failure("server event inbox lock poisoned".into())
                })?;
            state = next_state;
            if wait_result.timed_out() && state.lines.is_empty() && state.terminal.is_none() {
                return Err(ReaderReceiveError::Timeout);
            }
        }
    }

    pub(crate) fn failure_message(&self) -> Option<String> {
        self.state
            .lock()
            .ok()
            .and_then(|state| match &state.terminal {
                Some(ReaderTerminal::Failure(message)) => Some(message.clone()),
                Some(ReaderTerminal::Eof) | None => None,
            })
    }
}

#[derive(Debug)]
pub(crate) enum ReaderReceiveError {
    Timeout,
    Eof,
    Failure(String),
}

#[derive(Debug, Default)]
pub(crate) struct CaptureBuffer {
    bytes: Vec<u8>,
    overflowed: bool,
}

impl CaptureBuffer {
    fn extend(&mut self, chunk: &[u8]) {
        let remaining = MAX_CAPTURE_BYTES.saturating_sub(self.bytes.len());
        let copied = remaining.min(chunk.len());
        self.bytes.extend_from_slice(&chunk[..copied]);
        self.overflowed |= copied != chunk.len();
    }
}

#[derive(Debug, Default)]
pub(crate) struct RecentTranscript {
    lines: VecDeque<String>,
}

impl RecentTranscript {
    fn record(&mut self, line: &[u8]) {
        let original = String::from_utf8_lossy(line);
        let trimmed = original.trim_end_matches(['\r', '\n']);
        let mut rendered = trimmed
            .chars()
            .take(MAX_TRANSCRIPT_LINE_CHARS)
            .collect::<String>();
        if trimmed.chars().count() > MAX_TRANSCRIPT_LINE_CHARS {
            rendered.push_str("...");
        }
        if self.lines.len() == MAX_TRANSCRIPT_LINES {
            self.lines.pop_front();
        }
        self.lines.push_back(rendered);
    }

    fn render(&self) -> String {
        if self.lines.is_empty() {
            "<none>".to_string()
        } else {
            self.lines
                .iter()
                .enumerate()
                .map(|(index, line)| format!("  {:02}: {line}", index + 1))
                .collect::<Vec<_>>()
                .join("\n")
        }
    }
}

#[derive(Debug)]
struct PendingEvent {
    value: Value,
    encoded_len: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReaderKind {
    Stdout,
    Stderr,
}

struct ReaderCompletion {
    kind: ReaderKind,
    sender: mpsc::Sender<ReaderKind>,
}

impl Drop for ReaderCompletion {
    fn drop(&mut self) {
        let _ = self.sender.send(self.kind);
    }
}

struct SpawnedChildGuard {
    child: Option<Child>,
    process_group_id: u32,
    process_job: Option<ProcessJob>,
}

impl SpawnedChildGuard {
    fn new(child: Child, process_job: ProcessJob) -> Self {
        let process_group_id = child.id();
        Self {
            child: Some(child),
            process_group_id,
            process_job: Some(process_job),
        }
    }

    fn take(&mut self) -> (Child, ProcessJob) {
        (
            self.child.take().expect("spawned child must be available"),
            self.process_job
                .take()
                .expect("spawned process job must be available"),
        )
    }
}

impl Drop for SpawnedChildGuard {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = signal_process_group(self.process_group_id, TERMINATE_SIGNAL);
            thread::sleep(Duration::from_millis(20));
            let _ = signal_process_group(self.process_group_id, KILL_SIGNAL);
            if let Some(process_job) = self.process_job.as_ref() {
                let _ = process_job.terminate(1);
            }
            let _ = child.kill();
            let _ = wait_child_retry(child);
        }
    }
}

pub struct ServerTestClient {
    child: Option<Child>,
    status: Option<ExitStatus>,
    process_group_id: Option<u32>,
    process_job: Option<ProcessJob>,
    stdin: Option<ChildStdin>,
    pub(crate) inbox: Arc<EventInbox>,
    pending: VecDeque<PendingEvent>,
    pending_bytes: usize,
    transcript: Arc<Mutex<RecentTranscript>>,
    stdout_capture: Arc<Mutex<CaptureBuffer>>,
    stderr_capture: Arc<Mutex<CaptureBuffer>>,
    stop_readers: Arc<AtomicBool>,
    reader_done: mpsc::Receiver<ReaderKind>,
    stdout_done: bool,
    stderr_done: bool,
    stdout_worker: Option<JoinHandle<()>>,
    stderr_worker: Option<JoinHandle<()>>,
    event_timeout: Duration,
    _home: Option<TempDir>,
}

impl ServerTestClient {
    pub fn spawn(command: Command, home: Option<TempDir>) -> io::Result<Self> {
        #[cfg(unix)]
        let command = {
            let mut command = command;
            command.process_group(0);
            command
        };

        let cwd = match command.get_current_dir() {
            Some(cwd) => cwd.to_path_buf(),
            None => std::env::current_dir()?,
        };
        let broker = ExecutionBroker::with_backend(EnforcementState::Advisory, "server-contract");
        let BrokerLaunch {
            child, process_job, ..
        } = broker
            .launch_user_trusted(command, "server-contract", cwd, CapabilitySet::read_only())
            .map_err(|error| match error {
                LaunchError::Cwd(error) | LaunchError::Spawn(error) => error,
                error => io::Error::other(format!("server test launch rejected: {error:?}")),
            })?;
        let mut guard = SpawnedChildGuard::new(child, process_job);
        let stdin = guard.child.as_mut().and_then(|child| child.stdin.take());
        let stdout = guard
            .child
            .as_mut()
            .and_then(|child| child.stdout.take())
            .ok_or_else(|| io::Error::other("server child has no piped stdout"))?;
        let stderr = guard
            .child
            .as_mut()
            .and_then(|child| child.stderr.take())
            .ok_or_else(|| io::Error::other("server child has no piped stderr"))?;
        prepare_nonblocking(&stdout)?;
        prepare_nonblocking(&stderr)?;

        let inbox = Arc::new(EventInbox::default());
        let transcript = Arc::new(Mutex::new(RecentTranscript::default()));
        let stdout_capture = Arc::new(Mutex::new(CaptureBuffer::default()));
        let stderr_capture = Arc::new(Mutex::new(CaptureBuffer::default()));
        let stop_readers = Arc::new(AtomicBool::new(false));
        let (reader_done_tx, reader_done) = mpsc::channel();

        let stdout_worker = thread::Builder::new()
            .name("server-contract-stdout".into())
            .spawn({
                let inbox = Arc::clone(&inbox);
                let transcript = Arc::clone(&transcript);
                let capture = Arc::clone(&stdout_capture);
                let stop = Arc::clone(&stop_readers);
                let done = reader_done_tx.clone();
                move || read_stdout(stdout, inbox, transcript, capture, stop, done)
            })?;

        let stderr_worker = match thread::Builder::new()
            .name("server-contract-stderr".into())
            .spawn({
                let capture = Arc::clone(&stderr_capture);
                let stop = Arc::clone(&stop_readers);
                let inbox = Arc::clone(&inbox);
                move || read_stderr(stderr, capture, stop, inbox, reader_done_tx)
            }) {
            Ok(worker) => worker,
            Err(error) => {
                stop_readers.store(true, Ordering::Release);
                drop(guard);
                let _ = stdout_worker.join();
                return Err(error);
            }
        };

        let process_group_id = guard.process_group_id;
        let (child, process_job) = guard.take();
        Ok(Self {
            child: Some(child),
            status: None,
            process_group_id: Some(process_group_id),
            process_job: Some(process_job),
            stdin,
            inbox,
            pending: VecDeque::new(),
            pending_bytes: 0,
            transcript,
            stdout_capture,
            stderr_capture,
            stop_readers,
            reader_done,
            stdout_done: false,
            stderr_done: false,
            stdout_worker: Some(stdout_worker),
            stderr_worker: Some(stderr_worker),
            event_timeout: DEFAULT_EVENT_TIMEOUT,
            _home: home,
        })
    }

    #[cfg(unix)]
    pub fn id(&self) -> u32 {
        self.process_group_id
            .or_else(|| self.child.as_ref().map(Child::id))
            .expect("server process id is unavailable after cleanup")
    }

    pub fn stdin_mut(&mut self) -> &mut ChildStdin {
        self.stdin.as_mut().expect("server stdin is closed")
    }

    pub fn set_event_timeout(&mut self, timeout: Duration) {
        self.event_timeout = timeout;
    }

    pub fn close_stdin(&mut self) -> bool {
        self.stdin.take().is_some()
    }

    pub fn wait_for_event(&mut self, id: &str, event_name: &str) -> Result<Value, ServerTestError> {
        self.wait_for_event_matching(id, event_name, |_| true)
    }

    pub fn expect_event(&mut self, id: &str, event_name: &str) -> Value {
        self.wait_for_event(id, event_name)
            .unwrap_or_else(|error| panic!("{error}"))
    }

    pub fn wait_for_event_matching(
        &mut self,
        id: &str,
        event_name: &str,
        predicate: impl Fn(&Value) -> bool,
    ) -> Result<Value, ServerTestError> {
        let deadline = Instant::now()
            .checked_add(self.event_timeout)
            .unwrap_or_else(Instant::now);

        if let Some(message) = self.reader_failure_message() {
            return Err(self.diagnostic_error(format!(
                "server reader failed before {id}/{event_name}: {message}"
            )));
        }
        if let Some(result) = self.scan_pending(id, event_name, &predicate) {
            if result.is_ok()
                && let Some(message) = self.reader_failure_message()
            {
                return Err(self.diagnostic_error(format!(
                    "server reader failed before {id}/{event_name}: {message}"
                )));
            }
            return result;
        }

        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(self.diagnostic_error(format!(
                    "timed out after {:?} waiting for {id}/{event_name}",
                    self.event_timeout
                )));
            }
            let event = match self.receive_protocol_event(deadline.saturating_duration_since(now)) {
                Ok(event) => event,
                Err(ReaderReceiveError::Timeout) => {
                    return Err(self.diagnostic_error(format!(
                        "timed out after {:?} waiting for {id}/{event_name}",
                        self.event_timeout
                    )));
                }
                Err(ReaderReceiveError::Eof) => {
                    return Err(self.diagnostic_error(format!(
                        "server stdout ended before {id}/{event_name}"
                    )));
                }
                Err(ReaderReceiveError::Failure(message)) => {
                    return Err(self.diagnostic_error(format!(
                        "server stdout reader failed before {id}/{event_name}: {message}"
                    )));
                }
            };

            match classify_event(&event, id, event_name, &predicate) {
                EventDecision::Match => {
                    if let Some(message) = self.reader_failure_message() {
                        return Err(self.diagnostic_error(format!(
                            "server reader failed before {id}/{event_name}: {message}"
                        )));
                    }
                    return Ok(event);
                }
                EventDecision::Impossible(reason) => {
                    return Err(self.diagnostic_error(reason));
                }
                EventDecision::Consume => {}
                EventDecision::Defer => self.defer_event(event)?,
            }
        }
    }

    pub fn expect_event_matching(
        &mut self,
        id: &str,
        event_name: &str,
        predicate: impl Fn(&Value) -> bool,
    ) -> Value {
        self.wait_for_event_matching(id, event_name, predicate)
            .unwrap_or_else(|error| panic!("{error}"))
    }

    pub fn expect_next_for_id(&mut self, id: &str) -> Value {
        self.wait_until_matching(&format!("next event for {id}"), |event| event["id"] == id)
            .unwrap_or_else(|error| panic!("{error}"))
    }

    pub fn drain_events_until(
        &mut self,
        context: &str,
        predicate: impl FnMut(&Value) -> bool,
    ) -> Vec<Value> {
        self.collect_until(context, predicate)
            .unwrap_or_else(|error| panic!("{error}"))
    }

    pub fn drain_events_until_matching(
        &mut self,
        context: &str,
        predicate: impl FnMut(&Value) -> bool,
    ) -> Vec<Value> {
        self.drain_events_until(context, predicate)
    }

    pub fn drain_events_until_event(&mut self, id: &str, event_name: &str) -> Vec<Value> {
        self.drain_events_until_protocol_event(id, event_name, false)
    }

    pub fn drain_events_until_event_or_error(&mut self, id: &str, event_name: &str) -> Vec<Value> {
        self.drain_events_until_protocol_event(id, event_name, true)
    }

    /// Closes stdin and gives the child the normal exit time to finish, as
    /// `wait_with_output` does. Only drop settles for the short grace: a
    /// slow Windows runner can take longer than that to end even `cat`,
    /// and the forced kill then reads as a failed exit.
    pub fn shutdown(&mut self) -> io::Result<ExitStatus> {
        self.shutdown_with_grace(DEFAULT_EXIT_TIMEOUT)
    }

    pub fn wait_with_output(self) -> io::Result<Output> {
        self.wait_with_output_timeout(DEFAULT_EXIT_TIMEOUT)
    }

    pub fn wait_with_output_timeout(mut self, timeout: Duration) -> io::Result<Output> {
        let exited_before_deadline = self.close_and_wait(timeout)?;
        let status = self.status.ok_or_else(|| {
            io::Error::other("server child cleanup completed without an exit status")
        })?;
        let stdout = capture_bytes(&self.stdout_capture)?;
        let stderr = capture_bytes(&self.stderr_capture)?;
        if !exited_before_deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "server child did not exit within {timeout:?}; status={status}; recent server output:\n{}\nstderr={}",
                    self.recent_transcript(),
                    String::from_utf8_lossy(&tail_bytes(&stderr, MAX_DIAGNOSTIC_STDERR_BYTES))
                ),
            ));
        }
        Ok(Output {
            status,
            stdout,
            stderr,
        })
    }

    fn wait_until_matching(
        &mut self,
        context: &str,
        predicate: impl Fn(&Value) -> bool,
    ) -> Result<Value, ServerTestError> {
        let deadline = Instant::now()
            .checked_add(self.event_timeout)
            .unwrap_or_else(Instant::now);
        if let Some(message) = self.reader_failure_message() {
            return Err(
                self.diagnostic_error(format!("server reader failed before {context}: {message}"))
            );
        }
        if let Some(index) = self
            .pending
            .iter()
            .position(|event| predicate(&event.value))
        {
            let event = self.remove_pending(index);
            if let Some(message) = self.reader_failure_message() {
                return Err(self.diagnostic_error(format!(
                    "server reader failed before {context}: {message}"
                )));
            }
            return Ok(event);
        }
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(self.diagnostic_error(format!(
                    "timed out after {:?} waiting for {context}",
                    self.event_timeout
                )));
            }
            let event = match self.receive_protocol_event(deadline.saturating_duration_since(now)) {
                Ok(event) => event,
                Err(ReaderReceiveError::Timeout) => {
                    return Err(self.diagnostic_error(format!(
                        "timed out after {:?} waiting for {context}",
                        self.event_timeout
                    )));
                }
                Err(ReaderReceiveError::Eof) => {
                    return Err(
                        self.diagnostic_error(format!("server stdout ended before {context}"))
                    );
                }
                Err(ReaderReceiveError::Failure(message)) => {
                    return Err(self.diagnostic_error(format!(
                        "server stdout reader failed before {context}: {message}"
                    )));
                }
            };
            if predicate(&event) {
                if let Some(message) = self.reader_failure_message() {
                    return Err(self.diagnostic_error(format!(
                        "server reader failed before {context}: {message}"
                    )));
                }
                return Ok(event);
            }
            self.defer_event(event)?;
        }
    }

    fn collect_until(
        &mut self,
        context: &str,
        mut predicate: impl FnMut(&Value) -> bool,
    ) -> Result<Vec<Value>, ServerTestError> {
        let deadline = Instant::now()
            .checked_add(self.event_timeout)
            .unwrap_or_else(Instant::now);
        let mut events = Vec::new();
        loop {
            if let Some(message) = self.reader_failure_message() {
                return Err(self.diagnostic_error(format!(
                    "server reader failed before {context}: {message}"
                )));
            }
            let event = if self.pending.is_empty() {
                let now = Instant::now();
                if now >= deadline {
                    return Err(self.diagnostic_error(format!(
                        "timed out after {:?} waiting for {context}",
                        self.event_timeout
                    )));
                }
                match self.receive_protocol_event(deadline.saturating_duration_since(now)) {
                    Ok(event) => event,
                    Err(ReaderReceiveError::Timeout) => {
                        return Err(self.diagnostic_error(format!(
                            "timed out after {:?} waiting for {context}",
                            self.event_timeout
                        )));
                    }
                    Err(ReaderReceiveError::Eof) => {
                        return Err(
                            self.diagnostic_error(format!("server stdout ended before {context}"))
                        );
                    }
                    Err(ReaderReceiveError::Failure(message)) => {
                        return Err(self.diagnostic_error(format!(
                            "server stdout reader failed before {context}: {message}"
                        )));
                    }
                }
            } else {
                self.remove_pending(0)
