use std::collections::BTreeMap;
use std::env;
use std::ffi::OsString;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::unix::process::CommandExt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use deepanvil_core::capability::CapabilitySet;
use deepanvil_core::execution_broker::{ExecutionBroker, LaunchError};
use deepanvil_core::redaction::redact_sensitive_text;
use deepanvil_core::retained_output::{RetainedOutput, RetainedOutputSnapshot};
use deepanvil_platform::fs::{AtomicWritePolicy, atomic_write};
use deepanvil_platform::process::ProcessJob;

use super::ipc::WorkflowIpcContext;

const WORKFLOW_HOST_MODULE: &[u8] = include_bytes!("host.mjs");
const WORKFLOW_HOST_BOOTSTRAP: &str = include_str!("host_bootstrap.mjs");

const MAX_WORKFLOW_HOST_FRAME_BYTES: usize = 1024 * 1024;
const MAX_WORKFLOW_HOST_EVENTS: usize = 8_192;
const MAX_WORKFLOW_HOST_EVENT_BYTES: usize = 64 * 1024 * 1024;
const MAX_WORKFLOW_HOST_STDERR_BYTES: usize = 64 * 1024;
const MAX_WORKFLOW_HOST_STARTUP_STDERR_BYTES: usize = 2 * 1024;
const WORKFLOW_HOST_FRAME_CHANNEL_CAPACITY: usize = 8;
const DEFAULT_WORKFLOW_HOST_AGENT_WORKERS: usize = 16;
const WORKFLOW_HOST_CONTROL_POLL_INTERVAL: Duration = Duration::from_millis(50);
const WORKFLOW_HOST_EXIT_GRACE: Duration = Duration::from_secs(2);
const NODE_PERMISSION_PROBE_DEADLINE: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostEvent {
    PhaseStarted {
        name: String,
    },
    PhaseCompleted {
        name: String,
    },
    PhaseFailed {
        name: String,
        error: String,
        #[serde(default)]
        fallback: Option<String>,
    },
    AgentCall {
        call_id: String,
        call_path: String,
        phase: Option<String>,
        prompt: String,
        opts: Value,
    },
    WorkflowCompleted {
        result: Value,
    },
    WorkflowFailed {
        error: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostCommand {
    AgentResult { call_id: String, result: Value },
    AgentError { call_id: String, error: String },
}

#[derive(Clone, Debug, Default)]
pub struct WorkflowHost;

#[derive(Clone, Debug)]
pub struct WorkflowHostIpcPaths {
    pub mailbox_path: PathBuf,
    pub task_lists_path: PathBuf,
}

#[derive(Clone, Copy, Debug)]
struct WorkflowHostRunPolicy<'a> {
    collect_events: bool,
    max_agent_workers: usize,
    workflow_ipc: Option<&'a WorkflowIpcContext>,
    script: Option<(&'a str, &'a str)>,
}

impl<'a> WorkflowHostRunPolicy<'a> {
    fn collecting() -> Self {
        Self {
            collect_events: true,
            max_agent_workers: DEFAULT_WORKFLOW_HOST_AGENT_WORKERS,
            workflow_ipc: None,
            script: None,
        }
    }

    fn callback_only(
        max_agent_workers: usize,
        workflow_ipc: Option<&'a WorkflowIpcContext>,
        script: Option<(&'a str, &'a str)>,
    ) -> Self {
        Self {
            collect_events: false,
            max_agent_workers: max_agent_workers.max(1),
            workflow_ipc,
            script,
        }
    }
}

impl WorkflowHost {
    pub fn node_executable() -> PathBuf {
        node_command()
    }

    pub fn node_available() -> bool {
        let mut command = Command::new(Self::node_executable());
        command
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let broker = ExecutionBroker::with_backend(
            deepanvil_core::capability::EnforcementState::Advisory,
            "workflow-node-probe",
        );
        broker
            .launch_user_trusted(
                command,
                "workflow-node-probe",
                cwd,
                CapabilitySet::read_only(),
            )
            .and_then(|mut launched| {
                launched
                    .child
                    .wait()
                    .map_err(LaunchError::Spawn)
                    .map_err(|_| LaunchError::EnforcementAdvisory)
            })
            .map(|status| status.success())
            .unwrap_or(false)
    }

    pub fn run_collecting_events(script_path: &Path, args: Value) -> io::Result<Vec<HostEvent>> {
        Self::run_collecting_events_with_agent(script_path, args, |call| {
            Ok(HostCommand::AgentResult {
                call_id: call.call_id.clone(),
                result: serde_json::json!({
                    "callId": call.call_id,
                    "prompt": call.prompt,
                    "cached": false,
                }),
            })
        })
    }

    pub fn run_collecting_events_with_ipc_paths(
        script_path: &Path,
        args: Value,
        ipc_paths: &WorkflowHostIpcPaths,
    ) -> io::Result<Vec<HostEvent>> {
        Self::run_collecting_events_with_agent_and_event_callback_inner(
            Command::new(Self::node_executable()),
            script_path,
            args,
            Some(ipc_paths),
            WorkflowHostRunPolicy::collecting(),
            |call| {
                Ok(HostCommand::AgentResult {
                    call_id: call.call_id.clone(),
                    result: serde_json::json!({
                        "callId": call.call_id,
                        "prompt": call.prompt,
                        "cached": false,
                    }),
                })
            },
            |_| Ok(()),
            || Ok(false),
            || {},
        )
    }

    pub fn run_collecting_events_with_agent<F>(
        script_path: &Path,
        args: Value,
        on_agent_call: F,
    ) -> io::Result<Vec<HostEvent>>
    where
        F: Fn(AgentCall) -> io::Result<HostCommand> + Send + Sync,
    {
        Self::run_collecting_events_with_agent_and_event_callback(
            script_path,
            args,
            on_agent_call,
            |_| Ok(()),
        )
    }

    pub fn run_collecting_events_with_agent_and_event_callback<F, E>(
        script_path: &Path,
        args: Value,
        on_agent_call: F,
        on_event: E,
    ) -> io::Result<Vec<HostEvent>>
    where
        F: Fn(AgentCall) -> io::Result<HostCommand> + Send + Sync,
        E: FnMut(&HostEvent) -> io::Result<()>,
    {
        Self::run_collecting_events_with_agent_and_event_callback_inner(
            Command::new(Self::node_executable()),
            script_path,
            args,
            None,
            WorkflowHostRunPolicy::collecting(),
            on_agent_call,
            on_event,
            || Ok(false),
            || {},
        )
    }

    pub fn run_collecting_events_with_agent_and_event_callback_with_ipc_paths<F, E>(
        script_path: &Path,
        args: Value,
        ipc_paths: &WorkflowHostIpcPaths,
        on_agent_call: F,
        on_event: E,
    ) -> io::Result<Vec<HostEvent>>
    where
        F: Fn(AgentCall) -> io::Result<HostCommand> + Send + Sync,
        E: FnMut(&HostEvent) -> io::Result<()>,
    {
        Self::run_collecting_events_with_agent_and_event_callback_inner(
            Command::new(Self::node_executable()),
            script_path,
            args,
            Some(ipc_paths),
            WorkflowHostRunPolicy::collecting(),
            on_agent_call,
            on_event,
            || Ok(false),
            || {},
        )
    }

    pub(crate) fn run_with_agent_event_control_and_ipc_paths<F, E, C, A>(
        (script_path, script, script_digest): (&Path, &str, &str),
        args: Value,
        (ipc_paths, workflow_ipc): (&WorkflowHostIpcPaths, &WorkflowIpcContext),
        max_agent_workers: usize,
        on_agent_call: F,
        on_event: E,
        should_cancel: C,
        on_abort: A,
    ) -> io::Result<()>
    where
        F: Fn(AgentCall) -> io::Result<HostCommand> + Send + Sync,
        E: FnMut(&HostEvent) -> io::Result<()>,
        C: Fn() -> io::Result<bool>,
        A: Fn(),
    {
        Self::run_collecting_events_with_agent_and_event_callback_inner(
            Command::new(Self::node_executable()),
            script_path,
            args,
            Some(ipc_paths),
            WorkflowHostRunPolicy::callback_only(
                max_agent_workers,
                Some(workflow_ipc),
                Some((script, script_digest)),
            ),
            on_agent_call,
            on_event,
            should_cancel,
            on_abort,
        )
        .map(|_| ())
    }

    fn run_collecting_events_with_agent_and_event_callback_inner<F, E, C, A>(
        mut command: Command,
        script_path: &Path,
        args: Value,
        ipc_paths: Option<&WorkflowHostIpcPaths>,
        policy: WorkflowHostRunPolicy<'_>,
        on_agent_call: F,
        mut on_event: E,
        should_cancel: C,
        on_abort: A,
    ) -> io::Result<Vec<HostEvent>>
    where
        F: Fn(AgentCall) -> io::Result<HostCommand> + Send + Sync,
        E: FnMut(&HostEvent) -> io::Result<()>,
        C: Fn() -> io::Result<bool>,
        A: Fn(),
    {
        let script_file;
        let (script, digest) = match policy.script {
            Some((script, digest)) => (script.as_bytes(), digest),
            None => {
                script_file = fs::read(script_path)?;
                (script_file.as_slice(), "")
            }
        };
        let replies = tempfile::Builder::new()
            .prefix("deepanvil-workflow-replies-")
            .tempdir()?;
        let task_list_reply = node_entry_path(replies.path().to_path_buf()).join("task-list.json");
        let mailbox_path = ipc_paths.map(|paths| paths.mailbox_path.as_path());
        let node_ipc = NodeIpcPaths::new(mailbox_path, Some(&task_list_reply), node_path)?;
        let node_script_path = node_path(script_path)?;
        let cwd = node_cwd()?;
        let workflow_ipc = match policy.workflow_ipc {
            Some(ipc) => ipc.clone(),
            None => match ipc_paths {
                Some(paths) => {
                    WorkflowIpcContext::new_durable_task_lists(paths.task_lists_path.clone())?
                }
                None => WorkflowIpcContext::new(),
            },
        };
        let args_json = serialize_bounded_json(
            &args,
            MAX_WORKFLOW_HOST_FRAME_BYTES,
            "workflow host arguments",
        )?;
        let args_json = String::from_utf8(args_json)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

        let node = PathBuf::from(command.get_program());
        #[cfg(test)]
        let preload = command
            .get_args()
            .collect::<Vec<_>>()
            .windows(2)
            .find(|args| args[0] == "--require")
            .map(|args| PathBuf::from(args[1]));
        #[cfg(test)]
        let read_paths = preload.as_deref().into_iter().collect::<Vec<_>>();
        #[cfg(not(test))]
        let read_paths = [];
        command.args(node_confinement_args(&node, &read_paths, &node_ipc));
        deepanvil_platform::process::remove_credential_env(&mut command);
        workflow_host_bootstrap(&mut command);
        command.arg(node_script_path).arg(args_json);
        if let Some(path) = mailbox_path {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
        }
        node_ipc.append_host_args(&mut command);
        command
            .arg(MAX_WORKFLOW_HOST_FRAME_BYTES.to_string())
            .arg(digest)
            .arg(WORKFLOW_HOST_MODULE.len().to_string())
            .arg(super::script::sha256_hex(WORKFLOW_HOST_MODULE))
            .arg(script.len().to_string());
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        command.process_group(0);

        let broker = ExecutionBroker::with_backend(
            deepanvil_core::capability::EnforcementState::Advisory,
            "workflow-user-trusted",
        );
        let launched = broker
            .launch_user_trusted(command, "workflow-host", cwd, CapabilitySet::read_only())
            .map_err(|error| match error {
                LaunchError::Spawn(error) => error,
                other => io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!("workflow host broker rejected launch: {other:?}"),
                ),
            })?;
        let (child, process_job) = (launched.child, launched.process_job);
        let mut child = WorkflowHostChild::new(child, process_job);
        let stdin = child
            .child_mut()?
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("failed to capture workflow host stdin"))?;
        let stdin = Arc::new(Mutex::new(stdin));
        let stdout = child
            .child_mut()?
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("failed to capture workflow host stdout"))?;
        let stderr = child
            .child_mut()?
            .stderr
            .take()
            .ok_or_else(|| io::Error::other("failed to capture workflow host stderr"))?;

        let (frame_tx, frame_rx) = mpsc::sync_channel(WORKFLOW_HOST_FRAME_CHANNEL_CAPACITY);
        let stdout_handle = spawn_workflow_frame_reader(BufReader::new(stdout), frame_tx);
        let stderr_handle = spawn_retained_reader(stderr, MAX_WORKFLOW_HOST_STDERR_BYTES, "stderr");

        let mut events = Vec::new();
        let mut workflow_failed = None;
        let agent_error = Arc::new(Mutex::new(None));
        let fatal_worker_error = Arc::new(Mutex::new(None));
        let abort_workers = Arc::new(AtomicBool::new(false));
        let mut stdout_closed_early = false;
        let on_agent_call = &on_agent_call;
        let execution_result = thread::scope(|scope| -> io::Result<()> {
            // Start the input writer alongside the output readers. A host
            // that exits or stops reading cannot hold up cancellation.
            let input = Arc::clone(&stdin);
            let (locked, ready) = mpsc::sync_channel(0);
            let (written, startup_finished) = mpsc::sync_channel(1);
            scope.spawn(move || {
                if let Ok(mut input) = input.lock() {
                    let _ = locked.send(());
                    let _ = input
                        .write_all(WORKFLOW_HOST_MODULE)
                        .and_then(|()| input.write_all(script));
                }
                let _ = written.send(());
            });
            ready
                .recv()
                .map_err(|_| io::Error::other("workflow host stdin lock poisoned"))?;
            let worker_count = policy.max_agent_workers.max(1);
            // The frame count and byte limits bound queued calls. Keep reading
            // frames while workers wait for the script to receive their results,
            // since a synchronous task list call may be blocking the script.
            let (call_tx, call_rx) =
                crossbeam_channel::bounded::<AgentCall>(MAX_WORKFLOW_HOST_EVENTS);
            let mut worker_handles = Vec::with_capacity(worker_count);
            for _ in 0..worker_count {
                let receiver = call_rx.clone();
                let writer = Arc::clone(&stdin);
                let error_slot = Arc::clone(&agent_error);
                let fatal_error_slot = Arc::clone(&fatal_worker_error);
                let abort = Arc::clone(&abort_workers);
                worker_handles.push(scope.spawn(move || {
                    run_workflow_agent_worker(
                        receiver,
                        writer,
                        error_slot,
                        fatal_error_slot,
                        abort,
                        on_agent_call,
                    );
                }));
            }

            let run_result = (|| -> io::Result<()> {
                let mut event_count = 0usize;
                let mut event_bytes = 0usize;
                loop {
                    if should_cancel()? {
                        return Err(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "workflow host cancelled",
                        ));
                    }
                    if let Some(error) = read_recorded_error(&fatal_worker_error)? {
                        return Err(io::Error::other(error));
                    }

                    let frame = match frame_rx.recv_timeout(WORKFLOW_HOST_CONTROL_POLL_INTERVAL) {
                        Ok(WorkflowHostFrame::Data(frame)) => frame,
                        Ok(WorkflowHostFrame::Eof) => {
                            stdout_closed_early = true;
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "workflow host stdout closed before a terminal event",
                            ));
                        }
                        Ok(WorkflowHostFrame::Error(error)) => return Err(error),
                        Err(mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(mpsc::RecvTimeoutError::Disconnected) => {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "workflow host stdout reader disconnected",
                            ));
                        }
                    };

                    if frame.iter().all(u8::is_ascii_whitespace) {
                        continue;
                    }
                    event_count = event_count.saturating_add(1);
                    event_bytes = event_bytes.saturating_add(frame.len().saturating_add(1));
                    if event_count > MAX_WORKFLOW_HOST_EVENTS {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "workflow host event count exceeded {MAX_WORKFLOW_HOST_EVENTS}"
                            ),
                        ));
                    }
                    if event_bytes > MAX_WORKFLOW_HOST_EVENT_BYTES {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "workflow host event bytes exceeded {MAX_WORKFLOW_HOST_EVENT_BYTES}"
                            ),
                        ));
                    }

                    let message: WorkflowHostMessage = serde_json::from_slice(&frame)
                        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                    let event = match message {
                        WorkflowHostMessage::Event(event) => event,
                        WorkflowHostMessage::TaskList { task_list_call } => {
                            task_list_call.reply(&workflow_ipc, &task_list_reply)?;
                            continue;
                        }
                    };
                    if let HostEvent::WorkflowFailed { error } = &event {
                        workflow_failed = Some(error.clone());
                    }
                    let is_terminal = matches!(
                        event,
                        HostEvent::WorkflowCompleted { .. } | HostEvent::WorkflowFailed { .. }
                    );
                    on_event(&event)?;
                    if let HostEvent::AgentCall {
                        call_id,
                        call_path,
                        phase,
                        prompt,
                        opts,
                    } = &event
                    {
                        call_tx
                            .try_send(AgentCall {
                                call_id: call_id.clone(),
                                call_path: call_path.clone(),
                                phase: phase.clone(),
                                prompt: prompt.clone(),
                                opts: opts.clone(),
                            })
                            .map_err(|error| {
                                io::Error::other(format!(
                                    "workflow host agent worker queue: {error}"
                                ))
                            })?;
                    }
                    if policy.collect_events {
                        events.push(event);
                    }
                    if is_terminal {
                        on_abort();
                        abort_workers.store(true, Ordering::Release);
                        if startup_finished
                            .recv_timeout(WORKFLOW_HOST_EXIT_GRACE)
                            .is_err()
                        {
                            return Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "workflow host did not finish reading its startup input",
                            ));
                        }
                        return Ok(());
                    }
                }
            })();

            if run_result.is_err() {
                on_abort();
                abort_workers.store(true, Ordering::Release);
                let _ = child.terminate_and_wait();
            }
            drop(call_tx);

            let mut worker_panic = false;
            for handle in worker_handles {
                if handle.join().is_err() {
                    worker_panic = true;
                }
            }
            if worker_panic && run_result.is_ok() {
                on_abort();
                abort_workers.store(true, Ordering::Release);
                let _ = child.terminate_and_wait();
                return Err(io::Error::other("workflow host agent worker panicked"));
            }
            if run_result.is_ok()
                && let Some(error) = read_recorded_error(&fatal_worker_error)?
            {
                on_abort();
                abort_workers.store(true, Ordering::Release);
                let _ = child.terminate_and_wait();
                return Err(io::Error::other(error));
            }
            run_result
        });
        drop(stdin);

        let exit_result = if execution_result.is_ok() {
            child.wait_for_exit(WORKFLOW_HOST_EXIT_GRACE)
        } else {
            child.cached_exit().map(|status| WorkflowHostExit {
                status,
                forced: true,
            })
        };
        drop(frame_rx);
        let stdout_result = join_host_thread(stdout_handle, "stdout frame reader");
        let stderr_result = join_host_thread(stderr_handle, "stderr reader");

        if let Err(error) = execution_result {
            if stdout_closed_early && let Ok(stderr) = stderr_result {
                let start = if stderr.is_truncated() {
                    stderr.retained_head_bytes()
                } else {
                    0
                };
                let stderr =
                    redact_sensitive_text(String::from_utf8_lossy(&stderr.bytes[start..]).trim());
                if !stderr.is_empty() {
                    let start = stderr.ceil_char_boundary(
                        stderr
                            .len()
                            .saturating_sub(MAX_WORKFLOW_HOST_STARTUP_STDERR_BYTES),
                    );
                    return Err(io::Error::new(
                        error.kind(),
                        format!("{error}: {}", &stderr[start..]),
                    ));
                }
            }
            return Err(error);
        }
        stdout_result?;
        let stderr = stderr_result?;
        let exit = exit_result?;
        if exit.forced {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "workflow host did not exit after its terminal event",
            ));
        }

        if let Some(error) = read_recorded_error(&agent_error)? {
            return Err(io::Error::other(error));
        }
        if !exit.status.success() {
            if workflow_failed.is_some() {
                return Ok(events);
            }

            let stderr = format_stderr(stderr);
            let message = if stderr.is_empty() {
                format!("workflow host exited with status {}", exit.status)
            } else {
                format!("workflow host exited with status {}: {stderr}", exit.status)
            };
            return Err(io::Error::other(message));
        }

        Ok(events)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WorkflowHostMessage {
    Event(HostEvent),
    TaskList {
        task_list_call: WorkflowHostTaskListCall,
    },
}

#[derive(Deserialize)]
struct WorkflowHostTaskListCall {
    id: u64,
    request: WorkflowHostTaskListRequest,
}

#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
enum WorkflowHostTaskListRequest {
    Create {
        name: String,
        items: Vec<Value>,
    },
    Claim {
        name: String,
        by: String,
    },
    Complete {
        name: String,
        task_id: String,
        result: Value,
        by: String,
    },
    List {
        name: String,
    },
}

impl WorkflowHostTaskListCall {
    fn reply(self, ipc: &WorkflowIpcContext, reply_path: &Path) -> io::Result<()> {
        use WorkflowHostTaskListRequest::*;

        let result = match self.request {
            Create { name, items } => ipc.create_task_list(&name, items),
            Claim { name, by } => ipc.claim_task(&name, Some(&by)),
            Complete {
                name,
                task_id,
                result,
                by,
            } => ipc.complete_task(&name, &task_id, result, Some(&by)),
            List { name } => ipc.list_tasks(&name),
        };
        let reply = match result {
            Ok(value) => serde_json::json!({ "id": self.id, "value": value }),
            Err(error) => serde_json::json!({ "id": self.id, "error": error }),
        };
        atomic_write(
            reply_path,
            &serde_json::to_vec(&reply)?,
            AtomicWritePolicy::NoFollow,
        )
        .map_err(io::Error::other)
    }
}

enum WorkflowHostFrame {
    Data(Vec<u8>),
    Eof,
    Error(io::Error),
}

struct WorkflowHostExit {
    status: ExitStatus,
    forced: bool,
}

struct WorkflowHostChild {
    child: Option<Child>,
    process_job: ProcessJob,
    exit_status: Option<ExitStatus>,
}

impl WorkflowHostChild {
    fn new(child: Child, process_job: ProcessJob) -> Self {
        Self {
            child: Some(child),
            process_job,
            exit_status: None,
        }
    }

    fn child_mut(&mut self) -> io::Result<&mut Child> {
        self.child
            .as_mut()
            .ok_or_else(|| io::Error::other("workflow host child already reaped"))
    }

    fn cached_exit(&self) -> io::Result<ExitStatus> {
        self.exit_status
            .ok_or_else(|| io::Error::other("workflow host child has no exit status"))
    }

    fn terminate_and_wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.exit_status {
            return Ok(status);
        }
        match self.child_mut()?.try_wait() {
            Ok(Some(status)) => {
                self.exit_status = Some(status);
                self.terminate_process_group();
                return Ok(status);
            }
            Ok(None) | Err(_) => {}
        }
        self.force_terminate_and_wait()
    }

    fn force_terminate_and_wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.exit_status {
            return Ok(status);
        }
        let _ = self.process_job.terminate(137);
        let child = self.child_mut()?;
        deepanvil_tools::process::kill_child_tree(child);
        let status = child.wait()?;
        self.exit_status = Some(status);
        Ok(status)
    }

    fn terminate_process_group(&mut self) {
        let _ = self.process_job.terminate(137);
        if let Some(child) = self.child.as_mut() {
            deepanvil_tools::process::kill_child_tree(child);
        }
    }

    fn wait_for_exit(&mut self, grace: Duration) -> io::Result<WorkflowHostExit> {
        if let Some(status) = self.exit_status {
            return Ok(WorkflowHostExit {
                status,
                forced: false,
            });
        }
        let deadline = Instant::now()
            .checked_add(grace)
            .unwrap_or_else(Instant::now);
