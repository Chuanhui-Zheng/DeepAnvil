use std::io::{self, Read};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::process::CommandExt;

use deepanvil_core::capability::{
    CapabilityProcessClass, CapabilityReceipt, CapabilitySet, EffectiveCapability,
    EnforcementState, SandboxEnforcementDecision,
};
use deepanvil_core::execution_broker::{ExecutionBroker, LaunchError};
use deepanvil_core::retained_output::{
    DEFAULT_RETAINED_OUTPUT_BYTES, RetainedOutput, RetainedOutputSnapshot, read_to_retained,
};
use deepanvil_platform::process::ProcessJob;
use deepanvil_platform::process::read_child_pipe_interruptibly;
use deepanvil_platform::shell::ShellSpec;

pub const DEFAULT_PROCESS_OUTPUT_RETAINED_BYTES_PER_STREAM: usize = DEFAULT_RETAINED_OUTPUT_BYTES;

/// A process group the user can stop at the OS level, independent of any
/// transcript or event persistence. The TUI and the runtime share one
/// process-wide handle so Esc reaches a shell that is stuck in a network
/// syscall even when session persistence is degraded.
#[derive(Clone, Debug, Default)]
pub struct ProcessInterruptHandle {
    pgid: Arc<Mutex<Option<u32>>>,
}

impl ProcessInterruptHandle {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records the current process group. A later registration supersedes the
    /// previous one because the TUI can only be showing one foreground
    /// command at a time.
    pub fn register(&self, pgid: u32) {
        *self
            .pgid
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(pgid);
    }

    /// Clears the handle only when it still belongs to `pgid`, so a finished
    /// process cannot erase a newer registration.
    pub fn clear(&self, pgid: u32) {
        let mut current = self
            .pgid
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *current == Some(pgid) {
            *current = None;
        }
    }

    pub fn current(&self) -> Option<u32> {
        *self
            .pgid
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Kills the registered process group with SIGKILL (or the platform
    /// equivalent) without consulting durable state. Returns whether a
    /// signal was delivered.
    pub fn force_kill(&self) -> bool {
        let Some(pgid) = self.current() else {
            return false;
        };
        let delivered = force_kill_process_group(pgid);
        if delivered {
            self.clear(pgid);
        }
        delivered
    }
}

static GLOBAL_PROCESS_INTERRUPT: OnceLock<ProcessInterruptHandle> = OnceLock::new();

pub fn global_process_interrupt_handle() -> &'static ProcessInterruptHandle {
    GLOBAL_PROCESS_INTERRUPT.get_or_init(ProcessInterruptHandle::new)
}

/// The shared slot behind [`global_process_interrupt_handle`]. Callers that
/// keep their own typed wrapper can hold exactly this `Arc` and therefore see
/// the runtime's registration.
pub fn global_process_interrupt_pgid() -> Arc<Mutex<Option<u32>>> {
    Arc::clone(&global_process_interrupt_handle().pgid)
}

/// Delivers an uncatchable stop to a process group. The negative pid targets
/// the whole group, including children that still share the shell's group.
pub fn force_kill_process_group(pgid: u32) -> bool {
    #[cfg(unix)]
    {
        // SIGKILL cannot be deferred by an uninterruptible network wait once
        // the kernel returns to user space; unlike SIGTERM/SIGINT it leaves no
        // ESC-deferred window.
        return unsafe { libc::kill(-(pgid as i32), libc::SIGKILL) } == 0;
    }
    #[cfg(not(unix))]
    {
        std::process::Command::new("taskkill")
            .args(["/PID", &pgid.to_string(), "/T", "/F"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }
}

/// How long output readers may keep draining after the child exits. A
/// grandchild that inherited the pipe can otherwise keep the reader alive
/// forever and make `wait` appear hung.
const PROCESS_IO_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

struct ProcessInterruptRegistration {
    pgid: u32,
}

impl ProcessInterruptRegistration {
    fn new(pgid: u32) -> Self {
        global_process_interrupt_handle().register(pgid);
        Self { pgid }
    }
}

impl Drop for ProcessInterruptRegistration {
    fn drop(&mut self) {
        global_process_interrupt_handle().clear(self.pgid);
    }
}

/// All production tool subprocesses enter through the execution broker. The
/// returned receipt is deliberately available to callers even when the
/// integration is only advisory on the current host.
pub fn spawn_with_capability(
    command: Command,
    request_id: impl Into<String>,
    cwd: &Path,
    process_class: CapabilityProcessClass,
    capabilities: CapabilitySet,
    enforcement: EnforcementState,
    backend: &'static str,
) -> io::Result<(Child, ProcessJob, CapabilityReceipt)> {
    let profile = if process_class == CapabilityProcessClass::UserTrustedIntegration {
        deepanvil_core::capability::ExecutionProfile::TrustedHost
    } else {
        deepanvil_core::capability::ExecutionProfile::Workspace
    };
    spawn_with_capability_profile(
        command,
        request_id,
        cwd,
        process_class,
        capabilities,
        enforcement,
        backend,
        profile,
    )
}

pub fn spawn_with_capability_profile(
    command: Command,
    request_id: impl Into<String>,
    cwd: &Path,
    process_class: CapabilityProcessClass,
    capabilities: CapabilitySet,
    enforcement: EnforcementState,
    backend: &'static str,
    profile: deepanvil_core::capability::ExecutionProfile,
) -> io::Result<(Child, ProcessJob, CapabilityReceipt)> {
    let request_id = request_id.into();
    let broker = ExecutionBroker::with_backend(enforcement, backend).with_profile(profile);
    spawn_with_broker(
        command,
        request_id,
        cwd,
        process_class,
        capabilities,
        broker,
    )
}

pub fn spawn_with_enforcement_decision_profile(
    command: Command,
    request_id: impl Into<String>,
    cwd: &Path,
    process_class: CapabilityProcessClass,
    capabilities: CapabilitySet,
    decision: SandboxEnforcementDecision,
    profile: deepanvil_core::capability::ExecutionProfile,
) -> io::Result<(Child, ProcessJob, CapabilityReceipt)> {
    let broker = ExecutionBroker::with_enforcement_decision(decision).with_profile(profile);
    spawn_with_broker(
        command,
        request_id.into(),
        cwd,
        process_class,
        capabilities,
        broker,
    )
}

fn spawn_with_broker(
    command: Command,
    request_id: String,
    cwd: &Path,
    process_class: CapabilityProcessClass,
    capabilities: CapabilitySet,
    broker: ExecutionBroker,
) -> io::Result<(Child, ProcessJob, CapabilityReceipt)> {
    let launched = if process_class == CapabilityProcessClass::UserTrustedIntegration {
        broker.launch_user_trusted(command, request_id, cwd.to_path_buf(), capabilities)
    } else {
        let request = deepanvil_core::capability::CapabilityRequest::new(
            request_id,
            process_class,
            capabilities.clone(),
            cwd.to_path_buf(),
        );
        let effective = EffectiveCapability::resolve(
            request,
            capabilities,
            deepanvil_core::approval_types::ApprovalMode::FullAuto,
        )
        .map_err(|error| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("invalid process capability: {error:?}"),
            )
        })?;
        broker.launch(command, effective)
    };
    launched
        .map(|launched| (launched.child, launched.process_job, launched.receipt))
        .map_err(map_launch_error)
}

fn map_launch_error(error: LaunchError) -> io::Error {
    match error {
        LaunchError::Cwd(error) => error,
        LaunchError::Spawn(error) => error,
        LaunchError::EnforcementUnavailable { backend, evidence } => io::Error::new(
            io::ErrorKind::Unsupported,
            crate::sandbox::enforcement_unavailable_message(&backend, &evidence),
        ),
        LaunchError::EnforcementAdvisory => io::Error::new(
            io::ErrorKind::PermissionDenied,
            "process sandbox would be advisory for this process class",
        ),
        LaunchError::UntrustedProcessClass => io::Error::new(
            io::ErrorKind::PermissionDenied,
            "trusted process class requires the explicit user-trusted launcher",
        ),
        LaunchError::NetworkTargetsUnsupported => io::Error::new(
            io::ErrorKind::Unsupported,
            "target-scoped network capabilities are not supported by the selected backend",
        ),
        LaunchError::RemoteBackendUnavailable => io::Error::new(
            io::ErrorKind::Unsupported,
            "remote sandbox execution requested but no remote backend is available",
        ),
        LaunchError::CapabilityCeilingExceeded => io::Error::new(
            io::ErrorKind::PermissionDenied,
            "process capability exceeds the broker hard ceiling",
        ),
    }
}

/// Starts one of DeepAnvil's own helper processes (git and the clipboard tools). They never need DeepAnvil's credentials, and a repository's git hooks
/// run inside git, so the credentials are removed first (#178).
pub fn spawn_user_trusted(
    mut command: Command,
    request_id: impl Into<String>,
    cwd: &Path,
) -> io::Result<(Child, ProcessJob, CapabilityReceipt)> {
    deepanvil_platform::process::remove_credential_env(&mut command);
    spawn_with_capability(
        command,
        request_id,
        cwd,
        CapabilityProcessClass::UserTrustedIntegration,
        CapabilitySet::read_only(),
        EnforcementState::Advisory,
        "user-trusted-integration",
    )
}

/// Starts a user-owned helper that must run without the application's terminal.
pub fn spawn_user_trusted_without_terminal(
    mut command: Command,
    request_id: impl Into<String>,
    cwd: &Path,
) -> io::Result<(Child, ProcessJob, CapabilityReceipt)> {
    deepanvil_platform::process::remove_credential_env(&mut command);
    let broker =
        ExecutionBroker::with_backend(EnforcementState::Advisory, "user-trusted-integration")
            .with_profile(deepanvil_core::capability::ExecutionProfile::TrustedHost);
    let launch = broker
        .launch_user_trusted_without_terminal(command, request_id, cwd, CapabilitySet::read_only())
        .map_err(map_launch_error)?;
    Ok((launch.child, launch.process_job, launch.receipt))
}

pub fn shell_command(shell: &ShellSpec, script: &str) -> Command {
    shell.command(script).to_command()
}

pub struct CommandOutput {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub stdout_observed_bytes: usize,
    pub stderr_observed_bytes: usize,
    pub stdout_omitted_bytes: usize,
    pub stdout_head_bytes: usize,
    pub stderr_omitted_bytes: usize,
    pub status: ExitStatus,
    pub timed_out: bool,
    pub termination: CommandTermination,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommandTermination {
    Exited,
    TimedOut,
    Cancelled,
}

#[derive(Clone, Copy, Debug)]
pub struct BoundedLine<'a> {
    pub bytes: &'a [u8],
    pub observed_bytes: usize,
    pub omitted_bytes: usize,
}

#[derive(Debug)]
pub struct LineCommandOutput<T> {
    pub value: T,
    pub stdout_observed_bytes: usize,
    pub stdout_omitted_bytes: usize,
    pub oversized_lines: usize,
    pub stderr: Vec<u8>,
    pub stderr_observed_bytes: usize,
    pub stderr_omitted_bytes: usize,
    pub status: ExitStatus,
    pub timed_out: bool,
    /// The caller asked for the child to be stopped, and it was.
    pub cancelled: bool,
}

impl CommandOutput {
    pub fn stdout_text(&self) -> String {
        render_retained_text(&self.stdout, self.stdout_omitted_bytes)
    }

    pub fn stderr_text(&self) -> String {
        render_retained_text(&self.stderr, self.stderr_omitted_bytes)
    }

    pub fn output_was_omitted(&self) -> bool {
        self.stdout_omitted_bytes > 0 || self.stderr_omitted_bytes > 0
    }
}

impl<T> LineCommandOutput<T> {
    pub fn stderr_text(&self) -> String {
        render_retained_text(&self.stderr, self.stderr_omitted_bytes)
    }

    pub fn output_was_omitted(&self) -> bool {
        self.stdout_omitted_bytes > 0 || self.stderr_omitted_bytes > 0
    }
}

fn render_retained_text(bytes: &[u8], omitted_bytes: usize) -> String {
    if omitted_bytes == 0 {
        return String::from_utf8_lossy(bytes).to_string();
    }
    let split = bytes.len().div_ceil(2);
    format!(
        "{}\n[{omitted_bytes} bytes of output omitted]\n{}",
        String::from_utf8_lossy(&bytes[..split]),
        String::from_utf8_lossy(&bytes[split..])
    )
}

pub fn preserve_ingress_omission_notice(output: String, omitted_bytes: usize) -> String {
    if omitted_bytes == 0 || output.contains("bytes of output omitted") {
        return output;
    }
    let compacted = "\n[... tool output micro-compacted ...]\n";
    let notice = format!(
        "\n[{omitted_bytes} bytes of output omitted at ingress; retained output micro-compacted]\n"
    );
    if output.contains(compacted) {
        output.replacen(compacted, &notice, 1)
    } else {
        format!("{output}{notice}")
    }
}

pub fn wait_for_child_output_with_timeout(
    child: Child,
    process_job: ProcessJob,
    timeout: Duration,
) -> io::Result<CommandOutput> {
    wait_for_child_output_with_timeout_or_cancel(child, process_job, timeout, || false)
}

pub fn wait_for_child_output_with_timeout_or_cancel(
    child: Child,
    process_job: ProcessJob,
    timeout: Duration,
    should_cancel: impl Fn() -> bool,
) -> io::Result<CommandOutput> {
    wait_for_child_output_or_cancel(child, process_job, Some(timeout), should_cancel)
}

/// Waits for the child and collects its output. With no `timeout` there is
/// no deadline: the child runs until it exits or `should_cancel` stops it.
pub fn wait_for_child_output_or_cancel(
    child: Child,
    process_job: ProcessJob,
    timeout: Option<Duration>,
    should_cancel: impl Fn() -> bool,
) -> io::Result<CommandOutput> {
    wait_for_child_output_with_limit(
        child,
        process_job,
        timeout,
        should_cancel,
        DEFAULT_PROCESS_OUTPUT_RETAINED_BYTES_PER_STREAM,
        PROCESS_IO_DRAIN_TIMEOUT,
        true,
    )
}

/// Like [`wait_for_child_output_or_cancel`], but with an explicit bound on
/// how long inherited pipe readers may keep draining after the child exits.
pub fn wait_for_child_output_or_cancel_with_drain_timeout(
    child: Child,
    process_job: ProcessJob,
    timeout: Option<Duration>,
    should_cancel: impl Fn() -> bool,
    drain_timeout: Duration,
) -> io::Result<CommandOutput> {
    wait_for_child_output_with_limit(
        child,
        process_job,
        timeout,
        should_cancel,
        DEFAULT_PROCESS_OUTPUT_RETAINED_BYTES_PER_STREAM,
        drain_timeout,
        true,
    )
}

pub fn wait_for_child_output_with_timeout_or_cancel_and_limit(
    child: Child,
    process_job: ProcessJob,
    timeout: Duration,
    should_cancel: impl Fn() -> bool,
    max_retained_bytes_per_stream: usize,
) -> io::Result<CommandOutput> {
    wait_for_child_output_with_limit(
        child,
        process_job,
        Some(timeout),
        should_cancel,
        max_retained_bytes_per_stream,
        PROCESS_IO_DRAIN_TIMEOUT,
        true,
    )
}

/// Collects output from a background helper without taking the foreground
/// command's interrupt target. Its own deadline still stops the process tree.
pub fn wait_for_background_child_output(
    child: Child,
    process_job: ProcessJob,
    timeout: Duration,
    max_retained_bytes_per_stream: usize,
) -> io::Result<CommandOutput> {
    wait_for_background_child_output_or_cancel(
        child,
        process_job,
        timeout,
        max_retained_bytes_per_stream,
        || false,
    )
}

pub fn wait_for_background_child_output_or_cancel(
    child: Child,
    process_job: ProcessJob,
    timeout: Duration,
    max_retained_bytes_per_stream: usize,
    should_cancel: impl Fn() -> bool,
) -> io::Result<CommandOutput> {
    wait_for_child_output_with_limit(
        child,
        process_job,
        Some(timeout),
        should_cancel,
        max_retained_bytes_per_stream,
        PROCESS_IO_DRAIN_TIMEOUT,
        false,
    )
}

fn wait_for_child_output_with_limit(
    mut child: Child,
    process_job: ProcessJob,
    timeout: Option<Duration>,
    should_cancel: impl Fn() -> bool,
    max_retained_bytes_per_stream: usize,
    drain_timeout: Duration,
    foreground: bool,
) -> io::Result<CommandOutput> {
    let stdout = match child.stdout.take() {
        Some(stdout) => stdout,
        None => {
            return child_setup_error(&mut child, &process_job, "child process has no stdout");
        }
    };
    let stderr = match child.stderr.take() {
        Some(stderr) => stderr,
        None => {
            return child_setup_error(&mut child, &process_job, "child process has no stderr");
        }
    };

    #[cfg(unix)]
    if let Err(error) = set_nonblocking(&stdout).and_then(|()| set_nonblocking(&stderr)) {
        terminate_child_tree(&mut child, &process_job);
        let _ = child.wait();
        return Err(error);
    }

    let registration = foreground.then(|| ProcessInterruptRegistration::new(child.id()));
    let reader_stop = Arc::new(AtomicBool::new(false));
    let drain_deadline = Arc::new(Mutex::new(None::<Instant>));
    let stdout_handle = spawn_stoppable_reader(
        stdout,
        max_retained_bytes_per_stream,
        Arc::clone(&reader_stop),
        Arc::clone(&drain_deadline),
    );
    let stderr_handle = spawn_stoppable_reader(
        stderr,
        max_retained_bytes_per_stream,
        Arc::clone(&reader_stop),
        Arc::clone(&drain_deadline),
    );

    let status = wait_for_child_and_readers(
        &mut child,
        &process_job,
        timeout,
        should_cancel,
        || stdout_handle.is_finished() && stderr_handle.is_finished(),
        reader_stop.as_ref(),
        &drain_deadline,
        drain_timeout,
    );

    stop_reader_drain(reader_stop.as_ref(), &drain_deadline, drain_timeout);
    let stdout = join_reader_until(
        stdout_handle,
        "stdout",
        drain_deadline.as_ref(),
        max_retained_bytes_per_stream,
    );
    let stderr = join_reader_until(
        stderr_handle,
        "stderr",
        drain_deadline.as_ref(),
        max_retained_bytes_per_stream,
    );
    drop(registration);
    let (status, termination) = status?;
    let stdout = stdout?;
    let stderr = stderr?;

    Ok(CommandOutput {
        stdout_head_bytes: stdout.retained_head_bytes(),
        stdout: stdout.bytes,
        stderr: stderr.bytes,
        stdout_observed_bytes: stdout.observed_bytes,
        stderr_observed_bytes: stderr.observed_bytes,
        stdout_omitted_bytes: stdout.omitted_bytes,
        stderr_omitted_bytes: stderr.omitted_bytes,
        status,
        timed_out: termination == CommandTermination::TimedOut,
        termination,
    })
}

pub fn wait_for_child_stdout_lines_with_timeout<T, F>(
    child: Child,
    process_job: ProcessJob,
    timeout: Duration,
    max_line_bytes: usize,
    initial: T,
    on_line: F,
) -> io::Result<LineCommandOutput<T>>
where
    T: Send + 'static,
    F: FnMut(&mut T, BoundedLine<'_>) -> io::Result<()> + Send + 'static,
{
    wait_for_child_stdout_lines_with_timeout_or_cancel(
        child,
        process_job,
        timeout,
        max_line_bytes,
        DEFAULT_PROCESS_OUTPUT_RETAINED_BYTES_PER_STREAM,
        initial,
        || false,
        on_line,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn wait_for_child_stdout_lines_with_timeout_or_cancel<T, F>(
    mut child: Child,
    process_job: ProcessJob,
    timeout: Duration,
    max_line_bytes: usize,
    max_retained_stderr_bytes: usize,
    initial: T,
    should_cancel: impl Fn() -> bool,
    on_line: F,
) -> io::Result<LineCommandOutput<T>>
where
    T: Send + 'static,
    F: FnMut(&mut T, BoundedLine<'_>) -> io::Result<()> + Send + 'static,
{
    let stdout = match child.stdout.take() {
        Some(stdout) => stdout,
        None => {
            return child_setup_error(&mut child, &process_job, "child process has no stdout");
        }
    };
    let stderr = match child.stderr.take() {
        Some(stderr) => stderr,
        None => {
            return child_setup_error(&mut child, &process_job, "child process has no stderr");
        }
    };

    #[cfg(unix)]
    if let Err(error) = set_nonblocking(&stdout).and_then(|()| set_nonblocking(&stderr)) {
        terminate_child_tree(&mut child, &process_job);
        let _ = child.wait();
        return Err(error);
    }

    let registration = ProcessInterruptRegistration::new(child.id());
    let reader_stop = Arc::new(AtomicBool::new(false));
    let drain_deadline = Arc::new(Mutex::new(None::<Instant>));
    let stdout_handle = spawn_bounded_line_reader(
        stdout,
        max_line_bytes,
        initial,
        on_line,
        Arc::clone(&reader_stop),
        Arc::clone(&drain_deadline),
    );
    let stderr_handle = spawn_stoppable_reader(
        stderr,
        max_retained_stderr_bytes,
        Arc::clone(&reader_stop),
        Arc::clone(&drain_deadline),
    );
    let status = wait_for_child_and_readers(
        &mut child,
        &process_job,
        Some(timeout),
        should_cancel,
        || stdout_handle.is_finished() && stderr_handle.is_finished(),
        reader_stop.as_ref(),
        &drain_deadline,
        PROCESS_IO_DRAIN_TIMEOUT,
    );

    stop_reader_drain(
        reader_stop.as_ref(),
        &drain_deadline,
        PROCESS_IO_DRAIN_TIMEOUT,
    );
    let stdout = stdout_handle
        .join()
        .map_err(|_| io::Error::other("stdout line reader thread panicked"));
    let stderr = join_reader_until(
        stderr_handle,
        "stderr",
        drain_deadline.as_ref(),
        max_retained_stderr_bytes,
    );
    drop(registration);
    let (status, termination) = status?;
    let stdout = stdout??;
    let stderr = stderr?;

    Ok(LineCommandOutput {
        value: stdout.value,
        stdout_observed_bytes: stdout.observed_bytes,
        stdout_omitted_bytes: stdout.omitted_bytes,
        oversized_lines: stdout.oversized_lines,
        stderr: stderr.bytes,
        stderr_observed_bytes: stderr.observed_bytes,
        stderr_omitted_bytes: stderr.omitted_bytes,
        status,
        timed_out: termination == CommandTermination::TimedOut,
        cancelled: termination == CommandTermination::Cancelled,
    })
}

fn wait_for_child_and_readers(
    child: &mut Child,
    process_job: &ProcessJob,
    timeout: Option<Duration>,
    should_cancel: impl Fn() -> bool,
    readers_finished: impl Fn() -> bool,
    reader_stop: &AtomicBool,
    drain_deadline: &Mutex<Option<Instant>>,
    drain_timeout: Duration,
) -> io::Result<(ExitStatus, CommandTermination)> {
    let deadline = timeout.map(|timeout| {
        Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(Instant::now)
    });
    let mut status = None;

    loop {
        if status.is_none() {
            status = try_observe_child_exit(
                child,
                process_job,
                reader_stop,
                drain_deadline,
                drain_timeout,
            )?;
        }
        if let Some(exit_status) = status
            && readers_finished()
        {
            return Ok((exit_status, CommandTermination::Exited));
        }
        if should_cancel() {
            if status.is_none() {
                status = try_observe_child_exit(
                    child,
                    process_job,
                    reader_stop,
                    drain_deadline,
                    drain_timeout,
                )?;
            }
            let termination = if status.is_some() {
                CommandTermination::Exited
            } else {
                CommandTermination::Cancelled
            };
            if status.is_none() {
                stop_child_tree(child, process_job);
                status = Some(child.wait()?);
            }
            stop_reader_drain(reader_stop, drain_deadline, drain_timeout);
            return Ok((status.expect("cancelled child status"), termination));
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            if status.is_none() {
                status = try_observe_child_exit(
                    child,
                    process_job,
                    reader_stop,
                    drain_deadline,
                    drain_timeout,
                )?;
            }
            let termination = if status.is_some() {
                CommandTermination::Exited
            } else {
                CommandTermination::TimedOut
            };
            if status.is_none() {
                stop_child_tree(child, process_job);
                status = Some(child.wait()?);
            }
            stop_reader_drain(reader_stop, drain_deadline, drain_timeout);
            return Ok((status.expect("timed out child status"), termination));
        }
        // A reader that ignores the drain deadline must not make the caller
        // wait forever after the child has gone.
        if status.is_some() && drain_expired(drain_deadline) {
            stop_reader_drain(reader_stop, drain_deadline, drain_timeout);
            return Ok((
                status.expect("exited child status"),
                CommandTermination::Exited,
            ));
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn try_observe_child_exit(
    child: &mut Child,
    process_job: &ProcessJob,
    reader_stop: &AtomicBool,
    drain_deadline: &Mutex<Option<Instant>>,
    drain_timeout: Duration,
) -> io::Result<Option<ExitStatus>> {
    match child.try_wait() {
        Ok(Some(exit_status)) => {
            let _ = process_job.terminate(1);
            #[cfg(unix)]
            signal_process_group(process_job.process_group_id(), libc::SIGTERM);
            stop_reader_drain(reader_stop, drain_deadline, drain_timeout);
            Ok(Some(exit_status))
        }
        Ok(None) => Ok(None),
        Err(error) => {
            terminate_child_tree(child, process_job);
            let _ = child.wait();
            stop_reader_drain(reader_stop, drain_deadline, drain_timeout);
            Err(error)
        }
    }
}

fn stop_reader_drain(
