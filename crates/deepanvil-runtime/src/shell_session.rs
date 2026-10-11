use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
#[cfg(unix)]
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Stdio};
use std::str;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::{Duration, Instant};

use deepanvil_core::task_types::TaskStatus;
use deepanvil_platform::process::ProcessJob;
#[cfg(windows)]
use deepanvil_platform::shell::PowerShellEdition;
use deepanvil_platform::shell::{ShellKind, ShellResolver, ShellSpec};
use deepanvil_platform::terminal::native_pty_supported;
#[cfg(windows)]
use deepanvil_platform::terminal::{
    WindowsPtyChild, WindowsPtyInput, spawn_windows_pty, spawn_windows_pty_detached,
};
#[cfg(windows)]
use deepanvil_windows_sandbox::{
    CapabilityStore, SandboxFilesystemMode, SandboxSpawnRequest, SandboxedChild, SandboxedPty,
    SandboxedPtyInput, WindowsSandboxPlan, WindowsSandboxPolicyInput,
};
use uuid::Uuid;

use crate::execution_broker::{ExecutionBroker, LaunchError};
use crate::task_output::{TaskOutputRead, TaskOutputStore};
use crate::tasks::{TaskLifetime, TaskRegistry};
use deepanvil_core::capability::{
    CapabilityProcessClass, CapabilityReceipt, CapabilityRequest, CapabilitySet,
    EffectiveCapability, EnforcementState,
};

#[cfg(unix)]
use std::os::unix::io::AsRawFd;
#[cfg(unix)]
use std::os::unix::io::FromRawFd;
#[cfg(unix)]
use std::os::unix::process::CommandExt;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;

const SHELL_OUTPUT_READ_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub struct ShellSessionCommand {
    pub command: String,
    pub argv: Option<Vec<String>>,
    pub cwd: PathBuf,
    pub additional_readable_directories: Vec<PathBuf>,
    pub additional_working_directories: Vec<PathBuf>,
    pub denied_working_directories: Vec<PathBuf>,
    pub allowed_unix_socket_roots: Vec<PathBuf>,
    /// Paths that stay read-only inside a one-shot `.git` grant, so a granted
    /// command cannot plant code that runs outside the sandbox later.
    pub metadata_read_only_paths: Vec<PathBuf>,
    pub env: BTreeMap<String, Option<String>>,
    pub description: String,
    pub terminal: ShellTerminalMode,
    pub sandbox: ShellSandboxMode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShellTerminalMode {
    Pipe,
    Pty {
        cols: Option<u16>,
        rows: Option<u16>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShellSandboxMode {
    WorkspaceWrite {
        network_access: bool,
        exclude_tmpdir_env_var: bool,
        exclude_slash_tmp: bool,
    },
    ReadOnly {
        network_access: bool,
        allow_global_read: bool,
    },
    DangerFullAccess,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShellRuntimeCapabilities {
    pub platform: &'static str,
    pub supports_pty: bool,
    pub supports_pty_resize: bool,
    pub fallback_terminal_mode: ShellTerminalMode,
    pub command_exec_streaming_requires_process_id: bool,
}

impl Default for ShellSandboxMode {
    fn default() -> Self {
        Self::WorkspaceWrite {
            network_access: true,
            exclude_tmpdir_env_var: false,
            exclude_slash_tmp: false,
        }
    }
}

pub fn shell_runtime_capabilities() -> ShellRuntimeCapabilities {
    ShellRuntimeCapabilities {
        platform: shell_runtime_platform(),
        supports_pty: native_pty_supported(),
        supports_pty_resize: native_pty_supported(),
        fallback_terminal_mode: ShellTerminalMode::pipe(),
        command_exec_streaming_requires_process_id: true,
    }
}

fn shell_runtime_platform() -> &'static str {
    #[cfg(target_os = "macos")]
    {
        "macos"
    }
    #[cfg(target_os = "linux")]
    {
        "linux"
    }
    #[cfg(target_os = "windows")]
    {
        "windows"
    }
    #[cfg(all(
        not(target_os = "macos"),
        not(target_os = "linux"),
        not(target_os = "windows")
    ))]
    {
        std::env::consts::OS
    }
}

impl ShellTerminalMode {
    pub fn pipe() -> Self {
        Self::Pipe
    }

    pub fn pty(cols: Option<u16>, rows: Option<u16>) -> Self {
        Self::Pty { cols, rows }
    }

    pub fn is_pty(self) -> bool {
        matches!(self, Self::Pty { .. })
    }

    pub fn size(self) -> (Option<u16>, Option<u16>) {
        match self {
            Self::Pipe => (None, None),
            Self::Pty { cols, rows } => (cols, rows),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pipe => "pipe",
            Self::Pty { .. } => "pty",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShellSessionHandle {
    pub id: String,
    pub task_id: String,
    pub requested_terminal: ShellTerminalMode,
    pub effective_terminal: ShellTerminalMode,
    pub capability_receipt: CapabilityReceipt,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShellSessionOutput {
    pub id: String,
    pub task_id: String,
    pub stdout: String,
    pub stderr: String,
    pub exit_code: Option<i32>,
    pub status: TaskStatus,
    pub termination: ShellSessionTermination,
    pub(crate) exited_at: Option<Instant>,
    pub requested_terminal: ShellTerminalMode,
    pub effective_terminal: ShellTerminalMode,
}

#[derive(Debug)]
pub(crate) struct ShellSessionFinishError {
    pub(crate) session_id: String,
    source: io::Error,
}

impl std::fmt::Display for ShellSessionFinishError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "failed to finish shell session '{}': {}",
            self.session_id, self.source
        )
    }
}

impl std::error::Error for ShellSessionFinishError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

impl ShellSessionFinishError {
    pub(crate) fn from_io(error: &io::Error) -> Option<&Self> {
        error.get_ref()?.downcast_ref()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShellSessionTermination {
    Running,
    Exited,
    Cancelled,
    TimedOut,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShellSessionSnapshot {
    pub id: String,
    pub task_id: String,
    pub command: String,
    pub description: String,
    pub status: TaskStatus,
    pub requested_terminal: ShellTerminalMode,
    pub effective_terminal: ShellTerminalMode,
}

pub struct RuntimeShellSessionManager {
    tasks: TaskRegistry,
    output_store: TaskOutputStore,
    foreign_output_stores: HashMap<String, TaskOutputStore>,
    sessions: HashMap<String, ShellSession>,
}

struct ShellSession {
    tasks: TaskRegistry,
    task_id: String,
    command: String,
    description: String,
    child: ShellChild,
    exited_at: Option<Instant>,
    process_job: ProcessJob,
    stdin: ShellInput,
    output_store: TaskOutputStore,
    stdout_handle: Option<thread::JoinHandle<()>>,
    stderr_handle: Option<thread::JoinHandle<()>>,
    reader_stop: Arc<AtomicBool>,
    requested_terminal: ShellTerminalMode,
    effective_terminal: ShellTerminalMode,
    capability_receipt: CapabilityReceipt,
    interrupt_pgid: u32,
}

struct SpawnedShellChild {
    child: Option<ShellChild>,
}

enum ShellInput {
    Pipe(Option<ChildStdin>),
    #[cfg(windows)]
    WindowsSandbox(Option<std::fs::File>),
    #[cfg(windows)]
    WindowsSandboxPty(SandboxedPtyInput),
    #[cfg(unix)]
    UnixPty(File),
    #[cfg(windows)]
    WindowsPty(WindowsPtyInput),
}

enum ShellChild {
    Process(Child),
    #[cfg(windows)]
    WindowsDetached(deepanvil_platform::process::ScopedChild),
    #[cfg(windows)]
    WindowsSandbox(SandboxedChild),
    #[cfg(windows)]
    WindowsSandboxPty(SandboxedPty),
    #[cfg(windows)]
    WindowsPty(WindowsPtyChild),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ShellExitStatus {
    success: bool,
    code: Option<i32>,
}

impl RuntimeShellSessionManager {
    pub fn new(tasks: TaskRegistry) -> Self {
        let output_store = TaskOutputStore::for_tasks(&tasks);
        Self::with_output_store(tasks, output_store)
    }

    pub fn with_output_store(tasks: TaskRegistry, output_store: TaskOutputStore) -> Self {
        Self {
            tasks,
            output_store,
            foreign_output_stores: HashMap::new(),
            sessions: HashMap::new(),
        }
    }

    pub fn output_store(&self) -> TaskOutputStore {
        self.output_store.clone()
    }

    pub fn capability_receipt(&self, id: &str) -> io::Result<CapabilityReceipt> {
        self.sessions
            .get(id)
            .map(|session| session.capability_receipt.clone())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("shell session '{id}' not found"),
                )
            })
    }

    pub fn spawn(&mut self, command: ShellSessionCommand) -> io::Result<ShellSessionHandle> {
        self.spawn_with_metadata_roots(command, Vec::new())
    }

    pub(crate) fn spawn_with_metadata_roots(
        &mut self,
        command: ShellSessionCommand,
        metadata_writable_directories: Vec<PathBuf>,
    ) -> io::Result<ShellSessionHandle> {
        self.spawn_with_task_registry_and_metadata_roots_inner(
            command,
            metadata_writable_directories,
            self.tasks.clone(),
            false,
        )
    }

    pub(crate) fn spawn_with_metadata_roots_and_lifetime(
        &mut self,
        command: ShellSessionCommand,
        metadata_writable_directories: Vec<PathBuf>,
        lifetime: TaskLifetime,
    ) -> io::Result<ShellSessionHandle> {
        self.spawn_with_task_registry_and_metadata_roots_inner(
            command,
            metadata_writable_directories,
            self.tasks.clone(),
            lifetime == TaskLifetime::Workspace,
        )
    }

    pub fn spawn_with_task_registry(
        &mut self,
        command: ShellSessionCommand,
        tasks: TaskRegistry,
    ) -> io::Result<ShellSessionHandle> {
        self.spawn_with_task_registry_and_metadata_roots_inner(command, Vec::new(), tasks, false)
    }

    pub(crate) fn spawn_with_task_registry_and_metadata_roots(
        &mut self,
        command: ShellSessionCommand,
        metadata_writable_directories: Vec<PathBuf>,
        tasks: TaskRegistry,
    ) -> io::Result<ShellSessionHandle> {
        self.spawn_with_task_registry_and_metadata_roots_inner(
            command,
            metadata_writable_directories,
            tasks,
            false,
        )
    }

    fn spawn_with_task_registry_and_metadata_roots_inner(
        &mut self,
        command: ShellSessionCommand,
        metadata_writable_directories: Vec<PathBuf>,
        tasks: TaskRegistry,
        detached: bool,
    ) -> io::Result<ShellSessionHandle> {
        let storage_root = tasks.output_storage_root()?;
        let foreign_scope = tasks.session_id() != self.tasks.session_id()
            || self.tasks.output_storage_root().ok() != Some(storage_root);
        let requested_terminal = command.terminal;
        let description = command.description.clone();
        let task = tasks.create_shell(description.clone(), command.command.clone());
        tasks.mark_running(&task.id).map_err(io::Error::other)?;
        let id = format!("shell-{}", Uuid::new_v4());
        let task_output = if foreign_scope {
            TaskOutputStore::for_tasks(&tasks)
        } else {
            self.output_store.clone()
        };
        if let Err(error) = task_output.register_shell(
            &id,
            &task.id,
            requested_terminal.is_pty(),
            requested_terminal.is_pty(),
        ) {
            let _ = tasks.fail(&task.id, format!("failed to archive shell output: {error}"));
            return Err(error);
        }
        let cleanup_tasks = tasks.clone();
        let task_id = task.id.clone();
        let result = (|| {
            let shell = ShellResolver::for_current_host_in(command.cwd.clone())
                .resolve_from_environment()
                .map_err(io::Error::other)?;
            // An argv request is launched directly by the native adapter on
            // Windows; it does not depend on the user's configured shell
            // dialect. Shell eligibility checks must only inspect shell-script
            // requests, otherwise a PowerShell 5.1 installation would reject
            // safe commands such as `node -e ...` before the AppContainer starts.
            if command.argv.is_none() {
                ensure_shell_sandbox_supported(shell.kind(), command.sandbox)?;
            }
            let uses_seatbelt = cfg!(target_os = "macos")
                && !matches!(command.sandbox, ShellSandboxMode::DangerFullAccess);
            let capability =
                shell_effective_capability(&command, &task.id, &metadata_writable_directories)?;
            let execution_profile = if matches!(command.sandbox, ShellSandboxMode::DangerFullAccess)
            {
                deepanvil_core::capability::ExecutionProfile::TrustedHost
            } else {
                deepanvil_core::capability::ExecutionProfile::Workspace
            };
            let ceiling = shell_capability_ceiling(&command, &metadata_writable_directories);
            let broker = if matches!(command.sandbox, ShellSandboxMode::DangerFullAccess) {
                ExecutionBroker::with_backend_and_ceiling(
                    EnforcementState::Advisory,
                    "trusted-host",
                    ceiling,
                )
            } else if cfg!(target_os = "windows") {
                // The Windows branch below uses the native AppContainer/Job
                // adapter rather than the generic command builder.
                ExecutionBroker::with_backend_and_ceiling(
                    EnforcementState::Enforced,
                    "windows-sandbox",
                    ceiling,
                )
            } else {
                ExecutionBroker::with_enforcement_decision_and_ceiling(
                    deepanvil_tools::sandbox::enforcement_decision(),
                    ceiling,
                )
            }
            .with_profile(execution_profile);

            #[cfg(windows)]
            if !matches!(command.sandbox, ShellSandboxMode::DangerFullAccess) {
                let restricted = spawn_windows_sandbox(
                    &command,
                    &metadata_writable_directories,
                    &shell,
                    &broker,
                    &capability,
                    detached,
                );
                let (
                    child,
                    process_job,
                    stdin,
                    stdout_reader,
                    stderr_reader,
                    effective_terminal,
                    capability_receipt,
                ) = match restricted {
                    Ok(value) => value,
                    Err(error) => {
                        let _ = tasks.fail(&task.id, format!("failed to run shell: {error}"));
                        return Err(error);
                    }
                };
                let output_store = task_output.clone();
                let reader_stop = Arc::new(AtomicBool::new(false));
                let stdout_handle = Some(spawn_output_reader(
                    stdout_reader,
                    output_store.clone(),
                    task.id.clone(),
                    ShellOutputStream::Stdout,
                    Arc::clone(&reader_stop),
                    false,
                ));
                let stderr_handle = stderr_reader.map(|reader| {
                    spawn_output_reader(
                        reader,
                        output_store.clone(),
                        task.id.clone(),
                        ShellOutputStream::Stderr,
                        Arc::clone(&reader_stop),
                        false,
                    )
                });
                let interrupt_pgid = child.id()?;
                deepanvil_tools::process::global_process_interrupt_handle().register(interrupt_pgid);
                if let Err(error) = tasks.mark_worker_spawned(&task.id, interrupt_pgid) {
                    cleanup_failed_shell_start(
                        child,
                        process_job,
                        stdin,
                        reader_stop,
                        stdout_handle,
                        stderr_handle,
                    );
                    deepanvil_tools::process::global_process_interrupt_handle().clear(interrupt_pgid);
                    let error = io::Error::other(error);
                    let _ = tasks.fail(&task.id, format!("failed to run shell: {error}"));
                    return Err(error);
                }
                self.sessions.insert(
                    id.clone(),
                    ShellSession {
                        exited_at: None,
                        tasks,
                        task_id: task.id.clone(),
                        command: command.command.clone(),
                        description,
                        child,
                        process_job,
                        stdin,
                        output_store,
                        stdout_handle,
                        stderr_handle,
                        reader_stop,
                        requested_terminal,
                        effective_terminal,
                        capability_receipt: capability_receipt.clone(),
                        interrupt_pgid,
                    },
                );
                return Ok(ShellSessionHandle {
                    id,
                    task_id: task.id,
                    requested_terminal,
                    effective_terminal,
                    capability_receipt,
                });
            }

            let mut process = match command.sandbox {
                ShellSandboxMode::WorkspaceWrite {
                    network_access,
                    exclude_tmpdir_env_var,
                    exclude_slash_tmp,
                } => deepanvil_tools::sandbox::workspace_write_bash_command(
                    deepanvil_tools::sandbox::WorkspaceWriteSandboxCommandContext {
                        command: &command.command,
                        cwd: &command.cwd,
                        readable_roots: &command.additional_readable_directories,
                        additional_roots: &command.additional_working_directories,
                        metadata_writable_roots: &metadata_writable_directories,
                        metadata_read_only_paths: &command.metadata_read_only_paths,
                        denied_roots: &command.denied_working_directories,
                        network_access,
                        exclude_tmpdir_env_var,
                        exclude_slash_tmp,
                        allowed_unix_socket_roots: &command.allowed_unix_socket_roots,
                    },
                ),
                ShellSandboxMode::ReadOnly {
                    network_access,
                    allow_global_read,
                } => deepanvil_tools::sandbox::read_only_bash_command(
                    deepanvil_tools::sandbox::ReadOnlySandboxCommandContext {
                        command: &command.command,
                        cwd: &command.cwd,
                        readable_roots: &command.additional_readable_directories,
                        additional_roots: &command.additional_working_directories,
                        metadata_writable_roots: &metadata_writable_directories,
                        denied_roots: &command.denied_working_directories,
                        network_access,
                        allow_global_read,
                        allowed_unix_socket_roots: &command.allowed_unix_socket_roots,
                    },
                ),
                ShellSandboxMode::DangerFullAccess => session_command(&shell, &command),
            };
            // Before the session's own variables: a key the caller passes on
            // purpose is its choice, an inherited one is not.
            deepanvil_platform::process::remove_credential_env(&mut process);
            for (key, value) in &command.env {
                match value {
                    Some(value) => {
                        process.env(key, value);
                    }
                    None => {
                        process.env_remove(key);
                    }
                }
            }
            if uses_seatbelt {
                for name in deepanvil_core::brand::child_env_names("SANDBOX") {
                    process.env(name, "seatbelt");
                }
            }
            let stdio = configure_shell_stdio(&mut process, requested_terminal)?;
            let effective_terminal = stdio.effective_terminal();
            let initialized =
                spawn_configured_shell_with_broker(process, stdio, &broker, capability, detached);
            let (child, process_job, stdin, stdout_reader, stderr_reader, capability_receipt) =
                match initialized {
                    Ok(initialized) => initialized,
                    Err(error) => {
                        let _ = tasks.fail(&task.id, format!("failed to run shell: {error}"));
                        return Err(error);
                    }
                };
            let output_store = task_output.clone();
            let reader_stop = Arc::new(AtomicBool::new(false));
            let stdout_handle = Some(spawn_output_reader(
                stdout_reader,
                output_store.clone(),
                task.id.clone(),
                ShellOutputStream::Stdout,
                Arc::clone(&reader_stop),
                cfg!(unix) && effective_terminal.is_pty(),
            ));
            let stderr_handle = stderr_reader.map(|reader| {
                spawn_output_reader(
                    reader,
                    output_store.clone(),
                    task.id.clone(),
                    ShellOutputStream::Stderr,
                    Arc::clone(&reader_stop),
                    cfg!(unix) && effective_terminal.is_pty(),
                )
            });
            let interrupt_pgid = child.id()?;
            deepanvil_tools::process::global_process_interrupt_handle().register(interrupt_pgid);
            if let Err(error) = tasks.mark_worker_spawned(&task.id, interrupt_pgid) {
                cleanup_failed_shell_start(
                    child,
                    process_job,
                    stdin,
                    reader_stop,
                    stdout_handle,
                    stderr_handle,
                );
                deepanvil_tools::process::global_process_interrupt_handle().clear(interrupt_pgid);
                let error = io::Error::other(error);
                let _ = tasks.fail(&task.id, format!("failed to run shell: {error}"));
                return Err(error);
            }
            self.sessions.insert(
                id.clone(),
                ShellSession {
                    exited_at: None,
                    tasks,
                    task_id: task.id.clone(),
                    command: command.command.clone(),
                    description,
                    stdin,
                    child,
                    process_job,
                    output_store,
                    stdout_handle,
                    stderr_handle,
                    reader_stop,
                    requested_terminal,
                    effective_terminal,
                    capability_receipt: capability_receipt.clone(),
                    interrupt_pgid,
                },
            );

            Ok(ShellSessionHandle {
                id,
                task_id: task.id,
                requested_terminal,
                effective_terminal,
                capability_receipt,
            })
        })();
        if let Err(error) = &result {
            let _ = cleanup_tasks.fail(&task_id, format!("failed to run shell: {error}"));
            let _ = task_output.finish_shell(&task_id, "interrupted", None);
            task_output.remove(&task_id);
        } else if foreign_scope {
            self.foreign_output_stores.insert(task_id, task_output);
        }
        result
    }

    /// Records who owns a started command on its task record.
    pub fn mark_task_lifetime(&self, task_id: &str, lifetime: TaskLifetime) -> bool {
        self.tasks.mark_task_lifetime(task_id, lifetime)
    }

    pub fn write_stdin(&mut self, id: &str, input: &str) -> io::Result<()> {
        let session = self.session_mut(id)?;
        session.stdin.write_all(id, input.as_bytes())
    }

    pub fn close_stdin(&mut self, id: &str) -> io::Result<()> {
        let session = self.session_mut(id)?;
        session.stdin.close();
        Ok(())
    }

    pub fn update_description(&mut self, id: &str, description: &str) -> io::Result<()> {
        let description = description.trim();
        if description.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shell description must not be empty",
            ));
        }
        let session = self.session_mut(id)?;
        session.description = description.to_string();
        Ok(())
    }

    pub fn resize(&mut self, id: &str, cols: u16, rows: u16) -> io::Result<()> {
        let session = self.session_mut(id)?;
        session.stdin.resize_pty(id, cols, rows)
    }

    pub fn list(&mut self) -> Vec<ShellSessionSnapshot> {
        let observed_at = Instant::now();
        self.sessions
            .iter_mut()
            .map(|(id, session)| {
                let status = match session.try_wait_at(observed_at) {
                    Ok(Some(status)) if status.success() => TaskStatus::Completed,
                    Ok(Some(_)) => TaskStatus::Failed,
                    Ok(None) | Err(_) => TaskStatus::Running,
                };
                ShellSessionSnapshot {
                    id: id.clone(),
                    task_id: session.task_id.clone(),
                    command: session.command.clone(),
                    description: session.description.clone(),
                    status,
                    requested_terminal: session.requested_terminal,
                    effective_terminal: session.effective_terminal,
                }
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn has_exited_for_test(&mut self, id: &str) -> io::Result<bool> {
        Ok(self.session_mut(id)?.poll_exit_status()?.is_some())
    }

    pub fn reap_completed(&mut self) -> io::Result<Vec<ShellSessionOutput>> {
        self.reap_completed_where(|_| true)
    }

    pub(crate) fn reap_completed_preserving_output(
        &mut self,
    ) -> io::Result<Vec<io::Result<ShellSessionOutput>>> {
        self.reap_completed_where_with_output_policy(|_| true, false)
    }

    pub fn reap_completed_except(
        &mut self,
        protected_ids: &HashSet<String>,
    ) -> io::Result<Vec<ShellSessionOutput>> {
        self.reap_completed_where(|id| !protected_ids.contains(id))
    }

    pub(crate) fn reap_completed_results_except(
        &mut self,
        protected_ids: &HashSet<String>,
    ) -> io::Result<Vec<io::Result<ShellSessionOutput>>> {
        self.reap_completed_where_with_output_policy(|id| !protected_ids.contains(id), true)
    }

    fn reap_completed_where(
        &mut self,
        should_reap: impl Fn(&str) -> bool,
    ) -> io::Result<Vec<ShellSessionOutput>> {
        self.reap_completed_where_with_output_policy(should_reap, true)?
            .into_iter()
            .collect()
    }

    fn reap_completed_where_with_output_policy(
        &mut self,
        should_reap: impl Fn(&str) -> bool,
        remove_completed_output: bool,
    ) -> io::Result<Vec<io::Result<ShellSessionOutput>>> {
        // Processes discovered in the same pass share an observation time.
        let observed_at = Instant::now();
        let ids = self
            .sessions
            .iter_mut()
            .filter(|(id, _)| should_reap(id))
            .filter_map(|(id, session)| match session.try_wait_at(observed_at) {
                Ok(Some(_)) => Some(Ok(id.clone())),
                Ok(None) => None,
                Err(error) => Some(Err(error)),
            })
            .collect::<io::Result<Vec<_>>>()?;
        Ok(ids
            .into_iter()
            .map(|id| self.finish_terminal_session(&id, remove_completed_output))
            .collect())
    }

    pub fn reap_requested_stops(&mut self) -> io::Result<Vec<ShellSessionOutput>> {
        self.reap_requested_stops_results().into_iter().collect()
    }

    pub(crate) fn reap_requested_stops_results(&mut self) -> Vec<io::Result<ShellSessionOutput>> {
        self.reap_requested_stops_inner(true)
    }

    pub(crate) fn reap_requested_stops_preserving_output(
        &mut self,
    ) -> Vec<io::Result<ShellSessionOutput>> {
        self.reap_requested_stops_inner(false)
    }

    fn reap_requested_stops_inner(
        &mut self,
        remove_completed_output: bool,
    ) -> Vec<io::Result<ShellSessionOutput>> {
        let ids = self
            .sessions
            .iter()
            .filter_map(|(id, session)| {
                if session.tasks.is_cancelled(&session.task_id) {
                    Some(id.clone())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        ids.into_iter()
            .map(|id| {
                self.terminate(
                    &id,
                    ShellSessionTermination::Cancelled,
                    remove_completed_output,
                )
            })
            .collect()
    }

    pub fn read(&mut self, id: &str, timeout: Duration) -> io::Result<ShellSessionOutput> {
        self.read_inner(id, timeout, true)
    }

    pub(crate) fn read_preserving_output(
        &mut self,
        id: &str,
        timeout: Duration,
    ) -> io::Result<ShellSessionOutput> {
        self.read_inner(id, timeout, false)
    }

    fn read_inner(
        &mut self,
        id: &str,
        timeout: Duration,
        remove_completed_output: bool,
    ) -> io::Result<ShellSessionOutput> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(Instant::now);
        loop {
            let session = self.session_mut(id)?;
            if session.exited_at.is_some() || session.try_wait()?.is_some() {
                return self.finish_terminal_session(id, remove_completed_output);
            }
            if session.output_size() > 0 || Instant::now() >= deadline {
                return session.output(
                    id,
                    TaskStatus::Running,
                    None,
                    ShellSessionTermination::Running,
                );
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    pub(crate) fn read_output_delta(
        &self,
        task_id: &str,
        from_offset: usize,
        max_bytes: usize,
    ) -> io::Result<TaskOutputRead> {
        self.store_for_task(task_id)
            .read_cached_delta(task_id, from_offset, max_bytes)
    }

    fn store_for_task(&self, task_id: &str) -> &TaskOutputStore {
        self.foreign_output_stores
            .get(task_id)
            .unwrap_or(&self.output_store)
    }

    pub(crate) fn remove_output(&mut self, task_id: &str) -> bool {
        let removed = self.store_for_task(task_id).remove(task_id);
        self.foreign_output_stores.remove(task_id);
        removed
    }

    pub fn wait(&mut self, id: &str, timeout: Duration) -> io::Result<ShellSessionOutput> {
        self.wait_or_cancel(id, timeout, || false)
    }

    pub fn wait_or_cancel(
        &mut self,
        id: &str,
        timeout: Duration,
        should_cancel: impl Fn() -> bool,
    ) -> io::Result<ShellSessionOutput> {
        self.wait_or_cancel_with_output(id, timeout, should_cancel, &mut |_| {})
    }

    pub(crate) fn wait_or_cancel_with_output(
        &mut self,
        id: &str,
        timeout: Duration,
        should_cancel: impl Fn() -> bool,
        on_output: &mut dyn FnMut(&str),
