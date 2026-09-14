use deepanvil_core::retained_output::RetainedOutput;
use std::io::Read;
use std::path::Path;
use std::process::Stdio;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::time::{Duration, Instant};

use deepanvil_core::tool_types::{
    ToolOutputTruncation, ToolRequest, ToolResult, truncate_output_with_policy,
};
use deepanvil_platform::shell::{ShellKind, ShellSpec};

use crate::process;
use crate::sandbox;

pub fn execute(request: &ToolRequest, cwd: &Path, max_bytes: usize) -> ToolResult {
    execute_with_policy(
        request,
        cwd,
        ToolOutputTruncation::bytes(max_bytes),
        Duration::from_secs(120),
    )
}

pub fn execute_with_policy(
    request: &ToolRequest,
    cwd: &Path,
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
) -> ToolResult {
    execute_with_policy_or_cancel(request, cwd, output_truncation, shell_timeout, || false)
}

pub fn execute_with_policy_or_cancel(
    request: &ToolRequest,
    cwd: &Path,
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_with_policy_roots_or_cancel(
        request,
        cwd,
        &[],
        output_truncation,
        shell_timeout,
        should_cancel,
    )
}

pub fn execute_with_policy_roots_or_cancel(
    request: &ToolRequest,
    cwd: &Path,
    additional_roots: &[std::path::PathBuf],
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_with_policy_roots_or_cancel_with_profile(
        request,
        cwd,
        additional_roots,
        output_truncation,
        shell_timeout,
        deepanvil_core::capability::ExecutionProfile::Workspace,
        should_cancel,
    )
}

pub fn execute_with_policy_roots_or_cancel_with_profile(
    request: &ToolRequest,
    cwd: &Path,
    additional_roots: &[std::path::PathBuf],
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    execution_profile: deepanvil_core::capability::ExecutionProfile,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    let shell =
        match deepanvil_platform::shell::ShellResolver::for_current_host().resolve_from_environment() {
            Ok(shell) => shell,
            Err(error) => {
                return ToolResult::failed(
                    request,
                    format!("failed to resolve host shell: {error}"),
                    None,
                );
            }
        };
    execute_with_shell_spec_roots_or_cancel_with_profile(
        &shell,
        request,
        cwd,
        additional_roots,
        output_truncation,
        shell_timeout,
        execution_profile,
        should_cancel,
    )
}

pub fn execute_with_shell_spec_roots_or_cancel(
    shell: &ShellSpec,
    request: &ToolRequest,
    cwd: &Path,
    additional_roots: &[std::path::PathBuf],
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_with_shell_spec_roots_or_cancel_with_profile(
        shell,
        request,
        cwd,
        additional_roots,
        output_truncation,
        shell_timeout,
        deepanvil_core::capability::ExecutionProfile::Workspace,
        should_cancel,
    )
}

pub fn execute_with_shell_spec_roots_or_cancel_with_profile(
    shell: &ShellSpec,
    request: &ToolRequest,
    cwd: &Path,
    additional_roots: &[std::path::PathBuf],
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    execution_profile: deepanvil_core::capability::ExecutionProfile,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    let Some(command) = request
        .target
        .as_deref()
        .filter(|target| !target.is_empty())
    else {
        return ToolResult::failed(request, "shell command is required", None);
    };

    if matches!(
        shell.kind(),
        ShellKind::PowerShell(_) | ShellKind::Cmd | ShellKind::GitBash
    ) {
        return ToolResult::failed(
            request,
            "native Windows shell execution requires the runtime permission and sandbox path",
            None,
        );
    }

    let process_command = match shell.kind() {
        ShellKind::Posix | ShellKind::GitBash => {
            sandbox::bash_command_with_additional_roots(command, cwd, additional_roots)
        }
        ShellKind::PowerShell(_) | ShellKind::Cmd => unreachable!("guarded above"),
    };
    execute_command_with_policy_or_cancel_with_profile(
        request,
        process_command,
        cwd,
        output_truncation,
        shell_timeout,
        execution_profile,
        should_cancel,
    )
}

#[allow(dead_code)]
fn execute_command_with_policy_or_cancel(
    request: &ToolRequest,
    process_command: std::process::Command,
    cwd: &Path,
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_command_with_policy_or_cancel_with_profile(
        request,
        process_command,
        cwd,
        output_truncation,
        shell_timeout,
        deepanvil_core::capability::ExecutionProfile::Workspace,
        should_cancel,
    )
}

fn execute_command_with_policy_or_cancel_with_profile(
    request: &ToolRequest,
    mut process_command: std::process::Command,
    cwd: &Path,
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    execution_profile: deepanvil_core::capability::ExecutionProfile,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    deepanvil_platform::process::remove_credential_env(&mut process_command);
    process_command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let (child, process_job, _receipt) = match process::spawn_with_enforcement_decision_profile(
        process_command,
        format!("tool:bash:{}", request.id),
        cwd,
        deepanvil_core::capability::CapabilityProcessClass::SandboxedTool,
        deepanvil_core::capability::CapabilitySet::workspace_write(),
        sandbox::enforcement_decision(),
        execution_profile,
    ) {
        Ok(spawned) => spawned,
        Err(error) => {
            return ToolResult::failed(
                request,
                format!("failed to run shell command: {error}"),
                None,
            );
        }
    };

    let output = match process::wait_for_child_output_with_timeout_or_cancel(
        child,
        process_job,
        shell_timeout,
        &should_cancel,
    ) {
        Ok(output) => output,
        Err(error) => {
            return ToolResult::failed(
                request,
                format!("failed to wait for shell command: {error}"),
                None,
            );
        }
    };

    let ingress_truncated = output.output_was_omitted();
    let stdout = output.stdout_text().trim_end().to_string();
    let stderr = output.stderr_text().trim_end().to_string();
    if output.termination == process::CommandTermination::Cancelled {
        let message = cancelled_message(&stdout, &stderr);
        let (message, truncated) = truncate_output_with_policy(message, output_truncation);
        let message = process::preserve_ingress_omission_notice(
            message,
            output
                .stdout_omitted_bytes
                .saturating_add(output.stderr_omitted_bytes),
        );
        let mut result = ToolResult::cancelled(request, message, output.status.code());
        result.set_truncated(ingress_truncated || truncated);
        return result;
    }
    let timed_out = output.timed_out;
    if output.status.success() && !timed_out {
        let (stdout, truncated) = truncate_output_with_policy(stdout, output_truncation);
        let stdout = process::preserve_ingress_omission_notice(stdout, output.stdout_omitted_bytes);
        return ToolResult::completed(request, stdout, ingress_truncated || truncated);
    }

    let message = if timed_out {
        if stderr.is_empty() && stdout.is_empty() {
            format!("shell command timed out after {}s", shell_timeout.as_secs())
        } else if stderr.is_empty() {
            format!(
                "shell command timed out after {}s: {stdout}",
                shell_timeout.as_secs()
            )
        } else if stdout.is_empty() {
            format!(
                "shell command timed out after {}s: {stderr}",
                shell_timeout.as_secs()
            )
        } else {
            format!(
                "shell command timed out after {}s: {stdout}\n{stderr}",
                shell_timeout.as_secs()
            )
        }
    } else if stderr.is_empty() {
        stdout
    } else if stdout.is_empty() {
        stderr
    } else {
        format!("{stdout}\n{stderr}")
    };
    let (message, truncated) = truncate_output_with_policy(message, output_truncation);
    let message = process::preserve_ingress_omission_notice(
        message,
        output
            .stdout_omitted_bytes
            .saturating_add(output.stderr_omitted_bytes),
    );
    let mut result = ToolResult::failed(
        request,
        message,
        if timed_out {
            None
        } else {
            output.status.code()
        },
    );
    result.set_truncated(ingress_truncated || truncated);
    result
}

enum StreamEvent {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
}

const STREAM_OUTPUT_CHANNEL_CAPACITY: usize = 8;
const STREAM_OUTPUT_READ_CHUNK_BYTES: usize = 8 * 1024;
const STREAM_LIVE_PREVIEW_BYTES: usize = deepanvil_core::tool_types::MAX_TOOL_OUTPUT_BYTES;

pub fn execute_streaming(
    request: &ToolRequest,
    cwd: &Path,
    max_bytes: usize,
    on_output: &mut dyn FnMut(&str),
) -> ToolResult {
    execute_streaming_with_policy(
        request,
        cwd,
        ToolOutputTruncation::bytes(max_bytes),
        Duration::from_secs(120),
        on_output,
    )
}

pub fn execute_streaming_with_policy(
    request: &ToolRequest,
    cwd: &Path,
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    on_output: &mut dyn FnMut(&str),
) -> ToolResult {
    execute_streaming_with_policy_or_cancel(
        request,
        cwd,
        output_truncation,
        shell_timeout,
        on_output,
        || false,
    )
}

pub fn execute_streaming_with_policy_or_cancel(
    request: &ToolRequest,
    cwd: &Path,
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    on_output: &mut dyn FnMut(&str),
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_streaming_with_policy_roots_or_cancel(
        request,
        cwd,
        &[],
        output_truncation,
        shell_timeout,
        on_output,
        should_cancel,
    )
}

pub fn execute_streaming_with_policy_roots_or_cancel(
    request: &ToolRequest,
    cwd: &Path,
    additional_roots: &[std::path::PathBuf],
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    on_output: &mut dyn FnMut(&str),
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    let Some(command) = request
        .target
        .as_deref()
        .filter(|target| !target.is_empty())
    else {
        return ToolResult::failed(request, "bash command is required", None);
    };
    execute_streaming_command_or_cancel(
        request,
        sandbox::bash_command_with_additional_roots(command, cwd, additional_roots),
        cwd,
        output_truncation,
        shell_timeout,
        on_output,
        should_cancel,
    )
}

/// Stream a prebuilt (typically sandboxed) shell command. Callers that derive
/// their own sandbox profile (e.g. from a permission profile) build the
/// `Command` via `sandbox::*` and pass it here.
pub fn execute_streaming_command_or_cancel(
    request: &ToolRequest,
    mut command: std::process::Command,
    cwd: &Path,
    output_truncation: ToolOutputTruncation,
    shell_timeout: Duration,
    on_output: &mut dyn FnMut(&str),
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    deepanvil_platform::process::remove_credential_env(&mut command);
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let (mut child, process_job, _receipt) = match process::spawn_with_enforcement_decision_profile(
        command,
        format!("tool:bash-stream:{}", request.id),
        cwd,
        deepanvil_core::capability::CapabilityProcessClass::SandboxedTool,
        deepanvil_core::capability::CapabilitySet::workspace_write(),
        sandbox::enforcement_decision(),
        deepanvil_core::capability::ExecutionProfile::Workspace,
    ) {
        Ok(spawned) => spawned,
        Err(error) => {
            return ToolResult::failed(
                request,
                format!("failed to run shell command: {error}"),
                None,
            );
        }
    };
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    #[cfg(unix)]
    if let Err(error) = stdout
        .as_ref()
        .map_or(Ok(()), process::set_nonblocking)
        .and_then(|()| stderr.as_ref().map_or(Ok(()), process::set_nonblocking))
    {
        process::terminate_child_tree(&mut child, &process_job);
        let _ = child.wait();
        return ToolResult::failed(
            request,
            format!("failed to configure shell output readers: {error}"),
            None,
        );
    }
    let reader_stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::sync_channel(STREAM_OUTPUT_CHANNEL_CAPACITY);
    let stdout_handle = stdout.map(|stdout| {
        let tx = tx.clone();
        let stop = Arc::clone(&reader_stop);
        std::thread::spawn(move || stream_pipe(stdout, tx, StreamEvent::Stdout, stop))
    });
    let stderr_handle = stderr.map(|stderr| {
        let tx = tx.clone();
        let stop = Arc::clone(&reader_stop);
        std::thread::spawn(move || stream_pipe(stderr, tx, StreamEvent::Stderr, stop))
    });
    drop(tx);

    let mut stdout = RetainedOutput::new(process::DEFAULT_PROCESS_OUTPUT_RETAINED_BYTES_PER_STREAM);
    let mut stderr = RetainedOutput::new(process::DEFAULT_PROCESS_OUTPUT_RETAINED_BYTES_PER_STREAM);
    let mut preview_remaining = STREAM_LIVE_PREVIEW_BYTES;
    let deadline = Instant::now()
        .checked_add(shell_timeout)
        .unwrap_or_else(Instant::now);
    let mut timed_out = false;
    let mut cancelled = false;
    let mut output_open = true;
    let status = loop {
        if output_open {
            match rx.recv_timeout(Duration::from_millis(50)) {
                Ok(StreamEvent::Stdout(chunk)) => {
                    emit_live_preview(&chunk, &mut preview_remaining, on_output);
                    stdout.append(&chunk);
                }
                Ok(StreamEvent::Stderr(chunk)) => {
                    emit_live_preview(&chunk, &mut preview_remaining, on_output);
                    stderr.append(&chunk);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => output_open = false,
            }
        } else {
            std::thread::sleep(Duration::from_millis(50));
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                process::terminate_child_tree(&mut child, &process_job);
                break Ok(status);
            }
            Ok(None) => {}
            Err(error) => {
                return ToolResult::failed(
                    request,
                    format!("failed to wait for shell command: {error}"),
                    None,
                );
            }
        }
        if should_cancel() {
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Ok(None) => {}
                Err(error) => {
                    return ToolResult::failed(
                        request,
                        format!("failed to wait for shell command: {error}"),
                        None,
                    );
                }
            }
            cancelled = true;
            process::terminate_child_tree(&mut child, &process_job);
            break child
                .wait()
                .map_err(|error| format!("failed to wait for shell command: {error}"));
        }
        if Instant::now() >= deadline {
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Ok(None) => {}
                Err(error) => {
                    return ToolResult::failed(
                        request,
                        format!("failed to wait for shell command: {error}"),
                        None,
                    );
                }
            }
            timed_out = true;
            process::terminate_child_tree(&mut child, &process_job);
            break child
                .wait()
                .map_err(|error| format!("failed to wait for shell command: {error}"));
        }
    };

    reader_stop.store(true, Ordering::Release);
    while let Ok(event) = rx.recv() {
        match event {
            StreamEvent::Stdout(chunk) => {
                emit_live_preview(&chunk, &mut preview_remaining, on_output);
                stdout.append(&chunk);
            }
            StreamEvent::Stderr(chunk) => {
                emit_live_preview(&chunk, &mut preview_remaining, on_output);
                stderr.append(&chunk);
            }
        }
    }
    let stdout_reader = join_stream_reader(stdout_handle, "stdout");
    let stderr_reader = join_stream_reader(stderr_handle, "stderr");
    let status = match status {
        Ok(status) => status,
        Err(error) => return ToolResult::failed(request, error, None),
    };

    if let Err(error) = stdout_reader.and(stderr_reader) {
        return ToolResult::failed(request, error, status.code());
    }

    let stdout = stdout.into_snapshot();
    let stderr = stderr.into_snapshot();
    let stdout_omitted_bytes = stdout.omitted_bytes;
    let stderr_omitted_bytes = stderr.omitted_bytes;
    let ingress_truncated = stdout.is_truncated() || stderr.is_truncated();
    let stdout = String::from_utf8_lossy(&stdout.rendered_bytes())
        .trim_end()
        .to_string();
    let stderr = String::from_utf8_lossy(&stderr.rendered_bytes())
        .trim_end()
        .to_string();
    if status.success() && !timed_out && !cancelled {
        let (stdout, truncated) = truncate_output_with_policy(stdout, output_truncation);
        let stdout = process::preserve_ingress_omission_notice(stdout, stdout_omitted_bytes);
        ToolResult::completed(request, stdout, ingress_truncated || truncated)
    } else {
        let message = if cancelled {
            cancelled_message(&stdout, &stderr)
        } else if timed_out {
            timeout_message(shell_timeout, &stdout, &stderr)
        } else if stderr.is_empty() {
            stdout
        } else if stdout.is_empty() {
            stderr
        } else {
            format!("{stdout}\n{stderr}")
        };
        let (message, truncated) = truncate_output_with_policy(message, output_truncation);
        let message = process::preserve_ingress_omission_notice(
            message,
            stdout_omitted_bytes.saturating_add(stderr_omitted_bytes),
        );
        let mut result = if cancelled {
            ToolResult::cancelled(request, message, status.code())
        } else {
            ToolResult::failed(request, message, status.code())
        };
        result.set_truncated(ingress_truncated || truncated);
        result
    }
}

fn stream_pipe(
    mut pipe: impl Read,
    tx: mpsc::SyncSender<StreamEvent>,
    event: fn(Vec<u8>) -> StreamEvent,
    stop: Arc<AtomicBool>,
) -> std::io::Result<()> {
    let mut buffer = [0_u8; STREAM_OUTPUT_READ_CHUNK_BYTES];
    loop {
        match pipe.read(&mut buffer) {
            Ok(0) => return Ok(()),
            Ok(read) => {
                if tx.send(event(buffer[..read].to_vec())).is_err() {
                    return Ok(());
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if stop.load(Ordering::Acquire) {
                    return Ok(());
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

fn join_stream_reader(
    handle: Option<std::thread::JoinHandle<std::io::Result<()>>>,
    stream: &str,
) -> Result<(), String> {
    let Some(handle) = handle else {
        return Ok(());
    };
    handle
        .join()
        .map_err(|_| format!("{stream} reader thread panicked"))?
        .map_err(|error| format!("failed to read shell {stream}: {error}"))
}

fn emit_live_preview(bytes: &[u8], remaining: &mut usize, on_output: &mut dyn FnMut(&str)) {
    if *remaining == 0 {
        return;
    }
    let admitted = bytes.len().min(*remaining);
    if admitted > 0 {
        on_output(&String::from_utf8_lossy(&bytes[..admitted]));
        *remaining -= admitted;
    }
}

fn cancelled_message(stdout: &str, stderr: &str) -> String {
    if stderr.is_empty() && stdout.is_empty() {
        "shell command cancelled".to_string()
    } else if stderr.is_empty() {
        format!("shell command cancelled: {stdout}")
    } else if stdout.is_empty() {
        format!("shell command cancelled: {stderr}")
    } else {
        format!("shell command cancelled: {stdout}\n{stderr}")
    }
}

fn timeout_message(shell_timeout: Duration, stdout: &str, stderr: &str) -> String {
    if stderr.is_empty() && stdout.is_empty() {
        format!("shell command timed out after {}s", shell_timeout.as_secs())
    } else if stderr.is_empty() {
        format!(
            "shell command timed out after {}s: {stdout}",
            shell_timeout.as_secs()
        )
    } else if stdout.is_empty() {
        format!(
            "shell command timed out after {}s: {stderr}",
            shell_timeout.as_secs()
        )
    } else {
        format!(
            "shell command timed out after {}s: {stdout}\n{stderr}",
            shell_timeout.as_secs()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::os::unix::process::CommandExt;

    #[test]
    fn streaming_reader_io_failure_is_returned() {
        let handle = std::thread::spawn(|| Err(std::io::Error::other("reader failed")));

        let error = join_stream_reader(Some(handle), "stdout").unwrap_err();

        assert!(error.contains("failed to read shell stdout"));
        assert!(error.contains("reader failed"));
    }

    #[test]
    fn streaming_reader_panic_is_returned() {
        let handle = std::thread::spawn(|| -> std::io::Result<()> { panic!("reader panicked") });

        let error = join_stream_reader(Some(handle), "stderr").unwrap_err();

        assert!(error.contains("stderr reader thread panicked"));
    }
    use deepanvil_core::approval_types::ActionKind;
    use deepanvil_core::tool_types::{ToolName, ToolStatus};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::Instant;

    fn sandbox_enforcement_available() -> bool {
        crate::sandbox::enforcement_state() == deepanvil_core::capability::EnforcementState::Enforced
    }

    fn bash_request(command: &str) -> ToolRequest {
        ToolRequest {
            id: "bash-1".to_string(),
            name: ToolName::Bash,
            action: ActionKind::Shell,
            target: Some(command.to_string()),
            raw_arguments: None,
        }
    }

    fn platform_script(unix: impl Into<String>, windows: impl Into<String>) -> String {
        if cfg!(windows) {
            windows.into()
        } else {
            unix.into()
        }
    }
