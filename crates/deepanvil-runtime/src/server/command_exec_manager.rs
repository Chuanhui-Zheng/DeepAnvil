use std::collections::{HashMap, HashSet};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use serde_json::Value;

use super::JsonlCommandExecPermissionRequest;
use super::cap_text;
use crate::network_proxy::{RuntimeNetworkBlockReport, RuntimeNetworkProxy};
use crate::protocol::{self, ServerEvent};
use crate::runtime_permission::{
    RuntimePermissionDecision, RuntimePermissionEvaluation, RuntimePermissionOrigin,
    RuntimePermissionPolicy, RuntimePermissionRequestKind,
};
use crate::sandbox_denial::diagnose_sandbox_denial;
use crate::shell_session::{RuntimeShellSessionManager, ShellSessionFinishError};

pub(super) struct CommandExecProcess {
    pub(super) shell_id: Option<String>,
    pub(super) command_event_id: Value,
    pub(super) command: Vec<String>,
    pub(super) cwd: PathBuf,
    /// User-facing lexical cwd. `cwd` remains canonical and is used for
    /// enforcement/diagnostics; this value avoids leaking Windows verbatim
    /// path syntax through the protocol.
    pub(super) display_cwd: PathBuf,
    pub(super) stream_output: bool,
    pub(super) output_bytes_cap: Option<usize>,
    pub(super) output_offset: usize,
    pub(super) stdout_len: usize,
    pub(super) stderr_len: usize,
    pub(super) stdout_cap_reached: bool,
    pub(super) stderr_cap_reached: bool,
    pub(super) network_permission_blocks: Option<mpsc::Receiver<RuntimeNetworkBlockReport>>,
    pub(super) permission_request: Option<JsonlCommandExecPermissionRequest>,
    pub(super) _network_proxy: Option<RuntimeNetworkProxy>,
}

#[derive(Default)]
pub(super) struct CommandExecManager {
    processes: HashMap<String, CommandExecProcess>,
}

pub(super) struct CommandExecProcessSnapshot {
    pub(super) process_id: String,
    pub(super) shell_id: Option<String>,
    pub(super) command: Vec<String>,
    pub(super) cwd: PathBuf,
    pub(super) status: &'static str,
    pub(super) stream_output: bool,
    pub(super) output_bytes_cap: Option<usize>,
    pub(super) stdout_bytes: usize,
    pub(super) stderr_bytes: usize,
}

pub(super) enum CommandExecDrainOutcome {
    Drained,
    NetworkPermissionRequired {
        request: JsonlCommandExecPermissionRequest,
        block: RuntimeNetworkBlockReport,
    },
    NetworkPermissionDenied {
        command_event_id: Value,
        reason: String,
    },
}

pub(super) struct CommandExecPermissionPrompt {
    pub(super) origin: RuntimePermissionOrigin,
    pub(super) kind: RuntimePermissionRequestKind,
    pub(super) reason: String,
    pub(super) permissions: protocol::RequestPermissionProfile,
}

pub(super) struct CommandExecPermissionDenial {
    pub(super) reason: String,
}

impl From<RuntimePermissionDecision> for CommandExecPermissionPrompt {
    fn from(decision: RuntimePermissionDecision) -> Self {
        Self {
            origin: decision.origin,
            kind: decision.kind,
            reason: decision.request.reason.unwrap_or_default(),
            permissions: decision.request.permissions,
        }
    }
}

impl CommandExecPermissionPrompt {
    pub(super) fn into_request_parts(
        self,
    ) -> (
        RuntimePermissionOrigin,
        RuntimePermissionRequestKind,
        String,
        protocol::RequestPermissionProfile,
    ) {
        (self.origin, self.kind, self.reason, self.permissions)
    }
}

pub(super) struct CommandExecPermissionPolicy;

impl CommandExecPermissionPolicy {
    pub(super) fn network_permission_block(
        blocked_hosts: mpsc::Receiver<RuntimeNetworkBlockReport>,
    ) -> Option<RuntimeNetworkBlockReport> {
        blocked_hosts.try_iter().next()
    }

    pub(super) fn network_block_prompt(
        block: &RuntimeNetworkBlockReport,
    ) -> Option<CommandExecPermissionPrompt> {
        RuntimePermissionPolicy::network_block_decision(
            "command-exec",
            RuntimePermissionOrigin::CommandExec,
            block,
        )
        .map(CommandExecPermissionPrompt::from)
    }

    pub(super) fn network_block_denial(
        block: &RuntimeNetworkBlockReport,
    ) -> Option<CommandExecPermissionDenial> {
        match RuntimePermissionPolicy::network_block_evaluation(
            "command-exec",
            RuntimePermissionOrigin::CommandExec,
            block,
        ) {
            RuntimePermissionEvaluation::Request(_) => None,
            RuntimePermissionEvaluation::Deny { reason, .. } => {
                Some(CommandExecPermissionDenial { reason })
            }
        }
    }
}

impl CommandExecManager {
    pub(super) fn insert(
        &mut self,
        process_id: String,
        process: CommandExecProcess,
    ) -> Result<(), String> {
        if self.processes.contains_key(&process_id) {
            return Err(format!(
                "duplicate active command/exec process id: {:?}",
                process_id
            ));
        }
        self.processes.insert(process_id, process);
        Ok(())
    }

    pub(super) fn activate(&mut self, process_id: &str, shell_id: String) -> bool {
        let Some(process) = self.processes.get_mut(process_id) else {
            return false;
        };
        process.shell_id = Some(shell_id);
        true
    }

    pub(super) fn retain_network_proxy(&mut self, process_id: &str, proxy: RuntimeNetworkProxy) {
        if let Some(process) = self.processes.get_mut(process_id) {
            process._network_proxy = Some(proxy);
        }
    }

    pub(super) fn get(&self, process_id: &str) -> Option<&CommandExecProcess> {
        self.processes.get(process_id)
    }

    fn get_mut(&mut self, process_id: &str) -> Option<&mut CommandExecProcess> {
        self.processes.get_mut(process_id)
    }

    pub(super) fn remove(&mut self, process_id: &str) -> Option<CommandExecProcess> {
        self.processes.remove(process_id)
    }

    pub(super) fn active_shell_ids(&self) -> HashSet<String> {
        self.processes
            .values()
            .filter_map(|process| process.shell_id.clone())
            .collect()
    }

    pub(super) fn tighten_output_cap(&mut self, process_id: &str, output_bytes_cap: usize) {
        if let Some(process) = self.get_mut(process_id) {
            process.output_bytes_cap = Some(
                process
                    .output_bytes_cap
                    .map(|existing| existing.min(output_bytes_cap))
                    .unwrap_or(output_bytes_cap),
            );
        }
    }

    fn process_ids(&self) -> Vec<String> {
        self.processes.keys().cloned().collect()
    }

    pub(super) fn list(&self) -> Vec<CommandExecProcessSnapshot> {
        let mut process_ids = self.process_ids();
        process_ids.sort();
        process_ids
            .into_iter()
            .filter_map(|process_id| {
                self.processes
                    .get(&process_id)
                    .map(|process| CommandExecProcessSnapshot {
                        process_id,
                        shell_id: process.shell_id.clone(),
                        command: process.command.clone(),
                        cwd: process.display_cwd.clone(),
                        status: if process.shell_id.is_some() {
                            "running"
                        } else {
                            "starting"
                        },
                        stream_output: process.stream_output,
                        output_bytes_cap: process.output_bytes_cap,
                        stdout_bytes: process.stdout_len,
                        stderr_bytes: process.stderr_len,
                    })
            })
            .collect()
    }

    pub(super) fn write_to_process<W: Write>(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
        process_id: &str,
        delta_base64: Option<&str>,
        close_stdin: bool,
        id: &Value,
        writer: &mut W,
    ) -> io::Result<()> {
        let Some(process) = self.get(process_id) else {
            return protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("unknown command process: {process_id}")),
            );
        };
        let Some(shell_id) = process.shell_id.clone() else {
            return protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("command process is still starting: {process_id}")),
            );
        };
        let Some(manager) = shell_sessions else {
            return protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("unknown command process: {process_id}")),
            );
        };
        if let Some(delta_base64) = delta_base64 {
            let bytes = match BASE64_STANDARD.decode(delta_base64) {
                Ok(bytes) => bytes,
                Err(error) => {
                    return protocol::write_server_event(
                        writer,
                        id,
                        ServerEvent::error(format!(
                            "invalid command/exec write deltaBase64: {error}"
                        )),
                    );
                }
            };
            let input = String::from_utf8_lossy(&bytes);
            if let Err(error) = manager.write_stdin(&shell_id, &input) {
                return protocol::write_server_event(
                    writer,
                    id,
                    ServerEvent::error(error.to_string()),
                );
            }
        }
        if close_stdin && let Err(error) = manager.close_stdin(&shell_id) {
            return protocol::write_server_event(writer, id, ServerEvent::error(error.to_string()));
        }
        protocol::write_server_event(
            writer,
            id,
            ServerEvent::CommandExecWritten {
                process_id: Value::from(process_id.to_string()),
            },
        )?;
        self.drain_with_timeout(Some(manager), writer, Duration::from_secs(5))
            .map(|_| ())
    }

    pub(super) fn read_process<W: Write>(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
        process_id: &str,
        timeout: Duration,
        output_bytes_cap: Option<usize>,
        id: &Value,
        writer: &mut W,
    ) -> io::Result<CommandExecDrainOutcome> {
        let Some(process) = self.get(process_id) else {
            protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("unknown command process: {process_id}")),
            )?;
            return Ok(CommandExecDrainOutcome::Drained);
        };
        if process.shell_id.is_none() {
            protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("command process is still starting: {process_id}")),
            )?;
            return Ok(CommandExecDrainOutcome::Drained);
        }
        let Some(manager) = shell_sessions else {
            protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("unknown command process: {process_id}")),
            )?;
            return Ok(CommandExecDrainOutcome::Drained);
        };
        if let Some(output_bytes_cap) = output_bytes_cap {
            self.tighten_output_cap(process_id, output_bytes_cap);
        }
        protocol::write_server_event(
            writer,
            id,
            ServerEvent::CommandExecRead {
                process_id: Value::from(process_id.to_string()),
                status: Value::from("running"),
            },
        )?;
        self.drain_until_output_or_timeout(Some(manager), writer, timeout)
    }

    pub(super) fn resize_process<W: Write>(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
        process_id: &str,
        cols: u16,
        rows: u16,
        id: &Value,
        writer: &mut W,
    ) -> io::Result<()> {
        let Some(process) = self.get(process_id) else {
            return protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("unknown command process: {process_id}")),
            );
        };
        let Some(shell_id) = process.shell_id.clone() else {
            return protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("command process is still starting: {process_id}")),
            );
        };
        let Some(manager) = shell_sessions else {
            return protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("unknown command process: {process_id}")),
            );
        };
        if let Err(error) = manager.resize(&shell_id, cols, rows) {
            return protocol::write_server_event(writer, id, ServerEvent::error(error.to_string()));
        }
        protocol::write_server_event(
            writer,
            id,
            ServerEvent::CommandExecResized {
                process_id: Value::from(process_id.to_string()),
                cols: Value::from(cols),
                rows: Value::from(rows),
            },
        )
    }

    pub(super) fn drain<W: Write>(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
        writer: &mut W,
    ) -> io::Result<CommandExecDrainOutcome> {
        self.drain_with_timeout(shell_sessions, writer, Duration::from_millis(1))
    }

    pub(super) fn drain_with_timeout<W: Write>(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
        writer: &mut W,
        timeout: Duration,
    ) -> io::Result<CommandExecDrainOutcome> {
        self.drain_inner(shell_sessions, writer, timeout, false, None)
    }

    pub(super) fn drain_until_output_or_timeout<W: Write>(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
        writer: &mut W,
        timeout: Duration,
    ) -> io::Result<CommandExecDrainOutcome> {
        self.drain_inner(shell_sessions, writer, timeout, true, None)
    }

    pub(super) fn drain_observed_exits<W: Write>(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
        observed_exits: &HashSet<&str>,
        writer: &mut W,
    ) -> io::Result<CommandExecDrainOutcome> {
        self.drain_inner(
            shell_sessions,
            writer,
            Duration::ZERO,
            false,
            Some(observed_exits),
        )
    }

    fn drain_inner<W: Write>(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
        writer: &mut W,
        timeout: Duration,
        return_on_output: bool,
        observed_exits: Option<&HashSet<&str>>,
    ) -> io::Result<CommandExecDrainOutcome> {
        let Some(manager) = shell_sessions else {
            return Ok(CommandExecDrainOutcome::Drained);
        };
        let deadline = std::time::Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(std::time::Instant::now);
        loop {
            let process_ids = self.process_ids();
            if process_ids.is_empty() {
                return Ok(CommandExecDrainOutcome::Drained);
            }
            let mut observed_output = false;
            for process_id in process_ids {
                let Some(shell_id) = self
                    .get(&process_id)
                    .and_then(|process| process.shell_id.clone())
                else {
                    continue;
                };
                if observed_exits.is_some_and(|ids| !ids.contains(shell_id.as_str())) {
                    continue;
                }
                let mut output =
                    match manager.read_preserving_output(&shell_id, Duration::from_millis(1)) {
                        Ok(output) => output,
                        Err(error) if ShellSessionFinishError::from_io(&error).is_some() => {
                            self.report_finish_failure(&shell_id, &error, writer)?;
                            continue;
                        }
                        Err(_) => continue,
                    };
                let Some(process) = self.get(&process_id) else {
                    continue;
                };
                if process.stream_output {
                    let output_read = manager
                        .read_output_delta(&output.task_id, process.output_offset, usize::MAX)
                        .unwrap_or_else(|_| crate::task_output::TaskOutputRead {
                            stdout: String::new(),
                            stderr: String::new(),
                            combined: String::new(),
                            next_offset: process.output_offset,
                            bytes_read: 0,
                            bytes_total: process.output_offset,
                            omitted_prefix_bytes: 0,
                            stdout_prefix_bytes: process.stdout_len,
                            stderr_prefix_bytes: process.stderr_len,
                        });
                    let omitted_notice =
                        stream_omitted_prefix_notice(output_read.omitted_prefix_bytes);
                    let stdout_omitted_notice = (!output_read.stdout.is_empty())
                        .then_some(omitted_notice.as_deref())
                        .flatten();
                    let stderr_omitted_notice = output_read
                        .stdout
                        .is_empty()
                        .then_some(omitted_notice.as_deref())
                        .flatten();
                    let stdout_delta = capped_stream_delta(
                        &output_read.stdout,
                        stdout_omitted_notice,
                        output_read.stdout_prefix_bytes,
                        process.output_bytes_cap,
                        process.stdout_cap_reached,
                    );
                    let stderr_delta = capped_stream_delta(
                        &output_read.stderr,
                        stderr_omitted_notice,
                        output_read.stderr_prefix_bytes,
                        process.output_bytes_cap,
                        process.stderr_cap_reached,
                    );
                    observed_output |=
                        !stdout_delta.text.is_empty() || !stderr_delta.text.is_empty();
                    super::write_command_exec_output_deltas(
                        writer,
                        &process_id,
                        &stdout_delta.text,
                        &stderr_delta.text,
                        stdout_delta.cap_reached,
                        stderr_delta.cap_reached,
                        output.status != deepanvil_core::task_types::TaskStatus::Running,
                    )?;
                    if let Some(process) = self.get_mut(&process_id) {
                        process.output_offset = output_read.next_offset;
                        process.stdout_len =
                            process.stdout_len.saturating_add(stdout_delta.output_bytes);
                        process.stderr_len =
                            process.stderr_len.saturating_add(stderr_delta.output_bytes);
                        process.stdout_cap_reached |= stdout_delta.cap_reached;
                        process.stderr_cap_reached |= stderr_delta.cap_reached;
                    }
                }
                if output.status != deepanvil_core::task_types::TaskStatus::Running {
                    let Some(process) = self.remove(&process_id) else {
                        continue;
                    };
                    if let Some(block) = process
                        .network_permission_blocks
                        .and_then(CommandExecPermissionPolicy::network_permission_block)
                    {
                        if let Some(denial) =
                            CommandExecPermissionPolicy::network_block_denial(&block)
                        {
                            manager.remove_output(&output.task_id);
                            return Ok(CommandExecDrainOutcome::NetworkPermissionDenied {
                                command_event_id: process.command_event_id,
                                reason: denial.reason,
                            });
                        }
                        if let Some(request) = process.permission_request {
                            manager.remove_output(&output.task_id);
                            return Ok(CommandExecDrainOutcome::NetworkPermissionRequired {
                                request,
                                block,
                            });
                        }
                    }
                    if let Some(diagnostic) =
                        diagnose_sandbox_denial(&process.cwd, &output.stdout, &output.stderr)
                    {
                        // stderr is explanatory only. A process-controlled
                        // denial string is not a kernel receipt and cannot
                        // mint a filesystem or shell escalation request.
                        if output.stderr.trim_end().is_empty() {
                            output.stderr = diagnostic.message;
                        } else {
                            output.stderr.push_str("\n\nSandbox diagnostic: ");
                            output.stderr.push_str(&diagnostic.message);
                        }
                    }
                    protocol::write_server_event(
                        writer,
                        &process.command_event_id,
                        ServerEvent::CommandExecCompleted {
                            process_id: Value::from(process_id),
                            exit_code: output.exit_code.map(Value::from).unwrap_or(Value::Null),
                            stdout: if process.stream_output {
                                Value::from("")
                            } else {
                                Value::from(cap_text(&output.stdout, process.output_bytes_cap))
                            },
                            stderr: if process.stream_output {
                                Value::from("")
                            } else {
                                Value::from(cap_text(&output.stderr, process.output_bytes_cap))
                            },
                        },
                    )?;
                    manager.remove_output(&output.task_id);
                }
            }
            if std::time::Instant::now() >= deadline
                || (observed_output && (return_on_output || timeout <= Duration::from_millis(1)))
            {
                return Ok(CommandExecDrainOutcome::Drained);
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    pub(super) fn terminate_process<W: Write>(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
        process_id: &str,
        id: &Value,
        writer: &mut W,
    ) -> io::Result<()> {
        let Some(process) = self.get(process_id) else {
            return protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("unknown command process: {process_id}")),
            );
        };
        let Some(shell_id) = process.shell_id.clone() else {
            return protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("command process is still starting: {process_id}")),
            );
        };
        let Some(manager) = shell_sessions else {
            return protocol::write_server_event(
                writer,
                id,
                ServerEvent::error(format!("unknown command process: {process_id}")),
            );
        };
        match manager.kill(&shell_id) {
            Ok(output) => {
                let Some(process) = self.remove(process_id) else {
                    return protocol::write_server_event(
                        writer,
                        id,
                        ServerEvent::error(format!("unknown command process: {process_id}")),
                    );
                };
                protocol::write_server_event(
                    writer,
                    id,
                    ServerEvent::CommandExecTerminated {
                        process_id: Value::from(process_id.to_string()),
                    },
                )?;
                protocol::write_server_event(
                    writer,
                    &process.command_event_id,
                    ServerEvent::CommandExecCompleted {
                        process_id: Value::from(process_id.to_string()),
                        exit_code: output.exit_code.map(Value::from).unwrap_or(Value::Null),
                        stdout: if process.stream_output {
                            Value::from("")
                        } else {
                            Value::from(cap_text(&output.stdout, process.output_bytes_cap))
                        },
                        stderr: if process.stream_output {
                            Value::from("")
                        } else {
                            Value::from(cap_text(&output.stderr, process.output_bytes_cap))
                        },
                    },
                )
            }
            Err(error) => {
                if ShellSessionFinishError::from_io(&error).is_some() {
                    self.report_finish_failure(&shell_id, &error, writer)?;
                }
                protocol::write_server_event(writer, id, ServerEvent::error(error.to_string()))
            }
        }
    }

    pub(super) fn report_finish_failure<W: Write>(
        &mut self,
        shell_id: &str,
        error: &io::Error,
        writer: &mut W,
    ) -> io::Result<bool> {
        let process_id = self.processes.iter().find_map(|(process_id, process)| {
            (process.shell_id.as_deref() == Some(shell_id)).then(|| process_id.clone())
        });
        let Some(process) = process_id.and_then(|process_id| self.remove(&process_id)) else {
            return Ok(false);
        };
        protocol::write_server_event(
            writer,
            &process.command_event_id,
            ServerEvent::error(error.to_string()),
        )?;
        Ok(true)
    }

    pub(super) fn terminate_all(
        &mut self,
        shell_sessions: Option<&mut RuntimeShellSessionManager>,
    ) {
        let Some(manager) = shell_sessions else {
            self.processes.clear();
            return;
        };
        for process_id in self.process_ids() {
            let Some(process) = self.remove(&process_id) else {
                continue;
            };
            let Some(shell_id) = process.shell_id else {
                continue;
            };
            let _ = manager.kill(&shell_id);
        }
    }
}

struct CappedStreamDelta {
    text: String,
    output_bytes: usize,
    cap_reached: bool,
}

fn capped_stream_delta(
    delta: &str,
    notice: Option<&str>,
    sent_len: usize,
