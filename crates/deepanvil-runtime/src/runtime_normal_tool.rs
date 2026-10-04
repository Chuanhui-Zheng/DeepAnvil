use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use deepanvil_core::config::RunConfig;
use deepanvil_core::tool_types::{ToolName, ToolResult};
use deepanvil_tools::deepseek_web::DeepSeekWebAccess;
use serde::Deserialize;

use crate::network_proxy::RuntimeNetworkBlockDecision;
use crate::protocol::{PermissionGrantScope, PermissionResponseDecision, RequestPermissionProfile};
use crate::runtime_permission::{
    RuntimePermissionContext, RuntimePermissionEvaluation, RuntimePermissionOrigin,
    RuntimePermissionPolicy, RuntimePermissionRequest,
};
use crate::runtime_state::PermissionRuntimeState;
use crate::runtime_tool_call::{RuntimeNormalToolInvocation, RuntimeNormalToolWorkerContext};
use crate::shell_session::ShellTerminalMode;
use crate::terminal_service::{
    ExecutionDeadline, TerminalExecRequest, TerminalServiceOutput, merge_terminal_output,
};

const DEFAULT_PIPE_YIELD_TIME_MS: u64 = 10_000;
const DEFAULT_PTY_YIELD_TIME_MS: u64 = 1_000;
const MAX_YIELD_TIME_MS: u64 = 30_000;
const DEFAULT_WRITE_YIELD_TIME_MS: u64 = 250;
const DEFAULT_WAIT_TIME_MS: u64 = 30_000;
const MAX_WAIT_TIME_MS: u64 = 60_000;
const DEFAULT_MAX_OUTPUT_TOKENS: usize = 2_000;
const MAX_OUTPUT_TOKENS: usize = 20_000;
const APPROX_BYTES_PER_TOKEN: usize = 4;
/// Polling cadence for `task_wait`. A wait is a subscription over the
/// supervisor's own reap cadence, not a busy loop; it returns as soon as the
/// observed state satisfies the condition.
const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Deserialize)]
struct BashArgs {
    command: String,
    #[serde(default)]
    workdir: Option<PathBuf>,
    #[serde(default)]
    terminal: Option<String>,
    #[serde(default)]
    yield_time_ms: Option<u64>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    lifetime: Option<String>,
    #[serde(default)]
    max_output_tokens: Option<usize>,
}

#[derive(Deserialize)]
struct TaskReadOutputArgs {
    task_id: String,
    #[serde(default)]
    cursor: Option<usize>,
    #[serde(default)]
    max_output_tokens: Option<usize>,
}

#[derive(Deserialize)]
struct TaskSendInputArgs {
    task_id: String,
    #[serde(default)]
    chars: Option<String>,
    #[serde(default)]
    eof: bool,
    #[serde(default)]
    yield_time_ms: Option<u64>,
    #[serde(default)]
    max_output_tokens: Option<usize>,
}

#[derive(Deserialize)]
struct TaskWaitArgs {
    task_ids: Vec<String>,
    #[serde(default)]
    until: Option<String>,
    #[serde(default)]
    condition: Option<String>,
    #[serde(default)]
    wait_ms: Option<u64>,
    #[serde(default)]
    max_output_tokens: Option<usize>,
}

pub(crate) fn execute_runtime_normal_tool(
    invocation: &RuntimeNormalToolInvocation,
    context: &mut RuntimeNormalToolWorkerContext<'_>,
) -> ToolResult {
    match invocation.request.name {
        ToolName::ApplyPatch => {
            return match &invocation.prepared_patch {
                Some(prepared) => {
                    prepared.commit(&invocation.request, || context.cancel.is_cancelled())
                }
                None => ToolResult::failed_before_start(
                    &invocation.request,
                    "patch requires prepared approval targets",
                    None,
                ),
            };
        }
        ToolName::Bash => return execute_bash(invocation, context),
        ToolName::TaskReadOutput => {
            return with_what_the_children_read(invocation, read_task_output(invocation));
        }
        ToolName::TaskSendInput => return send_task_input(invocation, context),
        ToolName::TaskWait => {
            return with_what_the_children_read(invocation, wait_for_tasks(invocation, context));
        }
        _ => {}
    }

    let cancelled = || context.cancel.is_cancelled();
    let ctx = deepanvil_tools::ToolContext::new(&invocation.cwd)
        .with_workspace_read_root(invocation.config.tools.workspace_read_root.as_deref())
        .with_output_truncation(invocation.output_truncation)
        .with_shell_timeout(Some(Duration::from_secs(
            invocation.effective_shell_timeout_secs(),
        )))
        .with_additional_working_directories(invocation.additional_roots.iter().cloned())
        .with_execution_profile(invocation.config.execution_profile)
        .with_deepseek_web(deepseek_web_access(&invocation.config))
        .with_spill_directory(
            invocation
                .task_registry
                .as_ref()
                .and_then(crate::tasks::TaskRegistry::spill_directory),
        )
        .with_cancel(&cancelled);
    let ctx = match context.mcp_elicitation_handler {
        Some(handler) => ctx.with_mcp_elicitation_handler(handler),
        None => ctx,
    };
    deepanvil_tools::execute_in_context(
        &invocation.request,
        &invocation.mcp_registry,
        &invocation.external_tools,
        ctx,
    )
}

/// The DeepSeek API access this session's `web_search`, `web_fetch` and
/// `read_document` may use: only on the official endpoint, with the session's
/// key, while `[tools] deepseek_web` is on.
fn deepseek_web_access(config: &RunConfig) -> Option<DeepSeekWebAccess> {
    DeepSeekWebAccess::for_provider(
        config.provider,
        config.base_url.as_deref(),
        config.api_key.as_deref(),
        config.tools.deepseek_web,
    )
}

/// Starts one command through the runtime-owned terminal service.
///
/// The call waits at most `yield_time_ms` and then returns. A command that is
/// still running keeps running, so the result is reported as `running` and
/// never as a completed command: there is no exit code yet and no success
/// claim. `timeout_ms` is the only caller-supplied process limit.
fn execute_bash(
    invocation: &RuntimeNormalToolInvocation,
    context: &mut RuntimeNormalToolWorkerContext<'_>,
) -> ToolResult {
    let args: BashArgs = match parse_arguments(invocation, "bash") {
        Ok(args) => args,
        Err(error) => return ToolResult::invalid_input(&invocation.request, error),
    };
    let command = args.command.trim();
    if command.is_empty() {
        return ToolResult::invalid_input(&invocation.request, "command must not be empty");
    }
    let cwd = match resolve_workdir(&invocation.cwd, args.workdir.as_deref()) {
        Ok(cwd) => cwd,
        Err(error) => return ToolResult::invalid_input(&invocation.request, error),
    };
    let (terminal, default_yield_time_ms) = match args.terminal.as_deref() {
        None | Some("pipe") => (ShellTerminalMode::pipe(), DEFAULT_PIPE_YIELD_TIME_MS),
        Some("pty") => (
            ShellTerminalMode::pty(Some(120), Some(30)),
            DEFAULT_PTY_YIELD_TIME_MS,
        ),
        Some(other) => {
            return ToolResult::invalid_input(
                &invocation.request,
                format!("terminal must be \"pipe\" or \"pty\", got {other:?}"),
            );
        }
    };
    // `lifetime` changes ownership, never permission. Only the two documented
    // values are accepted so a typo cannot silently pick a different owner.
    let lifetime = match args.lifetime.as_deref() {
        None | Some("task") => crate::tasks::TaskLifetime::Task,
        Some("workspace") => crate::tasks::TaskLifetime::Workspace,
        Some(other) => {
            return ToolResult::invalid_input(
                &invocation.request,
                format!("lifetime must be \"task\" or \"workspace\", got {other:?}"),
            );
        }
    };
    if invocation.config.alarms.scheduled_run && lifetime == crate::tasks::TaskLifetime::Workspace {
        return ToolResult::invalid_input(
            &invocation.request,
            "a scheduled run cannot keep a service running after it ends; use lifetime: \"task\"",
        );
    }
    // A zero deadline would mean both "expire immediately" and "no limit", so
    // it is rejected rather than guessed at.
    if args.timeout_ms == Some(0) {
        return ToolResult::invalid_input(
            &invocation.request,
            "timeout_ms must be a positive number of milliseconds; omit it for no extra deadline",
        );
    }
    if let Err(error) = check_workspace_lifetime(lifetime, &invocation.permission_overlay) {
        return ToolResult::invalid_input(&invocation.request, error);
    }
    let Some(service) = invocation.terminal_service.as_ref() else {
        return ToolResult::failed_before_start(
            &invocation.request,
            "bash requires a runtime-owned terminal service",
            None,
        );
    };
    let git_metadata_grant = match git_metadata_approval(invocation, context) {
        GitMetadataApproval::NotApplicable => None,
        GitMetadataApproval::Granted(git_dir) => Some(git_dir),
        GitMetadataApproval::Denied(git_dir) => {
            return ToolResult::denied(
                &invocation.request,
                format!(
                    "the user declined letting this git command write {}",
                    git_dir.display()
                ),
            );
        }
        GitMetadataApproval::Cancelled => {
            return ToolResult::cancelled_before_start(
                &invocation.request,
                "cancelled while waiting for approval to write .git",
            );
        }
        GitMetadataApproval::Failed(error) => {
            return ToolResult::failed_before_start(
                &invocation.request,
                format!("the approval to write .git failed: {error}"),
                None,
            );
        }
    };
    // The effective execution deadline is the earliest limit anyone set: the
    // caller's `timeout_ms` and the administrator's command cap. A caller
    // request is never silently shortened without naming the source.
    let caller_deadline = args.timeout_ms.map(|timeout_ms| ExecutionDeadline {
        after: Duration::from_millis(timeout_ms),
        source: "caller timeout_ms",
    });
    let admin_deadline = Some(ExecutionDeadline {
        after: Duration::from_secs(invocation.effective_shell_timeout_secs()),
        source: "administrator command cap",
    });
    let mut execution_deadline = match (caller_deadline, admin_deadline) {
        (Some(caller), Some(admin)) => Some(if admin.after < caller.after {
            admin
        } else {
            caller
        }),
        (caller, admin) => caller.or(admin),
    };
    if let Some(deadline) = invocation
        .owner_task_id
        .as_deref()
        .and_then(|id| {
            invocation
                .task_registry
                .as_ref()
                .and_then(|registry| registry.get(id))
        })
        .and_then(|record| record.deadline_at_ms)
    {
        let remaining = deadline.saturating_sub(chrono::Utc::now().timestamp_millis());
        if remaining <= 0 {
            return ToolResult::cancelled_before_start(
                &invocation.request,
                "ancestor execution deadline passed",
            );
        }
        let inherited = ExecutionDeadline {
            after: Duration::from_millis(remaining as u64),
            source: "ancestor execution deadline",
        };
        if execution_deadline
            .as_ref()
            .is_none_or(|current| inherited.after < current.after)
        {
            execution_deadline = Some(inherited);
        }
    }
    let wait = yield_time(args.yield_time_ms, default_yield_time_ms);
    let max_output_bytes = max_command_output_bytes(invocation, args.max_output_tokens);
    let mut next_output = service.exec_with_start_hook(
        TerminalExecRequest {
            lifetime,
            command,
            cwd: &cwd,
            additional_roots: &invocation.additional_roots,
            config: &invocation.config,
            permission_overlay: context.permission_overlay,
            terminal,
            execution_deadline,
            git_metadata_grant: git_metadata_grant.as_deref(),
            #[cfg(test)]
            sandbox_override: None,
        },
        wait,
        max_output_bytes,
        invocation.on_task_started.as_deref(),
        || context.cancel.is_cancelled(),
        &mut |chunk: &str| {
            if let Some(handler) = context.output_handler.as_deref_mut() {
                handler(chunk);
            }
        },
    );
    let mut aggregate = None;
    loop {
        let mut output = match next_output {
            Ok(output) => output,
            Err(error) => return terminal_output_result(invocation, Err(error)),
        };
        let network_block = output.network_block.take();
        let session_id = output.session_id.clone();
        let task_id = output.task_id.clone();
        merge_terminal_output(&mut aggregate, output);
        let Some(block) = network_block else {
            break;
        };
        match RuntimePermissionPolicy::network_block_evaluation(
            &invocation.request.id,
            RuntimePermissionOrigin::Bash,
            &block,
        ) {
            RuntimePermissionEvaluation::Deny { reason, .. } => {
                deny_blocked_network_request(service, &session_id, &task_id);
                return ToolResult::denied(&invocation.request, reason);
            }
            RuntimePermissionEvaluation::Request(decision) => {
                let Some(handler) = context.permission_handler else {
                    deny_blocked_network_request(service, &session_id, &task_id);
                    return ToolResult::denied(
                        &invocation.request,
                        decision
                            .request
                            .reason
                            .unwrap_or_else(|| "network permission required".to_string()),
                    );
                };
                let response = match PermissionRuntimeState.request_permission(
                    context.permission_overlay,
                    handler,
                    decision.into_request(),
                ) {
                    Ok(response) => response,
                    Err(error) => {
                        deny_blocked_network_request(service, &session_id, &task_id);
                        return ToolResult::failed_after_start(
                            &invocation.request,
                            error.to_string(),
                            None,
                        );
                    }
                };
                if response.decision == PermissionResponseDecision::Deny {
                    deny_blocked_network_request(service, &session_id, &task_id);
                    return ToolResult::denied(
                        &invocation.request,
                        "permission request denied".to_string(),
                    );
                }
                if let Err(error) = service
                    .resolve_network_permission(&session_id, RuntimeNetworkBlockDecision::Allow)
                {
                    let _ = service.stop_task(&task_id);
                    return ToolResult::failed_after_start(
                        &invocation.request,
                        error.to_string(),
                        None,
                    );
                }
                next_output = service.continue_session(
                    &session_id,
                    wait,
                    max_output_bytes,
                    || context.cancel.is_cancelled(),
                    &mut |chunk: &str| {
                        if let Some(handler) = context.output_handler.as_deref_mut() {
                            handler(chunk);
                        }
                    },
                );
            }
        }
    }
    // A sandbox denial reads like any other failure in the process output, so
    // say what it likely is, as `command/exec` does: a git index.lock EPERM is
    // not a stale lock to delete. The hint is parsed from that output, so it
    // is labelled as such and grants nothing.
    let sandbox_diagnostic = aggregate
        .as_ref()
        .filter(|output| output.status == "failed")
        .filter(|_| {
            crate::server::bash_sandbox_for_cwd(&invocation.config, &cwd).is_ok_and(|sandbox| {
                !matches!(
                    sandbox.mode,
                    crate::shell_session::ShellSandboxMode::DangerFullAccess
                )
            })
        })
        .and_then(|output| crate::sandbox_denial::diagnose_sandbox_denial(&cwd, "", &output.output))
        .map(|diagnostic| {
            format!(
                "non-authoritative, read from the process output: {}",
                diagnostic.message
            )
        });
    terminal_output_result_with_diagnostic(invocation, Ok(aggregate), sandbox_diagnostic)
}

enum GitMetadataApproval {
    NotApplicable,
    Granted(PathBuf),
    Denied(PathBuf),
    Cancelled,
    Failed(String),
}

/// Asks, at most once per command, whether a recognized git write may run with
/// the workspace's `.git` writable. The grant covers this command only; see
/// `crate::git_write_command`.
fn git_metadata_approval(
    invocation: &RuntimeNormalToolInvocation,
    context: &RuntimeNormalToolWorkerContext<'_>,
) -> GitMetadataApproval {
    let Some(write) = crate::git_write_command::git_metadata_write_for_bash(
        &invocation.config,
        &invocation.cwd,
        &invocation.request,
    ) else {
        return GitMetadataApproval::NotApplicable;
    };
    // A `request_permissions` grant earlier this turn already opened this
    // `.git` as a whole; leave it exactly as granted — no prompt, no suggest
    // mark, no session check, no narrowing.
    if crate::git_write_command::git_dir_writable_in_overlay(
        &invocation.permission_overlay,
        &write.git_dir,
    ) {
        return GitMetadataApproval::NotApplicable;
    }
    // suggest's approval already named this `.git`, or the session allows it.
    if invocation
        .permission_overlay
        .git_metadata_write_approved(&invocation.request.id)
        || invocation
            .git_metadata_write_session
            .as_ref()
            .is_some_and(|session| session.approved())
    {
        return GitMetadataApproval::Granted(write.git_dir);
    }
    let Some(handler) = context.permission_handler else {
        return GitMetadataApproval::NotApplicable;
    };
    let request = RuntimePermissionRequest {
        // The runtime binds a foreground request to its tool call by this id.
        id: invocation.request.id.clone(),
        reason: Some(crate::git_write_command::git_metadata_write_reason(&write)),
        // No directory: the grant is applied to this one command here, and a
        // session answer must not persist a `.git` grant.
        permissions: RequestPermissionProfile {
            file_system: None,
            network: None,
        },
        context: RuntimePermissionContext::foreground(
            crate::surface::SurfacePermissionOrigin::Bash,
        ),
    };
    match handler.request_permissions(&request) {
        Ok(response) if response.decision == PermissionResponseDecision::Deny => {
            GitMetadataApproval::Denied(write.git_dir)
        }
        Ok(response) => {
            if response.scope == PermissionGrantScope::Session
                && let Some(session) = invocation.git_metadata_write_session.as_ref()
            {
                session.approve();
            }
            GitMetadataApproval::Granted(write.git_dir)
        }
        Err(_) if context.cancel.is_cancelled() => GitMetadataApproval::Cancelled,
        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
            GitMetadataApproval::Cancelled
        }
        Err(error) => GitMetadataApproval::Failed(error.to_string()),
    }
}

fn deny_blocked_network_request(
    service: &crate::terminal_service::TerminalService,
    session_id: &str,
    task_id: &str,
) {
    let _ = service.resolve_network_permission(session_id, RuntimeNetworkBlockDecision::Deny);
    let _ = service.stop_task(task_id);
}

/// A child agent's result read through a task tool is marked as external
/// when the child, or a task below it, read content from outside the
/// workspace. A command's output is not.
fn with_what_the_children_read(
    invocation: &RuntimeNormalToolInvocation,
    mut result: ToolResult,
) -> ToolResult {
    let Some(registry) = invocation.task_registry.as_ref() else {
        return result;
    };
    let arguments = invocation
        .request
        .raw_arguments
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .unwrap_or_default();
    let ids = arguments["task_ids"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(std::iter::once(&arguments["task_id"]))
        .filter_map(serde_json::Value::as_str);
    for id in ids {
        crate::runtime_subagent_call::mark_what_the_child_read(registry, id, &mut result);
    }
    result
}

/// Reads already-produced output using a caller-owned cursor.
///
/// One tool serves every task kind. A shell command's output lives in the
/// terminal archive; a child agent's lives in its durable result. Which one
/// answers is a runtime detail, not something the caller chooses between.
fn read_task_output(invocation: &RuntimeNormalToolInvocation) -> ToolResult {
    let args: TaskReadOutputArgs = match parse_arguments(invocation, "task_read_output") {
        Ok(args) => args,
        Err(error) => return ToolResult::invalid_input(&invocation.request, error),
    };
    let max_output_bytes = max_output_bytes(args.max_output_tokens);
    if let Some(service) = invocation.terminal_service.as_ref() {
        // An explicit cursor is an idempotent page: it never advances the
        // task's own cursor, so two readers can read the same bytes and a
        // repeated cursor returns the same content instead of an empty read.
        let output = match args.cursor {
            Some(cursor) => service.read_output_at(&args.task_id, cursor, max_output_bytes),
            None => service.read_output(&args.task_id, max_output_bytes),
        };
        if let Ok(Some(page)) = &output {
            let observed = page.status != "running";
            let mut result = terminal_output_result(invocation, output);
            if observed {
                result.observed_shell_completions.push(args.task_id);
            }
            return result;
        }
        if let Err(error) = &output
            && error.kind() != std::io::ErrorKind::NotFound
        {
            return terminal_output_result(invocation, output);
        }
    }
    read_registry_task(invocation, &args, max_output_bytes)
}

/// Reads a task the terminal service does not own, using the same cursor rules.
fn read_registry_task(
    invocation: &RuntimeNormalToolInvocation,
    args: &TaskReadOutputArgs,
    max_output_bytes: usize,
) -> ToolResult {
    let Some(registry) = invocation.task_registry.as_ref() else {
        return ToolResult::failed_before_start(
            &invocation.request,
            "task_read_output requires a runtime-owned task registry",
            None,
        );
    };
    let Some(view) = crate::task_view::TaskView::lookup(registry, &args.task_id) else {
        return ToolResult::invalid_input(
            &invocation.request,
            "unknown task: it was not started in this session, is no longer retained, or belongs to another owner",
        );
    };
    let cursor = args.cursor.unwrap_or(0);
    let mut payload = view.to_json();
    if view.task_type == deepanvil_core::task_types::TaskType::Subagent {
        let limit = (max_output_bytes / APPROX_BYTES_PER_TOKEN)
            .clamp(1, crate::task_view::MAX_AGENT_RESULT_PAGE_CHARS);
        match crate::task_view::page_agent_result(registry, &args.task_id, cursor, limit) {
            Some(page) => {
                if let Some(object) = payload.as_object_mut() {
                    object.insert("result".to_string(), serde_json::json!(page.page));
                    object.insert("result_offset".to_string(), serde_json::json!(page.offset));
                    object.insert(
                        "result_total_chars".to_string(),
                        serde_json::json!(page.total_chars),
                    );
                    object.insert(
                        "next_cursor".to_string(),
                        match page.next_offset {
                            Some(next) => serde_json::json!(next),
                            None => serde_json::Value::Null,
                        },
                    );
                }
            }
            None => {
                return ToolResult::invalid_input(&invocation.request, "unknown task result");
            }
        }
    }
    let serialized = match serde_json::to_string(&payload) {
        Ok(serialized) => serialized,
        Err(error) => {
            return ToolResult::failed_after_start(
                &invocation.request,
                format!("failed to serialize task view: {error}"),
                None,
            );
        }
    };
    if view.is_terminal() {
        ToolResult::completed(&invocation.request, serialized, false)
    } else {
        ToolResult::running(&invocation.request, serialized, false)
    }
}

/// Writes to a running pty task's standard input.
fn send_task_input(
    invocation: &RuntimeNormalToolInvocation,
    context: &RuntimeNormalToolWorkerContext<'_>,
) -> ToolResult {
    let args: TaskSendInputArgs = match parse_arguments(invocation, "task_send_input") {
        Ok(args) => args,
        Err(error) => return ToolResult::invalid_input(&invocation.request, error),
    };
    if !args.eof && args.chars.as_ref().is_none_or(|chars| chars.is_empty()) {
        return ToolResult::invalid_input(
            &invocation.request,
            "task_send_input requires chars, eof, or both",
        );
    }
    let Some(service) = invocation.terminal_service.as_ref() else {
        return ToolResult::failed_before_start(
            &invocation.request,
            "task_send_input requires a runtime-owned terminal service",
            None,
        );
    };
    let output = service.send_input(
        &args.task_id,
        args.chars.as_deref().unwrap_or(""),
        args.eof,
        yield_time(args.yield_time_ms, DEFAULT_WRITE_YIELD_TIME_MS),
        max_output_bytes(args.max_output_tokens),
        || context.cancel.is_cancelled(),
    );
    terminal_output_result(invocation, output)
}

/// Waits for a state change on one or more tasks without changing them.
///
/// Waiting is a subscription: on timeout every target keeps running, and the
/// result reports the current state plus `wait_elapsed` rather than an error.
fn wait_for_tasks(
    invocation: &RuntimeNormalToolInvocation,
    context: &RuntimeNormalToolWorkerContext<'_>,
) -> ToolResult {
    let args: TaskWaitArgs = match parse_arguments(invocation, "task_wait") {
        Ok(args) => args,
        Err(error) => return ToolResult::invalid_input(&invocation.request, error),
    };
    if args.task_ids.is_empty() {
        return ToolResult::invalid_input(&invocation.request, "task_ids must not be empty");
    }
    let terminal_only = match args.until.as_deref() {
        None | Some("terminal") => true,
        Some("state_change") => false,
        Some(other) => {
            return ToolResult::invalid_input(
                &invocation.request,
                format!("until must be \"terminal\" or \"state_change\", got {other:?}"),
            );
        }
    };
    let any = match args.condition.as_deref() {
        None | Some("all") => false,
        Some("any") => true,
        Some(other) => {
            return ToolResult::invalid_input(
                &invocation.request,
                format!("condition must be any or all, got {other:?}"),
            );
        }
    };
    let max_output_bytes = max_output_bytes(args.max_output_tokens);
    let wait = Duration::from_millis(
        args.wait_ms
            .unwrap_or(DEFAULT_WAIT_TIME_MS)
            .min(MAX_WAIT_TIME_MS),
    );
    // A child records the wait intent now. Only the main loop may release its
    // lease, after all started calls have settled and a checkpoint is durable.
    if let (Some(registry), Some(owner)) = (&invocation.task_registry, &invocation.owner_task_id)
        && let Some(record) = registry.get(owner)
        && record.task_type == deepanvil_core::task_types::TaskType::Subagent
    {
        let mut ancestor = Some(owner.clone());
        let mut forbidden = std::collections::HashSet::new();
        while let Some(id) = ancestor {
            if !forbidden.insert(id.clone()) {
                break;
            }
            ancestor = registry.get(&id).and_then(|record| record.parent_task_id);
        }
        if args.task_ids.iter().any(|id| forbidden.contains(id)) {
            return ToolResult::invalid_input(
                &invocation.request,
                "cannot wait on self or an ancestor",
            );
        }
        let observations = match observe_once(invocation, &args.task_ids, max_output_bytes) {
            Ok(observations) => observations,
            Err(error) => return ToolResult::invalid_input(&invocation.request, error),
        };
        let pending = crate::tasks::PendingTaskWait {
            result: None,
            observed_shell_completions: Vec::new(),
            tool_call_id: invocation.request.id.clone(),
            task_ids: args.task_ids.clone(),
            deadline_at_ms: chrono::Utc::now()
                .timestamp_millis()
                .saturating_add(wait.as_millis() as i64),
            any,
            state_change: !terminal_only,
            baseline: args
                .task_ids
                .iter()
                .map(|id| {
                    registry
                        .get(id)
                        .map(|r| r.publication_revision)
                        .unwrap_or(0)
                })
                .collect(),
        };
        if let Err(error) = registry.set_pending_wait(owner, Some(pending)) {
            return ToolResult::failed_before_start(&invocation.request, error, None);
        }
        let observed_shell_completions = observed_shell_completions(&observations);
        let mut result = ToolResult::running(&invocation.request, serde_json::json!({
            "wait": "scheduled", "tasks": observations.into_iter().map(|o| o.output).collect::<Vec<_>>(),
            "message": "The runtime will wait after this tool boundary and deliver the observed result before the next model request."
        }).to_string(), false);
        result.observed_shell_completions = observed_shell_completions;
        return result;
    }
    let (observations, return_reason) = match observe_until(
        invocation,
        &args.task_ids,
        wait,
        terminal_only,
        any,
        max_output_bytes,
        || {
            if context.cancel.is_cancelled() {
                Some("wait_cancelled")
            } else if invocation
                .steer_handle
                .as_ref()
                .is_some_and(crate::lifecycle::ThreadSteerHandle::has_pending)
            {
                Some("steer_pending")
            } else {
                None
            }
        },
