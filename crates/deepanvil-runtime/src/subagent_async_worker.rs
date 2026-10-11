use std::io::{self, Write};
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
#[cfg(not(windows))]
use std::process::Child;
use std::process::Command as ProcessCommand;
#[cfg(not(windows))]
use std::process::Stdio;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use base64::Engine;

#[cfg(windows)]
use serde::Serialize;
#[cfg(windows)]
use std::collections::BTreeMap;

use deepanvil_platform::process::ProcessJob;
#[cfg(windows)]
use deepanvil_platform::process::{ProcessStdio, ScopedChild};
#[cfg(not(windows))]
type ScopedChild = Child;
#[cfg(unix)]
use std::os::unix::process::CommandExt;

#[cfg(any(windows, test))]
use deepanvil_core::brand::{COMMAND_NAME, LEGACY_COMMAND_NAME};
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::capability::CapabilitySet;
use deepanvil_core::config::RunConfig;
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::execution_broker::ExecutionBroker;
#[cfg(not(windows))]
use deepanvil_core::execution_broker::LaunchError;
use deepanvil_core::subagent_types::SubagentType;
use deepanvil_core::task_types::BackgroundTaskSummary;
use deepanvil_core::thread_identity::TurnId;
use deepanvil_core::tool_types;

use crate::agent_child::{
    ChildAgentExecutor, ChildAgentRequest, ChildAgentRuntime, ChildAgentRuntimeContext,
};
#[cfg(all(unix, test))]
use crate::agent_continuation::compute_continuation_compatibility_hash;
use crate::agent_continuation::{
    AgentContinuationId, AgentPromptId, AgentTerminal, ChildAgentCoordinator,
    ContinuationCompatibility, ContinuationLease, ContinuationProjection, ContinuationRevision,
    CreateContinuationInput, PreparedContinuation, ResumeContinuationInput, WorktreeBinding,
    compute_resumable_model_compatibility,
};
use crate::agent_loop::execute_child_agent_loop;
use crate::child_agent_types::{
    ChildAgentActivityEmitter, ChildAgentActivitySink, SubagentActivityEvent,
    SubagentActivityIdentity, SubagentActivityOwner, SubagentActivityPayload,
    SubagentActivityReceipt, child_event_output,
};
use crate::child_agent_types::{ChildAgentCompatibilityIdentity, ChildAgentContinuationStart};
use crate::child_permission::{ChildPermissionIdentity, DetachedPermissionHandler};
use crate::hooks::HookRunner;
use crate::instructions;
use crate::lifecycle::{RuntimeSessionLifecycle, RuntimeTaskKind, RuntimeTaskStatus};
use crate::memory;
use crate::runtime_subagent_call::{
    ChildEventActivityObserver, append_worktree_outcome, build_checkpoint_observer,
    commit_continuation_write_with_retry, continuation_error, continuation_footer,
    serialized_subagent_type, validate_resume_overrides, validate_subagent_output_schema,
};
use crate::runtime_surface::{
    DisplayText, SurfaceOperationFence, SurfaceSubagentId, SurfaceSubagentTerminalStatus,
    SurfaceTaskId, TaskRevision,
};
use crate::subagent::{self, SubagentIsolation};
use crate::subagent_event_relay::{RelayError, RelayRecord};
use crate::tasks::{TaskLeaseError, TaskRegistry};
use crate::worktree::WorktreeGuard;

#[cfg(windows)]
const WINDOWS_RUNNER_PROTOCOL_VERSION: u32 = 1;

#[cfg(windows)]
#[derive(Debug, Serialize)]
struct WindowsRunnerLaunchRequest {
    version: u32,
    program: String,
    args: Vec<String>,
    cwd: String,
    env: BTreeMap<String, Option<String>>,
    job_name: Option<String>,
    forward_stdin: bool,
}

#[derive(Clone, Debug)]
pub struct AsyncSubagentWorktree {
    pub repo_root: PathBuf,
    pub path: PathBuf,
}

pub struct AsyncSubagentWorkerInput {
    pub config: RunConfig,
    pub cwd: PathBuf,
    pub child_cwd: PathBuf,
    pub task_session_id: String,
    pub agent_id: String,
    pub request: subagent::SubagentRequest,
    pub child_depth: u32,
    pub worktree: Option<AsyncSubagentWorktree>,
    pub permission_response_public_key: [u8; 32],
    /// Logical child turn allocated by the admitting actor.  Detached relay
    /// records must keep this identity across the parent/worker boundary.
    pub child_turn_id: TurnId,
    /// The actor already committed `Started` at source sequence one before
    /// spawning this worker.  Direct test/legacy launches may leave this false
    /// and let the worker emit the start itself.
    pub activity_start_precommitted: bool,
}

pub(crate) struct AsyncSubagentWorkerContext {
    pub input: AsyncSubagentWorkerInput,
    pub child_executor: ChildAgentExecutor<io::Sink>,
}

pub(crate) struct AsyncSubagentLaunchContext<'a> {
    pub config: &'a RunConfig,
    pub cwd: &'a Path,
    pub tool_request: &'a tool_types::ToolRequest,
    pub request: subagent::SubagentRequest,
    pub subagent_depth: u32,
    pub task_registry: &'a TaskRegistry,
    pub root_task_id: Option<&'a str>,
    /// Parent operation identity retained by detached activity after the
    /// admitting generation leaves the resident actor.
    pub parent_fence: Option<SurfaceOperationFence>,
    /// Parent actor ingress used to commit the detached `Started` fact before
    /// any worker process is spawned. The relay worker starts at source
    /// sequence two after this durable pre-launch commit.
    pub activity_ingress: Option<Arc<dyn crate::runtime_surface::RuntimeSubagentActivityIngress>>,
    /// Whether this launch counts against the session-wide running-child
    /// limit. A launch refused by the limit reports a capacity error instead of
    /// spawning an unowned process.
    pub enforce_admission: bool,
}

pub(crate) struct AsyncSubagentLaunchOutput {
    pub(crate) result: tool_types::ToolResult,
    pub(crate) task: Option<BackgroundTaskSummary>,
}

struct AsyncSubagentWorkerSpawnContext<'a> {
    config: &'a RunConfig,
    cwd: &'a Path,
    child_cwd: &'a Path,
    task_session_id: &'a str,
    agent_id: &'a str,
    request: &'a subagent::SubagentRequest,
    child_depth: u32,
    worktree: Option<&'a AsyncSubagentWorktree>,
    permission_response_public_key: &'a [u8; 32],
    child_turn_id: &'a TurnId,
    activity_start_precommitted: bool,
}

/// Bridges the actor-owned surface ingress into the emitter abstraction used
/// by child execution.  This is only used for the pre-launch `Started` fact
/// and for failures before a worker process can adopt the task.
#[derive(Clone)]
struct SurfaceActivitySink {
    ingress: Arc<dyn crate::runtime_surface::RuntimeSubagentActivityIngress>,
}

impl ChildAgentActivitySink for SurfaceActivitySink {
    fn publish(&self, event: SubagentActivityEvent) -> io::Result<SubagentActivityReceipt> {
        self.ingress.commit_activity(event)
    }
}

struct AsyncLaunchWorktree {
    child_cwd: PathBuf,
    worker: Option<AsyncSubagentWorktree>,
    fresh_guard: Option<WorktreeGuard>,
}

/// Lease-fenced detached activity publisher. The relay is the source delivery
/// boundary; the task registry remains only a repairable post-append mirror.
#[derive(Clone)]
struct DetachedRelayActivitySink {
    task_registry: TaskRegistry,
    task_lease: crate::tasks::TaskLease,
    task_id: String,
    attempt_id: String,
}

impl ChildAgentActivitySink for DetachedRelayActivitySink {
    fn publish(&self, event: SubagentActivityEvent) -> io::Result<SubagentActivityReceipt> {
        if !event.verify_digest() || event.attempt_id.as_str() != self.attempt_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "detached activity envelope failed digest or attempt validation",
            ));
        }
        let payload = serde_json::to_vec(&event).map_err(io::Error::other)?;
        let record = RelayRecord::new(
            &crate::subagent_event_relay::RelayLease::new(
                self.task_id.clone(),
                crate::subagent_event_relay::RelayTaskType::Subagent,
                self.task_lease.owner_id(),
                self.task_lease.epoch(),
                self.attempt_id.clone(),
            )
            .map_err(io::Error::other)?,
            event.source_sequence,
            event.surface_commit_id,
            payload,
        );
        let append = |record| {
            self.task_registry.append_subagent_event_with_lease(
                &self.task_lease,
                &self.task_id,
                &self.attempt_id,
                record,
            )
        };
        let result = match append(record.clone()) {
            // The same record can be sent again if the relay append reached
            // disk before the task's activity update could be saved.
            Err(TaskLeaseError::Persistence(_) | TaskLeaseError::Relay(RelayError::Io(_))) => {
                std::thread::sleep(Duration::from_millis(10));
                append(record)
            }
            result => result,
        };
        result
            .map(|_| SubagentActivityReceipt::Committed)
            .map_err(|error| {
                io::Error::other(format!(
                    "failed to publish activity for detached subagent {}: {error}",
                    self.task_id
                ))
            })
    }
}

impl AsyncLaunchWorktree {
    fn finish_fresh(self) -> Option<crate::worktree::WorktreeOutcome> {
        self.fresh_guard.and_then(|guard| guard.finish().ok())
    }

    fn detach(self) {
        if let Some(guard) = self.fresh_guard {
            std::mem::forget(guard);
        }
    }
}

pub(crate) struct SubagentLeaseHeartbeat {
    stop: mpsc::Sender<()>,
    worker: Option<std::thread::JoinHandle<()>>,
}

#[cfg(not(test))]
const LEASE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
#[cfg(test)]
const LEASE_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);

impl SubagentLeaseHeartbeat {
    /// Renews the continuation and, for a detached worker, its task lease.
    /// A detached worker also cancels execution when it loses either lease.
    pub(crate) fn start(
        task: Option<(TaskRegistry, crate::tasks::TaskLease, String)>,
        coordinator: ChildAgentCoordinator,
        continuation_lease: ContinuationLease,
        continuation_revision: Arc<Mutex<ContinuationRevision>>,
        cancel_on_lease_loss: Option<CancelToken>,
    ) -> Self {
        let (stop, receiver) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let task_lease_duration =
                Duration::from_millis(crate::tasks::TASK_LEASE_DURATION_MS as u64);
            let continuation_lease_duration =
                Duration::from_millis(coordinator.lease_duration_ms() as u64);
            let mut task_renewed_at = Instant::now();
            let mut continuation_renewed_at = Instant::now();
            loop {
                match receiver.recv_timeout(LEASE_HEARTBEAT_INTERVAL) {
                    Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => return,
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                }
                if let Some((task_registry, task_lease, agent_id)) = &task {
                    match task_registry.renew_task_lease(task_lease, agent_id) {
                        Ok(()) => task_renewed_at = Instant::now(),
                        Err(error) => {
                            let storage_error = matches!(error, TaskLeaseError::Persistence(_));
                            if renewal_failure_ends_run(
                                storage_error,
                                task_renewed_at.elapsed(),
                                task_lease_duration,
                            ) {
                                break;
                            }
                            continue;
                        }
                    }
                }
                let Ok(mut revision) = continuation_revision.lock() else {
                    return;
                };
                let renewal = coordinator.renew(&continuation_lease, *revision);
                let renewal = match renewal {
                    Err(crate::agent_continuation::AgentContinuationError::RevisionConflict {
                        actual,
                        ..
                    }) => coordinator.renew(&continuation_lease, actual),
                    result => result,
                };
                match renewal {
                    Ok(projection) => {
                        *revision = projection.revision;
                        continuation_renewed_at = Instant::now();
                    }
                    Err(error) => {
                        let storage_error = matches!(
                            error,
                            crate::agent_continuation::AgentContinuationError::Persistence { .. }
                        );
                        if renewal_failure_ends_run(
                            storage_error,
                            continuation_renewed_at.elapsed(),
                            continuation_lease_duration,
                        ) {
                            break;
                        }
                    }
                }
            }
            if let Some(cancel) = cancel_on_lease_loss {
                cancel.cancel();
            }
        });
        Self {
            stop,
            worker: Some(worker),
        }
    }
}

impl Drop for SubagentLeaseHeartbeat {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// Whether a failed lease renewal ends the run. A storage error while the
/// lease may still stand is retried at the next beat; any other error, or a
/// storage error once the lease could have lapsed, means the lease is lost.
fn renewal_failure_ends_run(storage_error: bool, since_renewed: Duration, lease: Duration) -> bool {
    !storage_error || since_renewed >= lease
}

pub fn run_async_subagent_worker(input: AsyncSubagentWorkerInput) -> i32 {
    run_async_subagent_worker_with_executor(AsyncSubagentWorkerContext {
        input,
        child_executor: execute_child_agent_loop,
    })
}

pub(crate) fn run_async_subagent_worker_with_executor(context: AsyncSubagentWorkerContext) -> i32 {
    let AsyncSubagentWorkerContext {
        input,
        child_executor,
    } = context;
    let AsyncSubagentWorkerInput {
        mut config,
        cwd,
        child_cwd,
        task_session_id,
        agent_id,
        request,
        child_depth,
        worktree,
        permission_response_public_key,
        child_turn_id,
        activity_start_precommitted: _,
    } = input;
    let owns_worktree = request.resume_from.is_none();
    let task_registry = match wait_for_async_subagent_adoption(&task_session_id, &cwd, &agent_id) {
        Ok(registry) => registry,
        Err(_) => return 1,
    };
    let task_lease = match task_registry.acquire_task_lease(&agent_id) {
        Ok(lease) => lease,
        Err(_) => return 1,
    };
    if task_registry
        .mark_running_with_lease(&task_lease, &agent_id)
        .is_err()
    {
        return 1;
    }
    let coordinator = match ChildAgentCoordinator::with_owner_id(
        task_registry.clone(),
        format!("async-subagent:{}:{agent_id}", std::process::id()),
    ) {
        Ok(coordinator) => coordinator,
        Err(error) => {
            let mut message = continuation_error("failed to initialize async continuation", &error);
            let worktree = finish_async_worker_worktree(worktree, owns_worktree);
            append_worktree_outcome(&mut message, worktree.as_ref());
            let _ = task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, message, None);
            return 1;
        }
    };
    let detached_binding = match task_registry.detached_subagent_binding(&agent_id) {
        Ok(Some(binding)) => binding,
        Ok(None) => {
            let message = "detached subagent owner binding is missing or stale".to_string();
            let _ = task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, message, None);
            return 1;
        }
        Err(error) => {
            let message = format!("failed to load detached subagent owner binding: {error}");
            let _ = task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, message, None);
            return 1;
        }
    };
    if detached_binding.permission_response_public_key != permission_response_public_key {
        let message =
            "detached subagent response key does not match the actor-issued launch material"
                .to_string();
        let _ = task_registry.fail_with_usage_and_lease(
            &task_lease,
            &agent_id,
            message.to_string(),
            None,
        );
        return 1;
    }
    let prepared = match coordinator.prepared(&agent_id) {
        Ok(prepared) => prepared,
        Err(error) => {
            let mut message = continuation_error("failed to load async continuation", &error);
            let worktree = finish_async_worker_worktree(worktree, owns_worktree);
            append_worktree_outcome(&mut message, worktree.as_ref());
            let message = match coordinator.fail_unstarted_worker(
                &agent_id,
                &detached_binding.attempt_id,
                message.clone(),
            ) {
                Ok(projection) => append_projection_footer(message, Some(&projection)),
                Err(error) => {
                    format!("{message}\n\nfailed to commit async continuation terminal: {error}")
                }
            };
            let _ = task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, message, None);
            return 1;
        }
    };
    if let Err(error) = restore_worker_agent(&mut config, &request, &prepared) {
        let worktree = finish_async_worker_worktree(worktree, owns_worktree);
        let mut error = error;
        append_worktree_outcome(&mut error, worktree.as_ref());
        let _ = task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, error, None);
        return 1;
    }
    let continuation_lease = match coordinator
        .acquire(&prepared)
        .or_else(|_| coordinator.acquire(&prepared))
    {
        Ok(lease) => lease,
        Err(error) => {
            let mut message = continuation_error("failed to acquire async continuation", &error);
            let worktree = finish_async_worker_worktree(worktree, owns_worktree);
            append_worktree_outcome(&mut message, worktree.as_ref());
            let _ = task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, message, None);
            return 1;
        }
    };
    let continuation_start = match prepared.checkpoint.clone() {
        Some(checkpoint) => match ChildAgentContinuationStart::new(
            prepared.continuation_id.clone(),
            prepared.attempt_id.clone(),
            prepared.prompt_id.clone(),
            checkpoint,
            ChildAgentCompatibilityIdentity::new(prepared.compatibility.compatibility_hash),
        ) {
            Ok(start) => Some(start),
            Err(error) => {
                let mut message =
                    continuation_error("failed to construct async continuation start", &error);
                let worktree = finish_async_worker_worktree(worktree, owns_worktree);
                append_worktree_outcome(&mut message, worktree.as_ref());
                let projection = commit_async_terminal(
                    &coordinator,
                    &continuation_lease,
                    None,
                    AgentTerminal::Failed {
                        error: message.clone(),
                    },
                )
                .ok();
                let message = append_projection_footer(message, projection.as_ref());
                let _ =
                    task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, message, None);
                return 1;
            }
        },
        None => None,
    };
    let (checkpoint_observer, shared_revision) =
        build_checkpoint_observer(coordinator.clone(), continuation_lease.clone(), &prepared);
    let cancel = CancelToken::new();
    let heartbeat = SubagentLeaseHeartbeat::start(
        Some((task_registry.clone(), task_lease.clone(), agent_id.clone())),
        coordinator.clone(),
        continuation_lease.clone(),
        Arc::clone(&shared_revision),
        Some(cancel.clone()),
    );
    let instructions = instructions::load_for_cwd_or_default(&cwd);
    let memory = memory::load_for_cwd(&cwd, config.agent_memory);
    let hooks = HookRunner::new_with_capabilities(
        config.hooks.clone(),
        CapabilitySet::for_approval_mode(config.approval_mode),
    );
    let mcp_registry =
        deepanvil_mcp::initialize_registry(&config.mcp_servers, config.mcp_credentials_path.clone());
    mcp_registry.wait_for_startup(&|| false);
    let child_request = ChildAgentRequest {
        prompt: request.prompt,
        subagent_type: request.subagent_type,
        model: request.model,
        reasoning_effort: request.reasoning_effort,
        depth: child_depth,
        emit_deltas: true,
        headless_root: config.tools.headless_exec,
        allowed_tools: None,
        tool_policy_label: None,
        workflow_ipc: None,
        continuation: continuation_start,
        fork_prefix: prepared.fork_prefix.clone(),
    };
    let surface_task_id = SurfaceTaskId::try_new(agent_id.clone())
        .expect("async task registry created a non-empty task id");
    let activity_sink: Arc<dyn ChildAgentActivitySink> = Arc::new(DetachedRelayActivitySink {
        task_registry: task_registry.clone(),
        task_lease: task_lease.clone(),
        task_id: agent_id.clone(),
        attempt_id: prepared.attempt_id.as_str().to_string(),
    });
    // The admitting actor allocates this identity before process spawn.  Keep
    // it unchanged for permission requests and every subsequent relay event.
    let activity = Arc::new(
        ChildAgentActivityEmitter::new_with_revision_source_and_sequence(
            SubagentActivityIdentity {
                task_id: surface_task_id.clone(),
                subagent_id: SurfaceSubagentId::try_new(agent_id.clone())
                    .expect("async task registry created a non-empty task id"),
                attempt_id: prepared.attempt_id.clone(),
                turn_id: child_turn_id.clone(),
                owner: SubagentActivityOwner::DetachedTask {
                    task_id: surface_task_id.clone(),
                    task_revision: detached_binding.task_revision,
                    authority_digest: detached_binding.authority_digest,
                },
            },
            activity_sink,
            Arc::new(std::sync::atomic::AtomicU64::new(1)),
            1,
        ),
    );
    // The actor may already have committed this start to the surface, but the
    // worker relay is an independent durable log and must still begin at
    // sequence one. The parent drainer starts after the surface revision and
    // therefore skips this duplicate relay record.
    if let Err(error) = activity.publish_payload(SubagentActivityPayload::Started {
        description: DisplayText::new(&request.description),
        batch_id: format!("async-{agent_id}"),
        batch_size: 1,
    }) {
        let worktree = finish_async_worker_worktree(worktree, owns_worktree);
        let mut message = format!("failed to publish async subagent start: {error}");
        append_worktree_outcome(&mut message, worktree.as_ref());
        let _ = task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, message, None);
        return 1;
    }
    let child_permission_handler = Arc::new(DetachedPermissionHandler::new(
        task_registry.clone(),
        detached_binding.clone(),
        ChildPermissionIdentity::new_with_task_revision(
            surface_task_id.clone(),
            detached_binding.task_revision,
            SurfaceSubagentId::try_new(agent_id.clone())
                .expect("async task registry created a non-empty task id"),
            child_turn_id.clone(),
            activity.revision_source(),
        ),
        cancel.clone(),
    ));
    let mut child_events = EventFactory::new(format!("subagent-{agent_id}"));
    let mut child_lifecycle = RuntimeSessionLifecycle::new(format!("subagent-{agent_id}"));
    child_lifecycle.start_task(RuntimeTaskKind::Subagent);
    let mut child_sink = EventSink::new(child_event_output(), config.output_format).with_observer(
        Arc::new(ChildEventActivityObserver {
            emitter: Arc::clone(&activity),
        }),
    );
    let child = panic::catch_unwind(AssertUnwindSafe(|| {
        let mut child_runtime = ChildAgentRuntime::new(ChildAgentRuntimeContext {
            cwd: &child_cwd,
            events: &mut child_events,
            sink: &mut child_sink,
            instructions: &instructions,
            memory: &memory,
            mcp_registry: &mcp_registry,
            hooks: &hooks,
            cancel: &cancel,
            lifecycle: Some(&mut child_lifecycle),
            task_registry: Some(&task_registry),
            root_task_id: Some(&agent_id),
            child_task_id: Some(&agent_id),
            checkpoint_observer: Some(&checkpoint_observer),
            permission_handler: Some(
                child_permission_handler
                    as Arc<
                        dyn crate::runtime_permission::RuntimePermissionRequestHandler
                            + Send
                            + Sync,
                    >,
            ),
            turn_id: Some(child_turn_id),
            executor: child_executor,
        });
        crate::agent_child::run_child_agent(&config, &child_request, &mut child_runtime)
    }));
    drop(heartbeat);
    let (child, child_cost_tracker) = match child {
        Ok((child, cost_tracker)) => (child, cost_tracker),
        Err(payload) => {
            let mut message = format!(
                "Async subagent worker panicked after execution started: {}. Inspect external state before retrying.",
                panic_payload_message(payload)
            );
            let worktree = finish_async_worker_worktree(worktree, owns_worktree);
            append_worktree_outcome(&mut message, worktree.as_ref());
            let projection = match commit_async_terminal(
                &coordinator,
                &continuation_lease,
                Some(&shared_revision),
                AgentTerminal::Indeterminate {
                    reason: message.clone(),
                },
            ) {
                Ok(projection) => Some(projection),
                Err(error) => {
                    message.push_str(&format!(
                        "\n\nfailed to commit async continuation terminal: {error}"
                    ));
                    None
                }
            };
            if projection.is_some()
                && let Err(error) = activity.publish_payload(SubagentActivityPayload::Completed {
                    status: SurfaceSubagentTerminalStatus::Failed,
                    output: None,
                    error: Some(DisplayText::new(&message)),
                    usage: None,
                })
            {
                message.push_str(&format!(
                    "\n\nchild activity terminal could not be published: {error}"
                ));
            }
            let message = append_projection_footer(message, projection.as_ref());
            let message = async_subagent_result_payload(message, None);
            let _ = task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, message, None);
            return 1;
        }
    };
    if let (Some(reservation), Some(usage)) = (&request.budget_reservation, child.budget_usage) {
        if let Err(error) = reservation.settle(usage) {
            let _ = task_registry.fail_with_usage_and_lease(
                &task_lease,
                &agent_id,
                format!("child budget settlement failed: {error}"),
                None,
            );
            return 1;
        }
    }
    let terminal_status = match &child.status {
        RunStatus::Success => SurfaceSubagentTerminalStatus::Completed,
        RunStatus::Cancelled => SurfaceSubagentTerminalStatus::Cancelled,
        RunStatus::Failed | RunStatus::ApprovalRequired | RunStatus::VerificationFailed => {
            SurfaceSubagentTerminalStatus::Failed
        }
        RunStatus::Blocked { .. } => SurfaceSubagentTerminalStatus::Blocked,
    };
    let completed_task = child_lifecycle
        .finish_task(child.status.clone())
        .cloned()
        .unwrap_or_else(|| {
            child_lifecycle.active_task().cloned().unwrap_or_else(|| {
                RuntimeSessionLifecycle::new(format!("subagent-{agent_id}"))
                    .start_task(RuntimeTaskKind::Subagent)
                    .clone()
            })
        });
    let worktree = finish_async_worker_worktree(worktree, owns_worktree);
    let usage = usage_totals_if_non_empty(child_cost_tracker.totals());
    if child.status == RunStatus::Success {
        let mut output = child
            .final_message
            .unwrap_or_else(|| "(subagent completed without a final message)".to_string());
        output = match validate_subagent_output_schema(
            &request.description,
            request.schema.as_ref(),
            &output,
        ) {
            Ok(normalized) => normalized,
            Err(mut error) => {
                append_worktree_outcome(&mut error, worktree.as_ref());
                let projection = match commit_async_terminal(
                    &coordinator,
                    &continuation_lease,
                    Some(&shared_revision),
                    AgentTerminal::Failed {
                        error: error.clone(),
                    },
                ) {
                    Ok(projection) => projection,
                    Err(commit_error) => {
                        let error = format!(
                            "{error}\n\nfailed to commit async continuation terminal: {commit_error}"
                        );
                        let failed_task = completed_task.with_status(RuntimeTaskStatus::Failed);
                        let error =
                            async_subagent_result_payload(error, Some(failed_task.payload()));
                        let _ = task_registry.fail_with_usage_and_lease(
                            &task_lease,
                            &agent_id,
                            error,
                            usage,
                        );
                        return 1;
                    }
                };
                let mut error = append_projection_footer(error, Some(&projection));
                if let Err(activity_error) =
                    activity.publish_payload(SubagentActivityPayload::Completed {
                        status: SurfaceSubagentTerminalStatus::Failed,
                        output: None,
                        error: Some(DisplayText::new(&error)),
                        usage: usage.map(|_| child_cost_tracker.totals()),
                    })
                {
                    error.push_str(&format!(
                    "\n\nchild activity terminal could not be durably published: {activity_error}"
                ));
                }
                let failed_task = completed_task.with_status(RuntimeTaskStatus::Failed);
                let error = async_subagent_result_payload(error, Some(failed_task.payload()));
                let _ =
                    task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, error, usage);
                return 1;
            }
        };
        append_worktree_outcome(&mut output, worktree.as_ref());
        let projection = match commit_async_terminal(
            &coordinator,
            &continuation_lease,
            Some(&shared_revision),
            AgentTerminal::Completed {
                result: Some(output.clone()),
            },
        ) {
            Ok(projection) => projection,
            Err(error) => {
                let error =
                    continuation_error("failed to commit async continuation terminal", &error);
                let error = async_subagent_result_payload(error, Some(completed_task.payload()));
                let _ =
                    task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, error, usage);
                return 1;
            }
        };
        output = append_projection_footer(output, Some(&projection));
        if let Err(error) = activity.publish_payload(SubagentActivityPayload::Completed {
            status: terminal_status.clone(),
            output: Some(DisplayText::new(&output)),
            error: None,
            usage: Some(child_cost_tracker.totals()),
        }) {
            let error = format!("child activity terminal could not be durably published: {error}");
            let error = async_subagent_result_payload(
                error,
                Some(
                    completed_task
                        .with_status(RuntimeTaskStatus::Failed)
                        .payload(),
                ),
            );
            let _ = task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, error, usage);
            return 1;
        }
        let output = async_subagent_result_payload(output, Some(completed_task.payload()));
        if task_registry
            .complete_with_usage_and_lease(&task_lease, &agent_id, output, usage)
            .is_ok()
        {
            return 0;
        }
    } else {
        let mut error = match &child.status {
            RunStatus::Blocked { blocker } => {
                crate::runtime_subagent_call::blocked_subagent_output(blocker)
            }
            _ => child
                .error
                .or(child.final_message)
                .unwrap_or_else(|| format!("subagent ended with status {:?}", child.status)),
        };
        append_worktree_outcome(&mut error, worktree.as_ref());
        let terminal = match child.status {
            RunStatus::Cancelled => AgentTerminal::Cancelled {
                reason: Some(error.clone()),
            },
            _ => AgentTerminal::Failed {
                error: error.clone(),
            },
        };
        let projection = match commit_async_terminal(
            &coordinator,
            &continuation_lease,
            Some(&shared_revision),
            terminal,
        ) {
            Ok(projection) => projection,
            Err(commit_error) => {
                let error = format!(
                    "{error}\n\nfailed to commit async continuation terminal: {commit_error}"
                );
                let error = async_subagent_result_payload(
                    error,
                    Some(
                        completed_task
                            .with_status(RuntimeTaskStatus::Failed)
                            .payload(),
                    ),
                );
                let _ =
                    task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, error, usage);
                return 1;
            }
        };
        let mut error = append_projection_footer(error, Some(&projection));
        if let Err(activity_error) = activity.publish_payload(SubagentActivityPayload::Completed {
            status: terminal_status,
            output: None,
            error: Some(DisplayText::new(&error)),
            usage: Some(child_cost_tracker.totals()),
        }) {
            error.push_str(&format!(
                "\n\nchild activity terminal could not be durably published: {activity_error}"
            ));
        }
        let error = async_subagent_result_payload(error, Some(completed_task.payload()));
        let settlement = if let RunStatus::Blocked { blocker } = &child.status {
            task_registry.block_with_usage_and_lease(
                &task_lease,
                &agent_id,
                error,
                blocker.clone(),
                usage,
            )
        } else {
            task_registry.fail_with_usage_and_lease(&task_lease, &agent_id, error, usage)
        };
        if settlement.is_ok() {
            return 1;
        }
    }
    1
}

fn restore_worker_agent(
    config: &mut RunConfig,
    request: &subagent::SubagentRequest,
    prepared: &PreparedContinuation,
) -> Result<(), String> {
    if request.frozen_agent != prepared.compatibility.frozen_agent {
        return Err("custom agent launch snapshot does not match the durable continuation".into());
    }
    if request.frozen_agent.is_some()
        && (request.subagent_type.identifier() != prepared.compatibility.subagent_type
            || request.model != prepared.compatibility.model)
    {
        return Err("custom agent launch identity does not match the durable continuation".into());
    }
    subagent::apply_frozen_agent(
        config,
        &request.subagent_type,
        prepared.compatibility.frozen_agent.as_ref(),
        prepared.compatibility.reasoning_effort,
    )
}

pub(crate) fn launch_async_subagent(
    context: AsyncSubagentLaunchContext<'_>,
) -> AsyncSubagentLaunchOutput {
    if context.task_registry.is_process_local()
        || context.parent_fence.is_none()
        || context.activity_ingress.is_none()
    {
        return AsyncSubagentLaunchOutput {
            task: None,
            result: tool_types::ToolResult::failed_before_start(
                context.tool_request,
                "async subagents require persistent task ownership and an actor-owned parent fence and activity ingress",
                None,
            ),
        };
    }

    let registry = context.task_registry.clone();
    let config = context.config.clone();
    let limits = config.subagents.limits;
    let submission = match registry.execution_scope(&limits).submit_subagent(
        context.request.description.clone(),
        serialized_subagent_type(&context.request.subagent_type),
        context.root_task_id.map(str::to_owned),
        chrono::Utc::now().timestamp_millis(),
    ) {
        Ok(submission) => submission,
        Err(error) => {
            return AsyncSubagentLaunchOutput {
                result: tool_types::ToolResult::failed_before_start(
                    context.tool_request,
                    error.message(),
                    None,
                ),
                task: None,
            };
        }
    };
    let task_id = submission.task_id;
    if submission.cancelled {
        return async_launch_output(
            &registry,
            &task_id,
            tool_types::ToolResult::cancelled_before_start(
                context.tool_request,
                "parent cancelled",
            ),
        );
    }
    registry.mark_subagent_result_pending(&task_id);
    if let Some(reservation) = &context.request.budget_reservation {
        if let Err(error) = reservation.bind_task(&task_id).and_then(|_| {
            registry
                .bind_child_budget(&task_id, reservation.clone())
                .map_err(io::Error::other)
        }) {
            let _ = registry.fail(&task_id, error.to_string());
            return async_launch_output(
                &registry,
                &task_id,
                tool_types::ToolResult::failed_before_start(
                    context.tool_request,
                    error.to_string(),
                    None,
                ),
            );
        }
    }
    let mut budget_guard = crate::child_budget_ledger::PendingChildBudget::new(
        context.request.budget_reservation.clone(),
    );

    if let Some(duration) = context.request.deadline_ms {
        let deadline = chrono::Utc::now()
            .timestamp_millis()
            .saturating_add(duration.min(i64::MAX as u64) as i64);
        let _ = registry.set_deadline_at(&task_id, deadline, "caller deadline");
    }
    let result = tool_types::ToolResult::running(context.tool_request, serde_json::json!({
        "task_id": task_id, "agent_id": task_id, "accepted": true,
        "status": if submission.admission == crate::execution_scope::Admission::Started { "running" } else { "queued" },
        "wait_reason": if submission.admission == crate::execution_scope::Admission::Queued { Some("execution_capacity") } else { None },
    }).to_string(), false);
    let cwd = context.cwd.to_path_buf();
    let tool_request = context.tool_request.clone();
    let request = context.request;
    let depth = context.subagent_depth;
    let root = context.root_task_id.map(str::to_owned);
    let fence = context.parent_fence;
    let ingress = context.activity_ingress;
    let child_registry = registry.clone();
    let child_id = task_id.clone();
    let queued =
        registry
            .scope_arbiter()
            .enqueue(registry.clone(), task_id.clone(), limits, move || {
                budget_guard.start();
                let output = launch_admitted_async_subagent(
                    AsyncSubagentLaunchContext {
                        config: &config,
                        cwd: &cwd,
                        tool_request: &tool_request,
                        request,
                        subagent_depth: depth,
                        task_registry: &child_registry,
                        root_task_id: root.as_deref(),
                        parent_fence: fence,
                        activity_ingress: ingress,
                        enforce_admission: false,
                    },
                    &child_id,
                );
                if output.result.terminal().started == tool_types::ToolInvocationStarted::No
                    && let Some(reservation) = &budget_guard.reservation
                    && let Err(error) =
                        reservation.settle(deepanvil_core::budget::BudgetUsage::default())
                {
                    let _ = child_registry.fail(
                        &child_id,
                        format!("child budget settlement failed: {error}"),
                    );
                }
                if matches!(
                    output.result.status,
                    deepanvil_core::tool_types::ToolStatus::Failed
                ) {
                    let _ = child_registry.fail(
                        &child_id,
                        output
                            .result
                            .output
                            .unwrap_or_else(|| "launch failed".into()),
                    );
                }
            });
    if let Err(error) = queued {
        let _ = registry.fail(&task_id, error.to_string());
        return async_launch_output(
            &registry,
            &task_id,
            tool_types::ToolResult::failed_before_start(
                context.tool_request,
                error.to_string(),
                None,
            ),
        );
    }
    async_launch_output(&registry, &task_id, result)
}

fn launch_admitted_async_subagent(
    context: AsyncSubagentLaunchContext<'_>,
    submitted_task_id: &str,
) -> AsyncSubagentLaunchOutput {
    let AsyncSubagentLaunchContext {
        config,
        cwd,
        tool_request,
        request,
        subagent_depth,
        task_registry,
        root_task_id,
        parent_fence,
        activity_ingress,
        enforce_admission,
    } = context;
    let mut request = subagent::with_delegation_snapshot(
        request,
        deepanvil_core::config::DelegationSnapshot::from_config(config),
    );
    if task_registry.is_process_local() {
        return AsyncSubagentLaunchOutput {
            result: tool_types::ToolResult::failed(
                tool_request,
                "background subagents require persistent task ownership; enable saved history for this run",
                None,
            ),
            task: None,
        };
    }
    if parent_fence.is_none() {
        return AsyncSubagentLaunchOutput {
            result: tool_types::ToolResult::failed(
                tool_request,
                "async subagents require an actor-owned parent operation fence",
                None,
            ),
            task: None,
        };
    }
    let Some(activity_ingress) = activity_ingress else {
        return AsyncSubagentLaunchOutput {
            result: tool_types::ToolResult::failed(
                tool_request,
                "async subagents require an actor-owned activity ingress for pre-launch Started",
                None,
            ),
            task: None,
        };
    };
    // Capacity is decided by the scope, before any durable task or OS process
    // exists. Only a real boundary refuses; a full execution pool is not a
    // refusal, it is a queue position, so the child is still accepted and the
    // caller is told it is waiting rather than being asked to resubmit.
    if enforce_admission {
        let scope = task_registry.execution_scope(&config.subagents.limits);
        if let Some(refusal) = scope.refuses() {
            return AsyncSubagentLaunchOutput {
                result: tool_types::ToolResult::failed_before_start(
                    tool_request,
                    refusal.message(),
                    None,
                ),
                task: None,
            };
        }
    }
    let coordinator = match ChildAgentCoordinator::new(task_registry.clone()) {
        Ok(coordinator) => coordinator,
        Err(error) => {
            return AsyncSubagentLaunchOutput {
                result: tool_types::ToolResult::failed(
                    tool_request,
                    continuation_error("failed to initialize async continuation", &error),
                    None,
                ),
                task: None,
            };
        }
    };
    let source = match request.resume_from.as_deref() {
        Some(selector) => match coordinator.prepared(selector) {
            Ok(source) => Some(source),
            Err(error) => {
                return AsyncSubagentLaunchOutput {
                    result: tool_types::ToolResult::failed(
                        tool_request,
                        continuation_error("failed to resolve async continuation", &error),
                        None,
                    ),
                    task: None,
                };
            }
        },
        None => None,
    };
    let agent_type = source
        .as_ref()
        .map(|source| source.compatibility.subagent_type.clone())
        .or_else(|| serialized_subagent_type(&request.subagent_type));
    let _ = agent_type;
    let agent_id = submitted_task_id.to_owned();
    if task_registry.is_cancelled(&agent_id) {
        let _ = task_registry.stop(
            &agent_id,
            "Task stopped because its foreground owner was cancelled".to_string(),
        );
        return async_launch_output(
            task_registry,
            &agent_id,
            tool_types::ToolResult::cancelled_before_start(
                tool_request,
                "the foreground operation was cancelled before the async subagent started",
            ),
        );
    }
    if let Some(source) = source.as_ref()
        && let Err(error) = validate_resume_overrides(
            tool_request,
            &request.subagent_type,
            request.model.as_deref(),
            request.isolation,
            source,
        )
    {
        let _ = task_registry.fail(&agent_id, error.clone());
        return async_launch_output(
            task_registry,
            &agent_id,
            tool_types::ToolResult::failed(tool_request, error, None),
        );
    }
    request.subagent_type = source
        .as_ref()
        .map(|source| SubagentType::from_str(&source.compatibility.subagent_type))
        .unwrap_or(request.subagent_type);
    request.model = source
        .as_ref()
        .map(|source| source.compatibility.model.clone())
        .unwrap_or(request.model);
    request.isolation = source
        .as_ref()
        .map(|source| source.compatibility.isolation)
        .unwrap_or(request.isolation);
    let mcp_registry =
        deepanvil_mcp::initialize_registry(&config.mcp_servers, config.mcp_credentials_path.clone());
    mcp_registry.wait_for_startup(&|| false);
    // A custom agent's effort is frozen with it, beside its definition: a
    // resume takes the continuation's, a launch the one the freeze chose.
    let source_effort = source
        .as_ref()
        .map(|source| source.compatibility.reasoning_effort);
    let freeze_result = if let Some(source) = &source {
        subagent::restore_frozen_agent(config, source).map(|frozen| {
            request.frozen_agent = frozen;
        })
    } else {
        subagent::freeze_agent_request(None, config, cwd, &mcp_registry, &mut request)
    };
    if let Err(error) = freeze_result {
        let _ = task_registry.fail(&agent_id, error.clone());
        return async_launch_output(
            task_registry,
            &agent_id,
            tool_types::ToolResult::failed_before_start(tool_request, error, None),
        );
    }
    if let Some(frozen) = &request.frozen_agent {
        request.delegation = Some(frozen.delegation.clone());
    }
    let frozen_effort = request
        .frozen_agent
        .as_ref()
        .and(source_effort.unwrap_or(request.reasoning_effort));
    let delegation = request
        .delegation
        .clone()
        .unwrap_or_else(|| deepanvil_core::config::DelegationSnapshot::from_config(config));
    let mut child_config = config.clone();
    delegation.apply_to(&mut child_config, request.model.clone());
    if let Err(error) = subagent::apply_frozen_agent(
        &mut child_config,
        &request.subagent_type,
        request.frozen_agent.as_ref(),
        frozen_effort,
    ) {
        let _ = task_registry.fail(&agent_id, error.clone());
        return async_launch_output(
            task_registry,
            &agent_id,
            tool_types::ToolResult::failed_before_start(tool_request, error, None),
        );
    }
    request.model = child_config.model.as_option();
    let launch_worktree =
        match prepare_async_launch_worktree(source.as_ref(), request.isolation, cwd) {
            Ok(worktree) => worktree,
            Err(error) => {
                let _ = task_registry.fail(&agent_id, error.clone());
                return async_launch_output(
                    task_registry,
                    &agent_id,
                    tool_types::ToolResult::failed(tool_request, error, None),
                );
            }
        };
    let worktree_binding = launch_worktree
        .worker
        .as_ref()
        .map(|worktree| WorktreeBinding {
            repo_root: worktree.repo_root.display().to_string(),
            path: worktree.path.display().to_string(),
        });
    let effective_cwd = launch_worktree.child_cwd.display().to_string();
    let (compatibility_model, compatibility_hash) = match compute_resumable_model_compatibility(
        source.as_ref(),
        &request.subagent_type,
        request.model.as_deref(),
        request.isolation,
        &effective_cwd,
        worktree_binding.as_ref(),
        &delegation,
        &mcp_registry,
        &child_config.external_tools,
        request.frozen_agent.as_ref(),
    ) {
        Ok(compatibility) => compatibility,
        Err(error) => {
            let worktree = launch_worktree.finish_fresh();
            let mut error = continuation_error("failed to compute async compatibility", &error);
            append_worktree_outcome(&mut error, worktree.as_ref());
            let _ = task_registry.fail(&agent_id, error.clone());
            return async_launch_output(
                task_registry,
                &agent_id,
                tool_types::ToolResult::failed(tool_request, error, None),
            );
        }
    };
    let compatibility = ContinuationCompatibility {
        subagent_type: serialized_subagent_type(&request.subagent_type)
            .unwrap_or_else(|| "general".to_string()),
        frozen_agent: request.frozen_agent.clone(),
        reasoning_effort: frozen_effort,
        model: compatibility_model,
        isolation: request.isolation,
        effective_cwd,
        worktree: worktree_binding,
        compatibility_hash,
    };
    let prompt_id = AgentPromptId::new();
    let prepared = match source.as_ref() {
        Some(_) => coordinator.prepare_resume_with_parent_fence(
            ResumeContinuationInput {
                selector: request
                    .resume_from
                    .clone()
                    .expect("resolved async resume source has selector"),
                parent_task_id: root_task_id.map(str::to_string),
                task_id: agent_id.clone(),
                prompt_id,
                compatibility,
            },
            parent_fence.as_ref(),
        ),
        None => coordinator.create_with_fork(
            CreateContinuationInput {
                continuation_id: Some(AgentContinuationId::new()),
                parent_task_id: root_task_id.map(str::to_string),
                task_id: agent_id.clone(),
                prompt_id,
                compatibility,
            },
            request.fork_prefix_ref,
        ),
    };
    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            let worktree = launch_worktree.finish_fresh();
            let mut error = continuation_error("failed to prepare async continuation", &error);
            append_worktree_outcome(&mut error, worktree.as_ref());
            let _ = task_registry.fail(&agent_id, error.clone());
            return async_launch_output(
                task_registry,
                &agent_id,
                tool_types::ToolResult::failed(tool_request, error, None),
            );
        }
    };
    // Persist the actor-issued detached owner before the worker is spawned.
    // The worker later reloads this binding after adoption; configuration
    // compatibility hashes are not used as authority credentials.
    let detached_binding = match task_registry.register_detached_subagent_binding(
        &agent_id,
        &agent_id,
        prepared.attempt_id.clone(),
        TaskRevision::try_new(1).expect("one is a valid task revision"),
        parent_fence,
    ) {
        Ok(binding) => binding,
        Err(error) => {
            let worktree = launch_worktree.finish_fresh();
            let mut error = format!("failed to persist detached subagent owner: {error}");
            append_worktree_outcome(&mut error, worktree.as_ref());
            let projection = coordinator
                .commit_prepared_terminal(
                    &prepared,
                    AgentTerminal::Failed {
                        error: error.clone(),
                    },
                )
                .ok();
            let error = append_projection_footer(error, projection.as_ref());
            let _ = task_registry.fail(&agent_id, error.clone());
            return async_launch_output(
                task_registry,
                &agent_id,
                tool_types::ToolResult::failed(tool_request, error, None),
            );
        }
    };
    let child_turn_id = TurnId::new();
    let parent_activity = Arc::new(ChildAgentActivityEmitter::new(
        SubagentActivityIdentity {
            task_id: SurfaceTaskId::try_new(agent_id.clone())
                .expect("async task registry created a non-empty task id"),
            subagent_id: SurfaceSubagentId::try_new(agent_id.clone())
                .expect("async task registry created a non-empty task id"),
            attempt_id: prepared.attempt_id.clone(),
            turn_id: child_turn_id.clone(),
            owner: SubagentActivityOwner::DetachedTask {
                task_id: SurfaceTaskId::try_new(agent_id.clone())
                    .expect("async task registry created a non-empty task id"),
                task_revision: detached_binding.task_revision,
                authority_digest: detached_binding.authority_digest,
            },
        },
        Arc::new(SurfaceActivitySink {
            ingress: activity_ingress.clone(),
        }),
    ));
    if let Err(error) = parent_activity.publish_payload(SubagentActivityPayload::Started {
        description: DisplayText::new(&request.description),
        batch_id: format!("async-{agent_id}"),
        batch_size: 1,
    }) {
        let worktree = launch_worktree.finish_fresh();
        let mut message = format!("failed to commit async subagent Started activity: {error}");
        append_worktree_outcome(&mut message, worktree.as_ref());
        // The surface sequence starts at one. If Started itself was rejected,
        // publishing a sequence-two terminal would create an orphaned gap.
        // Keep the durable continuation/task state fail-closed and let the
        // rejected Started remain absent from the surface projection.
        let projection = match coordinator.commit_prepared_terminal(
            &prepared,
            AgentTerminal::Failed {
                error: message.clone(),
            },
        ) {
            Ok(projection) => Some(projection),
            Err(commit_error) => {
                message.push_str(&format!(
                    "\n\nfailed to commit async continuation terminal: {commit_error}"
                ));
                None
            }
        };
        let message = append_projection_footer(message, projection.as_ref());
        let _ = task_registry.fail(&agent_id, message.clone());
        return async_launch_output(
            task_registry,
            &agent_id,
            tool_types::ToolResult::failed(tool_request, message, None),
        );
    }
    if let Err(error) = task_registry.mark_worker_spawned(&agent_id, 0) {
        let worktree = launch_worktree.finish_fresh();
        let mut error = error;
        append_worktree_outcome(&mut error, worktree.as_ref());
        error = finish_async_launch_failure(&coordinator, &prepared, &parent_activity, error);
        let _ = task_registry.fail(&agent_id, error.clone());
        return async_launch_output(
            task_registry,
            &agent_id,
            tool_types::ToolResult::failed(tool_request, error, None),
        );
    }
    match spawn_async_subagent_worker(AsyncSubagentWorkerSpawnContext {
        config: &child_config,
        cwd,
        child_cwd: &launch_worktree.child_cwd,
        task_session_id: task_registry.session_id(),
        agent_id: &agent_id,
        request: &request,
        child_depth: subagent_depth + 1,
        worktree: launch_worktree.worker.as_ref(),
        permission_response_public_key: &detached_binding.permission_response_public_key,
        child_turn_id: &child_turn_id,
        activity_start_precommitted: true,
    }) {
        Ok((child, process_job)) => {
            if let Err(error) =
                task_registry.adopt_subagent_worker_with_job(&agent_id, child, process_job)
            {
                let worktree = launch_worktree.finish_fresh();
                let mut error = format!("failed to own async subagent worker: {error}");
                append_worktree_outcome(&mut error, worktree.as_ref());
                error =
                    finish_async_launch_failure(&coordinator, &prepared, &parent_activity, error);
                let _ = task_registry.fail(&agent_id, error.clone());
                return async_launch_output(
                    task_registry,
                    &agent_id,
                    tool_types::ToolResult::failed(tool_request, error, None),
                );
            }
            launch_worktree.detach();
        }
        Err(error) => {
            let worktree = launch_worktree.finish_fresh();
            let mut error = format!("failed to start async subagent worker: {error}");
            append_worktree_outcome(&mut error, worktree.as_ref());
            error = finish_async_launch_failure(&coordinator, &prepared, &parent_activity, error);
            let _ = task_registry.fail(&agent_id, error.clone());
            return async_launch_output(
                task_registry,
                &agent_id,
                tool_types::ToolResult::failed(tool_request, error, None),
            );
        }
    }

    let projection = coordinator.projection(&agent_id).ok();
    let output = serde_json::json!({
        "status": "async_launched",
        "agent_id": agent_id,
        "description": request.description,
        "continuation_id": projection.as_ref().map(|projection| projection.continuation_id.to_string()),
        "attempt_id": projection.as_ref().map(|projection| projection.attempt_id.to_string()),
        "checkpoint_id": projection.as_ref().and_then(|projection| projection.checkpoint_id.as_ref().map(ToString::to_string)),
        "resumable": projection.as_ref().is_some_and(|projection| projection.resumable),
        "indeterminate": projection.as_ref().is_some_and(|projection| projection.indeterminate),
    })
    .to_string();
    async_launch_output(
        task_registry,
        &agent_id,
        tool_types::ToolResult::completed(tool_request, output, false),
    )
}

fn async_launch_output(
    task_registry: &TaskRegistry,
    agent_id: &str,
    result: tool_types::ToolResult,
) -> AsyncSubagentLaunchOutput {
    AsyncSubagentLaunchOutput {
        result,
        task: task_registry.summary(agent_id),
    }
}

fn finish_async_launch_failure(
    coordinator: &ChildAgentCoordinator,
    prepared: &PreparedContinuation,
    activity: &ChildAgentActivityEmitter,
    mut error: String,
) -> String {
    let projection = match coordinator.commit_prepared_terminal(
        prepared,
        AgentTerminal::Failed {
            error: error.clone(),
        },
    ) {
        Ok(projection) => Some(projection),
        Err(commit_error) => {
            error.push_str(&format!(
                "\n\nfailed to commit async continuation terminal: {commit_error}"
            ));
            None
        }
    };
    error = append_projection_footer(error, projection.as_ref());
    if let Err(activity_error) = activity.publish_payload(SubagentActivityPayload::Completed {
        status: SurfaceSubagentTerminalStatus::Failed,
        output: None,
        error: Some(DisplayText::new(&error)),
        usage: None,
    }) {
        error.push_str(&format!(
            "\n\nchild activity terminal could not be durably published: {activity_error}"
        ));
    }
    error
}

fn prepare_async_launch_worktree(
    source: Option<&PreparedContinuation>,
    isolation: SubagentIsolation,
    parent_cwd: &Path,
) -> Result<AsyncLaunchWorktree, String> {
    if let Some(source) = source {
        let child_cwd = PathBuf::from(&source.compatibility.effective_cwd);
        if !child_cwd.is_dir() {
            return Err(
                "continuation_incompatible: inherited effective cwd is missing or not a directory"
                    .to_string(),
            );
        }
