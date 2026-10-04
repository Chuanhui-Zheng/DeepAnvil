use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{DelegationSnapshot, RunConfig};
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::event_schema::{EventEnvelope, EventFactory, EventType, RunStatus};
use deepanvil_core::event_sink::{EventObserver, EventSink};
use deepanvil_core::subagent_types::{RoleContextPolicy, SubagentType};
use deepanvil_core::thread_identity::TurnId;
use deepanvil_core::tool_types::{ToolRequest, ToolResult};
use deepanvil_mcp::McpRegistry;
use serde_json::Value;

use crate::agent_child::{
    ChildAgentExecutor, ChildAgentRequest, ChildAgentRuntime, ChildAgentRuntimeContext,
    run_child_agent,
};
use crate::agent_continuation::{
    AgentCheckpoint, AgentCheckpointId, AgentContinuationError, AgentContinuationId, AgentPromptId,
    AgentTerminal, ChildAgentCoordinator, ChildConversationSnapshot, ContinuationCompatibility,
    ContinuationLease, ContinuationProjection, ContinuationRevision, CreateContinuationInput,
    PreparedContinuation, ResumeContinuationInput, WorktreeBinding,
    compute_resumable_model_compatibility,
};
use crate::agent_controller::{
    AgentController, AgentLaunchRequest, AgentRunMode, AgentSurfaceActivity,
};
use crate::child_agent_types::{
    ChildAgentActivityEmitter, ChildAgentActivityPublisher, ChildAgentActivitySink,
    ChildAgentCheckpointObserver, ChildAgentCompatibilityIdentity, ChildAgentContinuationStart,
    SubagentActivityEvent, SubagentActivityIdentity, SubagentActivityOwner,
    SubagentActivityPayload, SubagentActivityReceipt, child_event_output,
};
use crate::child_permission::{ChildPermissionHandler, ChildPermissionIdentity};
use crate::cost::CostTracker;
use crate::execution_scope::Admission;
use crate::hooks::HookRunner;
use crate::instructions::ProjectInstructions;
use crate::lifecycle::{
    RuntimeSessionLifecycle, RuntimeTaskKind, RuntimeTaskLifecycle, RuntimeTaskStatus,
};
use crate::memory::MemoryBlock;
use crate::runtime_permission::RuntimePermissionRequestHandler;
use crate::runtime_surface::RuntimeSubagentActivityIngress;
use crate::runtime_surface::{
    DisplayText, SurfaceSubagentId, SurfaceSubagentTerminalStatus, SurfaceTaskId,
};
use crate::runtime_tool_call::RuntimeToolCallRuntime;
use crate::schema_validation::validate_json_schema_subset;
use crate::subagent::{SubagentIsolation, SubagentRequest};
use crate::subagent_async_worker::SubagentLeaseHeartbeat;
use crate::tasks::{TaskRegistry, person_stop_result};
use crate::workflow::ipc::WorkflowIpcContext;
use crate::worktree::{WorktreeGuard, WorktreeOutcome};

pub(crate) struct RuntimeSubagentInvocation {
    pub(crate) tool_request: ToolRequest,
    pub(crate) request: SubagentRequest,
    pub(crate) agent_catalog:
        Option<Arc<deepanvil_core::subagent_types::agent_definition::AgentCatalog>>,
    pub(crate) config: RunConfig,
    pub(crate) cwd: PathBuf,
    pub(crate) instructions: ProjectInstructions,
    pub(crate) memory: MemoryBlock,
    pub(crate) mcp_registry: McpRegistry,
    pub(crate) hooks: HookRunner,
    pub(crate) workflow_ipc: Option<WorkflowIpcContext>,
    pub(crate) child_depth: u32,
    pub(crate) child_executor: ChildAgentExecutor<io::Sink>,
    pub(crate) activity_ingress: Option<Arc<dyn RuntimeSubagentActivityIngress>>,
    /// Owned parent handler; the child wraps it with its own typed identity
    /// before any tool can request an escalation.
    pub(crate) permission_handler: Option<Arc<dyn RuntimePermissionRequestHandler + Send + Sync>>,
    pub(crate) task_registry: TaskRegistry,
    pub(crate) root_task_id: Option<String>,
    pub(crate) agent_controller: Option<Arc<AgentController>>,
    pub(crate) batch_id: String,
    pub(crate) batch_size: u32,
    /// The durable task record this invocation was submitted as.
    ///
    /// Set by the admission step that created it. The worker adopts this
    /// record instead of creating a second one, so the task the model can see
    /// and the task that consumes capacity are the same task.
    pub(crate) submitted_task_id: Option<String>,
}

/// Synchronous child delivery boundary. The child retains the source event on
/// failure, so retries present the same commit id and digest to the actor.
pub(crate) struct RuntimeSubagentActivitySink {
    pub(crate) ingress: Arc<dyn RuntimeSubagentActivityIngress>,
}

#[cfg(test)]
#[derive(Debug, Default)]
struct TestSubagentActivityCollector {
    events: Mutex<Vec<SubagentActivityEvent>>,
}

#[cfg(test)]
impl RuntimeSubagentActivityIngress for TestSubagentActivityCollector {
    fn owner(&self) -> SubagentActivityOwner {
        SubagentActivityOwner::DetachedTask {
            task_id: SurfaceTaskId::try_new("headless-test-owner").expect("test task id"),
            task_revision: crate::runtime_surface::TaskRevision::try_new(1)
                .expect("test task revision"),
            authority_digest: crate::runtime_surface::Sha256Digest::new([0; 32]),
        }
    }

    fn commit_activity(&self, event: SubagentActivityEvent) -> io::Result<SubagentActivityReceipt> {
        if !event.verify_digest() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "child activity digest verification failed",
            ));
        }
        self.events
            .lock()
            .map_err(|_| io::Error::other("headless activity collector lock poisoned"))?
            .push(event);
        Ok(SubagentActivityReceipt::Committed)
    }
}

#[cfg(test)]
pub(crate) fn test_activity_ingress() -> Arc<dyn RuntimeSubagentActivityIngress> {
    Arc::new(TestSubagentActivityCollector::default())
}

impl ChildAgentActivitySink for RuntimeSubagentActivitySink {
    fn publish(&self, event: SubagentActivityEvent) -> io::Result<SubagentActivityReceipt> {
        if !event.verify_digest() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "child activity digest verification failed",
            ));
        }
        self.ingress.commit_activity(event)
    }
}

#[derive(Debug, Default)]
struct LegacySubagentActivitySink;

impl ChildAgentActivitySink for LegacySubagentActivitySink {
    fn publish(&self, event: SubagentActivityEvent) -> io::Result<SubagentActivityReceipt> {
        if event.verify_digest() {
            Ok(SubagentActivityReceipt::Committed)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "child activity digest verification failed",
            ))
        }
    }
}

pub(crate) struct ChildEventActivityObserver {
    pub(crate) emitter: Arc<ChildAgentActivityEmitter>,
}

impl EventObserver for ChildEventActivityObserver {
    fn observe(&self, event: &EventEnvelope) -> io::Result<()> {
        let required_text = |field: &str| {
            event.payload[field]
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "child event {:?} is missing string field '{field}'",
                            event.event_type
                        ),
                    )
                })
        };
        let activity = match event.event_type {
            EventType::TurnStarted => Some(crate::agent_child::ChildAgentActivity::TurnStarted {
                turn: event.payload["turn"].as_u64().unwrap_or_default() as u32,
            }),
            EventType::AssistantReasoningDelta | EventType::AssistantMessageDelta => {
                Some(crate::agent_child::ChildAgentActivity::Streaming)
            }
            EventType::ToolCallRequested => {
                Some(crate::agent_child::ChildAgentActivity::ToolStarted {
                    call_id: required_text("id")?,
                    name: required_text("name")?,
                    target: event.payload["target"].as_str().map(str::to_string),
                })
            }
            EventType::ToolCallCompleted => {
                Some(crate::agent_child::ChildAgentActivity::ToolCompleted {
                    call_id: required_text("id")?,
                    name: required_text("name")?,
                    status: match event.payload["status"].as_str() {
                        Some("completed") => RunStatus::Success,
                        Some("cancelled") => RunStatus::Cancelled,
                        _ => RunStatus::Failed,
                    },
                })
            }
            EventType::UsageUpdated => Some(crate::agent_child::ChildAgentActivity::Usage(
                UsageTotals::from_event_payload(&event.payload),
            )),
            _ => None,
        };
        if let Some(activity) = activity {
            self.emitter.publish_activity(activity)?;
        }
        Ok(())
    }
}

impl RuntimeSubagentInvocation {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn snapshot(
        tool_request: ToolRequest,
        request: SubagentRequest,
        config: &RunConfig,
        cwd: &Path,
        instructions: &ProjectInstructions,
        memory: &MemoryBlock,
        mcp_registry: &McpRegistry,
        hooks: &HookRunner,
        workflow_ipc: Option<&WorkflowIpcContext>,
        child_depth: u32,
        child_executor: ChildAgentExecutor<io::Sink>,
        activity_ingress: Option<Arc<dyn RuntimeSubagentActivityIngress>>,
        permission_handler: Option<Arc<dyn RuntimePermissionRequestHandler + Send + Sync>>,
        task_registry: &TaskRegistry,
        root_task_id: Option<&str>,
        agent_controller: Option<Arc<AgentController>>,
        batch_id: String,
        batch_size: u32,
    ) -> Self {
        Self {
            tool_request,
            request,
            agent_catalog: None,
            config: config.clone(),
            cwd: cwd.to_path_buf(),
            instructions: instructions.clone(),
            memory: memory.clone(),
            mcp_registry: mcp_registry.clone(),
            hooks: hooks.clone(),
            workflow_ipc: workflow_ipc.cloned(),
            child_depth,
            child_executor,
            activity_ingress,
            permission_handler,
            task_registry: task_registry.clone(),
            root_task_id: root_task_id.map(str::to_string),
            agent_controller,
            batch_id,
            batch_size,
            submitted_task_id: None,
        }
    }
}

pub(crate) struct RuntimeSubagentCallOutput {
    pub(crate) tool_request: ToolRequest,
    pub(crate) description: String,
    pub(crate) task: Option<RuntimeTaskLifecycle>,
    pub(crate) status: RunStatus,
    pub(crate) result: ToolResult,
    pub(crate) event_output: Option<String>,
    pub(crate) event_error: Option<String>,
    pub(crate) cost_tracker: CostTracker,
    /// The child's consumed budget receipt, when the child loop reported one.
    pub(crate) child_budget_usage: Option<deepanvil_core::budget::BudgetUsage>,
}

pub(crate) struct RuntimeSubagentAdmission {
    pub(crate) immediate: Option<(usize, RuntimeSubagentCallOutput)>,
    pub(crate) event_error: Option<io::Error>,
}

struct RuntimeSubagentWorker {
    index: usize,
    tool_request: ToolRequest,
    description: String,
    started_task: RuntimeTaskLifecycle,
    join: thread::JoinHandle<RuntimeSubagentCallOutput>,
}

/// A child that was accepted and is waiting for an execution lease.
///
/// A queued child has no thread and no process: everything it needs to start
/// later lives here, and nothing about it exists in the operating system until
/// the scope grants it a lease.
struct PendingSubagentWorker {
    index: usize,
    invocation: Box<RuntimeSubagentInvocation>,
    task_id: String,
    tool_id: String,
    description: String,
}

/// What starting one child produced.
struct SpawnOutcome {
    /// The child never started; the caller reports this in place of a result.
    immediate: Option<RuntimeSubagentCallOutput>,
    /// The started event could not be delivered.
    event_error: Option<io::Error>,
}

pub(crate) struct RuntimeSubagentBatch {
    cancel: CancelToken,
    registry: TaskRegistry,
    limits: deepanvil_core::subagent_config::SubagentLimits,
    /// The task that dispatched these children: their parent in the task tree.
    /// `None` when the root session dispatches, in which case the children
    /// hang off the root task.
    parent_task_id: Option<String>,
    /// The root task, used as the parent when the dispatcher is the root.
    root_task_id: Option<String>,
    workers: Vec<RuntimeSubagentWorker>,
    pending: Vec<PendingSubagentWorker>,
}

/// How long a waiting batch sleeps before looking again.
///
/// Wakeups come from the scope arbiter on every capacity change; this only
/// bounds how long a missed announcement, a panicking worker, or a cancelled
/// parent can go unnoticed. It is not a deadline and never cancels work.
const BATCH_WAIT_SLICE: std::time::Duration = std::time::Duration::from_millis(250);

fn enqueue_accepted_subagent(
    mut invocation: RuntimeSubagentInvocation,
    id: String,
) -> io::Result<()> {
    let registry = invocation.task_registry.clone();
    if let Some(reason) = crate::subagent::scheduled_resume_refusal(&invocation.request) {
        return registry.fail(&id, reason.into()).map_err(io::Error::other);
    }
    let limits = invocation.config.subagents.limits;
    let mut budget_guard = crate::child_budget_ledger::PendingChildBudget::new(
        invocation.request.budget_reservation.clone(),
    );
    invocation.submitted_task_id = Some(id.clone());
    invocation.request.mode = crate::subagent::SubagentMode::Sync;
    if invocation.request.resume_from.is_some() {
        invocation.agent_controller = None;
    }
    let kept_threaded = invocation
        .agent_controller
        .as_ref()
        .is_some_and(|controller| controller.keeps_subagents_in_process())
        && request_for_controller(&invocation).is_some();
    let worker_registry = registry.clone();
    let worker_id = id.clone();
    registry
        .scope_arbiter()
        .enqueue(registry.clone(), id, limits, move || {
            if let Err(error) = worker_registry.mark_subagent_execution_started(&worker_id) {
                let _ = worker_registry.fail(&worker_id, error);
                return;
            }
            budget_guard.start();
            let cancel = worker_registry
                .get(&worker_id)
                .map(|task| task.control.cancel.clone())
                .unwrap_or_default();
            let mut lifecycle = RuntimeSessionLifecycle::new(format!("subagent-{worker_id}"));
            let started = lifecycle.start_task(RuntimeTaskKind::Subagent).clone();
            let output = run_subagent_worker(invocation, lifecycle, started, cancel);
            // A kept worker that settled its own failure already recorded
            // the usage. A stop stays a stop even if reporting it failed.
            let settled = worker_registry.get(&worker_id).is_some_and(|task| {
                task.status == deepanvil_core::task_types::TaskStatus::Stopped
                    || (kept_threaded && task.status == deepanvil_core::task_types::TaskStatus::Failed)
            });
            if let Some(error) = output.event_error
                && !settled
            {
                let _ = worker_registry.fail(&worker_id, error);
            }
        })
}

/// Reattach durable, never-started launch intents to the process-local
/// dispatcher before the owner asks the model for more work.
///
/// A task whose execution-start bit was persisted is deliberately excluded:
/// after a crash its side effects are indeterminate and replay would violate
/// at-most-once execution. Policy is also revalidated at recovery time. Any
/// change fails closed instead of silently retaining revoked permissions or
/// expanding the original delegation.
#[allow(clippy::too_many_arguments)]
pub(crate) fn recover_queued_subagent_launches(
    config: &RunConfig,
    mcp_registry: &McpRegistry,
    hooks: &HookRunner,
    child_executor: ChildAgentExecutor<io::Sink>,
    activity_ingress: Option<Arc<dyn RuntimeSubagentActivityIngress>>,
    permission_handler: Option<Arc<dyn RuntimePermissionRequestHandler + Send + Sync>>,
    task_registry: &TaskRegistry,
    owner: Option<&str>,
    agent_controller: Option<Arc<AgentController>>,
) -> io::Result<usize> {
    let launches = task_registry
        .queued_subagent_launches(owner)
        .map_err(io::Error::other)?;
    let current_policy = DelegationSnapshot::from_config(config);
    let mut recovered = 0;
    for (task_id, intent) in launches {
        if !queued_policy_is_unchanged(&intent.request, &current_policy) {
            task_registry
                .fail(
                    &task_id,
                    "queued subagent policy changed before execution; submit it again under the current policy"
                        .into(),
                )
                .map_err(io::Error::other)?;
            continue;
        }
        let instructions = crate::instructions::load_for_cwd_or_default(&intent.cwd);
        let memory = crate::memory::load_for_cwd(&intent.cwd, config.agent_memory);
        let invocation = RuntimeSubagentInvocation::snapshot(
            intent.tool_request,
            intent.request,
            config,
            &intent.cwd,
            &instructions,
            &memory,
            mcp_registry,
            hooks,
            None,
            intent.child_depth,
            child_executor,
            activity_ingress.clone(),
            permission_handler.clone(),
            task_registry,
            owner,
            agent_controller.clone(),
            intent.batch_id,
            intent.batch_size,
        );
        enqueue_accepted_subagent(invocation, task_id)?;
        recovered += 1;
    }
    Ok(recovered)
}

fn queued_policy_is_unchanged(request: &SubagentRequest, current: &DelegationSnapshot) -> bool {
    request.delegation.as_ref() == Some(current)
}

impl RuntimeToolCallRuntime {
    pub(crate) fn start_subagent_batch(
        &self,
        cancel: &CancelToken,
        registry: &TaskRegistry,
        limits: deepanvil_core::subagent_config::SubagentLimits,
        parent_task_id: Option<&str>,
        root_task_id: Option<&str>,
    ) -> RuntimeSubagentBatch {
        RuntimeSubagentBatch {
            cancel: cancel.clone(),
            registry: registry.clone(),
            limits: limits.normalized(),
            parent_task_id: parent_task_id.map(str::to_string),
            root_task_id: root_task_id.map(str::to_string),
            workers: Vec::new(),
            pending: Vec::new(),
        }
    }

    fn submit_background_subagent(
        &self,
        invocation: RuntimeSubagentInvocation,
    ) -> RuntimeSubagentExecution {
        if let Some(reason) = crate::subagent::scheduled_resume_refusal(&invocation.request) {
            return RuntimeSubagentExecution {
                output: failed_before_start(invocation, reason),
                event_error: None,
            };
        }
        let registry = invocation.task_registry.clone();
        let limits = invocation.config.subagents.limits;
        let tool_request = invocation.tool_request.clone();
        let description = invocation.request.description.clone();
        let launch_intent = crate::tasks::QueuedSubagentLaunchIntent {
            schema_version: crate::tasks::QueuedSubagentLaunchIntent::SCHEMA_VERSION,
            tool_request: tool_request.clone(),
            request: invocation.request.clone(),
            cwd: invocation.cwd.clone(),
            child_depth: invocation.child_depth,
            batch_id: invocation.batch_id.clone(),
            batch_size: invocation.batch_size,
        };
        // The queue runs it without the controller when it is a resume,
        // which `gets_a_thread_of_its_own` already answers no for.
        let gets_a_thread_of_its_own = gets_a_thread_of_its_own(&invocation);
        let submission = registry
            .execution_scope(&limits)
            .submit_subagent_with_intent(
                description.clone(),
                serialized_subagent_type(&invocation.request.subagent_type),
                invocation.root_task_id.clone(),
                now_unix_ms(),
                Some(launch_intent),
                gets_a_thread_of_its_own,
            );
        let result = match submission {
            Err(error) => ToolResult::failed_before_start(&tool_request, error.message(), None),
            Ok(submission) if submission.cancelled => {
                ToolResult::cancelled_before_start(&tool_request, "parent cancelled")
            }
            Ok(submission) => {
                let id = submission.task_id;
                registry.mark_subagent_result_pending(&id);
                if let Some(reservation) = &invocation.request.budget_reservation {
                    if let Err(error) = reservation.bind_task(&id).and_then(|_| {
                        registry
                            .bind_child_budget(&id, reservation.clone())
                            .map_err(io::Error::other)
                    }) {
                        let _ = registry.fail(&id, error.to_string());
                        return RuntimeSubagentExecution {
                            output: failed_before_start(invocation, error.to_string()),
                            event_error: None,
                        };
                    }
                }
                if let Some(ms) = invocation.request.deadline_ms {
                    registry.set_deadline_at(
                        &id,
                        now_unix_ms().saturating_add(ms.min(i64::MAX as u64) as i64),
                        "caller deadline",
                    );
                }
                let status = if submission.admission == Admission::Started {
                    "running"
                } else {
                    "queued"
                };
                let payload = serde_json::json!({"task_id": id, "agent_id": id, "accepted": true, "status": status});
                let scheduled = enqueue_accepted_subagent(invocation, id.clone());
                match scheduled {
                    Ok(()) => ToolResult::running(&tool_request, payload.to_string(), false),
                    Err(error) => {
                        let _ = registry.fail(&id, error.to_string());
                        ToolResult::failed_before_start(&tool_request, error.to_string(), None)
                    }
                }
            }
        };
        RuntimeSubagentExecution {
            output: RuntimeSubagentCallOutput {
                tool_request,
                description,
                result,
                task: None,
                status: RunStatus::Success,
                event_output: None,
                event_error: None,
                cost_tracker: CostTracker::new(None),
                child_budget_usage: None,
            },
            event_error: None,
        }
    }

    pub(crate) fn execute_subagent(
        &self,
        invocation: RuntimeSubagentInvocation,
        cancel: &CancelToken,
        publish_started: impl FnOnce(&RuntimeTaskLifecycle) -> io::Result<()>,
    ) -> RuntimeSubagentExecution {
        if invocation.request.mode == crate::subagent::SubagentMode::Async {
            if cancel.is_cancelled() {
                return RuntimeSubagentExecution {
                    output: cancelled_before_start(invocation),
                    event_error: None,
                };
            }
            return self.submit_background_subagent(invocation);
        }
        let mut publish_started = Some(publish_started);
        let registry = invocation.task_registry.clone();
        let limits = invocation.config.subagents.limits;
        let root_task_id = invocation.root_task_id.clone();
        let mut batch =
            self.start_subagent_batch(cancel, &registry, limits, None, root_task_id.as_deref());
        let admission = batch.admit(0, invocation, |task| match publish_started.take() {
            Some(publish) => publish(task),
            None => Ok(()),
        });
        let mut output = admission.immediate.map(|(_, output)| output);
        let mut event_error = admission.event_error;
        let (completed, late_error) =
            batch.finish(&mut |_, task, _, _| match publish_started.take() {
                Some(publish) => publish(task),
                None => Ok(()),
            });
        if event_error.is_none() {
            event_error = late_error;
        }
        if let Some((_, completed)) = completed.into_iter().next() {
            output = Some(completed);
        }
        RuntimeSubagentExecution {
            output: output.expect("one subagent invocation must produce one output"),
            event_error,
        }
    }
}

pub(crate) struct RuntimeSubagentExecution {
    pub(crate) output: RuntimeSubagentCallOutput,
    pub(crate) event_error: Option<io::Error>,
}

impl RuntimeSubagentBatch {
    /// Accepts one child, then starts it or leaves it queued.
    ///
    /// The record is created before any capacity is reserved, so an accepted
    /// child is observable and steerable while it waits, and a restart can
    /// rebuild the queue from it. A capacity refusal creates nothing: it is a
    /// boundary, not a queue position.
    pub(crate) fn admit(
        &mut self,
        index: usize,
        mut invocation: RuntimeSubagentInvocation,
        publish_started: impl FnOnce(&RuntimeTaskLifecycle) -> io::Result<()>,
    ) -> RuntimeSubagentAdmission {
        if self.cancel.is_cancelled() {
            return RuntimeSubagentAdmission {
                immediate: Some((index, cancelled_before_start(invocation))),
                event_error: None,
            };
        }
        if let Some(reason) = crate::subagent::scheduled_resume_refusal(&invocation.request) {
            return RuntimeSubagentAdmission {
                immediate: Some((index, failed_before_start(invocation, reason))),
                event_error: None,
            };
        }
        if let Err(error) = crate::subagent::freeze_agent_request(
            invocation.agent_catalog.clone(),
            &invocation.config,
            &invocation.cwd,
            &invocation.mcp_registry,
            &mut invocation.request,
        ) {
            return RuntimeSubagentAdmission {
                immediate: Some((index, failed_before_start(invocation, error))),
                event_error: None,
            };
        }
        let scope = self.registry.execution_scope(&self.limits);
        let parent = self
            .parent_task_id
            .clone()
            .or_else(|| self.root_task_id.clone());
        let launch_intent = crate::tasks::QueuedSubagentLaunchIntent {
            schema_version: crate::tasks::QueuedSubagentLaunchIntent::SCHEMA_VERSION,
            tool_request: invocation.tool_request.clone(),
            request: invocation.request.clone(),
            cwd: invocation.cwd.clone(),
            child_depth: invocation.child_depth,
            batch_id: invocation.batch_id.clone(),
            batch_size: invocation.batch_size,
        };
        let submission = match scope.submit_subagent_with_intent(
            invocation.request.description.clone(),
            serialized_subagent_type(&invocation.request.subagent_type),
            parent,
            now_unix_ms(),
            Some(launch_intent),
            gets_a_thread_of_its_own(&invocation),
        ) {
            Ok(submission) => submission,
            Err(refusal) => {
                return RuntimeSubagentAdmission {
                    immediate: Some((index, failed_before_start(invocation, refusal.message()))),
                    event_error: None,
                };
            }
        };
        let task_id = submission.task_id;
        // The deadline is armed at submission, so a child that expires while
        // it is queued is stopped instead of being started late.
        arm_subagent_deadline(&self.registry, &task_id, invocation.request.deadline_ms);
        let tool_id = invocation.tool_request.id.clone();
        let description = invocation.request.description.clone();
        if submission.cancelled {
            // The tree was already cancelled, so this child can never run; the
            // submission already settled its record.
            return RuntimeSubagentAdmission {
                immediate: Some((
                    index,
                    cancelled_task_output(invocation, &self.registry, &task_id),
                )),
                event_error: None,
            };
        }
        let mut once = Some(publish_started);
        let mut publish =
            |_index: usize, task: &RuntimeTaskLifecycle, _: &str, _: &str| match once.take() {
                Some(publish) => publish(task),
                None => Ok(()),
            };
        match submission.admission {
            Admission::Started => {
                let outcome = self.spawn(
                    index,
                    invocation,
                    task_id,
                    tool_id,
                    description,
                    &mut publish,
                );
                RuntimeSubagentAdmission {
                    immediate: outcome.immediate.map(|output| (index, output)),
                    event_error: outcome.event_error,
                }
            }
            Admission::Queued => {
                self.pending.push(PendingSubagentWorker {
                    index,
                    invocation: Box::new(invocation),
                    task_id,
                    tool_id,
                    description,
                });
                RuntimeSubagentAdmission {
                    immediate: None,
                    event_error: None,
                }
            }
        }
    }

    /// Starts one child that holds a lease.
    ///
    /// A child that could not be started is reported through
    /// [`SpawnOutcome::immediate`]; a started child is joined later, from
    /// [`RuntimeSubagentBatch::finish`].
    fn spawn(
        &mut self,
        index: usize,
        mut invocation: RuntimeSubagentInvocation,
        task_id: String,
        tool_id: String,
        description: String,
        publish_started: &mut dyn FnMut(usize, &RuntimeTaskLifecycle, &str, &str) -> io::Result<()>,
    ) -> SpawnOutcome {
        if let Err(error) = self.registry.mark_subagent_execution_started(&task_id) {
            let _ = self.registry.fail(&task_id, error.clone());
            return SpawnOutcome {
                immediate: Some(failed_before_start(invocation, error)),
                event_error: None,
            };
        }
        invocation.request.mode = crate::subagent::SubagentMode::Sync;
        let mut lifecycle = RuntimeSessionLifecycle::new(format!("subagent-{tool_id}"));
        let started_task = lifecycle.start_task(RuntimeTaskKind::Subagent).clone();
        if let Err(error) = publish_started(index, &started_task, &tool_id, &description) {
            let message = "subagent dispatch stopped because its started event could not be \
                           delivered";
            let _ = self.registry.fail(&task_id, message.to_string());
            return SpawnOutcome {
                immediate: Some(RuntimeSubagentCallOutput {
                    result: ToolResult::failed_before_start(
                        &invocation.tool_request,
                        message,
                        None,
                    ),
                    tool_request: invocation.tool_request.clone(),
                    description: invocation.request.description.clone(),
                    task: Some(started_task.with_status(RuntimeTaskStatus::Failed)),
                    status: RunStatus::Failed,
                    event_output: None,
                    event_error: Some(message.to_string()),
                    cost_tracker: CostTracker::new(None),
                    child_budget_usage: None,
                }),
                event_error: Some(error),
            };
        }

        let tool_request = invocation.tool_request.clone();
        let description = invocation.request.description.clone();
        let panic_request = tool_request.clone();
        let panic_description = description.clone();
        let panic_task = started_task.clone();
        let hosted = invocation.agent_controller.is_some();
        let threaded = gets_a_thread_of_its_own(&invocation);
        if invocation.request.resume_from.is_some() {
            invocation.agent_controller = None;
        }
        let threaded_cancel = threaded.then(CancelToken::new);
        let (worker_cancel, parent_watcher_stop) = if hosted {
            // The threaded route attaches the task token after marking it running.
            // A continuation worker uses the admitted child's token directly.
            let worker_cancel = threaded_cancel.clone().unwrap_or_else(|| {
                self.registry
                    .get(&task_id)
                    .expect("admitted subagent task exists")
                    .control
                    .cancel
            });
            let parent_cancel = self.cancel.clone();
            let worker_cancel_bridge = worker_cancel.clone();
            let (stop, worker_done) = mpsc::channel::<()>();
            let watcher = thread::Builder::new()
                .name(format!("deepanvil-subagent-parent-cancel-{}", tool_request.id))
                .spawn(move || {
                    while !worker_cancel_bridge.is_cancelled() {
                        if parent_cancel.is_cancelled() {
                            worker_cancel_bridge.cancel();
                            break;
                        }
                        if !matches!(
                            worker_done.recv_timeout(std::time::Duration::from_millis(10)),
                            Err(mpsc::RecvTimeoutError::Timeout)
                        ) {
                            break;
                        }
                    }
                });
            if let Err(error) = watcher {
                let message = format!("failed to watch parent cancellation: {error}");
                let _ = self.registry.fail(&task_id, message.clone());
                return SpawnOutcome {
                    immediate: Some(RuntimeSubagentCallOutput {
                        result: ToolResult::failed_before_start(&panic_request, &message, None),
                        tool_request: panic_request,
                        description: panic_description,
                        task: Some(panic_task.with_status(RuntimeTaskStatus::Failed)),
                        status: RunStatus::Failed,
                        event_output: None,
                        event_error: Some(message),
                        cost_tracker: CostTracker::new(None),
                        child_budget_usage: None,
                    }),
                    event_error: None,
