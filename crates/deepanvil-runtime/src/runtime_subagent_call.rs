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
                };
            }
            (worker_cancel, Some(stop))
        } else {
            (self.cancel.clone(), None)
        };
        // The worker adopts the record this batch submitted instead of
        // creating its own, so capacity accounting and the model's view of the
        // task describe the same task.
        invocation.submitted_task_id = Some(task_id.clone());
        let (registry, child_task_id) = (self.registry.clone(), task_id.clone());
        let join = match thread::Builder::new()
            .name(format!("deepanvil-subagent-{}", tool_request.id))
            .spawn(move || {
                // Disconnect the parent watcher when the worker exits.
                let _parent_watcher_stop = parent_watcher_stop;
                let mut output =
                    run_subagent_worker(invocation, lifecycle, started_task, worker_cancel);
                if let Some(cancel) = threaded_cancel {
                    cancel.cancel();
                }
                mark_what_the_child_read(&registry, &child_task_id, &mut output.result);
                output
            }) {
            Ok(join) => join,
            Err(error) => {
                if !hosted {
                    self.cancel.cancel();
                }
                let message = format!("failed to start subagent worker: {error}");
                let _ = self.registry.fail(&task_id, message.clone());
                return SpawnOutcome {
                    immediate: Some(RuntimeSubagentCallOutput {
                        tool_request: panic_request.clone(),
                        description: panic_description,
                        task: Some(panic_task.with_status(RuntimeTaskStatus::Failed)),
                        status: RunStatus::Failed,
                        result: ToolResult::failed_before_start(&panic_request, &message, None),
                        event_output: None,
                        event_error: Some(message),
                        cost_tracker: CostTracker::new(None),
                        child_budget_usage: None,
                    }),
                    event_error: None,
                };
            }
        };
        self.workers.push(RuntimeSubagentWorker {
            index,
            tool_request,
            description,
            started_task: panic_task,
            join,
        });
        SpawnOutcome {
            immediate: None,
            event_error: None,
        }
    }

    /// Waits for every child, admitting queued ones as leases free.
    ///
    /// A parent that blocks here gives up its own execution lease first, and
    /// takes one again before it continues: waiting is not running, and coming
    /// back from a wait is not a way around the capacity bound. That is what
    /// lets a tree make progress when every running task is a parent waiting
    /// for a descendant.
    pub(crate) fn finish(
        &mut self,
        publish_started: &mut dyn FnMut(usize, &RuntimeTaskLifecycle, &str, &str) -> io::Result<()>,
    ) -> (Vec<(usize, RuntimeSubagentCallOutput)>, Option<io::Error>) {
        // The scope borrows a registry handle of its own so the wait loop can
        // still take `&mut self` to start and reap children.
        let registry = self.registry.clone();
        let scope = registry.execution_scope(&self.limits);
        let mut completed: Vec<(usize, RuntimeSubagentCallOutput)> = Vec::new();
        let mut event_error = None;
        let waiting_parent = self
            .parent_task_id
            .clone()
            .filter(|_| !self.pending.is_empty() || !self.workers.is_empty());
        if let Some(parent) = waiting_parent.as_ref() {
            self.registry
                .requeue_for_resume(parent, crate::task_view::WaitReason::Dependency);
        }
        loop {
            self.collect_finished(&mut completed);
            let mut started = Vec::new();
            self.start_pending(&scope, publish_started, &mut started, &mut event_error);
            completed.extend(started);
            if self.workers.is_empty() && self.pending.is_empty() {
                break;
            }
            if self.cancel.is_cancelled() {
                break;
            }
            let _ = scope.wait_for_capacity(Some(&self.cancel), BATCH_WAIT_SLICE);
        }
        self.collect_finished(&mut completed);
        for worker in std::mem::take(&mut self.workers) {
            completed.push((worker.index, join_worker(worker)));
        }
        // Every accepted child has a result, including one that never got a
        // lease: the batch reports it as not started and closes the record, so
        // it neither looks runnable later nor leaves a queue position behind.
        for item in std::mem::take(&mut self.pending) {
            if let Some(output) = self.abandoned_output(&item) {
                completed.push((item.index, output));
                continue;
            }
            let _ = self.registry.stop(
                &item.task_id,
                "the batch ended before this task could start".to_string(),
            );
            completed.push((item.index, not_started_output(&item)));
        }
        if let Some(parent) = waiting_parent.as_ref() {
            self.wait_for_parent_lease(&scope, parent);
        }
        (completed, event_error)
    }

    /// Starts whatever pending children the scope will admit now.
    ///
    /// A child that was stopped, cancelled, or whose deadline passed while it
    /// waited is reported instead of started: a queued task never begins after
    /// the reason it was waiting has expired.
    fn start_pending(
        &mut self,
        scope: &crate::execution_scope::ExecutionScope<'_>,
        publish_started: &mut dyn FnMut(usize, &RuntimeTaskLifecycle, &str, &str) -> io::Result<()>,
        started: &mut Vec<(usize, RuntimeSubagentCallOutput)>,
        event_error: &mut Option<io::Error>,
    ) {
        let mut pending = Vec::new();
        for item in std::mem::take(&mut self.pending) {
            if let Some(output) = self.abandoned_output(&item) {
                started.push((item.index, output));
                continue;
            }
            match scope.acquire(&item.task_id, now_unix_ms()) {
                Admission::Started => {
                    let PendingSubagentWorker {
                        index,
                        invocation,
                        task_id,
                        tool_id,
                        description,
                    } = item;
                    let outcome = self.spawn(
                        index,
                        *invocation,
                        task_id,
                        tool_id,
                        description,
                        publish_started,
                    );
                    if event_error.is_none() {
                        *event_error = outcome.event_error;
                    }
                    if let Some(output) = outcome.immediate {
                        started.push((index, output));
                    }
                }
                Admission::Queued => pending.push(item),
            }
        }
        self.pending = pending;
    }

    /// The result for a queued child that must not start.
    fn abandoned_output(&self, item: &PendingSubagentWorker) -> Option<RuntimeSubagentCallOutput> {
        let record = self.registry.get(&item.task_id)?;
        let cancelled = record.control.cancel.is_cancelled()
            || matches!(record.status, deepanvil_core::task_types::TaskStatus::Cancelled);
        let stopped = matches!(
            record.status,
            deepanvil_core::task_types::TaskStatus::Stopped
                | deepanvil_core::task_types::TaskStatus::Completed
                | deepanvil_core::task_types::TaskStatus::Failed
                | deepanvil_core::task_types::TaskStatus::Blocked
        );
        if !cancelled && !stopped {
            return None;
        }
        let reason = record
            .error
            .clone()
            .or(record.result.clone())
            .unwrap_or_else(|| "the task was closed before it started".to_string());
        let (status, result) = if cancelled {
            (
                RunStatus::Cancelled,
                ToolResult::cancelled_before_start(&item.invocation.tool_request, &reason),
            )
        } else {
            (
                RunStatus::Failed,
                ToolResult::failed_before_start(&item.invocation.tool_request, &reason, None),
            )
        };
        Some(RuntimeSubagentCallOutput {
            tool_request: item.invocation.tool_request.clone(),
            description: item.invocation.request.description.clone(),
            task: None,
            status,
            result,
            event_output: None,
            event_error: None,
            cost_tracker: CostTracker::new(None),
            child_budget_usage: None,
        })
    }

    fn collect_finished(&mut self, completed: &mut Vec<(usize, RuntimeSubagentCallOutput)>) {
        let mut remaining = Vec::new();
        for worker in std::mem::take(&mut self.workers) {
            if worker.join.is_finished() {
                completed.push((worker.index, join_worker(worker)));
            } else {
                remaining.push(worker);
            }
        }
        self.workers = remaining;
    }

    /// Takes a lease again before the parent continues past the wait.
    ///
    /// The parent is `queued` while it waits, so nothing else has to infer
    /// that it is awake; it becomes `running` only when the scope admits it.
    fn wait_for_parent_lease(
        &self,
        scope: &crate::execution_scope::ExecutionScope<'_>,
        parent: &str,
    ) {
        loop {
            if self.cancel.is_cancelled() {
                return;
            }
            match self.registry.get(parent) {
                // The parent was stopped while it waited: the caller's own
                // loop reports the cancellation instead of resuming.
                None => return,
                Some(record)
                    if record.control.cancel.is_cancelled()
                        || matches!(
                            record.status,
                            deepanvil_core::task_types::TaskStatus::Stopped
                                | deepanvil_core::task_types::TaskStatus::Completed
                                | deepanvil_core::task_types::TaskStatus::Failed
                                | deepanvil_core::task_types::TaskStatus::Blocked
                                | deepanvil_core::task_types::TaskStatus::Cancelled
                        ) =>
                {
                    return;
                }
                Some(_) => {}
            }
            if scope.acquire(parent, now_unix_ms()) == Admission::Started {
                return;
            }
            let _ = scope.wait_for_capacity(Some(&self.cancel), BATCH_WAIT_SLICE);
        }
    }
}

impl Drop for RuntimeSubagentBatch {
    /// Nothing queued by this batch is left behind when it goes away.
    ///
    /// A child that was accepted but never started is stopped with a reason,
    /// so it neither holds a queue position forever nor looks runnable after
    /// the turn that submitted it has ended.
    fn drop(&mut self) {
        for item in std::mem::take(&mut self.pending) {
            let _ = self.registry.stop(
                &item.task_id,
                "the submitting turn ended before this task could start".to_string(),
            );
        }
    }
}

/// Marks a child's result as external when the child, or a task below it,
/// read content from outside the workspace.
pub(crate) fn mark_what_the_child_read(
    registry: &TaskRegistry,
    task_id: &str,
    result: &mut ToolResult,
) {
    if result.external.is_none()
        && let Some(read) = registry.external_read_in_tree(task_id)
    {
        result.external = Some(deepanvil_core::external_content::ExternalSource::new(
            result.name.as_str(),
            Some(&format!("via {read}")),
        ));
    }
}

fn join_worker(worker: RuntimeSubagentWorker) -> RuntimeSubagentCallOutput {
    match worker.join.join() {
        Ok(output) => output,
        Err(payload) => {
            let error = format!(
                "Subagent worker panicked after execution started: {}. Inspect external state before retrying.",
                panic_payload_message(payload)
            );
            RuntimeSubagentCallOutput {
                result: ToolResult::indeterminate_after_start(&worker.tool_request, &error),
                tool_request: worker.tool_request,
                description: worker.description,
                task: Some(worker.started_task.with_status(RuntimeTaskStatus::Failed)),
                status: RunStatus::Failed,
                event_output: None,
                event_error: Some(error),
                cost_tracker: CostTracker::new(None),
                child_budget_usage: None,
            }
        }
    }
}

/// The result for a child that was accepted and never started.
fn not_started_output(item: &PendingSubagentWorker) -> RuntimeSubagentCallOutput {
    let message = "the task was accepted but did not start before the submitting turn ended";
    RuntimeSubagentCallOutput {
        result: ToolResult::cancelled_before_start(&item.invocation.tool_request, message),
        tool_request: item.invocation.tool_request.clone(),
        description: item.invocation.request.description.clone(),
        task: None,
        status: RunStatus::Cancelled,
        event_output: None,
        event_error: None,
        cost_tracker: CostTracker::new(None),
        child_budget_usage: None,
    }
}

fn cancelled_task_output(
    invocation: RuntimeSubagentInvocation,
    registry: &TaskRegistry,
    task_id: &str,
) -> RuntimeSubagentCallOutput {
    let message = registry
        .get(task_id)
        .and_then(|record| record.error.or(record.result))
        .unwrap_or_else(|| {
            "the task tree was already cancelled when this task was submitted".to_string()
        });
    RuntimeSubagentCallOutput {
        result: ToolResult::cancelled_before_start(&invocation.tool_request, &message),
        tool_request: invocation.tool_request,
        description: invocation.request.description,
        task: None,
        status: RunStatus::Cancelled,
        event_output: None,
        event_error: None,
        cost_tracker: CostTracker::new(None),
        child_budget_usage: None,
    }
}

/// Marks, when dropped, that a child whose turn ran on a thread of its own
/// is done saying how it ended; see `TaskControl::end_reported`.
struct EndReportedWhenDone(crate::tasks::TaskControl);

impl Drop for EndReportedWhenDone {
    fn drop(&mut self) {
        self.0.mark_end_reported();
    }
}

fn relay_threaded_agent_cancellation(
    registry: &TaskRegistry,
    task_id: &str,
    parent_cancel: &CancelToken,
    task_cancel: &CancelToken,
) {
    loop {
        if parent_cancel.is_cancelled() {
            task_cancel.cancel();
            break;
        }
        let terminal = registry
            .get(task_id)
            .is_none_or(|task| !task.status.is_active() && !task.status.requires_attention());
        if terminal {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

fn run_threaded_agent_worker(
    invocation: RuntimeSubagentInvocation,
    _lifecycle: RuntimeSessionLifecycle,
    started_task: RuntimeTaskLifecycle,
    cancel: CancelToken,
) -> RuntimeSubagentCallOutput {
    let RuntimeSubagentInvocation {
        tool_request,
        request,
        config,
        child_depth: _,
        activity_ingress,
        permission_handler,
        agent_controller,
        batch_id,
        batch_size,
        task_registry,
        root_task_id,
        submitted_task_id,
        ..
    } = invocation;
    let controller = agent_controller.expect("threaded agent branch requires controller");
    let kept_in_process = controller.keeps_subagents_in_process();
    let description = request.description.clone();
    let mode = match request.mode {
        crate::subagent::SubagentMode::Sync => AgentRunMode::Sync,
        crate::subagent::SubagentMode::Async => AgentRunMode::Async,
    };
    // Held until this worker is done, whichever way it ends: until then the
    // child's row may still show it running after its record has ended.
    let mut _end_reported = None;
    let (surface_activity, permission_handler, registry_task_id, launch_cancel) = if mode
        == AgentRunMode::Sync
        && activity_ingress.is_some()
        && request.isolation == SubagentIsolation::None
    {
        if request.resume_from.is_some() {
            let message = "hosted_sync_resume_unsupported: synchronous hosted subagents cannot resume a continuation";
            // The task was already accepted when this invocation was
            // submitted, so a rejection here has to settle it: a record left
            // behind would keep a queue position for work that never ran.
            if let Some(task_id) = submitted_task_id.as_deref() {
                let _ = task_registry.fail(task_id, message.to_string());
            }
            return RuntimeSubagentCallOutput {
                result: ToolResult::failed_before_start(&tool_request, message, None),
                tool_request,
                description,
                task: Some(started_task.with_status(RuntimeTaskStatus::Failed)),
                status: RunStatus::Failed,
                event_output: None,
                event_error: Some(message.to_string()),
                cost_tracker: CostTracker::new(config.model.as_deref()),
                child_budget_usage: None,
            };
        }
        // The admission step already recorded this task; adopting its id is
        // what keeps one child from becoming two records. Only a caller that
        // bypassed admission creates its own record here.
        let registry_task_id = match submitted_task_id {
            Some(task_id) => task_id,
            None => {
                let registry_task = task_registry.create_subagent_with_parent(
                    description.clone(),
                    serialized_subagent_type(&request.subagent_type),
                    root_task_id.clone(),
                );
                arm_subagent_deadline(&task_registry, &registry_task.id, request.deadline_ms);
                registry_task.id
            }
        };
        if let Err(error) = task_registry.mark_running(&registry_task_id) {
            let message = format!("failed to mark threaded subagent task running: {error}");
            let _ = task_registry.fail(&registry_task_id, message.clone());
            return RuntimeSubagentCallOutput {
                result: ToolResult::failed_before_start(&tool_request, &message, None),
                tool_request,
                description,
                task: Some(started_task.with_status(RuntimeTaskStatus::Failed)),
                status: RunStatus::Failed,
                event_output: None,
                event_error: Some(message),
                cost_tracker: CostTracker::new(config.model.as_deref()),
                child_budget_usage: None,
            };
        }
        // Execute against the canonical task's own cancel token. `task_stop`
        // flips this exact token, so there is no polling race between marking
        // the task running and installing a cancellation watcher.
        let task_control = task_registry
            .get(&registry_task_id)
            .expect("threaded subagent task exists after mark_running")
            .control;
        // Said before the launch shows the child's row, which names the
        // child's thread only once it has started: a person's stop of that
        // row reaches the turn through this token from the start.
        task_control.mark_runs_on_its_own_thread();
        _end_reported = Some(EndReportedWhenDone(task_control.clone()));
        let task_cancel = task_control.cancel;
        // Parent cancellation remains a separate one-way edge. Stopping this
        // child must never cancel its parent or a sibling.
        let registry_for_cancel = task_registry.clone();
        let parent_cancel = cancel.clone();
        let watcher_task_cancel = task_cancel.clone();
        let task_id_for_cancel = registry_task_id.clone();
        let watcher = std::thread::Builder::new()
            .name(format!("deepanvil-agent-cancel-{}", task_id_for_cancel))
            .spawn(move || {
                relay_threaded_agent_cancellation(
                    &registry_for_cancel,
                    &task_id_for_cancel,
                    &parent_cancel,
                    &watcher_task_cancel,
                );
            });
        if let Err(error) = watcher {
            let message = format!("failed to watch child cancellation: {error}");
            let _ = task_registry.fail(&registry_task_id, message.clone());
            return RuntimeSubagentCallOutput {
                result: ToolResult::failed_before_start(&tool_request, &message, None),
                tool_request,
                description,
                task: Some(started_task.with_status(RuntimeTaskStatus::Failed)),
                status: RunStatus::Failed,
                event_output: None,
                event_error: Some(message),
                cost_tracker: CostTracker::new(config.model.as_deref()),
                child_budget_usage: None,
            };
        }
        match threaded_sync_surface_activity(
            &registry_task_id,
            &registry_task_id,
            &description,
            &batch_id,
            batch_size,
            activity_ingress.as_ref().cloned(),
            kept_in_process,
        ) {
            Ok(activity) => {
                let permission_handler = permission_handler.map(|parent| {
                    Arc::new(ChildPermissionHandler::new(
                        parent,
                        activity.permission_identity,
                    )) as Arc<dyn RuntimePermissionRequestHandler + Send + Sync>
                });
                (
                    Some(activity.surface_activity),
                    permission_handler,
                    Some(registry_task_id),
                    task_cancel,
                )
            }
            Err(error) => {
                let message = error.to_string();
                let _ = task_registry.fail(&registry_task_id, message.clone());
                return RuntimeSubagentCallOutput {
                    result: ToolResult::failed_before_start(&tool_request, &message, None),
                    tool_request,
                    description,
                    task: Some(started_task.with_status(RuntimeTaskStatus::Failed)),
                    status: RunStatus::Failed,
                    event_output: None,
                    event_error: Some(message),
                    cost_tracker: CostTracker::new(config.model.as_deref()),
                    child_budget_usage: None,
                };
            }
        }
    } else {
        // Without a surface ingress the child still is a task in this tree:
        // admission recorded it, so it has to be marked running here. A record
        // left `queued` while the child actually executes would keep a queue
        // position it is not using and hide the lease it does hold.
        let registry_task_id = submitted_task_id.map(|task_id| {
            let _ = task_registry.mark_running(&task_id);
            task_id
        });
        (None, permission_handler, registry_task_id, cancel.clone())
    };
    // A child the host keeps in its process asks nobody: there is no one
    // it could ask from here, so what would need an approval or a grant is
    // refused, and the child says in its reply what it could not do.
    //
    // Any other child never inherits an interactive approval handler. The
    // parent's `RuntimeApprovalHandler` exists only as a non-'static borrow
    // scoped to the parent turn, so it cannot cross this worker boundary; the
    // legacy sync child path is identical. Such a child resolves per-tool
    // approvals from its own RunConfig (RuntimeConfigApprovalHandler), while
    // user-facing escalations flow through the scoped permission handler.
    let approval_handler = kept_in_process.then(|| {
        Arc::new(crate::child_refusal::RefusingApprovalHandler)
            as Arc<dyn crate::lifecycle::RuntimeApprovalHandler + Send + Sync>
    });
    let permission_handler = if kept_in_process {
        Some(Arc::new(crate::child_refusal::RefusingPermissionHandler)
            as Arc<dyn RuntimePermissionRequestHandler + Send + Sync>)
    } else {
        permission_handler
    };
    let launch_surface_activity = surface_activity.clone();
    let registry_agent_id = registry_task_id
        .clone()
        .unwrap_or_else(|| tool_request.id.clone());
    let launch = controller.launch(AgentLaunchRequest {
        agent_id: registry_agent_id,
        task_registry: task_registry.clone(),
        description: description.clone(),
        prompt: request.prompt,
        // The model wrote the prompt: a skill it names is not invoked.
        typed: Some(deepanvil_core::conversation::TypedParts::none()),
        model: request.model,
        reasoning_effort: request.reasoning_effort,
        subagent_type: request.subagent_type,
        mode,
        config: config.clone(),
        cancel: launch_cancel,
        // Refusing for a child the host keeps, `None` for any other (see above).
        approval_handler,
        permission_handler,
        surface_activity,
        scheduled_run: None,
        batch_id: batch_id.clone(),
        batch_size,
    });

    match launch {
        Ok(launch) => {
            if let Some(id) = registry_task_id.as_deref() {
                let _ = task_registry.bind_subagent_thread(id, &launch.thread_id);
            }
            let mut status = launch.status;
            // Only a person's stop of this one child marks its record, and
            // only in a host that keeps its children here. An interrupt, a
            // quit, a `deadline_ms` expiry and the `task_stop` tool do not:
            // their child ends cancelled, as it always has.
            let stop_origin =
                (kept_in_process && !launch.running && status == RunStatus::Cancelled)
                    .then(|| {
                        registry_task_id
                            .as_deref()
                            .and_then(|task_id| task_registry.get(task_id))
                            .and_then(|record| record.control.stopped_by_person())
                    })
                    .flatten();
            // A person's stop ends the child and not the turn waiting on it:
            // the turn is told it was stopped and goes on. A stop that came
            // with the parent's own cancel is the turn's, and still ends it.
            let stopped_alone = stop_origin.filter(|_| !cancel.is_cancelled());
            let mut output = if launch.running {
                let agent_id = registry_task_id
                    .as_deref()
                    .unwrap_or(tool_request.id.as_str());
                serde_json::json!({
                    "agent_id": agent_id,
                    "thread_id": launch.thread_id,
                    "status": "running",
                })
                .to_string()
            } else {
                launch
                    .final_message
                    .clone()
                    .unwrap_or_else(|| format!("agent {} completed", tool_request.id))
            };
            let schema_error = if status == RunStatus::Success {
                match validate_subagent_output_schema(
                    &description,
                    request.schema.as_ref(),
                    &output,
                ) {
                    Ok(normalized) => {
                        output = normalized;
                        None
                    }
                    Err(error) => Some(error),
                }
            } else {
                None
            };
            if schema_error.is_some() {
                status = RunStatus::Failed;
            }
            if let RunStatus::Blocked { blocker } = &status {
                output = blocked_subagent_output(blocker);
            }
            let mut result = if let RunStatus::Blocked { .. } = &status {
                let mut result =
                    ToolResult::failed_after_start(&tool_request, output.clone(), None);
                result.output = Some(output.clone());
                result
            } else if status == RunStatus::Success {
                ToolResult::completed(&tool_request, output.clone(), false)
            } else if status == RunStatus::Cancelled {
                ToolResult::cancelled(
                    &tool_request,
                    launch
                        .error
                        .clone()
                        .unwrap_or_else(|| "subagent cancelled".to_string()),
                    None,
                )
            } else {
                ToolResult::failed_after_start(
                    &tool_request,
                    schema_error
                        .or_else(|| launch.error.clone())
                        .unwrap_or_else(|| status.as_str().to_string()),
                    None,
                )
            };
            let mut cost_tracker = CostTracker::new(config.model.as_deref());
            cost_tracker.merge_totals(launch.usage);
            let usage = launch.usage;
            let registry_result = if launch.running {
                Ok(())
            } else {
                match (status.clone(), registry_task_id.as_deref()) {
                    (RunStatus::Success, Some(task_id)) => {
                        task_registry.complete_with_usage(task_id, output.clone(), Some(usage))
                    }
                    (RunStatus::Cancelled, Some(task_id)) => task_registry.stop_with_usage(
                        task_id,
                        if let Some(origin) = stop_origin {
                            person_stop_result(origin).to_string()
                        } else {
                            launch
                                .error
                                .clone()
                                .unwrap_or_else(|| "subagent cancelled".to_string())
                        },
                        Some(usage),
                    ),
                    (RunStatus::Blocked { blocker }, Some(task_id)) => task_registry
                        .block_summary_with_usage(task_id, blocker.clone(), Some(usage)),
                    (_, Some(task_id)) => task_registry.fail_with_usage(
                        task_id,
                        launch
                            .error
                            .clone()
                            .unwrap_or_else(|| status.as_str().to_string()),
                        Some(usage),
                    ),
                    (_, None) => Ok(()),
                }
            };
            let mut event_error = launch.error;
            if let Err(error) = registry_result {
                event_error = Some(match event_error {
                    Some(existing) => {
                        format!("{existing}; task registry settlement failed: {error}")
                    }
                    None => format!("task registry settlement failed: {error}"),
                });
            }
            if let Some(activity) = launch_surface_activity.as_ref() {
                if let Err(surface_error) = activity.publish_terminal(
                    status.clone(),
                    (status == RunStatus::Success).then_some(output.as_str()),
                    event_error.as_deref(),
                    usage,
                ) {
                    let message = format!(
                        "surface terminal commit failed: {surface_error}; Inspect external state before retrying"
                    );
                    status = RunStatus::Failed;
                    event_error = Some(message.clone());
                    result = ToolResult::indeterminate_after_start(&tool_request, message);
                }
            }
            let task_status = if launch.running {
                RuntimeTaskStatus::Running
            } else {
                match &status {
                    RunStatus::Success => RuntimeTaskStatus::Succeeded,
                    RunStatus::Cancelled => RuntimeTaskStatus::Cancelled,
                    RunStatus::Failed
                    | RunStatus::ApprovalRequired
                    | RunStatus::VerificationFailed => RuntimeTaskStatus::Failed,
                    RunStatus::Blocked { .. } => RuntimeTaskStatus::Blocked,
                }
            };
            let task = Some(started_task.with_status(task_status));
            // Its record and its row end as stopped above, and its task as
            // cancelled; only what the turn reads of it says it may go on.
            if let Some(origin) = stopped_alone
                && status == RunStatus::Cancelled
            {
                status = RunStatus::Success;
                result = ToolResult::completed(
                    &tool_request,
                    person_stop_result(origin).to_string(),
                    false,
                );
            }
            RuntimeSubagentCallOutput {
                tool_request,
                description,
                task,
                status,
                result,
                event_output: (!launch.running).then_some(output),
                event_error,
                cost_tracker,
                child_budget_usage: None,
            }
        }
        Err(error) => {
            let message = error.to_string();
            if let Some(task_id) = registry_task_id.as_deref() {
                let _ = task_registry.fail(task_id, message.clone());
            }
            RuntimeSubagentCallOutput {
                result: ToolResult::failed_before_start(&tool_request, &message, None),
                tool_request,
                description,
                task: Some(started_task.with_status(RuntimeTaskStatus::Failed)),
                status: RunStatus::Failed,
                event_output: None,
                event_error: Some(message),
                cost_tracker: CostTracker::new(config.model.as_deref()),
                child_budget_usage: None,
            }
        }
    }
}

struct ThreadedSyncSurfaceActivity {
    surface_activity: AgentSurfaceActivity,
    permission_identity: ChildPermissionIdentity,
}

fn threaded_sync_surface_activity(
    task_id: &str,
    subagent_id: &str,
    description: &str,
    batch_id: &str,
    batch_size: u32,
    activity_ingress: Option<Arc<dyn RuntimeSubagentActivityIngress>>,
    kept_in_process: bool,
) -> io::Result<ThreadedSyncSurfaceActivity> {
    let Some(activity_ingress) = activity_ingress else {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "threaded synchronous subagent requires actor-owned activity ingress",
        ));
    };
    let task_id = SurfaceTaskId::try_new(task_id.to_string()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "threaded synchronous subagent has an invalid surface task id",
        )
