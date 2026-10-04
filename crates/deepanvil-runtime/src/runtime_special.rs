use std::io;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::event_schema::EventFactory;
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::task_types::{BackgroundTaskSummary, TaskStatus, TaskType};
use deepanvil_core::tool_types::{ToolCapability, ToolName, ToolRequest, ToolResult};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::extension::RuntimeExtensionStores;
use crate::goal_actor::{GoalRuntimeHandle, GoalTurnContext};
use crate::goal_store::CreateGoalInput;
use crate::lifecycle::{
    AllowRequestedPermissions, RuntimePermissionRequest, RuntimePermissionRequestHandler,
    RuntimeToolActorContext, RuntimeWorkflowIpc,
};
use crate::protocol::{PermissionGrantScope, PermissionResponseDecision, RequestPermissionProfile};
use crate::runtime_permission::{RuntimePermissionPolicy, RuntimePermissionPromptDecision};
use crate::runtime_state::RuntimeTurnReducer;
use crate::tasks::TaskRegistry;
use crate::workflow::WorkflowDraftStore;

fn goal_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or_default()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RuntimePermissionRequestArgs {
    #[serde(default)]
    reason: Option<String>,
    permissions: RequestPermissionProfile,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeInteractionToolDispatch {
    Permission,
    UserInput,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeSpecialToolDispatch {
    Computer,
    Alarm,
    Schedule,
    ScheduleRunState,
    ReportBlocker,
    GetGoal,
    CreateGoal,
    UpdateGoal,
    WorkflowDraft,
    WorkflowDraftAction,
    Workflow,
    RunScript,
    Subagent,
    TaskList,
    TaskStop,
    SubagentMessage,
    Interaction(RuntimeInteractionToolDispatch),
    WorkflowIpc,
    Normal,
}

pub(crate) enum RuntimeGoalToolOutcome {
    Continue(ToolResult),
    StopTurn(ToolResult),
}

pub(crate) struct RuntimeGoalToolRequest<'a, W: io::Write> {
    pub(crate) persistent_session_id: Option<&'a str>,
    pub(crate) goal_runtime: Option<GoalRuntimeHandle>,
    pub(crate) goal_turn: Option<GoalTurnContext>,
    pub(crate) events: &'a mut EventFactory,
    pub(crate) sink: &'a mut EventSink<W>,
    pub(crate) event_error: &'a mut Option<io::Error>,
}

#[derive(Clone, Copy, Debug)]
pub struct RuntimeWorkflowDraftRequest<'a> {
    pub workflows_enabled: bool,
    pub cwd: &'a Path,
    pub session_id: &'a str,
    pub max_concurrent_agents: usize,
}

impl RuntimeToolActorContext {
    pub fn classify_dispatch(
        &self,
        request: &ToolRequest,
        goal_mode: bool,
    ) -> RuntimeSpecialToolDispatch {
        if let Some(capabilities) = deepanvil_tools::canonical_capabilities(request) {
            if capabilities.contains(ToolCapability::PermissionRequest) {
                return RuntimeSpecialToolDispatch::Interaction(
                    RuntimeInteractionToolDispatch::Permission,
                );
            }
            if capabilities.contains(ToolCapability::UserInputRequest) {
                return RuntimeSpecialToolDispatch::Interaction(
                    RuntimeInteractionToolDispatch::UserInput,
                );
            }
        }
        match request.name {
            ToolName::Computer => RuntimeSpecialToolDispatch::Computer,
            ToolName::Alarm => RuntimeSpecialToolDispatch::Alarm,
            ToolName::Schedule => RuntimeSpecialToolDispatch::Schedule,
            ToolName::ScheduleNotesWrite | ToolName::ScheduleNothingToReport => {
                RuntimeSpecialToolDispatch::ScheduleRunState
            }
            ToolName::ReportBlocker => RuntimeSpecialToolDispatch::ReportBlocker,
            ToolName::GetGoal if goal_mode => RuntimeSpecialToolDispatch::GetGoal,
            ToolName::CreateGoal if goal_mode => RuntimeSpecialToolDispatch::CreateGoal,
            ToolName::UpdateGoal if goal_mode => RuntimeSpecialToolDispatch::UpdateGoal,
            ToolName::WorkflowDraft => RuntimeSpecialToolDispatch::WorkflowDraft,
            ToolName::WorkflowDraftAction => RuntimeSpecialToolDispatch::WorkflowDraftAction,
            ToolName::Workflow => RuntimeSpecialToolDispatch::Workflow,
            ToolName::RunScript => RuntimeSpecialToolDispatch::RunScript,
            ToolName::Subagent => RuntimeSpecialToolDispatch::Subagent,
            ToolName::TaskList => RuntimeSpecialToolDispatch::TaskList,
            ToolName::TaskStop => RuntimeSpecialToolDispatch::TaskStop,
            ToolName::SubagentMessage => RuntimeSpecialToolDispatch::SubagentMessage,
            ToolName::WorkflowSendMessage
            | ToolName::WorkflowReadMessages
            | ToolName::WorkflowClearMessages
            | ToolName::WorkflowCreateTaskList
            | ToolName::WorkflowClaimTask
            | ToolName::WorkflowCompleteTask
            | ToolName::WorkflowListTasks => RuntimeSpecialToolDispatch::WorkflowIpc,
            _ => RuntimeSpecialToolDispatch::Normal,
        }
    }

    pub(crate) fn execute_goal_tool<W: io::Write>(
        &mut self,
        request: &ToolRequest,
        context: RuntimeGoalToolRequest<'_, W>,
    ) -> RuntimeGoalToolOutcome {
        let Some(session_id) = context.persistent_session_id else {
            return RuntimeGoalToolOutcome::StopTurn(ToolResult::failed(
                request,
                "goal tools require a persistent session owned by the live runtime",
                None,
            ));
        };
        let Some(goal_runtime) = context.goal_runtime else {
            return RuntimeGoalToolOutcome::StopTurn(ToolResult::failed(
                request,
                "goal tools require a runtime-owned goal actor",
                None,
            ));
        };
        let result = match request.name {
            ToolName::GetGoal => match deepanvil_tools::update_goal::parse_get_args(request) {
                Ok(()) => goal_runtime
                    .project_thread_goal(session_id)
                    .map(|goal| deepanvil_tools::update_goal::completed_result(request, goal.as_ref())),
                Err(error) => Ok(ToolResult::failed(request, error, None)),
            },
            ToolName::CreateGoal => {
                let args = match deepanvil_tools::update_goal::parse_create_args(request) {
                    Ok(args) => args,
                    Err(error) => {
                        return RuntimeGoalToolOutcome::Continue(ToolResult::failed(
                            request, error, None,
                        ));
                    }
                };
                match goal_runtime.read(session_id) {
                    Ok(Some(goal)) if goal.state.should_continue() => Ok(ToolResult::failed(
                        request,
                        "cannot create a goal because an active goal already exists",
                        None,
                    )),
                    Ok(Some(_)) => Ok(ToolResult::failed(
                        request,
                        "cannot create a goal until the existing goal is cleared",
                        None,
                    )),
                    Ok(None) => goal_runtime
                        .create(CreateGoalInput {
                            session_id: session_id.to_string(),
                            objective: args.objective,
                            token_budget: args.token_budget,
                            now: goal_now(),
                        })
                        .and_then(|record| {
                            let event = context.events.goal_created(&record);
                            if let Err(error) = context.sink.emit(event) {
                                *context.event_error = Some(error);
                            }
                            goal_runtime.project_thread_goal(session_id)
                        })
                        .map(|goal| {
                            deepanvil_tools::update_goal::completed_result(request, goal.as_ref())
                        }),
                    Err(error) => Err(error),
                }
            }
            ToolName::UpdateGoal => {
                let intent = match deepanvil_tools::update_goal::parse_update_intent(request) {
                    Ok(intent) => intent,
                    Err(error) => {
                        return RuntimeGoalToolOutcome::Continue(ToolResult::failed(
                            request, error, None,
                        ));
                    }
                };
                let Some(turn) = context.goal_turn.clone() else {
                    return RuntimeGoalToolOutcome::StopTurn(ToolResult::failed(
                        request,
                        "update_goal requires an active runtime outer turn",
                        None,
                    ));
                };
                let requested = context
                    .events
                    .goal_intent_requested(&turn.outer_turn_id, &intent);
                if let Err(error) = context.sink.emit(requested) {
                    *context.event_error = Some(error);
                }
                goal_runtime
                    .submit_intent(&turn.session_id, intent.clone(), goal_now())
                    .map(|ack| {
                        let acknowledged = context.events.goal_intent_acknowledged(
                            &turn.outer_turn_id,
                            &intent,
                            &ack,
                        );
                        if let Err(error) = context.sink.emit(acknowledged) {
                            *context.event_error = Some(error);
                        }
                        deepanvil_tools::update_goal::acknowledgement_result(request, &ack)
                    })
            }
            _ => Ok(ToolResult::failed(
                request,
                "unsupported goal tool operation",
                None,
            )),
        };
        match result {
            Ok(result) => RuntimeGoalToolOutcome::Continue(result),
            Err(error) => RuntimeGoalToolOutcome::StopTurn(ToolResult::failed(
                request,
                format!("failed to access runtime-owned goal state: {error}"),
                None,
            )),
        }
    }

    pub fn execute_request_permissions_tool(&mut self, request: &ToolRequest) -> ToolResult {
        self.execute_request_permissions_tool_with_handler(request, &AllowRequestedPermissions)
    }

    pub fn execute_request_permissions_tool_with_handler(
        &mut self,
        request: &ToolRequest,
        handler: &dyn RuntimePermissionRequestHandler,
    ) -> ToolResult {
        let args = match parse_runtime_permission_request(request) {
            Ok(args) => args,
            Err(error) => return ToolResult::invalid_input(request, error),
        };
        let permission_request = RuntimePermissionRequest {
            id: request.id.clone(),
            reason: args.reason,
            permissions: args.permissions,
            context: crate::runtime_permission::RuntimePermissionContext::foreground(
                crate::surface::SurfacePermissionOrigin::SpecialTool,
            ),
        };
        let reducer = RuntimeTurnReducer::from_extension_stores(RuntimeExtensionStores::new(
            &self.thread_extensions,
            &self.turn_extensions,
        ));
        let response = match reducer.request_permission(
            &mut self.permission_overlay,
            handler,
            permission_request.clone(),
        ) {
            Ok(response) => response,
            Err(error) => return ToolResult::failed(request, error.to_string(), None),
        };
        if response.decision == PermissionResponseDecision::Deny {
            return ToolResult::denied(request, "permission request denied".to_string());
        }
        let write_roots = response
            .permissions
            .file_system
            .as_ref()
            .and_then(|file_system| file_system.write.clone())
            .unwrap_or_default()
            .into_iter()
            .filter(|path| !path.as_os_str().is_empty())
            .collect::<Vec<_>>();
        let read_roots = response
            .permissions
            .file_system
            .as_ref()
            .and_then(|file_system| file_system.read.clone())
            .unwrap_or_default()
            .into_iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>();
        let write_roots_json = write_roots
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>();
        let network_enabled = response
            .permissions
            .network
            .as_ref()
            .and_then(|network| network.enabled);
        let network_domains = response
            .permissions
            .network
            .as_ref()
            .map(|network| network.domains.clone())
            .unwrap_or_default();
        let output = json!({
            "message": "Permissions granted for the current turn",
            "reason": permission_request.reason,
            "granted": {
                "fileSystem": {
                    "read": read_roots,
                    "write": write_roots_json,
                },
                "network": {
                    "enabled": network_enabled,
                    "domains": network_domains,
                },
            },
            "scope": response.scope,
            "persistent": response.scope == PermissionGrantScope::Session,
            "strictAutoReview": response.strict_auto_review,
        })
        .to_string();
        ToolResult::completed(request, output, false)
    }

    pub fn execute_request_permissions_tool_with_policy(
        &mut self,
        request: &ToolRequest,
        approval_mode: ApprovalMode,
        handler: Option<&dyn RuntimePermissionRequestHandler>,
    ) -> ToolResult {
        match RuntimePermissionPolicy::decide_request_permissions_prompt(
            approval_mode,
            handler.is_some(),
        ) {
            RuntimePermissionPromptDecision::AutoAllow => {
                self.execute_request_permissions_tool(request)
            }
            RuntimePermissionPromptDecision::Prompt => self
                .execute_request_permissions_tool_with_handler(
                    request,
                    handler.expect("prompt decision requires a permission handler"),
                ),
            RuntimePermissionPromptDecision::Reject { reason } => {
                ToolResult::denied(request, reason)
            }
        }
    }

    pub fn execute_workflow_ipc_tool(
        &mut self,
        request: &ToolRequest,
        workflow_ipc: Option<&dyn RuntimeWorkflowIpc>,
    ) -> ToolResult {
        let Some(workflow_ipc) = workflow_ipc else {
            return ToolResult::failed(
                request,
                "workflow IPC tools are only available inside workflow child agents",
                None,
            );
        };
        let raw = request.raw_arguments.as_deref().unwrap_or("{}");
        let args: Value = match serde_json::from_str(raw) {
            Ok(value) => value,
            Err(error) => {
                return ToolResult::invalid_input(
                    request,
                    format!("arguments are not valid JSON: {error}"),
                );
            }
        };
        let result = match request.name {
            ToolName::WorkflowSendMessage => {
                let channel = match required_string_arg(request, &args, "channel") {
                    Ok(channel) => channel,
                    Err(result) => return result,
                };
                let message = args.get("message").cloned().unwrap_or(Value::Null);
                let from = args.get("from").and_then(Value::as_str);
                workflow_ipc.send_message(channel, from, message)
            }
            ToolName::WorkflowReadMessages => {
                let channel = match required_string_arg(request, &args, "channel") {
                    Ok(channel) => channel,
                    Err(result) => return result,
                };
                workflow_ipc.read_messages(channel)
            }
            ToolName::WorkflowClearMessages => {
                let channel = match required_string_arg(request, &args, "channel") {
                    Ok(channel) => channel,
                    Err(result) => return result,
                };
                workflow_ipc.clear_messages(channel)
            }
            ToolName::WorkflowCreateTaskList => {
                let name = match required_string_arg(request, &args, "name") {
                    Ok(name) => name,
                    Err(result) => return result,
                };
                let items = match args.get("items").and_then(Value::as_array) {
                    Some(items) => items.clone(),
                    None => {
                        return ToolResult::invalid_input(
                            request,
                            "missing required array field: items",
                        );
                    }
                };
                workflow_ipc.create_task_list(name, items)
            }
            ToolName::WorkflowClaimTask => {
                let name = match required_string_arg(request, &args, "name") {
                    Ok(name) => name,
                    Err(result) => return result,
                };
                let by = args.get("by").and_then(Value::as_str);
                workflow_ipc.claim_task(name, by)
            }
            ToolName::WorkflowCompleteTask => {
                let name = match required_string_arg(request, &args, "name") {
                    Ok(name) => name,
                    Err(result) => return result,
                };
                let task_id = match required_string_arg(request, &args, "task_id") {
                    Ok(task_id) => task_id,
                    Err(result) => return result,
                };
                let result = args.get("result").cloned().unwrap_or(Value::Null);
                let by = args.get("by").and_then(Value::as_str);
                workflow_ipc.complete_task(name, task_id, result, by)
            }
            ToolName::WorkflowListTasks => {
                let name = match required_string_arg(request, &args, "name") {
                    Ok(name) => name,
                    Err(result) => return result,
                };
                workflow_ipc.list_tasks(name)
            }
            _ => unreachable!("workflow IPC tool dispatch guarded by caller"),
        };

        match result {
            Ok(value) => ToolResult::completed(request, value.to_string(), false),
            Err(error) => ToolResult::invalid_input(request, error),
        }
    }
    pub fn execute_task_list_tool(
        &mut self,
        request: &ToolRequest,
        task_registry: &TaskRegistry,
    ) -> ToolResult {
        let listed = task_registry
            .list()
            .into_iter()
            .filter(|task| {
                task.status.is_active() || !crate::tasks::TaskRecord::is_scheduled_run_id(&task.id)
            })
            .collect::<Vec<_>>();
        // Subjects, commands and waiting calls are agents' text: marked when
        // a listed task or one below it read content from outside, or the
        // child agent, workflow agent or scheduled run that made it did. The
        // main conversation records no read, so it never marks this way.
        let read = task_registry.external_read_behind(&listed);
        let tasks = listed
            .into_iter()
            .map(task_summary_json)
            .collect::<Vec<_>>();
        let result = ToolResult::completed(request, json!({ "tasks": tasks }).to_string(), false);
        match read {
            Some(read) => result.with_external(deepanvil_core::external_content::ExternalSource::new(
                request.name.as_str(),
                Some(&format!("via {read}")),
            )),
            None => result,
        }
    }

    /// Queues guidance for a running child agent.
    ///
    /// This takes no execution slot: steering work in flight must stay
    /// possible while the scope is saturated.
    pub fn execute_subagent_message_tool(
        &mut self,
        request: &ToolRequest,
        task_registry: &TaskRegistry,
    ) -> ToolResult {
        let args = match parse_tool_arguments(request) {
            Ok(args) => args,
            Err(error) => return ToolResult::invalid_input(request, error),
        };
        let Some(task_id) = args
            .get("task_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|task_id| !task_id.is_empty())
        else {
            return ToolResult::invalid_input(request, "missing required field: task_id");
        };
        let Some(message) = args
            .get("message")
            .and_then(Value::as_str)
            .filter(|message| !message.trim().is_empty())
        else {
            return ToolResult::invalid_input(request, "missing required field: message");
        };
        let Some(task) = task_registry.get(task_id) else {
            return ToolResult::failed(request, format!("task '{task_id}' not found"), None);
        };
        if task.is_scheduled_run() {
            return ToolResult::failed(request, crate::tasks::SCHEDULED_RUN_REFUSAL, None);
        }
        match task_registry.queue_child_message(task_id, message) {
            Ok(queued) => ToolResult::completed(
                request,
                json!({
                    "task_id": task_id,
                    "message_id": queued.message_id,
                    "status": "queued_for_child",
                    "pending_messages": task_registry.pending_child_message_count(task_id),
                    "note": "the child reads this at its next safe boundary; it keeps its original brief",
                })
                .to_string(),
                false,
            ),
            Err(error) => ToolResult::failed(request, error, None),
        }
    }

    pub fn execute_task_stop_tool(
        &mut self,
        request: &ToolRequest,
        task_registry: &TaskRegistry,
    ) -> ToolResult {
        let args = match parse_tool_arguments(request) {
            Ok(args) => args,
            Err(error) => return ToolResult::invalid_input(request, error),
        };
        let Some(task_id) = args
            .get("task_id")
            .and_then(Value::as_str)
            .or_else(|| args.get("shell_id").and_then(Value::as_str))
            .filter(|task_id| !task_id.trim().is_empty())
        else {
            return ToolResult::invalid_input(request, "missing required field: task_id");
        };
        let Some(record) = task_registry.get(task_id) else {
            return ToolResult::failed(request, format!("task '{task_id}' not found"), None);
        };
        if is_terminal_task_status(record.status) {
            let mut result = ToolResult::failed(
                request,
                format!(
                    "task is already {} and cannot be stopped",
                    task_status_label(record.status)
                ),
                None,
            );
            if record.task_type == TaskType::Shell {
                result.observed_shell_completions.push(record.id);
            }
            return result;
        }
        let stopped_immediately = if record.status == TaskStatus::ApprovalRequired {
            if let Err(error) = task_registry.stop(task_id, "Task stopped".to_string()) {
                return ToolResult::failed(request, error, None);
            }
            true
        } else if let Err(error) = task_registry.request_stop(task_id) {
            return ToolResult::failed(request, error, None);
        } else {
            task_registry
                .get(task_id)
                .is_some_and(|record| record.status == TaskStatus::Stopped)
        };
        let output = json!({
            "message": if stopped_immediately {
                "Task stopped"
            } else {
                "Task stop requested"
            },
            "task_id": record.id,
            "task_type": task_type_label(record.task_type),
            "command": record.command,
        })
        .to_string();
        ToolResult::completed(request, output, false)
    }

    pub fn execute_workflow_draft_tool(
        &mut self,
        request: &ToolRequest,
        draft_request: RuntimeWorkflowDraftRequest<'_>,
    ) -> io::Result<ToolResult> {
        if !draft_request.workflows_enabled {
            return Ok(ToolResult::failed(request, "workflows are disabled", None));
        }
        let session_dir = crate::workflow::session_dir(draft_request.cwd, draft_request.session_id);
        self.execute_workflow_draft_tool_at(
            request,
            draft_request.cwd,
            draft_request.session_id,
            draft_request.max_concurrent_agents,
            &session_dir,
        )
    }

    pub(crate) fn execute_workflow_draft_tool_with_registry(
        &mut self,
        request: &ToolRequest,
        workflows_enabled: bool,
        cwd: &Path,
        task_registry: &TaskRegistry,
        max_concurrent_agents: usize,
    ) -> io::Result<ToolResult> {
        if !workflows_enabled {
            return Ok(ToolResult::failed(request, "workflows are disabled", None));
        }
        let _session = task_registry.ensure_workflow_session(cwd)?;
        let session_dir = task_registry.workflow_session_dir(cwd)?;
        self.execute_workflow_draft_tool_at(
            request,
            cwd,
            task_registry.session_id(),
            max_concurrent_agents,
            &session_dir,
        )
    }

