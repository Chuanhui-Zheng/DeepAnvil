use std::io;
use std::path::Path;
use std::sync::Arc;

use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{HistoryMode, RunConfig};
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::tool_types;
use deepanvil_mcp::{McpElicitationHandler, McpRegistry};
use deepanvil_tools::report_blocker::parse_report_blocker_args;

use crate::agent_child::ChildAgentExecutor;
use crate::alarms::{AlarmError, AlarmStore, resolve_due};
use crate::cost::CostTracker;
use crate::extension::RuntimeExtensionStores;
use crate::goal_actor::{GoalRuntimeHandle, GoalTurnContext};
use crate::hooks::HookRunner;
use crate::instructions::ProjectInstructions;
use crate::lifecycle::{
    RuntimePermissionRequestHandler, RuntimeToolActorContext, RuntimeUserInputHandler,
    RuntimeWorkflowIpc, TurnPermissionOverlay,
};
use crate::memory::MemoryBlock;
use crate::runtime_special::{
    RuntimeGoalToolOutcome, RuntimeGoalToolRequest, RuntimeInteractionToolDispatch,
    RuntimeSpecialToolDispatch,
};
use crate::runtime_state::RuntimeTurnReducer;
use crate::runtime_surface::RuntimeWorkflowLifecycleIngress;
use crate::runtime_tool_call::{
    RuntimeNormalToolInteractions, RuntimeNormalToolInvocation, RuntimeToolCallRuntime,
};
use crate::subagent_execution::execute_subagent_tool_with_activity_ingress;
use crate::tasks::TaskRegistry;
use crate::workflow::ipc::WorkflowIpcContext;
use crate::workflow::runner::SharedEventBuffer;
use crate::workflow_execution::{
    BackgroundWorkflowRun, execute_workflow_draft_action_tool, execute_workflow_tool,
};

pub(crate) struct RuntimeToolInvocationContext<'a, W: io::Write> {
    pub(crate) config: &'a RunConfig,
    pub(crate) cwd: &'a Path,
    pub(crate) events: &'a mut EventFactory,
    pub(crate) sink: &'a mut EventSink<W>,
    /// Who confirms a recurring task, or a memory change in a turn that read
    /// external content, with the call as the model made it.
    pub(crate) schedule_approval: Option<(
        &'a tool_types::ToolRequest,
        &'a (dyn crate::runtime_approval::RuntimeApprovalHandler + Send + Sync),
    )>,
    pub(crate) execution_request: &'a tool_types::ToolRequest,
    pub(crate) parent_conversation: Option<&'a deepanvil_core::conversation::Conversation>,
    pub(crate) prepared_patch: Option<Arc<deepanvil_tools::apply_patch::PreparedPatch>>,
    pub(crate) goal_mode: bool,
    pub(crate) headless: bool,
    pub(crate) subagent_depth: u32,
    pub(crate) instructions: &'a ProjectInstructions,
    pub(crate) memory: &'a MemoryBlock,
    pub(crate) mcp_registry: &'a McpRegistry,
    pub(crate) hooks: &'a HookRunner,
    pub(crate) emit_deltas: bool,
    pub(crate) cost_tracker: &'a mut CostTracker,
    pub(crate) cancel: &'a CancelToken,
    pub(crate) steer_handle: Option<&'a crate::lifecycle::ThreadSteerHandle>,
    pub(crate) task_registry: &'a TaskRegistry,
    pub(crate) background_workflows: &'a mut Vec<BackgroundWorkflowRun>,
    pub(crate) workflow_ipc: Option<&'a WorkflowIpcContext>,
    pub(crate) permission_overlay: &'a mut TurnPermissionOverlay,
    pub(crate) permission_handler: Option<&'a (dyn RuntimePermissionRequestHandler + Send + Sync)>,
    pub(crate) permission_handler_owned:
        Option<Arc<dyn RuntimePermissionRequestHandler + Send + Sync>>,
    pub(crate) user_input_handler: Option<&'a dyn RuntimeUserInputHandler>,
    pub(crate) mcp_elicitation_handler: Option<&'a (dyn McpElicitationHandler + Send + Sync)>,
    pub(crate) extension_stores: Option<RuntimeExtensionStores<'a>>,
    pub(crate) goal_runtime: Option<GoalRuntimeHandle>,
    pub(crate) goal_turn: Option<GoalTurnContext>,
    pub(crate) event_error: &'a mut Option<io::Error>,
    pub(crate) subagent_child_executor: ChildAgentExecutor<io::Sink>,
    pub(crate) workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
    pub(crate) workflow_lifecycle_ingress: Option<&'a dyn RuntimeWorkflowLifecycleIngress>,
    /// Where a tool's output is recorded while the tool runs, when the turn
    /// keeps a record a surface reads.
    pub(crate) tool_output_ingress:
        Option<&'a dyn crate::runtime_surface::RuntimeProviderResponseIngress>,
    pub(crate) wait_for_background_workflows: bool,
    pub(crate) root_task_id: Option<&'a str>,
    pub(crate) task_id: Option<&'a str>,
    /// Lease-derived budget bound for subagent children of this tool call
    /// (parent remaining minus outstanding reservations).
    pub(crate) child_budget: Option<deepanvil_core::budget::BudgetSpec>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeToolTurnDisposition {
    ContinueModel,
    StopTurn,
}

pub(crate) struct RuntimeToolDispatchOutput {
    pub(crate) result: tool_types::ToolResult,
    pub(crate) disposition: RuntimeToolTurnDisposition,
    /// Terminal status for special tools whose outcome the tool result alone
    /// cannot express (for example, `report_blocker`).
    pub(crate) status: Option<RunStatus>,
    /// The subagent child's consumed budget receipt, when this dispatch ran
    /// a child agent that reported one.
    pub(crate) child_budget_usage: Option<deepanvil_core::budget::BudgetUsage>,
}

impl RuntimeToolDispatchOutput {
    fn continue_model(result: tool_types::ToolResult) -> Self {
        Self {
            result,
            disposition: RuntimeToolTurnDisposition::ContinueModel,
            status: None,
            child_budget_usage: None,
        }
    }

    fn stop_turn(result: tool_types::ToolResult) -> Self {
        Self {
            result,
            disposition: RuntimeToolTurnDisposition::StopTurn,
            status: None,
            child_budget_usage: None,
        }
    }
}

pub(crate) struct RuntimeToolRouter<'a> {
    runtime: &'a mut RuntimeToolActorContext,
    tool_calls: RuntimeToolCallRuntime,
    #[cfg(test)]
    alarm_zone: Option<chrono::FixedOffset>,
}

impl<'a> RuntimeToolRouter<'a> {
    pub(crate) fn new(runtime: &'a mut RuntimeToolActorContext) -> Self {
        Self {
            runtime,
            tool_calls: RuntimeToolCallRuntime::for_normal_execution(),
            #[cfg(test)]
            alarm_zone: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_tool_call_runtime(
        runtime: &'a mut RuntimeToolActorContext,
        tool_calls: RuntimeToolCallRuntime,
    ) -> Self {
        Self {
            runtime,
            tool_calls,
            alarm_zone: None,
        }
    }

    #[cfg(test)]
    fn with_alarm_zone(mut self, zone: chrono::FixedOffset) -> Self {
        self.alarm_zone = Some(zone);
        self
    }

    pub(crate) fn dispatch<W: io::Write>(
        &mut self,
        context: RuntimeToolInvocationContext<'_, W>,
    ) -> io::Result<RuntimeToolDispatchOutput> {
        let RuntimeToolInvocationContext {
            config,
            cwd,
            events,
            sink,
            execution_request,
            schedule_approval,
            parent_conversation,
            prepared_patch,
            goal_mode,
            headless,
            subagent_depth,
            instructions,
            memory,
            mcp_registry,
            hooks,
            emit_deltas,
            cost_tracker,
            cancel,
            steer_handle,
            task_registry,
            background_workflows,
            workflow_ipc,
            permission_overlay,
            permission_handler,
            permission_handler_owned,
            user_input_handler,
            mcp_elicitation_handler,
            extension_stores,
            goal_runtime,
            goal_turn,
            event_error,
            subagent_child_executor,
            workflow_child_executor,
            workflow_lifecycle_ingress,
            tool_output_ingress,
            wait_for_background_workflows,
            root_task_id,
            task_id,
            child_budget,
        } = context;

        let main_conversation = config.alarms.interactive
            && subagent_depth == 0
            && task_id.is_none()
            && config.subagents.inherited_tools.is_none()
            && config.subagents.effective_definition.is_none();
        if matches!(
            execution_request.name,
            tool_types::ToolName::MemoryRead | tool_types::ToolName::MemoryWrite
        ) {
            if execution_request.name == tool_types::ToolName::MemoryWrite
                && main_conversation
                && config.agent_memory
                && let Some(refusal) = memory_change_deny_rule(config, execution_request)
            {
                return Ok(RuntimeToolDispatchOutput::continue_model(
                    tool_types::ToolResult::failed(execution_request, refusal, None),
                ));
            }
            let thread = extension_stores
                .map(|stores| stores.thread_store())
                .unwrap_or(&self.runtime.thread_extensions);
            let ask = |change: &crate::memory::agent_tools::Confirmation| {
                confirm_memory_change(config, execution_request, schedule_approval, change)
            };
            let confirm = crate::memory::agent_tools::Confirm {
                reads: parent_conversation
                    .map(deepanvil_core::conversation::Conversation::external_reads)
                    .unwrap_or_default(),
                ask: &ask,
            };
            let result = crate::memory::agent_tools::execute(
                execution_request,
                cwd,
                thread,
                config.agent_memory,
                main_conversation,
                Some(confirm),
            );
            return Ok(RuntimeToolDispatchOutput::continue_model(result));
        }
        if execution_request.name == tool_types::ToolName::HistorySearch {
            let search = crate::history_search::Search {
                cwd,
                current: [events.run_id(), task_registry.session_id()],
                history: !matches!(config.history_mode, HistoryMode::Disabled),
            };
            let result =
                crate::history_search::execute(execution_request, &search, config.agent_memory);
            return Ok(RuntimeToolDispatchOutput::continue_model(result));
        }
        let mut dispatch_child_budget_usage = None;
        let result = match self.runtime.classify_dispatch(execution_request, goal_mode) {
            RuntimeSpecialToolDispatch::Computer => {
                let stores = extension_stores.unwrap_or_else(|| {
                    RuntimeExtensionStores::new(
                        &self.runtime.thread_extensions,
                        &self.runtime.turn_extensions,
                    )
                });
                Ok(crate::computer_use::execute::execute(
                    execution_request,
                    config,
                    subagent_depth,
                    stores,
                    cwd,
                    cancel,
                ))
            }
            RuntimeSpecialToolDispatch::ScheduleRunState => {
                let thread_store = extension_stores
                    .map(|stores| stores.thread_store())
                    .unwrap_or(&self.runtime.thread_extensions);
                // What the run read so far, itself or through an agent below
                // it, is saved with the notes it writes.
                let read = parent_conversation
                    .and_then(deepanvil_core::conversation::Conversation::external_read_to_pass_on)
                    .map(|read| read.label().to_owned())
                    .or_else(|| task_id.and_then(|id| task_registry.external_read_in_tree(id)));
                Ok(execute_scheduled_tool(
                    execution_request,
                    thread_store,
                    read.as_deref(),
                ))
            }
            RuntimeSpecialToolDispatch::Schedule => {
                let thread_store = extension_stores
                    .map(|stores| stores.thread_store())
                    .unwrap_or(&self.runtime.thread_extensions);
                let store = main_conversation
                    .then(|| thread_store.get::<Arc<crate::schedules::ScheduleStore>>())
                    .flatten();
                let Some(store) = store else {
                    return Ok(RuntimeToolDispatchOutput::continue_model(
                        tool_types::ToolResult::failed(
                            execution_request,
                            "Recurring tasks are available only in the main conversation of the terminal UI.",
                            None,
                        ),
                    ));
                };
                let thread = thread_store.get::<crate::runtime_host::ScheduleRunNow>();
                let (original, handler) =
                    schedule_approval.map_or((execution_request, None), |(request, handler)| {
                        (
                            request,
                            Some(handler as &dyn crate::runtime_approval::RuntimeApprovalHandler),
                        )
                    });
                Ok(execute_schedule_tool(
                    execution_request,
                    original,
                    config,
                    &store,
                    &chrono::Local,
                    thread.as_deref(),
                    handler,
                ))
            }
            RuntimeSpecialToolDispatch::Alarm => {
                let thread_store = extension_stores
                    .map(|stores| stores.thread_store())
                    .unwrap_or(&self.runtime.thread_extensions);
                let store = main_conversation
                    .then(|| thread_store.get::<Arc<crate::alarms::AlarmStore>>())
                    .flatten();
                let Some(store) = store else {
                    return Ok(RuntimeToolDispatchOutput::continue_model(
                        tool_types::ToolResult::failed(
                            execution_request,
                            "Alarms are available only in the main conversation of the terminal UI.",
                            None,
                        ),
                    ));
                };
                // A note set after reading text from outside may carry it.
                let read = parent_conversation
                    .and_then(deepanvil_core::conversation::Conversation::external_read_to_pass_on)
                    .map(deepanvil_core::external_content::ExternalSource::label);
                #[cfg(test)]
                if let Some(zone) = self.alarm_zone {
                    return Ok(RuntimeToolDispatchOutput::continue_model(
                        execute_alarm_tool(execution_request, &store, &zone, read),
                    ));
                }
                Ok(execute_alarm_tool(
                    execution_request,
                    &store,
                    &chrono::Local,
                    read,
                ))
            }
            RuntimeSpecialToolDispatch::ReportBlocker => {
                if !headless || goal_mode {
                    return Ok(RuntimeToolDispatchOutput::continue_model(
                        tool_types::ToolResult::failed(
                            execution_request,
                            "report_blocker is only available in headless deepanvil exec runs",
                            None,
                        ),
                    ));
                }
                return Ok(match parse_report_blocker_args(execution_request) {
                    Ok(blocker) => RuntimeToolDispatchOutput {
                        result: tool_types::ToolResult::completed(
                            execution_request,
                            "Blocker declared.".to_string(),
                            false,
                        ),
                        disposition: RuntimeToolTurnDisposition::StopTurn,
                        status: Some(RunStatus::Blocked { blocker }),
                        child_budget_usage: None,
                    },
                    Err(error) => RuntimeToolDispatchOutput::continue_model(
                        tool_types::ToolResult::failed(execution_request, error, None),
                    ),
                });
            }
            RuntimeSpecialToolDispatch::GetGoal
            | RuntimeSpecialToolDispatch::CreateGoal
            | RuntimeSpecialToolDispatch::UpdateGoal => {
                let persistent_session_id = (!matches!(config.history_mode, HistoryMode::Disabled)
                    && task_registry.session_id() == events.run_id())
                .then_some(task_registry.session_id());
                return Ok(
                    match self.runtime.execute_goal_tool(
                        execution_request,
                        RuntimeGoalToolRequest {
                            persistent_session_id,
                            goal_runtime,
                            goal_turn,
                            events,
                            sink,
                            event_error,
                        },
                    ) {
                        RuntimeGoalToolOutcome::Continue(result) => {
                            RuntimeToolDispatchOutput::continue_model(result)
                        }
                        RuntimeGoalToolOutcome::StopTurn(result) => {
                            RuntimeToolDispatchOutput::stop_turn(result)
                        }
                    },
                );
            }
            RuntimeSpecialToolDispatch::WorkflowDraft => {
                self.runtime.execute_workflow_draft_tool_with_registry(
                    execution_request,
                    config.workflows.enabled,
                    config.tools.workspace_read_root.as_deref().unwrap_or(cwd),
                    task_registry,
                    config.workflows.max_concurrent_agents,
                )
            }
            RuntimeSpecialToolDispatch::WorkflowDraftAction => execute_workflow_draft_action_tool(
                config,
                config.tools.workspace_read_root.as_deref().unwrap_or(cwd),
                events,
                sink,
                execution_request,
                emit_deltas,
                task_registry,
                background_workflows,
                workflow_child_executor,
                wait_for_background_workflows,
                workflow_lifecycle_ingress,
                task_registry.take_child_budget(root_task_id, &execution_request.id),
            ),
            RuntimeSpecialToolDispatch::Workflow => execute_workflow_tool(
                config,
                config.tools.workspace_read_root.as_deref().unwrap_or(cwd),
                events,
                sink,
                execution_request,
                emit_deltas,
                task_registry,
                background_workflows,
                workflow_child_executor,
                wait_for_background_workflows,
                workflow_lifecycle_ingress,
                task_registry.take_child_budget(root_task_id, &execution_request.id),
            ),
            RuntimeSpecialToolDispatch::RunScript => Ok(crate::script::execute_run_script_tool(
                crate::script::RunScriptContext {
                    config,
                    cwd,
                    events,
                    sink,
                    request: execution_request,
                    mcp_registry,
                    hooks,
                    cancel,
                    emit_deltas,
                    output_ingress: tool_output_ingress,
                },
            )),
            RuntimeSpecialToolDispatch::Subagent => {
                let (result, child_budget_usage) = execute_subagent_tool_with_activity_ingress(
                    Some(crate::subagent::session_agent_catalog(
                        config,
                        cwd,
                        mcp_registry,
                        extension_stores
                            .map(|stores| stores.thread_store())
                            .unwrap_or(&self.runtime.thread_extensions),
                    )),
                    config,
                    cwd,
                    events,
                    sink,
                    execution_request,
                    subagent_depth,
                    instructions,
                    memory,
                    mcp_registry,
                    hooks,
                    emit_deltas,
                    cost_tracker,
                    cancel,
                    task_registry,
                    root_task_id,
                    workflow_ipc,
                    subagent_child_executor,
                    permission_handler_owned,
                    workflow_lifecycle_ingress
                        .and_then(|ingress| ingress.subagent_activity_ingress()),
                    extension_stores.and_then(|stores| {
                        stores
                            .thread_store()
                            .get::<crate::agent_controller::AgentController>()
                    }),
                    event_error,
                    child_budget.as_ref(),
                    parent_conversation,
                )?;
                dispatch_child_budget_usage = child_budget_usage;
                Ok(result)
            }
            RuntimeSpecialToolDispatch::TaskList => Ok(self
                .runtime
                .execute_task_list_tool(execution_request, task_registry)),
            RuntimeSpecialToolDispatch::SubagentMessage => Ok(self
                .runtime
                .execute_subagent_message_tool(execution_request, task_registry)),
            RuntimeSpecialToolDispatch::TaskStop => {
                let result = self
                    .runtime
                    .execute_task_stop_tool(execution_request, task_registry);
                if result.status == tool_types::ToolStatus::Completed
                    && let Some(task_id) = task_stop_id(execution_request)
                {
                    let thread_store = extension_stores
                        .map(|stores| stores.thread_store())
                        .unwrap_or(&self.runtime.thread_extensions);
                    if let Some(service) =
                        thread_store.get::<crate::terminal_service::TerminalService>()
                        && let Err(error) = service.stop_task(&task_id)
                    {
                        return Ok(RuntimeToolDispatchOutput::continue_model(
                            tool_types::ToolResult::failed_after_start(
                                execution_request,
                                format!("failed to stop terminal task '{task_id}': {error}"),
                                None,
                            ),
                        ));
                    }
                }
                Ok(result)
            }
            RuntimeSpecialToolDispatch::Interaction(interaction) => match interaction {
                RuntimeInteractionToolDispatch::Permission => {
                    let result = self.runtime.execute_request_permissions_tool_with_policy(
                        execution_request,
                        config.approval_mode,
                        permission_handler
                            .map(|handler| handler as &dyn RuntimePermissionRequestHandler),
                    );
                    let extension_stores = extension_stores.unwrap_or_else(|| {
                        RuntimeExtensionStores::new(
                            &self.runtime.thread_extensions,
                            &self.runtime.turn_extensions,
                        )
                    });
                    let reducer = RuntimeTurnReducer::from_extension_stores(extension_stores);
                    reducer.merge_permission_overlay(
                        permission_overlay,
                        self.runtime.permission_overlay(),
                    );
                    Ok(result)
                }
                RuntimeInteractionToolDispatch::UserInput => {
                    // A child, or any turn started without a way to reach a
                    // person: say what to do instead of asking.
                    let Some(user_input_handler) = user_input_handler else {
                        return Ok(RuntimeToolDispatchOutput::continue_model(
                            tool_types::ToolResult::failed(
                                execution_request,
                                deepanvil_tools::registry::ASK_USER_QUESTION_UNANSWERED,
                                None,
                            ),
                        ));
                    };
                    self.runtime
                        .execute_user_input_tool(execution_request, user_input_handler)
                }
            },
            RuntimeSpecialToolDispatch::WorkflowIpc => Ok(self.runtime.execute_workflow_ipc_tool(
                execution_request,
                workflow_ipc.map(|ipc| ipc as &dyn RuntimeWorkflowIpc),
            )),
            RuntimeSpecialToolDispatch::Normal => {
                let additional_roots =
                    crate::runtime_permission::tool_working_directories(config, permission_overlay);
                // `bash` is the single command entry point, so it is the tool
                // that needs the runtime-owned terminal service.
                // Every command tool shares one runtime-owned terminal service:
                // the starter and the tools that observe it must reach the same
                // supervisor.
                let thread_store = extension_stores
                    .map(|stores| stores.thread_store())
                    .unwrap_or(&self.runtime.thread_extensions);
                let terminal_service = matches!(
                    execution_request.name,
                    tool_types::ToolName::Bash
                        | tool_types::ToolName::TaskReadOutput
                        | tool_types::ToolName::TaskSendInput
                        | tool_types::ToolName::TaskWait
                )
                .then(|| {
                    // Taken before `get_or_init`, which holds the store's lock
                    // while it starts the service.
                    let end_sink = thread_store.get::<crate::terminal_service::ShellTaskEndSink>();
                    thread_store.get_or_init(|| {
                        crate::terminal_service::TerminalService::with_end_sink(
                            task_registry.clone(),
                            end_sink.as_deref().cloned(),
                        )
                    })
                });
                // Whether this session already lets git writes run without
                // asking. It lives with the thread, like the terminal service.
                let git_metadata_write_session =
                    (execution_request.name == tool_types::ToolName::Bash).then(|| {
                        thread_store
                            .get_or_init(crate::git_write_command::GitMetadataWriteSession::default)
                    });
                let mut invocation = RuntimeNormalToolInvocation::snapshot(
                    config,
                    execution_request,
                    cwd,
                    &additional_roots,
                    mcp_registry,
                    &config.external_tools,
                    config.tools.output_truncation,
                    config.tools.shell_timeout_secs,
                    Some(task_registry),
                    permission_overlay.clone(),
                )
                .with_terminal_service(terminal_service)
                .with_git_metadata_write_session(git_metadata_write_session)
                .with_owner(root_task_id);
                invocation.prepared_patch = prepared_patch;
                invocation.steer_handle = steer_handle.cloned();
                if config.alarms.scheduled_run
                    && execution_request.name == tool_types::ToolName::Bash
                    && let Some(run) =
                        thread_store.get::<Arc<crate::schedules::run::ScheduledRunContext>>()
                {
                    invocation.on_task_started = Some(Arc::new(move |id| run.note_background(id)));
                }
                if execution_request.name == tool_types::ToolName::TaskWait
                    && task_id.is_none()
                    && subagent_depth == 0
                {
                    invocation.alarms = thread_store
                        .get::<Arc<crate::alarms::AlarmStore>>()
                        .map(|store| Arc::clone(store.as_ref()));
                }
                let output = {
                    // A piece that could not be recorded is dropped: the tool
                    // goes on, and its result is recorded as always.
                    let recorded = std::cell::RefCell::new(RecordedToolOutput::new(
                        tool_output_ingress.map(|ingress| {
                            |piece: &str| {
                                let _ = ingress.commit_tool_output(&execution_request.id, piece);
                            }
                        }),
                    ));
                    let mut output_handler = |chunk: &str| {
                        recorded.borrow_mut().push(chunk);
                        sink.emit(events.tool_output_delta(&execution_request.id, chunk))
                    };
                    let mut output_idle = || recorded.borrow_mut().record_if_due();
                    self.tool_calls.execute_normal(
                        invocation,
                        cancel,
                        RuntimeNormalToolInteractions {
                            output_handler: emit_deltas.then_some(&mut output_handler),
                            output_idle: emit_deltas.then_some(&mut output_idle),
                            permission_handler: permission_handler
                                .map(|handler| handler as &dyn RuntimePermissionRequestHandler),
                            mcp_elicitation_handler: mcp_elicitation_handler
                                .map(|handler| handler as &dyn McpElicitationHandler),
                        },
                    )?
                };
                let extension_stores = extension_stores.unwrap_or_else(|| {
                    RuntimeExtensionStores::new(
                        &self.runtime.thread_extensions,
                        &self.runtime.turn_extensions,
                    )
                });
                RuntimeTurnReducer::from_extension_stores(extension_stores)
                    .merge_permission_delta(permission_overlay, &output.permission_delta);
                if event_error.is_none() {
                    *event_error = output.event_error;
                }
                Ok(output.result)
            }
        }?;
        Ok(RuntimeToolDispatchOutput {
            result,
            disposition: RuntimeToolTurnDisposition::ContinueModel,
            status: None,
            child_budget_usage: dispatch_child_budget_usage,
        })
    }
}

fn execute_scheduled_tool(
    request: &tool_types::ToolRequest,
    thread_store: &crate::extension::ExtensionData,
    read: Option<&str>,
) -> tool_types::ToolResult {
    use crate::schedules::{MAX_NOTES_BYTES, ScheduleError, run::ScheduledRunContext};
    use tool_types::{ToolName, ToolResult};

    let Some(run) = thread_store.get::<std::sync::Arc<ScheduledRunContext>>() else {
        return ToolResult::failed(
            request,
            "This tool is only available inside a run of a recurring task.",
            None,
        );
    };
    if request.name == ToolName::ScheduleNothingToReport {
        run.mark_nothing_to_report();
        return ToolResult::completed(request, "Recorded: this run has nothing to report. End now. What you write after this stays in the run's conversation and is not shown to the person.".into(), false);
    }
    #[derive(serde::Deserialize)]
    struct Notes {
        notes: String,
    }
