use std::io;
use std::path::Path;
use std::thread;
use std::time::Duration;

use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::RunConfig;
use deepanvil_core::event_schema::EventFactory;
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::tool_types;
use deepanvil_core::workflow_types::{WorkflowDraftActionOutput, WorkflowInput};

use crate::agent_child::ChildAgentExecutor;
use crate::lifecycle::{RuntimeSessionLifecycle, RuntimeTaskKind, RuntimeTaskStatus};
use crate::runtime_surface::{
    DisplayText, NonEmptyText, RuntimeWorkflowFinished, RuntimeWorkflowIngressReceipt,
    RuntimeWorkflowLifecycleIngress, RuntimeWorkflowOutcome, RuntimeWorkflowStarted, SurfaceTaskId,
    SurfaceToolCallId, SurfaceWorkflowRunId, UnixMillis,
};
use crate::tasks::TaskRegistry;
use crate::workflow::runner::SharedEventBuffer;
use crate::workflow::{
    PreparedWorkflowBackgroundLaunch, WorkflowBackgroundLaunch, WorkflowDraftStore,
    WorkflowLaunchRequest, WorkflowLaunchResult, WorkflowRunner,
};

const WORKFLOW_STARTUP_HEALTH_CHECK_POLLS: usize = 2;
const WORKFLOW_STARTUP_HEALTH_CHECK_INTERVAL: Duration = Duration::from_millis(300);
const WORKFLOW_COMPLETION_POLL_INTERVAL: Duration = Duration::from_millis(20);

#[derive(Debug)]
pub(crate) struct BackgroundWorkflowRun {
    pub(crate) task_id: String,
    pub(crate) run_id: String,
    pub(crate) workflow_name: String,
    pub(crate) task: crate::lifecycle::RuntimeTaskLifecycle,
    pub(crate) handle: WorkflowBackgroundLaunch,
    pub(crate) tool_use_id: Option<String>,
    pub(crate) ingress_receipt: Option<RuntimeWorkflowIngressReceipt>,
}

impl BackgroundWorkflowRun {
    pub(crate) fn new(launch: WorkflowBackgroundLaunch, tool_use_id: Option<String>) -> Self {
        let mut lifecycle = RuntimeSessionLifecycle::new(launch.run_id.clone());
        let task = lifecycle.start_task(RuntimeTaskKind::Workflow).clone();
        Self {
            task_id: launch.task_id.clone(),
            run_id: launch.run_id.clone(),
            workflow_name: launch.workflow_name.clone(),
            task,
            handle: launch,
            tool_use_id,
            ingress_receipt: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_with_ingress(
        launch: WorkflowBackgroundLaunch,
        tool_use_id: Option<String>,
        ingress_receipt: Option<RuntimeWorkflowIngressReceipt>,
    ) -> Self {
        let mut workflow = Self::new(launch, tool_use_id);
        workflow.ingress_receipt = ingress_receipt;
        workflow
    }

    pub(crate) fn join_silently(self) {
        let _ = self.handle.join();
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn invalid_workflow_identity(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
pub(crate) fn commit_workflow_started(
    ingress: Option<&dyn RuntimeWorkflowLifecycleIngress>,
    launch: &WorkflowBackgroundLaunch,
    tool_call_id: &str,
    task_registry: &TaskRegistry,
) -> io::Result<Option<RuntimeWorkflowIngressReceipt>> {
    let task = task_registry.get(&launch.task_id).ok_or_else(|| {
        invalid_workflow_identity("workflow task disappeared before typed start commit")
    })?;
    commit_workflow_started_fields(
        ingress,
        &launch.task_id,
        &launch.run_id,
        &launch.workflow_name,
        &launch.phases,
        task.created_at_ms,
        tool_call_id,
    )
}

fn commit_prepared_workflow_started(
    ingress: Option<&dyn RuntimeWorkflowLifecycleIngress>,
    launch: &PreparedWorkflowBackgroundLaunch,
    tool_call_id: &str,
) -> io::Result<Option<RuntimeWorkflowIngressReceipt>> {
    commit_workflow_started_fields(
        ingress,
        &launch.task_id,
        &launch.run_id,
        &launch.workflow_name,
        &launch.phases,
        launch.created_at_ms,
        tool_call_id,
    )
}

fn commit_workflow_started_fields(
    ingress: Option<&dyn RuntimeWorkflowLifecycleIngress>,
    task_id: &str,
    run_id: &str,
    workflow_name: &str,
    phases: &[String],
    created_at_ms: i64,
    tool_call_id: &str,
) -> io::Result<Option<RuntimeWorkflowIngressReceipt>> {
    let Some(ingress) = ingress else {
        return Ok(None);
    };
    let started = RuntimeWorkflowStarted {
        task_id: SurfaceTaskId::try_new(task_id.to_string())
            .map_err(|_| invalid_workflow_identity("workflow task id is empty"))?,
        workflow_run_id: SurfaceWorkflowRunId::try_new(run_id.to_string())
            .map_err(|_| invalid_workflow_identity("workflow run id is empty"))?,
        tool_call_id: SurfaceToolCallId::try_new(tool_call_id.to_string())
            .map_err(|_| invalid_workflow_identity("workflow tool call id is empty"))?,
        name: NonEmptyText::try_new(workflow_name.to_string())
            .map_err(|_| invalid_workflow_identity("workflow name is empty"))?,
        phases: phases
            .iter()
            .cloned()
            .map(|phase| {
                NonEmptyText::try_new(phase)
                    .map_err(|_| invalid_workflow_identity("workflow phase name is empty"))
            })
            .collect::<io::Result<Vec<_>>>()?,
        created_at: UnixMillis::new(created_at_ms),
    };
    ingress.commit_started(&started).map(Some)
}

fn commit_workflow_finished(
    ingress: Option<&dyn RuntimeWorkflowLifecycleIngress>,
    receipt: Option<RuntimeWorkflowIngressReceipt>,
    outcome: RuntimeWorkflowOutcome,
) -> io::Result<()> {
    match (ingress, receipt) {
        (Some(ingress), Some(receipt)) => ingress.commit_finished(&RuntimeWorkflowFinished {
            receipt,
            outcome,
            completed_at: UnixMillis::new(now_ms()),
        }),
        (None, None) => Ok(()),
        _ => Err(io::Error::other(
            "typed workflow lifecycle ingress lost its start receipt",
        )),
    }
}

fn reject_unwaited_typed_workflow(
    tool_request: &tool_types::ToolRequest,
    wait_for_background_workflows: bool,
    ingress: Option<&dyn RuntimeWorkflowLifecycleIngress>,
) -> Option<tool_types::ToolResult> {
    (ingress.is_some() && !wait_for_background_workflows).then(|| {
        tool_types::ToolResult::failed_before_start(
            tool_request,
            "typed workflow background transfer is unavailable; wait for workflow completion",
            None,
        )
    })
}

enum WorkflowStartupStatus {
    StillRunning(WorkflowBackgroundLaunch),
    Completed(WorkflowLaunchResult),
    Failed { error: String },
}

fn wait_for_workflow_startup(launch: WorkflowBackgroundLaunch) -> WorkflowStartupStatus {
    let mut launch = Some(launch);
    for _ in 0..WORKFLOW_STARTUP_HEALTH_CHECK_POLLS {
        if launch
            .as_ref()
            .is_some_and(WorkflowBackgroundLaunch::is_finished)
        {
            break;
        }
        thread::sleep(WORKFLOW_STARTUP_HEALTH_CHECK_INTERVAL);
    }

    let launch = launch.take().expect("launch present");
    if !launch.is_finished() {
        return WorkflowStartupStatus::StillRunning(launch);
    }

    match launch.join() {
        Ok(Ok(result)) => WorkflowStartupStatus::Completed(result),
        Ok(Err(error)) => WorkflowStartupStatus::Failed {
            error: error.to_string(),
        },
        Err(_) => WorkflowStartupStatus::Failed {
            error: "workflow thread panicked".to_string(),
        },
    }
}

fn emit_workflow_completed<W: io::Write>(
    events: &mut EventFactory,
    sink: &mut EventSink<W>,
    task: &crate::lifecycle::RuntimeTaskLifecycle,
    task_id: &str,
    run_id: &str,
    workflow_name: &str,
    status_line: &str,
) -> io::Result<()> {
    let completed_task = task.with_status(RuntimeTaskStatus::Succeeded);
    let completed_event =
        completed_task.attach_to_event(events.workflow_completed(task_id, run_id, workflow_name));
    sink.emit(completed_event)?;
    let result_event = completed_task.attach_to_event(events.workflow_result_available(
        task_id,
        run_id,
        workflow_name,
        None,
        "completed",
        status_line,
    ));
    sink.emit(result_event)
}

fn emit_workflow_failed<W: io::Write>(
    events: &mut EventFactory,
    sink: &mut EventSink<W>,
    task: &crate::lifecycle::RuntimeTaskLifecycle,
    task_id: &str,
    run_id: &str,
    workflow_name: &str,
    error: &str,
) -> io::Result<()> {
    let failed_task = task.with_status(RuntimeTaskStatus::Failed);
    let event = failed_task.attach_to_event(events.workflow_failed(
        task_id,
        run_id,
        workflow_name,
        None,
        error,
    ));
    sink.emit(event)
}

fn completed_workflow_result(
    tool_request: &tool_types::ToolRequest,
    result: WorkflowLaunchResult,
) -> io::Result<tool_types::ToolResult> {
    let output = serde_json::to_string(&result.output)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(tool_types::ToolResult::completed(
        tool_request,
        output,
        false,
    ))
}

pub(crate) fn execute_workflow_tool(
    config: &RunConfig,
    cwd: &Path,
    events: &mut EventFactory,
    sink: &mut EventSink<impl io::Write>,
    tool_request: &tool_types::ToolRequest,
    emit_deltas: bool,
    task_registry: &TaskRegistry,
    background_workflows: &mut Vec<BackgroundWorkflowRun>,
    child_executor: ChildAgentExecutor<SharedEventBuffer>,
    wait_for_background_workflows: bool,
    workflow_ingress: Option<&dyn RuntimeWorkflowLifecycleIngress>,
    parent_budget: Option<crate::child_budget_ledger::ChildBudgetReservation>,
) -> io::Result<tool_types::ToolResult> {
    if !config.workflows.enabled {
        return Ok(tool_types::ToolResult::failed(
            tool_request,
            "workflows are disabled",
            None,
        ));
    }
    if let Some(result) = reject_unwaited_typed_workflow(
        tool_request,
        wait_for_background_workflows,
        workflow_ingress,
    ) {
        return Ok(result);
    }

    let input = parse_workflow_input(tool_request)?;
    let runner = WorkflowRunner::for_session(config.clone(), task_registry.clone(), cwd)?
        .with_child_executor(child_executor)
        .with_parent_budget(parent_budget);
    let prepared = runner.prepare_model_background(WorkflowLaunchRequest::from(input))?;
    let task_id = prepared.task_id.clone();
    let run_id = prepared.run_id.clone();
    let workflow_name = prepared.workflow_name.clone();
    let mut workflow_lifecycle = RuntimeSessionLifecycle::new(run_id.clone());
    let workflow_task = workflow_lifecycle
        .start_task(RuntimeTaskKind::Workflow)
        .clone();
    let ingress_receipt =
        commit_prepared_workflow_started(workflow_ingress, &prepared, &tool_request.id)?;
    let runner = runner
        .with_progress_ingress(workflow_ingress.and_then(|ingress| ingress.progress_ingress()));
    let launch = match runner.activate_background(prepared.clone()) {
        Ok(launch) => launch,
        Err(error) => {
            runner.abort_prepared_background(prepared, error.to_string());
            commit_workflow_finished(
                workflow_ingress,
                ingress_receipt,
                RuntimeWorkflowOutcome::Failed {
                    error: DisplayText::new(error.to_string()),
                },
            )?;
            return Err(error);
        }
    };
    if emit_deltas {
        let event = workflow_task.attach_to_event(events.workflow_started(
            &launch.task_id,
            &launch.run_id,
            &launch.workflow_name,
            &launch.phases,
        ));
        sink.emit(event)?;
    }

    match wait_for_workflow_startup(launch) {
        WorkflowStartupStatus::StillRunning(launch) => {
            let output = serde_json::to_string(&launch.output)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            background_workflows.push(BackgroundWorkflowRun {
                task_id: launch.task_id.clone(),
                run_id: launch.run_id.clone(),
                workflow_name: launch.workflow_name.clone(),
                task: workflow_task,
                handle: launch,
                tool_use_id: Some(tool_request.id.clone()),
                ingress_receipt,
            });
            Ok(tool_types::ToolResult::completed(
                tool_request,
                output,
                false,
            ))
        }
        WorkflowStartupStatus::Completed(result) => {
            commit_workflow_finished(
                workflow_ingress,
                ingress_receipt,
                RuntimeWorkflowOutcome::Completed {
                    status_line: DisplayText::new(result.status_line.clone()),
                },
            )?;
            if emit_deltas {
                emit_workflow_completed(
                    events,
                    sink,
                    &workflow_task,
                    &task_id,
                    &run_id,
                    &workflow_name,
                    &result.status_line,
                )?;
            }
            let mut result = completed_workflow_result(tool_request, result)?;
            mark_what_the_agents_read(task_registry, &task_id, &mut result);
            Ok(result)
        }
        WorkflowStartupStatus::Failed { error } => {
            commit_workflow_finished(
                workflow_ingress,
                ingress_receipt,
                RuntimeWorkflowOutcome::Failed {
                    error: DisplayText::new(error.clone()),
                },
            )?;
            if emit_deltas {
                emit_workflow_failed(
                    events,
                    sink,
                    &workflow_task,
                    &task_id,
                    &run_id,
                    &workflow_name,
                    &error,
                )?;
            }
            let mut result = tool_types::ToolResult::failed(tool_request, error, None);
            mark_what_the_agents_read(task_registry, &task_id, &mut result);
            Ok(result)
        }
    }
}

/// A finished workflow's result is marked as external when one of its
/// agents, or a task below one, read content from outside the workspace: the
/// result and its errors can quote what an agent read.
fn mark_what_the_agents_read(
    task_registry: &TaskRegistry,
    task_id: &str,
    result: &mut tool_types::ToolResult,
) {
    crate::runtime_subagent_call::mark_what_the_child_read(task_registry, task_id, result);
}

pub(crate) fn execute_workflow_draft_action_tool(
    config: &RunConfig,
    cwd: &Path,
    events: &mut EventFactory,
    sink: &mut EventSink<impl io::Write>,
    tool_request: &tool_types::ToolRequest,
    emit_deltas: bool,
    task_registry: &TaskRegistry,
    background_workflows: &mut Vec<BackgroundWorkflowRun>,
    child_executor: ChildAgentExecutor<SharedEventBuffer>,
    wait_for_background_workflows: bool,
    workflow_ingress: Option<&dyn RuntimeWorkflowLifecycleIngress>,
    parent_budget: Option<crate::child_budget_ledger::ChildBudgetReservation>,
) -> io::Result<tool_types::ToolResult> {
    if !config.workflows.enabled {
        return Ok(tool_types::ToolResult::failed(
            tool_request,
            "workflows are disabled",
            None,
        ));
    }

    let input = parse_workflow_draft_action_input(tool_request)?;
    crate::workflow::draft::validate_draft_id(&input.draft_id)?;
    if input.action == "run"
        && let Some(result) = reject_unwaited_typed_workflow(
            tool_request,
            wait_for_background_workflows,
            workflow_ingress,
        )
    {
        return Ok(result);
    }
    let workspace = match &config.tools.workspace_read_root {
        Some(root) => root.clone(),
        None => cwd.canonicalize()?,
    };
    if input.action == "run" {
        deepanvil_tools::open_workspace_root(&workspace)?;
    }
    let session_dir = task_registry.workflow_session_dir(&workspace)?;
    let session = task_registry.open_workflow_session(&workspace)?;
    let draft_store = WorkflowDraftStore::in_session(session_dir.join("workflow-drafts"), session);
    let draft = draft_store.load(&input.draft_id)?;

    let mut finished_workflow = None;
    let output = match input.action.as_str() {
        "run" => {
            let runner =
                WorkflowRunner::for_session(config.clone(), task_registry.clone(), &workspace)?
                    .with_child_executor(child_executor)
                    .with_parent_budget(parent_budget);
            let prepared =
                runner.prepare_model_background(WorkflowLaunchRequest::from(WorkflowInput {
                    draft_id: Some(input.draft_id.clone()),
                    args: input.args.clone(),
                    token_budget: input.token_budget,
                    ..Default::default()
                }))?;
            let task_id = prepared.task_id.clone();
            let run_id = prepared.run_id.clone();
            let workflow_name = prepared.workflow_name.clone();
            let mut workflow_lifecycle = RuntimeSessionLifecycle::new(run_id.clone());
            let workflow_task = workflow_lifecycle
                .start_task(RuntimeTaskKind::Workflow)
                .clone();
            let ingress_receipt =
                commit_prepared_workflow_started(workflow_ingress, &prepared, &tool_request.id)?;
            let runner = runner.with_progress_ingress(
                workflow_ingress.and_then(|ingress| ingress.progress_ingress()),
            );
            let launch = match runner.activate_background(prepared.clone()) {
                Ok(launch) => launch,
                Err(error) => {
                    runner.abort_prepared_background(prepared, error.to_string());
                    commit_workflow_finished(
                        workflow_ingress,
                        ingress_receipt,
                        RuntimeWorkflowOutcome::Failed {
                            error: DisplayText::new(error.to_string()),
                        },
                    )?;
                    return Err(error);
                }
            };
            if emit_deltas {
                let event = workflow_task.attach_to_event(events.workflow_started(
                    &launch.task_id,
                    &launch.run_id,
                    &launch.workflow_name,
                    &launch.phases,
                ));
                sink.emit(event)?;
            }
            match wait_for_workflow_startup(launch) {
                WorkflowStartupStatus::StillRunning(launch) => {
                    let action_output = WorkflowDraftActionOutput {
                        status: "async_launched".to_string(),
                        action: "run".to_string(),
                        draft_id: input.draft_id.clone(),
                        workflow_name: launch.workflow_name.clone(),
                        saved_path: None,
                        task_id: Some(launch.task_id.clone()),
                        run_id: Some(launch.run_id.clone()),
                        script_path: launch.output.script_path.clone(),
                    };
                    background_workflows.push(BackgroundWorkflowRun {
                        task_id: launch.task_id.clone(),
                        run_id: launch.run_id.clone(),
                        workflow_name: launch.workflow_name.clone(),
                        task: workflow_task,
                        handle: launch,
                        tool_use_id: Some(tool_request.id.clone()),
                        ingress_receipt,
                    });
                    action_output
                }
                WorkflowStartupStatus::Completed(result) => {
                    commit_workflow_finished(
                        workflow_ingress,
                        ingress_receipt,
                        RuntimeWorkflowOutcome::Completed {
                            status_line: DisplayText::new(result.status_line.clone()),
                        },
                    )?;
                    if emit_deltas {
                        emit_workflow_completed(
                            events,
                            sink,
                            &workflow_task,
                            &task_id,
                            &run_id,
                            &workflow_name,
                            &result.status_line,
                        )?;
                    }
                    finished_workflow = Some(task_id.clone());
                    WorkflowDraftActionOutput {
                        status: "completed".to_string(),
                        action: "run".to_string(),
                        draft_id: input.draft_id.clone(),
                        workflow_name: result
                            .output
                            .workflow_name
                            .clone()
                            .unwrap_or_else(|| workflow_name.clone()),
                        saved_path: None,
                        task_id: Some(result.task_id),
                        run_id: result.output.run_id,
                        script_path: result
                            .output
                            .script_path
                            .or_else(|| Some(draft.script_path.clone())),
                    }
                }
                WorkflowStartupStatus::Failed { error } => {
                    commit_workflow_finished(
                        workflow_ingress,
                        ingress_receipt,
                        RuntimeWorkflowOutcome::Failed {
                            error: DisplayText::new(error.clone()),
                        },
                    )?;
                    if emit_deltas {
                        emit_workflow_failed(
                            events,
                            sink,
                            &workflow_task,
                            &task_id,
                            &run_id,
                            &workflow_name,
                            &error,
                        )?;
                    }
                    let mut result = tool_types::ToolResult::failed(tool_request, error, None);
                    mark_what_the_agents_read(task_registry, &task_id, &mut result);
                    return Ok(result);
                }
            }
        }
        "edit" => {
            let script = input.script.as_deref().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "workflow draft action edit requires script",
                )
            })?;
            let edited = draft_store.edit_script(
                &input.draft_id,
                script,
                config.workflows.max_concurrent_agents,
            )?;
            WorkflowDraftActionOutput {
                status: "edited".to_string(),
                action: "edit".to_string(),
                draft_id: input.draft_id.clone(),
                workflow_name: edited.name,
                saved_path: None,
                task_id: None,
                run_id: None,
                script_path: Some(edited.script_path),
            }
        }
        "save" => {
            let workflow_dir = match input.scope.as_deref().unwrap_or("project") {
                "project" => deepanvil_core::project_dirs::project_state_dir(cwd).join("workflows"),
                "user" => deepanvil_core::home::deepanvil_home()
                    .unwrap_or_else(|| deepanvil_core::project_dirs::project_state_dir(cwd))
                    .join("workflows"),
                other => {
                    return Ok(tool_types::ToolResult::invalid_input(
                        tool_request,
                        format!("unsupported workflow draft save scope: {other}"),
                    ));
                }
            };
            let saved_path = draft_store.save_reusable(
                &input.draft_id,
                &workflow_dir,
                input.save_as.as_deref(),
            )?;
            WorkflowDraftActionOutput {
                status: "saved".to_string(),
                action: "save".to_string(),
                draft_id: input.draft_id.clone(),
                workflow_name: draft.name,
                saved_path: Some(saved_path.display().to_string()),
                task_id: None,
                run_id: None,
                script_path: Some(draft.script_path),
            }
        }
        "cancel" => {
            draft_store.cancel(&input.draft_id)?;
            WorkflowDraftActionOutput {
                status: "cancelled".to_string(),
                action: "cancel".to_string(),
                draft_id: input.draft_id,
                workflow_name: draft.name,
                saved_path: None,
                task_id: None,
                run_id: None,
                script_path: None,
            }
        }
        other => {
            return Ok(tool_types::ToolResult::invalid_input(
                tool_request,
                format!("unsupported workflow draft action: {other}"),
            ));
        }
    };

    let output = serde_json::to_string(&output)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let mut result = tool_types::ToolResult::completed(tool_request, output, false);
    if let Some(task_id) = finished_workflow {
        mark_what_the_agents_read(task_registry, &task_id, &mut result);
    }
    Ok(result)
}

pub(crate) fn observe_background_workflows(
    wait: bool,
    events: &mut EventFactory,
    sink: &mut EventSink<impl io::Write>,
    background_workflows: &mut Vec<BackgroundWorkflowRun>,
    task_registry: &TaskRegistry,
    cancel: &CancelToken,
    workflow_ingress: Option<&dyn RuntimeWorkflowLifecycleIngress>,
) -> io::Result<()> {
    if !wait {
        for workflow in background_workflows.drain(..) {
            workflow.join_silently();
        }
        return Ok(());
    }

    for workflow in background_workflows.drain(..) {
        let BackgroundWorkflowRun {
            task_id,
            run_id,
            workflow_name,
            task,
            handle,
            tool_use_id: _,
            ingress_receipt,
        } = workflow;
        let mut stop_requested = false;
        let mut stop_request_error = None;
        while !handle.is_finished() {
            if cancel.is_cancelled() && !stop_requested {
                stop_requested = true;
                if let Err(error) = task_registry.request_stop(&task_id) {
                    stop_request_error = Some(io::Error::other(error));
                }
            }
            thread::sleep(WORKFLOW_COMPLETION_POLL_INTERVAL);
        }
        let completion = (|| -> io::Result<()> {
            match handle.join() {
                Ok(Ok(result)) => {
                    let outcome = if stop_requested || cancel.is_cancelled() {
                        RuntimeWorkflowOutcome::Cancelled {
                            reason: DisplayText::new("Workflow cancelled"),
                        }
                    } else {
                        RuntimeWorkflowOutcome::Completed {
                            status_line: DisplayText::new(result.status_line.clone()),
                        }
                    };
                    commit_workflow_finished(workflow_ingress, ingress_receipt, outcome)?;
                    emit_workflow_completed(
                        events,
                        sink,
                        &task,
                        &task_id,
                        &run_id,
                        &workflow_name,
                        &result.status_line,
                    )?;
                }
                Ok(Err(error)) => {
                    let outcome = if stop_requested || cancel.is_cancelled() {
                        RuntimeWorkflowOutcome::Cancelled {
