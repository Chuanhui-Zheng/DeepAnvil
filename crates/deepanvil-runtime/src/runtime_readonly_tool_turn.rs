use std::io;
use std::path::Path;

use deepanvil_core::approval_types::ApprovalDecision;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::RunConfig;
use deepanvil_core::conversation::Conversation;
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::hook_types::HookEvent;
use deepanvil_core::tool_types::{
    ToolOutputTruncation, ToolRequest, ToolResult, ToolServiceUsage, ToolStatus,
};
use deepanvil_mcp::McpRegistry;

use crate::agent_common;
use crate::hooks::{HookContext, HookRunError, HookRunner};
use crate::runtime_permission::TurnPermissionOverlay;
use crate::runtime_surface::RuntimeProviderResponseIngress;
use crate::runtime_tool_call::{
    RuntimeNormalToolInvocation, RuntimeReadonlyToolInvocation, RuntimeToolCallRuntime,
};
use crate::runtime_tool_scheduler::is_network_read;
use crate::session::record_tool_result_for_agent;
use crate::tasks::TaskRegistry;
use crate::thread_store::SessionWriter;
use crate::tool_execution::semantic_commit_failure;
use crate::tool_invocation::{
    apply_pre_tool_outcome_with_external, prepare_tool_invocation_with_external,
};
use crate::tool_turn::{ToolTurnOutcome, record_root_task_output_truncation};

pub(crate) struct RuntimeReadonlyBatchContext<'a, W: io::Write> {
    pub(crate) spill_directory: Option<&'a Path>,
    pub(crate) cwd: &'a Path,
    pub(crate) workspace_read_root: Option<&'a Path>,
    pub(crate) events: &'a mut EventFactory,
    pub(crate) sink: &'a mut EventSink<W>,
    pub(crate) tool_requests: &'a [ToolRequest],
    pub(crate) emit_deltas: bool,
    pub(crate) mcp_registry: &'a McpRegistry,
    pub(crate) hooks: &'a HookRunner,
    pub(crate) cancel: &'a CancelToken,
    pub(crate) output_truncation: ToolOutputTruncation,
    pub(crate) max_parallel: usize,
    pub(crate) provider_response_ingress: Option<&'a dyn RuntimeProviderResponseIngress>,
    pub(crate) network: Option<RuntimeNetworkBatchContext<'a>>,
}

pub(crate) struct RuntimeNetworkBatchContext<'a> {
    pub(crate) config: &'a RunConfig,
    pub(crate) policy: &'a deepanvil_approval::ApprovalPolicy,
    pub(crate) permission_overlay: &'a TurnPermissionOverlay,
    pub(crate) service_usage: &'a mut Vec<(String, ToolServiceUsage)>,
    pub(crate) task_registry: Option<&'a TaskRegistry>,
}

pub(crate) struct RuntimeReadonlyToolTurnContext<'a, W: io::Write> {
    pub(crate) request: RuntimeReadonlyToolTurnRequest<'a>,
    pub(crate) io: RuntimeReadonlyToolTurnIo<'a, W>,
    pub(crate) services: RuntimeReadonlyToolTurnServices<'a>,
}

pub(crate) struct RuntimeReadonlyToolTurnRequest<'a> {
    pub(crate) cwd: &'a Path,
    pub(crate) workspace_read_root: Option<&'a Path>,
    pub(crate) tool_requests: &'a [ToolRequest],
    pub(crate) emit_deltas: bool,
    pub(crate) cancel: &'a CancelToken,
    pub(crate) output_truncation: ToolOutputTruncation,
    pub(crate) max_parallel: usize,
    pub(crate) network: Option<RuntimeNetworkBatchContext<'a>>,
}

pub(crate) struct RuntimeReadonlyToolTurnIo<'a, W: io::Write> {
    pub(crate) events: &'a mut EventFactory,
    pub(crate) sink: &'a mut EventSink<W>,
    pub(crate) conversation: &'a mut Conversation,
    pub(crate) history_writer: Option<&'a mut SessionWriter>,
}

pub(crate) struct RuntimeReadonlyToolTurnServices<'a> {
    pub(crate) mcp_registry: &'a McpRegistry,
    pub(crate) hooks: &'a HookRunner,
    pub(crate) provider_response_ingress: Option<&'a dyn RuntimeProviderResponseIngress>,
    pub(crate) task_registry: Option<&'a TaskRegistry>,
    pub(crate) root_task_id: Option<&'a str>,
}

pub(crate) struct RuntimeReadonlyBatchExecution {
    pub(crate) results: Vec<ToolResult>,
    pub(crate) event_error: Option<io::Error>,
}

fn retain_first_event_error(slot: &mut Option<io::Error>, result: io::Result<()>) {
    if let Err(error) = result
        && slot.is_none()
    {
        *slot = Some(error);
    }
}

pub(crate) fn execute_readonly_batch<W: io::Write>(
    context: RuntimeReadonlyBatchContext<'_, W>,
) -> io::Result<RuntimeReadonlyBatchExecution> {
    let RuntimeReadonlyBatchContext {
        spill_directory,
        cwd,
        workspace_read_root,
        events,
        sink,
        tool_requests,
        emit_deltas,
        mcp_registry,
        hooks,
        cancel,
        output_truncation,
        max_parallel,
        provider_response_ingress,
        mut network,
    } = context;
    let mut early_results: Vec<Option<ToolResult>> = vec![None; tool_requests.len()];
    let mut runnable = Vec::new();
    let mut event_error = None;

    let external_tools = network
        .as_ref()
        .map_or(&[][..], |network| network.config.external_tools.as_slice());
    let event_registry = deepanvil_tools::registry::tool_registry_with_mcp_and_external(
        Some(mcp_registry),
        external_tools,
    );
    for (idx, tool_request) in tool_requests.iter().enumerate() {
        if event_error.is_some() {
            early_results[idx] = Some(ToolResult::cancelled_before_start(
                tool_request,
                "an earlier read-only admission could not be delivered",
            ));
            continue;
        }
        if cancel.is_cancelled() {
            early_results[idx] = Some(ToolResult::cancelled_before_start(
                tool_request,
                "the read-only batch was cancelled before dispatch",
            ));
            continue;
        }
        let invocation = prepare_tool_invocation_with_external(
            tool_request,
            0,
            u32::MAX,
            mcp_registry,
            external_tools,
        );
        if network.is_some()
            && let Err(error) = crate::tool_invocation::validate_tool_invocation_with_external(
                &invocation,
                mcp_registry,
                external_tools,
            )
        {
            if emit_deltas {
                retain_first_event_error(
                    &mut event_error,
                    sink.emit(
                        crate::lifecycle::RuntimeTaskActor::tool_call_requested_event_with_registry_for(
                            events,
                            tool_request,
                            &event_registry,
                        ),
                    ),
                );
            }
            early_results[idx] = Some(error.into_result());
            continue;
        }
        if let Some(network_context) = network.as_ref()
            && let Some(approval) =
                crate::tool_invocation::approval_request_for_invocation(&invocation)
            && agent_common::requires_approval(approval.action)
        {
            let resolution = network_context.policy.resolve_for_tool(
                &approval,
                invocation.effective.name.as_str(),
                approval
                    .target
                    .as_deref()
                    .or(tool_request.target.as_deref()),
            );
            if emit_deltas {
                retain_first_event_error(
                    &mut event_error,
                    sink.emit(events.approval_requested(&approval)),
                );
                retain_first_event_error(
                    &mut event_error,
                    sink.emit(events.approval_resolved(&resolution)),
                );
            }
            if event_error.is_some() {
                early_results[idx] = Some(ToolResult::failed_before_start(
                    tool_request,
                    "tool dispatch stopped because approval events could not be delivered",
                    None,
                ));
                continue;
            }
            if resolution.decision != ApprovalDecision::Allow {
                early_results[idx] = Some(ToolResult::denied(tool_request, resolution.reason));
                if emit_deltas {
                    retain_first_event_error(
                        &mut event_error,
                        sink.emit(
                            crate::lifecycle::RuntimeTaskActor::tool_call_requested_event_with_registry_for(
                                events,
                                tool_request,
                                &event_registry,
                            ),
                        ),
                    );
                }
                continue;
            }
        }
        if emit_deltas {
            retain_first_event_error(
                &mut event_error,
                sink.emit(
                    crate::lifecycle::RuntimeTaskActor::tool_call_requested_event_with_registry_for(
                        events,
                        tool_request,
                        &event_registry,
                    ),
                ),
            );
        }
        if event_error.is_some() {
            early_results[idx] = Some(ToolResult::failed_before_start(
                tool_request,
                "tool dispatch stopped because its requested event could not be delivered",
                None,
            ));
            continue;
        }
        match hooks.run_with_cancel_result(
            HookEvent::PreToolUse,
            HookContext {
                cwd: &cwd.display().to_string(),
                session_status: None,
                tool_request: Some(tool_request),
                tool_result: None,
                before_messages: None,
                after_messages: None,
                usage: None,
            },
            cancel,
        ) {
            Ok(outcome) => {
                let changes_approved_target = network.is_some()
                    && is_network_read(tool_request)
                    && outcome
                        .modified_target
                        .as_ref()
                        .is_some_and(|target| invocation.effective.target.as_ref() != Some(target));
                match apply_pre_tool_outcome_with_external(
                    invocation,
                    &outcome,
                    mcp_registry,
                    external_tools,
                ) {
                    Ok(_) if changes_approved_target => {
                        early_results[idx] = Some(ToolResult::failed_before_start(
                            tool_request,
                            "pre-tool hook changed an approval-relevant request after its authority was evaluated",
                            None,
                        ));
                    }
                    Ok(invocation) => runnable.push((idx, invocation.effective)),
                    Err(error) => early_results[idx] = Some(error.into_result()),
                }
            }
            Err(error) => {
                early_results[idx] = Some(match error {
                    HookRunError::Cancelled(_) => ToolResult::cancelled_before_start(
                        tool_request,
                        "the pre-tool hook was cancelled",
                    ),
                    HookRunError::Failed(error) => ToolResult::failed_before_start(
                        tool_request,
                        format!("pre_tool_use hook blocked tool: {error}"),
                        None,
                    ),
                });
            }
        }
    }

    let runnable_results = if runnable.is_empty() {
        Vec::new()
    } else {
        let additional_roots = network.as_ref().map(|network| {
            crate::runtime_permission::tool_working_directories(
                network.config,
                network.permission_overlay,
            )
        });
        RuntimeToolCallRuntime::for_current_execution()?.execute_readonly_batch(
            runnable
                .iter()
                .map(|(_, request)| RuntimeReadonlyToolInvocation {
                    spill_directory: spill_directory.map(Path::to_path_buf),
                    network_read: network.as_ref().filter(|_| is_network_read(request)).map(
                        |network| {
                            Box::new(RuntimeNormalToolInvocation::snapshot(
                                network.config,
                                request,
                                cwd,
                                additional_roots.as_deref().unwrap_or_default(),
                                mcp_registry,
                                external_tools,
                                output_truncation,
                                network.config.tools.shell_timeout_secs,
                                network.task_registry,
                                network.permission_overlay.clone(),
                            ))
                        },
                    ),
                    request: request.clone(),
                    cwd: cwd.to_path_buf(),
                    workspace_read_root: workspace_read_root.map(Path::to_path_buf),
                    mcp_registry: mcp_registry.clone(),
                    output_truncation,
                })
                .collect(),
            max_parallel,
            cancel,
        )
    };

    let mut results = early_results;
    for ((original_idx, _), result) in runnable.into_iter().zip(runnable_results) {
        results[original_idx] = Some(result);
    }
    let results = results
        .into_iter()
        .map(|result| result.expect("each read-only batch item has a result"))
        .collect::<Vec<_>>();

    if let Some(network) = network.as_mut() {
        network.service_usage.extend(
            results
                .iter()
                .filter(|result| !result.service_usage.is_empty())
                .map(|result| (result.id.clone(), result.service_usage)),
        );
    }
    if let Some(ingress) = provider_response_ingress {
        ingress
            .commit_tool_results(&results)
            .map_err(semantic_commit_failure)?;
    }

    for (tool_request, result) in tool_requests.iter().zip(results.iter()) {
        if emit_deltas {
            retain_first_event_error(
                &mut event_error,
                sink.emit(events.tool_call_completed(result)),
            );
            if let Err(error) = hooks.run_with_cancel_result(
                HookEvent::PostToolUse,
                HookContext {
                    cwd: &cwd.display().to_string(),
                    session_status: None,
                    tool_request: Some(tool_request),
                    tool_result: Some(result),
                    before_messages: None,
                    after_messages: None,
                    usage: None,
                },
                cancel,
            ) {
                retain_first_event_error(
                    &mut event_error,
                    match error {
                        HookRunError::Cancelled(_) => Ok(()),
                        HookRunError::Failed(error) => {
                            sink.emit(events.error(&format!("post_tool_use hook failed: {error}")))
                        }
                    },
                );
            }
        }
    }

    Ok(RuntimeReadonlyBatchExecution {
        results,
        event_error,
    })
}

pub(crate) fn should_run_readonly_batch(
    max_read_parallel: usize,
    tool_request: &ToolRequest,
) -> bool {
    !is_goal_control_tool(tool_request)
        && deepanvil_tools::should_run_readonly_batch(max_read_parallel, tool_request)
}

pub(crate) fn collect_readonly_batch(
    max_read_parallel: usize,
    tool_requests: &[ToolRequest],
    start: usize,
) -> usize {
    let end = deepanvil_tools::collect_readonly_batch(max_read_parallel, tool_requests, start);
    tool_requests[start..end]
        .iter()
        .position(is_goal_control_tool)
        .map(|offset| start + offset)
        .unwrap_or(end)
}

fn is_goal_control_tool(request: &ToolRequest) -> bool {
    matches!(
        request.name,
        deepanvil_core::tool_types::ToolName::GetGoal
            | deepanvil_core::tool_types::ToolName::CreateGoal
            | deepanvil_core::tool_types::ToolName::UpdateGoal
    )
}

pub(crate) fn record_readonly_batch_results(
    conversation: &mut Conversation,
    mut history_writer: Option<&mut SessionWriter>,
    results: Vec<ToolResult>,
    emit_deltas: bool,
) -> io::Result<()> {
    let mut record_error = None;
    for result in results {
        if let Err(error) = record_tool_result_for_agent(
            conversation,
            history_writer.as_deref_mut(),
            &result,
            emit_deltas,
        ) && record_error.is_none()
        {
            record_error = Some(error);
        }
    }
    match record_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

pub(crate) fn run_readonly_tool_turn<W: io::Write>(
    context: RuntimeReadonlyToolTurnContext<'_, W>,
) -> io::Result<ToolTurnOutcome> {
    let RuntimeReadonlyToolTurnContext {
        request,
        io,
        services,
    } = context;
    let RuntimeReadonlyToolTurnRequest {
        cwd,
        workspace_read_root,
        tool_requests,
        emit_deltas,
        cancel,
        output_truncation,
        max_parallel,
        network,
    } = request;
    let RuntimeReadonlyToolTurnIo {
        events,
        sink,
        conversation,
        history_writer,
    } = io;
    let RuntimeReadonlyToolTurnServices {
        mcp_registry,
        hooks,
        provider_response_ingress,
        task_registry,
        root_task_id,
    } = services;
    let has_network_reads = network.is_some();
    let execution = execute_readonly_batch(RuntimeReadonlyBatchContext {
        spill_directory: task_registry.and_then(TaskRegistry::spill_directory),
        cwd,
        workspace_read_root,
        events,
        sink,
        tool_requests,
        emit_deltas,
        mcp_registry,
        hooks,
        cancel,
        output_truncation,
        max_parallel,
        provider_response_ingress,
        network,
    })?;
    let cancelled_result = execution
        .results
        .iter()
        .find(|result| result.status == ToolStatus::Cancelled);
    let cancelled_error = cancelled_result.and_then(|result| result.error.clone());
    let turn_cancelled = cancel.is_cancelled() || cancelled_result.is_some();
    let output_truncated = execution.results.iter().any(|result| result.truncated);
    let indeterminate = execution
        .results
        .iter()
        .find(|result| has_network_reads && result.status == ToolStatus::Indeterminate)
        .map(|result| result.error.clone());

    record_readonly_batch_results(conversation, history_writer, execution.results, emit_deltas)?;
    if let Some(task_registry) = task_registry {
        record_root_task_output_truncation(
            task_registry,
            root_task_id,
            output_truncated,
            events,
            sink,
        )?;
    }
    if let Some(error) = execution.event_error {
        return Err(error);
    }
    if turn_cancelled {
        return Ok(ToolTurnOutcome::Return {
            status: RunStatus::Cancelled,
            error: cancelled_error.or_else(|| Some("read-only tool turn cancelled".to_string())),
            terminal: None,
        });
    }
    if let Some(error) = indeterminate {
        return Ok(ToolTurnOutcome::Return {
            status: RunStatus::Failed,
            error,
            terminal: None,
        });
    }
    Ok(ToolTurnOutcome::Continue)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::sync::{Arc, Condvar, Mutex};
    use std::thread;
    use std::time::Duration;

    use deepanvil_core::approval_types::{ActionKind, ApprovalMode};
    use deepanvil_core::config::{
        HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind, RunConfig, ThemeName,
        ToolConfig, WorkflowConfig,
    };
    use deepanvil_core::conversation::Message;
    use deepanvil_core::event_schema::{EventEnvelope, EventType};
    use deepanvil_core::model::ModelSelection;
    use deepanvil_core::subagent_config::SubagentConfig;
    use deepanvil_core::tool_types::{ToolInvocationStarted, ToolName, ToolStatus};
    use deepanvil_mcp::transport::McpTransport;
    use serde_json::{Value, json};

    use crate::model_response::RuntimeModelResponse;
    use crate::runtime_host::{
        GenerationContext, HostedTurnRequest, InterruptOperationResult, OperationOutcome,
        RuntimeHost, RuntimeHostError, ThreadOperationExecutor, ThreadOperationOutcome,
    };
    use crate::thread::RuntimeThread;

    use super::*;

    #[test]
    fn readonly_batch_requested_events_derive_provider_targets() {
        let cwd = tempfile::tempdir().unwrap();
        std::fs::write(cwd.path().join("notes.txt"), "hello").unwrap();
        let requests = [ToolRequest {
            id: "provider-read".to_string(),
            name: ToolName::ReadFile,
            action: ActionKind::Read,
            target: None,
            raw_arguments: Some(r#"{"path":"notes.txt"}"#.to_string()),
        }];
        let mut events = EventFactory::new("readonly-target".to_string());
        let mut bytes = Vec::new();
        let execution = execute_readonly_batch(RuntimeReadonlyBatchContext {
            spill_directory: None,
            cwd: cwd.path(),
            workspace_read_root: None,
            events: &mut events,
            sink: &mut EventSink::new(&mut bytes, OutputFormat::Jsonl),
            tool_requests: &requests,
            emit_deltas: true,
            mcp_registry: &McpRegistry::default(),
            hooks: &HookRunner::default(),
            cancel: &CancelToken::new(),
            output_truncation: ToolOutputTruncation::default(),
            max_parallel: 2,
            network: None,
            provider_response_ingress: None,
        })
        .unwrap();
        assert!(execution.event_error.is_none());
        assert_eq!(
            execution.results[0].status,
            ToolStatus::Completed,
            "{:?}",
            execution.results[0]
        );
        let events = String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        let requested = events
            .iter()
            .find(|event| event["type"] == "tool.call.requested")
            .unwrap();
        assert_eq!(requested["payload"]["action"], "read");
        assert_eq!(requested["payload"]["target"], "notes.txt");
        assert_eq!(
            requested["payload"]["raw_arguments"],
            requests[0].raw_arguments.as_deref().unwrap()
        );
    }

    #[derive(Debug, Default)]
    struct RecordingReadonlyBatchIngress {
        batches: Mutex<Vec<Vec<String>>>,
    }

    impl RuntimeProviderResponseIngress for RecordingReadonlyBatchIngress {
        fn commit_response(&self, _response: &mut RuntimeModelResponse) -> io::Result<()> {
            Ok(())
        }

        fn commit_provider_step(
            &self,
            _identity: &deepanvil_core::thread_item_projection::ModelResponseIdentity,
            _step: &deepanvil_core::provider_types::ProviderStep,
        ) -> io::Result<()> {
            Ok(())
        }

        fn commit_tool_results(&self, results: &[ToolResult]) -> io::Result<()> {
            self.batches
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(results.iter().map(|result| result.id.clone()).collect());
            Ok(())
        }
    }

    #[test]
    fn readonly_execution_commits_all_results_in_one_semantic_batch() {
        let requests = [
            ToolRequest {
                id: "readonly-1".to_string(),
                name: ToolName::ReadFile,
                action: ActionKind::Read,
                target: Some("one.txt".to_string()),
                raw_arguments: Some(r#"{"path":"one.txt"}"#.to_string()),
            },
            ToolRequest {
                id: "readonly-2".to_string(),
                name: ToolName::ReadFile,
                action: ActionKind::Read,
                target: Some("two.txt".to_string()),
                raw_arguments: Some(r#"{"path":"two.txt"}"#.to_string()),
            },
        ];
        let cancel = CancelToken::new();
        cancel.cancel();
        let ingress = RecordingReadonlyBatchIngress::default();
        let mut events = EventFactory::new("readonly-semantic-batch".to_string());
        let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
        let registry = McpRegistry::default();
        let hooks = HookRunner::default();

        let execution = execute_readonly_batch(RuntimeReadonlyBatchContext {
            spill_directory: None,
            cwd: Path::new("."),
            workspace_read_root: None,
