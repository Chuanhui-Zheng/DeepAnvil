// Mechanical ThreadActor method boundary; state ownership lives in runtime_actor controllers.
use super::*;

impl ThreadActor {
    pub(super) fn launch_hosted_workflow(
        &mut self,
        request: HostedWorkflowRequest,
    ) -> Result<HostedWorkflowLaunch, RuntimeHostError> {
        self.ensure_background_capacity(1).map_err(|error| {
            RuntimeHostError::WorkflowLaunchFailed {
                message: error.to_string(),
            }
        })?;
        let Some(mut state) = self.state.take() else {
            return Err(RuntimeHostError::ThreadUnavailable);
        };
        let result = self.launch_hosted_workflow_with_state(&mut state, request);
        self.state = Some(state);
        result
    }

    pub(super) fn launch_hosted_workflow_with_state(
        &mut self,
        state: &mut ThreadActorState,
        request: HostedWorkflowRequest,
    ) -> Result<HostedWorkflowLaunch, RuntimeHostError> {
        let HostedWorkflowRequest {
            name,
            args,
            config,
            tool_use_id,
            event_observer,
        } = request;
        let tool_use_id =
            tool_use_id.unwrap_or_else(|| format!("workflow-{}", uuid::Uuid::new_v4()));
        let tool_request = deepanvil_core::tool_types::ToolRequest {
            id: tool_use_id.clone(),
            name: deepanvil_core::tool_types::ToolName::Workflow,
            action: deepanvil_core::approval_types::ActionKind::Agent,
            target: Some(name.clone()),
            raw_arguments: serde_json::to_string(&WorkflowInput {
                name: Some(name.clone()),
                args: args.clone(),
                ..Default::default()
            })
            .ok(),
        };
        observe_runtime_event(
            event_observer.as_deref(),
            crate::lifecycle::RuntimeTaskActor::tool_call_requested_event_for(
                &mut state.events,
                &tool_request,
            ),
        );

        let mut config = config.unwrap_or_else(|| self.config.clone());
        if !config.workflows.enabled {
            let message = "workflows are disabled".to_string();
            let failed =
                deepanvil_core::tool_types::ToolResult::failed(&tool_request, message.clone(), None);
            observe_runtime_event(
                event_observer.as_deref(),
                state.events.tool_call_completed(&failed),
            );
            return Err(RuntimeHostError::WorkflowLaunchFailed { message });
        }
        let cwd = config
            .cwd
            .clone()
            .unwrap_or(std::env::current_dir().map_err(|error| {
                RuntimeHostError::WorkflowLaunchFailed {
                    message: error.to_string(),
                }
            })?);
        crate::command::config::inherit_workspace(&mut config, &self.config, &cwd).map_err(
            |error| RuntimeHostError::WorkflowLaunchFailed {
                message: format!("cannot resolve workspace: {error}"),
            },
        )?;
        let task_registry = state.thread.session().task_registry().clone();
        let runner =
            WorkflowRunner::for_session(config, task_registry.clone(), &cwd).map_err(|error| {
                RuntimeHostError::WorkflowLaunchFailed {
                    message: format!("failed to resolve workflow runtime storage: {error}"),
                }
            })?;
        let launch = match runner.launch_background(WorkflowLaunchRequest::from(WorkflowInput {
            name: Some(name),
            args,
            ..Default::default()
        })) {
            Ok(launch) => launch,
            Err(error) => {
                let message = error.to_string();
                let failed =
                    deepanvil_core::tool_types::ToolResult::failed(&tool_request, message.clone(), None);
                observe_runtime_event(
                    event_observer.as_deref(),
                    state.events.tool_call_completed(&failed),
                );
                return Err(RuntimeHostError::WorkflowLaunchFailed { message });
            }
        };
        let response = HostedWorkflowLaunch {
            task_id: launch.task_id.clone(),
            run_id: launch.run_id.clone(),
            workflow_name: launch.workflow_name.clone(),
            tool_use_id: tool_use_id.clone(),
            output: launch.output.clone(),
        };
        observe_runtime_event(
            event_observer.as_deref(),
            state.events.workflow_started(
                &launch.task_id,
                &launch.run_id,
                &launch.workflow_name,
                &launch.phases,
            ),
        );
        if let Some(task) = task_registry
            .list()
            .into_iter()
            .find(|task| task.id == launch.task_id)
        {
            observe_runtime_event(
                event_observer.as_deref(),
                state.events.task_status_updated(&task),
            );
        }
        if let Ok(output) = serde_json::to_string(&launch.output) {
            let completed =
                deepanvil_core::tool_types::ToolResult::completed(&tool_request, output, false);
            observe_runtime_event(
                event_observer.as_deref(),
                state.events.tool_call_completed(&completed),
            );
        }

        self.spawn_workflow_background_tasks(
            task_registry,
            &state.events,
            event_observer,
            RuntimeBackgroundWorkflows::from_vec(vec![BackgroundWorkflowRun::new(
                launch,
                Some(tool_use_id),
            )]),
        );
        Ok(response)
    }

    pub(super) fn ensure_background_capacity(&self, additional: usize) -> io::Result<()> {
        self.background_controller
            .ensure_capacity(additional)
            .map_err(|error| {
                io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!(
                        "runtime host background task capacity exhausted ({})",
                        error.capacity()
                    ),
                )
            })
    }

    pub(super) fn spawn_workflow_background_tasks(
        &mut self,
        task_registry: TaskRegistry,
        events: &EventFactory,
        observer: Option<Arc<dyn EventObserver>>,
        workflows: RuntimeBackgroundWorkflows,
    ) {
        for workflow in workflows.into_inner() {
            let task_id = workflow.task_id.clone();
            let completion_task_id = task_id.clone();
            let completion_tx = self.background_controller.completion_notifier();
            let cancel = CancelToken::new();
            let worker_cancel = cancel.clone();
            let context = WorkflowBackgroundTaskContext {
                task_registry: task_registry.clone(),
                observer: observer.clone(),
                events: events.fork(),
            };
            let join = tokio::task::spawn_blocking(move || {
                let panic_registry = context.task_registry.clone();
                let panic_observer = context.observer.clone();
                let mut panic_events = context.events.fork();
                let panic_task_id = workflow.task_id.clone();
                let panic_run_id = workflow.run_id.clone();
                let panic_workflow_name = workflow.workflow_name.clone();
                let outcome = catch_unwind(AssertUnwindSafe(|| {
                    run_workflow_background_task(workflow, context, &worker_cancel)
                }));
                if let Err(payload) = outcome {
                    let message = panic_message(payload);
                    let _ = panic_registry.fail(&panic_task_id, message.clone());
                    emit_workflow_task_status(
                        panic_observer.as_deref(),
                        &mut panic_events,
                        &panic_registry,
                        &panic_task_id,
                    );
                    observe_runtime_event(
                        panic_observer.as_deref(),
                        panic_events.workflow_failed(
                            &panic_task_id,
                            &panic_run_id,
                            &panic_workflow_name,
                            None,
                            &message,
                        ),
                    );
                }
                let _ = completion_tx.send(completion_task_id);
            });
            self.background_controller
                .admit_task(
                    task_id,
                    HostBackgroundTask {
                        cancel,
                        join,
                        typed_workflow: None,
                        typed_provider: None,
                    },
                )
                .expect("background capacity was checked before workflow admission");
        }
    }

    pub(super) fn spawn_provider_background_task(
        &mut self,
        active: &ActiveOperation,
        state: &mut ThreadActorState,
        suspension: Box<RuntimeProviderSuspension>,
        typed_provider: Option<TypedProviderBackground>,
    ) -> io::Result<String> {
        let task_id = active
            .main_session_task_id
            .clone()
            .ok_or_else(|| io::Error::other("provider suspension requires a main-session task"))?;
        self.ensure_background_capacity(1)?;

        let task_registry = state.thread.session().task_registry().clone();
        if typed_provider.is_none() {
            task_registry
                .mark_backgrounded(&task_id)
                .map_err(io::Error::other)?;
            emit_task_status_update(
                active.request.event_observer(),
                &mut state.events,
                &task_registry,
                &task_id,
            )?;
        } else {
            let _ = emit_task_status_update(
                active.request.event_observer(),
                &mut state.events,
                &task_registry,
                &task_id,
            );
        }

        let history_writer = state.thread.session_mut().writer_mut().cloned();
        let surface_outcome = typed_provider
            .as_ref()
            .map(|typed| Arc::clone(&typed.outcome));
        let surface_provider_ingress = typed_provider.as_ref().map(|typed| {
            Arc::new(RuntimeSurfaceProviderResponseIngress {
                command_tx: self.handle.command_tx.clone(),
                fence: typed.fence.operation_fence.clone(),
            }) as Arc<dyn surface::RuntimeProviderResponseIngress>
        });
        let context = ProviderBackgroundTaskContext {
            task_registry,
            history_writer,
            observer: active.request.event_observer(),
            events: state.events.fork(),
            model: suspension.model().map(str::to_string),
            task_id: task_id.clone(),
            usage_ledger: self.usage_ledger.clone(),
            response_identity: suspension.identity().clone(),
            cwd: active
                .config
                .cwd
                .clone()
                .unwrap_or(std::env::current_dir()?),
            apply_patch: active.config.tools.apply_patch,
            surface_outcome,
            surface_provider_ingress,
        };
        #[cfg(test)]
        let completion_notify_delay = context
            .task_registry
            .get(&task_id)
            .and_then(|task| {
                task.description.split_whitespace().find_map(|token| {
                    token
                        .strip_prefix("test_provider_completion_notify_delay_ms=")
                        .and_then(|value| value.parse::<u64>().ok())
                })
            })
            .map(Duration::from_millis);
        #[cfg(test)]
        let completion_notification_gate = typed_provider.as_ref().and_then(|typed| {
            held_provider_completion_notifications()
                .lock()
                .unwrap()
                .remove(&typed.fence.operation_fence.operation_id)
        });
        let cancel = CancelToken::new();
        let worker_cancel = cancel.clone();
        let completion_tx = self.background_controller.completion_notifier();
        let completion_task_id = task_id.clone();
        let panic_surface_outcome = typed_provider
            .as_ref()
            .map(|typed| Arc::clone(&typed.outcome));
        let join = tokio::task::spawn_blocking(move || {
            let panic_registry = context.task_registry.clone();
            let panic_task_id = context.task_id.clone();
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                run_provider_background_task(*suspension, context, &worker_cancel)
            }));
            if let Err(payload) = outcome {
                let message = panic_message(payload);
                if let Some(surface_outcome) = panic_surface_outcome {
                    let completed_at_ms = chrono::Utc::now().timestamp_millis();
                    let outcome = TypedProviderBackgroundOutcome {
                        response: None,
                        status: RunStatus::Failed,
                        error: Some(message),
                        usage: None,
                        operation_terminal: None,
                        completed_at_ms,
                    };
                    *surface_outcome
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(outcome.clone());
                    let _ = panic_registry.record_typed_provider_outcome(
                        &panic_task_id,
                        durable_typed_provider_outcome(&outcome),
                    );
                } else {
                    let _ = panic_registry.apply_main_session_terminal_update(
                        &panic_task_id,
                        MainSessionTerminalUpdate::Failed { error: message },
                        None,
                    );
                }
            }
            #[cfg(test)]
            if let Some(delay) = completion_notify_delay {
                std::thread::sleep(delay);
            }
            #[cfg(test)]
            if let Some(gate) = completion_notification_gate {
                let _ = gate.recv();
            }
            let _ = completion_tx.send(completion_task_id);
        });
        self.background_controller
            .admit_task(
                task_id.clone(),
                HostBackgroundTask {
                    cancel,
                    join,
                    typed_workflow: None,
                    typed_provider,
                },
            )
            .map_err(|error| {
                io::Error::other(format!("background task admission failed: {error:?}"))
            })?;
        Ok(task_id)
    }

    pub(super) async fn reap_background_task(&mut self, task_id: &str) {
        if let Some(task) = self.background_controller.begin_completion(task_id) {
            let HostBackgroundTask {
                join,
                typed_workflow,
                typed_provider,
                ..
            } = task;
            let _ = join.await;
            if let Some(typed_workflow) = typed_workflow
                && let Err(error) = self.commit_typed_workflow_completion(typed_workflow, None)
            {
                self.operation_recovery.terminal_blocked = Some(error.to_string());
            }
            if let Some(typed_provider) = typed_provider
                && let Err(error) = self.commit_typed_provider_completion(typed_provider, None)
            {
                self.operation_recovery.terminal_blocked = Some(error.to_string());
            }
        }
    }

    pub(super) fn commit_typed_provider_completion(
        &mut self,
        typed: TypedProviderBackground,
        shutdown_reason: Option<surface::SurfaceShutdownReason>,
    ) -> Result<(), RuntimeHostError> {
        let operation_id = typed.fence.operation_fence.operation_id.clone();
        let mut pending = match self
            .prepare_typed_provider_completion(typed.clone(), shutdown_reason.clone())
        {
            Ok(pending) => pending,
            Err(error) => {
                eprintln!(
                    "deepanvil: typed provider completion preparation deferred for {operation_id:?}: {error}"
                );
                self.background_controller.retain_provider_preparation(
                    operation_id,
                    PendingTypedProviderPreparation {
                        typed,
                        shutdown_reason,
                        retry_at: tokio::time::Instant::now()
                            + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL,
                    },
                );
                return Err(error);
            }
        };
        let operation_id = pending.operation_id.clone();
        match self.settle_typed_provider_completion(&mut pending) {
            Ok(()) => Ok(()),
            Err(error) => {
                eprintln!(
                    "deepanvil: typed provider completion settlement deferred for {operation_id:?}: {error}"
                );
                pending.retry_at =
                    tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL;
                self.background_controller
                    .retain_provider_completion(operation_id, pending);
                Err(error)
            }
        }
    }

    pub(super) fn flush_deferred_provider_replies(&mut self) {
        self.flush_background_reply_history(false);
    }

    fn flush_background_reply_history(&mut self, closing: bool) {
        // A thread without a surface has no snapshot, and no replies either.
        if self.deferred_provider_replies.is_empty() {
            return;
        }
        let Some(state) = &mut self.state else {
            return;
        };
        let snapshot = self.resident_surface.coordinator.state().snapshot();
        // A failed write holds the journal order, but every reply still
        // reaches the conversation before another turn starts.
        let mut history_waiting = false;
        let count = self.deferred_provider_replies.len();
        for _ in 0..count {
            let mut pending = self
                .deferred_provider_replies
                .pop_front()
                .expect("pending reply");
            if history_waiting || (!closing && pending.retry_at > tokio::time::Instant::now()) {
                if !pending.published {
                    add_background_provider_reply(
                        &mut state.thread,
                        &pending.reply.completed(),
                        background_reply_context(snapshot, &pending.reply),
                    );
                    pending.published = true;
                }
                history_waiting = true;
                self.deferred_provider_replies.push_back(pending);
                continue;
            }
            if let Err(error) = journal_background_provider_reply(
                &mut state.thread,
                &mut state.events,
                snapshot,
                &pending.reply,
                pending.published,
                pending.retry,
            ) {
                pending.published = true;
                pending.retry = true;
                if let Some(writer) = state.thread.session_mut().writer_mut() {
                    writer.mark_degraded();
                }
                tracing::warn!(%error, "Background reply history write failed; keeping it for retry");
                pending.retry_at =
                    tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL;
                history_waiting = true;
                self.deferred_provider_replies.push_back(pending);
            } else {
                Self::clear_mirrored_provider_outcome(&pending.typed);
            }
        }
    }

    pub(super) fn pending_background_reply_operations(
        &self,
    ) -> impl Iterator<Item = &surface::SurfaceOperationId> {
        self.deferred_provider_replies
            .iter()
            .map(|pending| &pending.typed.fence.operation_fence.operation_id)
    }

    pub(super) fn next_background_reply_retry_at(&self) -> Option<tokio::time::Instant> {
        self.state.as_ref()?;
        self.deferred_provider_replies
            .front()
            .map(|reply| reply.retry_at)
    }

    pub(super) fn flush_provider_replies_before_continuation(
        &mut self,
        state: ThreadActorState,
    ) -> ThreadActorState {
        debug_assert!(self.state.is_none());
        self.state = Some(state);
        self.flush_deferred_provider_replies();
        self.state
            .take()
            .expect("the continuation owns its conversation")
    }

    pub(super) fn prepare_typed_provider_completion(
        &mut self,
        typed: TypedProviderBackground,
        shutdown_reason: Option<surface::SurfaceShutdownReason>,
    ) -> Result<PendingTypedProviderCompletion, RuntimeHostError> {
        let snapshot = self.resident_surface.coordinator.state().snapshot().clone();
        let task = snapshot
            .tasks
            .iter()
            .find(|task| task.task_id == typed.task_id)
            .cloned()
            .ok_or_else(|| RuntimeHostError::ThreadStartFailed {
                message: "typed provider task disappeared before completion".to_string(),
            })?;
        if typed.task_registry.get(typed.task_id.as_str()).is_none() {
            return Err(RuntimeHostError::ThreadStartFailed {
                message: "typed provider task registry record disappeared".to_string(),
            });
        }
        let (outcome, renamed) = {
            let mut outcome = typed
                .outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let outcome = outcome
                .as_mut()
                .ok_or_else(|| RuntimeHostError::ThreadStartFailed {
                    message: "typed provider task outcome disappeared before completion"
                        .to_string(),
                })?;
            // Name the tool calls the way the completion commits them, in the
            // shared outcome, so the response kept for the approval and the
            // continuation after it use the same names.
            let renamed = outcome
                .response
                .as_mut()
                .map(|response| rename_tool_calls_held_by_earlier_responses(&snapshot, response))
                .transpose()
                .map_err(|error| RuntimeHostError::ThreadStartFailed {
                    message: format!("typed provider response tool calls are invalid: {error}"),
                });
            (outcome.clone(), renamed)
        };
        if typed
            .task_registry
            .typed_provider_outcome(typed.task_id.as_str())
            .is_none()
        {
            typed
                .task_registry
                .record_typed_provider_outcome(
                    typed.task_id.as_str(),
                    durable_typed_provider_outcome(&outcome),
                )
                .map_err(|error| RuntimeHostError::ThreadStartFailed {
                    message: format!(
                        "failed to persist typed provider outcome before completion: {error}"
                    ),
                })?;
        }
        let committed_user_cancel = snapshot
            .operation_history
            .iter()
            .find(|operation| operation.operation_id == typed.fence.operation_fence.operation_id)
            .is_some_and(|operation| {
                matches!(
                    &operation.pending_control,
                    Some(surface::PendingControlIntent::Terminalize {
                        operation_id,
                        cause: surface::TerminalizationCause::UserCancel,
                    }) if operation_id == &typed.fence.operation_fence.operation_id
                )
            });
        let response = if committed_user_cancel || outcome.status == RunStatus::Cancelled {
            interrupted_background_provider_reply(
                &snapshot,
                &typed.fence.operation_fence,
                outcome.response.as_ref(),
            )
        } else {
            outcome.response.clone()
        };
        let next_task_revision =
            surface::TaskRevision::try_new(task.revision.get().checked_add(1).ok_or_else(
                || RuntimeHostError::ThreadStartFailed {
                    message: "typed provider task revision exhausted".to_string(),
                },
            )?)
            .map_err(|_| RuntimeHostError::ThreadStartFailed {
                message: "typed provider task revision is invalid".to_string(),
            })?;
        let usage = surface_usage_totals(outcome.usage.unwrap_or_default());
        let failure_message = outcome
            .error
            .as_deref()
            .and_then(|error| {
                surface::SafeDiagnosticText::try_new(deepanvil_core::redaction::redact_sensitive_text(
                    error,
                ))
                .ok()
            })
            .unwrap_or_else(|| {
                surface::SafeDiagnosticText::try_new("background provider failed")
                    .expect("fixed diagnostic is bounded")
            });
        let approval_message =
            surface::SafeDiagnosticText::try_new("background provider requires approval")
                .expect("fixed diagnostic is bounded");
        let approval_required = shutdown_reason.is_none()
            && !committed_user_cancel
            && outcome.status == RunStatus::ApprovalRequired;
        if let Err(error) = renamed {
            return self.reply_that_cannot_park(typed, shutdown_reason, approval_required, error);
        }
        let budget_terminal = outcome
            .operation_terminal
            .as_ref()
            .and_then(surface_budget_from_core_terminal);
        let (task_status, stop_reason, terminal) = match (
            shutdown_reason.clone(),
            outcome.status.clone(),
            budget_terminal,
        ) {
            (Some(reason), _, _) => (
                surface::SurfaceTaskStatus::Stopped,
                surface::GenerationStopReason::Cancelled {
                    cause: match reason {
                        surface::SurfaceShutdownReason::HostShutdown => {
                            surface::TerminalizationCause::HostShutdown
                        }
                        surface::SurfaceShutdownReason::ThreadClose => {
                            surface::TerminalizationCause::ThreadClose
                        }
                    },
                },
                surface::OperationTerminal::Shutdown { reason },
            ),
            (None, _, _) if committed_user_cancel => (
                surface::SurfaceTaskStatus::Cancelled,
                surface::GenerationStopReason::Cancelled {
                    cause: surface::TerminalizationCause::UserCancel,
                },
                surface::OperationTerminal::Cancelled {
                    reason: surface::CancelReason::User,
                },
            ),
            (None, _, Some(budget)) => (
                surface::SurfaceTaskStatus::Stopped,
                surface::GenerationStopReason::Completed {
                    status: surface::GenerationCompletionStatus::BudgetExhausted {
                        budget: budget.clone(),
                    },
                },
                surface::OperationTerminal::BudgetExhausted { budget },
            ),
            (None, RunStatus::Success, None) => (
                surface::SurfaceTaskStatus::Completed,
                surface::GenerationStopReason::Completed {
                    status: surface::GenerationCompletionStatus::Success,
                },
                surface::OperationTerminal::Succeeded {
                    usage: usage.clone(),
                },
            ),
            (None, RunStatus::Cancelled, None) => (
                surface::SurfaceTaskStatus::Cancelled,
                surface::GenerationStopReason::Cancelled {
                    cause: surface::TerminalizationCause::UserCancel,
                },
                surface::OperationTerminal::Cancelled {
                    reason: surface::CancelReason::User,
                },
            ),
            (None, RunStatus::ApprovalRequired, None) => (
                surface::SurfaceTaskStatus::ApprovalRequired,
                surface::GenerationStopReason::ProviderSuspended,
                surface::OperationTerminal::Failed {
                    class: surface::FailureClass::LegacyApprovalRequired,
                    message: approval_message,
                },
            ),
            (None, RunStatus::Blocked { blocker }, None) => (
                surface::SurfaceTaskStatus::Failed,
                surface::GenerationStopReason::Completed {
                    status: surface::GenerationCompletionStatus::Blocked {
                        blocker: blocker.clone(),
