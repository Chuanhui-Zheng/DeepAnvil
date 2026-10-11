use std::io;
use std::sync::Arc;

use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::RunConfig;
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::event_schema::{EventFactory, EventPublicationStore, RunStatus};
use deepanvil_mcp::McpRegistry;

use crate::controller::{
    ControllerRunOptions, ThreadTurnExecutor, ThreadTurnOutcome, ThreadTurnRequest,
};
use crate::extension::ExtensionData;
use crate::goal_actor::{GoalRuntimeBinding, GoalRuntimeHandle};
use crate::goal_store::GoalUsageEvent;
use crate::goal_verifier::{
    DeepSeekGoalVerifier, DeterministicGoalVerifier, GoalVerificationRequest, GoalVerifier,
};
use crate::lifecycle::{RuntimeSessionLifecycle, RuntimeTaskKind};
use crate::session::{InteractiveSession, new_run_id};
use crate::thread_store::SessionTranscript;

pub struct RuntimeThread {
    thread_id: String,
    session: InteractiveSession,
    lifecycle: RuntimeSessionLifecycle,
    thread_extensions: Arc<ExtensionData>,
    next_extension_turn: u64,
    goal_runtime: Option<GoalRuntimeHandle>,
    goal_actor_join: Option<std::thread::JoinHandle<()>>,
}

/// Per-outer-turn activity counters used by the goal no-progress watchdog.
/// Activity is retained for observability, while `has_substantive_progress`
/// deliberately excludes model chatter and completed read-only tools.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct TurnProgressEvidence {
    pub(crate) tool_count: u32,
    pub(crate) model_response_count: u32,
    pub(crate) substantive_tool_count: u32,
    pub(crate) plan_changed: bool,
}

impl TurnProgressEvidence {
    #[cfg(test)]
    pub(crate) fn has_activity(&self) -> bool {
        self.tool_count > 0 || self.model_response_count > 0
    }

    pub(crate) fn has_substantive_progress(&self) -> bool {
        self.substantive_tool_count > 0 || self.plan_changed
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct TurnProgressBaseline {
    message_count: usize,
    plan_snapshot: Option<String>,
}

impl TurnProgressBaseline {
    pub(crate) fn capture(conversation: &deepanvil_core::conversation::Conversation) -> Self {
        Self {
            message_count: conversation.messages.len(),
            plan_snapshot: plan_snapshot(conversation).map(str::to_string),
        }
    }
}

impl RuntimeThread {
    pub fn start(config: &RunConfig, title: impl Into<String>) -> io::Result<Self> {
        let session = InteractiveSession::new_with_preloaded(config, &title.into(), None)?;
        Ok(Self::from_session(session, None))
    }

    pub fn start_with_preloaded(
        config: &RunConfig,
        title: impl Into<String>,
        preloaded: Option<SessionTranscript>,
    ) -> io::Result<Self> {
        let session = InteractiveSession::new_with_preloaded(config, &title.into(), preloaded)?;
        Ok(Self::from_session(session, None))
    }

    pub fn start_with_preloaded_and_mcp_registry(
        config: &RunConfig,
        title: impl Into<String>,
        preloaded: Option<SessionTranscript>,
        mcp_registry: McpRegistry,
    ) -> io::Result<Self> {
        let session = InteractiveSession::new_with_preloaded_and_mcp_registry(
            config,
            &title.into(),
            preloaded,
            mcp_registry,
        )?;
        Ok(Self::from_session(session, None))
    }

    pub(crate) fn start_with_prepared_history_and_runtime_id(
        config: &RunConfig,
        title: impl Into<String>,
        preloaded: Option<SessionTranscript>,
        mcp_registry: McpRegistry,
        prepared_record_meta: Option<crate::thread_store::SessionMeta>,
        runtime_thread_id: Option<String>,
        defer_resume_writes: bool,
    ) -> io::Result<Self> {
        let session = InteractiveSession::new_with_prepared_history_and_runtime_id(
            config,
            &title.into(),
            preloaded,
            mcp_registry,
            prepared_record_meta,
            runtime_thread_id.clone(),
            defer_resume_writes,
        )?;
        Ok(Self::from_session(session, runtime_thread_id))
    }

    fn from_session(mut session: InteractiveSession, runtime_thread_id: Option<String>) -> Self {
        let thread_id = runtime_thread_id.unwrap_or_else(|| {
            session
                .session_id()
                .map(ToString::to_string)
                .unwrap_or_else(new_run_id)
        });
        let mut lifecycle = RuntimeSessionLifecycle::new(thread_id.clone());
        lifecycle.start_task(RuntimeTaskKind::Agent);

        Self {
            thread_extensions: session.runtime_extensions(&thread_id),
            thread_id,
            session,
            lifecycle,
            next_extension_turn: 0,
            goal_runtime: None,
            goal_actor_join: None,
        }
    }

    pub(crate) fn begin_goal_turn(
        &mut self,
        request: &ThreadTurnRequest,
    ) -> io::Result<Option<GoalRuntimeBinding>> {
        if request.tool_mode() != crate::controller::ThreadTurnToolMode::Goal {
            return Ok(None);
        }
        let Some(session_id) = self.session().session_id().map(str::to_string) else {
            return Ok(None);
        };
        let handle = match self.goal_runtime_handle() {
            Ok(handle) => handle,
            Err(_) => return Ok(None),
        };
        let origin = request
            .goal_turn_origin()
            .unwrap_or(deepanvil_core::goal_runtime::GoalTurnOrigin::User);
        let turn = handle
            .begin_outer_turn(
                &session_id,
                origin,
                request.turn_id().to_string(),
                now_timestamp(),
            )
            .map_err(io::Error::other)?;
        let binding = GoalRuntimeBinding {
            handle,
            turn: Some(turn),
        };
        self.thread_extensions.insert(binding.clone());
        Ok(Some(binding))
    }

    pub(crate) fn goal_runtime_handle(&mut self) -> io::Result<GoalRuntimeHandle> {
        if self.goal_runtime.is_none() {
            let (handle, join) = GoalRuntimeHandle::open_default().map_err(io::Error::other)?;
            self.install_goal_runtime(handle, join)?;
        }
        Ok(self
            .goal_runtime
            .as_ref()
            .expect("goal runtime initialized")
            .clone())
    }

    pub(crate) fn initialized_goal_runtime_handle(&self) -> Option<GoalRuntimeHandle> {
        self.goal_runtime.clone()
    }

    pub(crate) fn install_goal_runtime(
        &mut self,
        handle: GoalRuntimeHandle,
        join: std::thread::JoinHandle<()>,
    ) -> io::Result<()> {
        if self.goal_runtime.is_some() || self.goal_actor_join.is_some() {
            let _ = handle.shutdown();
            let _ = join.join();
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "goal runtime is already initialized",
            ));
        }
        self.goal_runtime = Some(handle);
        self.goal_actor_join = Some(join);
        Ok(())
    }

    pub(crate) fn bind_surface_goal_turn(
        &mut self,
        handle: GoalRuntimeHandle,
        turn: crate::goal_actor::GoalTurnContext,
    ) -> GoalRuntimeBinding {
        let binding = GoalRuntimeBinding {
            handle,
            turn: Some(turn),
        };
        self.thread_extensions.insert(binding.clone());
        binding
    }

    pub(crate) fn clear_goal_turn_binding(&mut self) {
        self.thread_extensions.remove::<GoalRuntimeBinding>();
    }

    pub(crate) fn finish_goal_turn(
        &mut self,
        binding: Option<&GoalRuntimeBinding>,
        status: RunStatus,
        end_reason: crate::lifecycle::TurnEndReason,
        terminal: Option<deepanvil_core::budget::OperationTerminal>,
        usage: deepanvil_core::goal_runtime::GoalUsage,
        mut events: Option<&mut EventFactory>,
        observer: Option<&dyn deepanvil_core::event_sink::EventObserver>,
        evidence: TurnProgressEvidence,
        config: &RunConfig,
        cancel: CancelToken,
    ) -> io::Result<()> {
        let Some(binding) = binding else {
            return Ok(());
        };
        let Some(turn) = binding.turn.as_ref() else {
            self.thread_extensions.remove::<GoalRuntimeBinding>();
            return Ok(());
        };
        let goal_status = if matches!(
            terminal,
            Some(deepanvil_core::budget::OperationTerminal::Stopped { .. })
        ) {
            deepanvil_core::goal_runtime::GoalTurnStatus::BudgetExhausted
        } else {
            match status {
                RunStatus::Success => deepanvil_core::goal_runtime::GoalTurnStatus::Success,
                RunStatus::Cancelled => deepanvil_core::goal_runtime::GoalTurnStatus::Cancelled,
                RunStatus::ApprovalRequired => {
                    deepanvil_core::goal_runtime::GoalTurnStatus::ApprovalRequired
                }
                RunStatus::Failed | RunStatus::VerificationFailed | RunStatus::Blocked { .. } => {
                    deepanvil_core::goal_runtime::GoalTurnStatus::Failed
                }
            }
        };
        let previous_state = binding
            .handle
            .read(&turn.session_id)
            .ok()
            .and_then(|record| record.map(|record| record.state));
        let action = binding.handle.finish_outer_turn_with_progress(
            &turn.session_id,
            goal_status,
            end_reason,
            terminal,
            usage.clone(),
            evidence.tool_count,
            evidence.model_response_count,
            evidence.has_substantive_progress(),
            (!evidence.has_substantive_progress())
                .then(|| crate::goal_tracker::NO_SUBSTANTIVE_PROGRESS_GAP_FINGERPRINT.to_string()),
            now_timestamp(),
        );
        // A failed settlement leaves the outer turn in flight. Surfacing it lets
        // the caller keep the binding for the supervisor-side settler instead of
        // silently stranding the Goal as active with an unfinished turn.
        let action: Result<_, crate::goal_actor::GoalActorError> = match action {
            Ok(action) => Ok(action),
            Err(error) => {
                if let Some(events) = events.as_deref_mut() {
                    let _ = deepanvil_core::event_sink::observe_event(
                        observer,
                        events.goal_turn_finished(
                            &turn.outer_turn_id,
                            goal_status,
                            &usage,
                            &deepanvil_core::goal_runtime::GoalNextAction::Pause {
                                reason: deepanvil_core::goal_runtime::GoalPauseReason::Infrastructure,
                                message: error.to_string(),
                            },
                        ),
                    );
                }
                return Err(io::Error::other(format!(
                    "goal outer turn settlement failed: {error}"
                )));
            }
        };
        let mut usage = usage;
        let mut final_action = action.clone().ok();
        let mut verifier_settlement_error = None;
        if let Ok(deepanvil_core::goal_runtime::GoalNextAction::Verify { intent }) = action {
            let record = binding.handle.read(&turn.session_id).ok().flatten();
            let mut verification_request = GoalVerificationRequest::new(
                record
                    .as_ref()
                    .map(|record| record.objective.clone())
                    .unwrap_or_default(),
                intent,
            );
            if let Some(record) = record.as_ref() {
                verification_request.goal_state = record.state.clone();
                verification_request.budget_remaining = record
                    .token_budget
                    .map(|budget| budget.saturating_sub(record.usage.charged_tokens()));
            }
            verification_request.active_workflow = self.session.has_active_workflows();
            verification_request.last_model_response =
                self.session.conversation().messages.iter().rev().find_map(
                    |message| match message {
                        deepanvil_core::conversation::Message::Assistant { content, .. } => {
                            content.clone()
                        }
                        _ => None,
                    },
                );
            let verifier: Box<dyn GoalVerifier> =
                if config.provider == deepanvil_core::config::ProviderKind::DeepSeek {
                    Box::new(
                        DeepSeekGoalVerifier::new(
                            deepanvil_provider::ProviderConfig {
                                api_key: config.api_key.clone(),
                                base_url: config.base_url.clone(),
                                model: config.model.as_option(),
                                reasoning_effort: config.reasoning_effort,
                                tools_override: Some(Vec::new()),
                                mcp_registry: None,
                                external_tools: Vec::new(),
                                max_output_tokens: None,
                            },
                            cancel,
                        )
                        .with_context(
                            &turn.session_id,
                            turn.goal_id.as_str(),
                            turn.outer_turn_id.as_str(),
                        ),
                    )
                } else {
                    Box::new(DeterministicGoalVerifier)
                };
            match verifier.verify(&verification_request) {
                Ok(output) => {
                    if output.usage != deepanvil_core::goal_runtime::GoalUsage::default()
                        && let Err(error) = binding.handle.record_verifier_usage_once(
                            &turn.outer_turn_id,
                            GoalUsageEvent {
                                usage_event_id: format!("verifier:{}:1", turn.outer_turn_id),
                                goal_id: turn.goal_id.clone(),
                                source: "goal_verifier".to_string(),
                                usage: output.usage.clone(),
                                created_at: now_timestamp(),
                            },
                        )
                    {
                        let error = format!("goal verifier usage settlement failed: {error}");
                        let action = binding.handle.pause(
                            &turn.session_id,
                            deepanvil_core::goal_runtime::GoalPauseReason::Infrastructure,
                            "The goal verifier's usage could not be saved. Resume the goal to try again.",
                            now_timestamp(),
                        ).map_err(|pause_error| {
                            io::Error::other(format!("{error}; pausing the goal also failed: {pause_error}"))
                        })?;
                        final_action = Some(action);
                        verifier_settlement_error = Some(error);
                    } else {
                        usage.saturating_add_assign(&output.usage);
                        if let Some(events) = events.as_deref_mut() {
                            let mut event = events
                                .goal_verification_completed(&turn.outer_turn_id, &output.result);
                            if let Some(failure) = output.failure {
                                event.payload["failure"] = serde_json::json!(failure);
                            }
                            let _ = deepanvil_core::event_sink::observe_event(observer, event);
                        }
                        let _ = binding
                            .handle
                            .verify(&turn.session_id, output.result, now_timestamp())
                            .map(|action| final_action = Some(action));
                    }
                }
                Err(error) => {
                    if let Some(events) = events.as_deref_mut() {
                        let result =
                            deepanvil_core::goal_runtime::GoalVerificationResult::Indeterminate {
                                message: error.to_string(),
                            };
                        let mut event =
                            events.goal_verification_completed(&turn.outer_turn_id, &result);
                        event.payload["failure"] = serde_json::json!(error.failure());
                        let _ = deepanvil_core::event_sink::observe_event(observer, event);
                    }
                    let _ = binding.handle.pause(
                        &turn.session_id,
                        deepanvil_core::goal_runtime::GoalPauseReason::Infrastructure,
                        error.to_string(),
                        now_timestamp(),
                    );
                    final_action = Some(deepanvil_core::goal_runtime::GoalNextAction::Pause {
                        reason: deepanvil_core::goal_runtime::GoalPauseReason::Infrastructure,
                        message: error.to_string(),
                    });
                }
            }
        }
        if let (Some(events), Some(next_action)) = (events.as_deref_mut(), final_action.as_ref()) {
            let _ = deepanvil_core::event_sink::observe_event(
                observer,
                events.goal_turn_finished(&turn.outer_turn_id, goal_status, &usage, next_action),
            );
        }
        if let (Some(events), Some(previous_state)) = (events.as_deref_mut(), previous_state) {
            if let Ok(Some(record)) = binding.handle.read(&turn.session_id)
                && record.state != previous_state
            {
                let _ = deepanvil_core::event_sink::observe_event(
                    observer,
                    events.goal_transitioned(
                        &turn.goal_id,
                        &previous_state,
                        &record.state,
                        record
                            .last_transition
                            .as_ref()
                            .map(|transition| transition.reason_code.as_str())
                            .unwrap_or("runtime"),
                    ),
                );
                if let deepanvil_core::goal_runtime::GoalState::Complete { evidence } = &record.state {
                    let _ = deepanvil_core::event_sink::observe_event(
                        observer,
                        events.goal_completed(
                            &turn.goal_id,
                            Some(&turn.goal_run_id),
                            evidence,
                            &record.usage,
                        ),
                    );
                }
            }
        }
        self.thread_extensions.remove::<GoalRuntimeBinding>();
        if let Some(error) = verifier_settlement_error {
            return Err(io::Error::other(error));
        }
        Ok(())
    }

    pub(crate) fn emit_goal_turn_started(
        binding: Option<&GoalRuntimeBinding>,
        events: &mut EventFactory,
        observer: Option<&dyn deepanvil_core::event_sink::EventObserver>,
    ) {
        let Some(turn) = binding.and_then(|binding| binding.turn.as_ref()) else {
            return;
        };
        if turn.run_started {
            let _ = deepanvil_core::event_sink::observe_event(
                observer,
                events.goal_run_started(&turn.goal_id, &turn.goal_run_id),
            );
        }
        let _ = deepanvil_core::event_sink::observe_event(
            observer,
            events.goal_turn_started(
                &turn.goal_id,
                &turn.goal_run_id,
                &turn.outer_turn_id,
                turn.origin,
            ),
        );
    }

    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    pub fn session(&self) -> &InteractiveSession {
        &self.session
    }

    pub fn session_mut(&mut self) -> &mut InteractiveSession {
        &mut self.session
    }

    pub fn lifecycle(&self) -> &RuntimeSessionLifecycle {
        &self.lifecycle
    }

    pub fn lifecycle_mut(&mut self) -> &mut RuntimeSessionLifecycle {
        &mut self.lifecycle
    }

    pub fn thread_extensions(&self) -> &ExtensionData {
        self.thread_extensions.as_ref()
    }

    pub fn thread_extensions_handle(&self) -> Arc<ExtensionData> {
        Arc::clone(&self.thread_extensions)
    }

    pub(crate) fn event_factory(&self) -> EventFactory {
        let run_id = self.thread_id.clone();
        let Some((next_seq, writer)) = self.session.event_publication_store() else {
            return EventFactory::new(run_id);
        };
        let store: Arc<dyn EventPublicationStore> = Arc::new(writer);
        EventFactory::with_publication_store(run_id, next_seq, store)
    }

    pub fn run_turn_to_writer<W: io::Write>(
        &mut self,
        config: &RunConfig,
        prompt: &str,
        writer: W,
        options: ControllerRunOptions,
    ) -> io::Result<RunStatus> {
        self.run_request(
            config,
            &ThreadTurnRequest::new(prompt).with_options(options),
            writer,
        )
    }

    pub fn run_request<W: io::Write>(
        &mut self,
        config: &RunConfig,
        request: &ThreadTurnRequest,
        writer: W,
    ) -> io::Result<RunStatus> {
        let binding = self.begin_goal_turn(request)?;
        let usage_before = self.session.aggregate_usage_totals();
        let progress_baseline = TurnProgressBaseline::capture(self.session.conversation());
        let thread_extensions = self.thread_extensions_handle();
        let turn_extension_id = self.next_turn_extension_id();
        let result = ThreadTurnExecutor::new_with_thread_extensions(
            config,
            &mut self.session,
            &mut self.lifecycle,
            thread_extensions,
            turn_extension_id,
        )
        .run_request(request, writer);
        let evidence =
            turn_progress_evidence_since(self.session.conversation(), &progress_baseline);
        let settled = self.finish_goal_turn(
            binding.as_ref(),
            result.as_ref().cloned().unwrap_or(RunStatus::Failed),
            crate::lifecycle::TurnEndReason::Unclassified,
            None,
            goal_usage_delta(usage_before, self.session.aggregate_usage_totals()),
            None,
            None,
            evidence,
            config,
            CancelToken::new(),
        );
        result.and_then(|status| settled.map(|()| status))
    }

    pub fn run_request_with_cancel<W: io::Write>(
        &mut self,
        config: &RunConfig,
        request: &ThreadTurnRequest,
        writer: W,
        cancel: CancelToken,
    ) -> io::Result<RunStatus> {
        let binding = self.begin_goal_turn(request)?;
        let verifier_cancel = cancel.clone();
        let usage_before = self.session.aggregate_usage_totals();
        let progress_baseline = TurnProgressBaseline::capture(self.session.conversation());
        let thread_extensions = self.thread_extensions_handle();
        let turn_extension_id = self.next_turn_extension_id();
        let result = ThreadTurnExecutor::new_with_thread_extensions(
            config,
            &mut self.session,
            &mut self.lifecycle,
            thread_extensions,
            turn_extension_id,
        )
        .run_request_with_cancel(request, writer, cancel);
        let evidence =
            turn_progress_evidence_since(self.session.conversation(), &progress_baseline);
        let settled = self.finish_goal_turn(
            binding.as_ref(),
            result.as_ref().cloned().unwrap_or(RunStatus::Failed),
            crate::lifecycle::TurnEndReason::Unclassified,
            None,
            goal_usage_delta(usage_before, self.session.aggregate_usage_totals()),
            None,
            None,
            evidence,
            config,
            verifier_cancel,
        );
        result.and_then(|status| settled.map(|()| status))
    }

    pub fn run_request_with_event_factory<W: io::Write>(
        &mut self,
        config: &RunConfig,
        request: &ThreadTurnRequest,
        writer: W,
        events: &mut EventFactory,
    ) -> io::Result<RunStatus> {
        self.run_request_with_event_factory_and_cancel(
            config,
            request,
            writer,
            events,
            CancelToken::new(),
        )
    }

    pub fn run_request_with_event_factory_and_cancel<W: io::Write>(
        &mut self,
        config: &RunConfig,
        request: &ThreadTurnRequest,
        writer: W,
        events: &mut EventFactory,
        cancel: CancelToken,
    ) -> io::Result<RunStatus> {
        let binding = self.begin_goal_turn(request)?;
        let observer = request.event_observer().map(Arc::as_ref);
        Self::emit_goal_turn_started(binding.as_ref(), events, observer);
        let verifier_cancel = cancel.clone();
        let usage_before = self.session.aggregate_usage_totals();
        let progress_baseline = TurnProgressBaseline::capture(self.session.conversation());
        let thread_extensions = self.thread_extensions_handle();
        let turn_extension_id = self.next_turn_extension_id();
        let result = ThreadTurnExecutor::new_with_thread_extensions(
            config,
            &mut self.session,
            &mut self.lifecycle,
            thread_extensions,
            turn_extension_id,
        )
        .run_request_with_event_factory_and_cancel(request, writer, events, cancel);
        let evidence =
            turn_progress_evidence_since(self.session.conversation(), &progress_baseline);
        let settled = self.finish_goal_turn(
            binding.as_ref(),
            result.as_ref().cloned().unwrap_or(RunStatus::Failed),
            crate::lifecycle::TurnEndReason::Unclassified,
            None,
            goal_usage_delta(usage_before, self.session.aggregate_usage_totals()),
            Some(events),
            observer,
            evidence,
            config,
            verifier_cancel,
