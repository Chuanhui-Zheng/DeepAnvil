use std::io;
#[cfg(test)]
use std::path::Path;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use deepanvil_approval::ApprovalPolicy;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{ProviderKind, RunConfig};
use deepanvil_core::conversation::{Conversation, CutShort, assistant_message_has_payload};
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::model::{ImageRouteDecision, VISION_MODEL};
use deepanvil_core::provider_types::{
    PartialReply, ProviderError, ProviderErrorKind, ProviderResponse, ProviderStep, Usage,
};
#[cfg(test)]
use deepanvil_core::subagent_types::SubagentType;
use deepanvil_core::thread_item_projection::ModelResponseIdentity;
#[cfg(test)]
use deepanvil_mcp::McpRegistry;
use deepanvil_provider::{ProviderConfig, ProviderStreamEvent, context};

use crate::agent_child::ChildAgentExecutor;
use crate::background_turn::RuntimeTurnContinuation;
use crate::compaction::{
    RuntimeCompactionPolicy, RuntimeCompactionRetryDecision, RuntimeCompactionRetryState,
    RuntimeCompactionStep,
};
use crate::cost::CostTracker;
use crate::extension::RuntimeExtensionContext;
use crate::hooks::{HookRunner, conversation_with_hook_context};
#[cfg(test)]
use crate::image_routing::prepare_image_conversation;
use crate::image_routing::prepare_image_conversation_with_usage;
#[cfg(test)]
use crate::instructions::ProjectInstructions;
use crate::lifecycle::{
    AgentLoopResult, RuntimeTaskActor, RuntimeTurnContext, RuntimeTurnStartError, TurnEndReason,
};
#[cfg(test)]
use crate::memory::MemoryBlock;
use crate::model_response::RuntimeModelResponse;
use crate::operation_context::OperationContext;
use crate::provider_retry::{ProviderRetryDecision, ProviderRetryPolicy};
use crate::provider_stream::RuntimeProviderSuspension;
use crate::runtime_conversation_bootstrap::RuntimePreparedConversation;
use crate::runtime_directive::conversation_with_runtime_system_messages;
use crate::runtime_steer::{RuntimeSteerInput, RuntimeSteerStep};
use crate::runtime_turn_kernel::RuntimeTurnKernel;
use crate::session::record_assistant_response_for_agent;
use crate::step_context::{
    RuntimeSamplingRequestState, RuntimeStepCapabilitySnapshot, RuntimeStepContext,
    RuntimeStepSnapshot,
};
use crate::tasks::TaskRegistry;
use crate::thread_store::SessionWriter;
use crate::tool_invocation::{AgentToolPolicyContext, tool_requests_from_provider_steps};
use crate::tool_turn::{
    RuntimeToolTurnsContext, RuntimeToolTurnsExecutors, RuntimeToolTurnsIo, ToolTurnOutcome,
    run_tool_turns,
};
use crate::workflow::runner::SharedEventBuffer;
use crate::workflow_execution::BackgroundWorkflowRun;

pub(crate) struct RuntimeProviderErrorResultStep;
pub(crate) struct RuntimeProviderErrorStep {
    compaction_retry: RuntimeCompactionRetryState,
}
pub(crate) struct RuntimeProviderTurnResultStep;
pub(crate) struct RuntimeProviderTurnResultResultStep;

pub(crate) struct RuntimeProviderTurnStep;
pub(crate) struct RuntimeProviderResponseStep;
pub(crate) struct RuntimeProviderResponseResultStep;
pub(crate) struct RuntimeTurnProviderCycleStep {
    provider_error_step: RuntimeProviderErrorStep,
}

fn attach_provider_observation(
    draft: &mut deepanvil_core::event_schema::EventDraft,
    response: &RuntimeModelResponse,
) {
    if let Some(observation) = &response.observation {
        draft.payload["observation"] =
            serde_json::to_value(observation).expect("provider observation serializes");
    }
}

fn elapsed_millis(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

// Convert only configured remaining time to an absolute deadline.
fn retry_deadline_from_remaining(now: Instant, remaining: Option<Duration>) -> Option<Instant> {
    // Overflow of a finite limit must not turn into an unlimited operation.
    // Fail closed at now; ordinary representable deadlines remain exact.
    remaining.map(|remaining| now.checked_add(remaining).unwrap_or(now))
}

const PROVIDER_STEP_BATCH_LIMIT: usize = 32;
const PROVIDER_STEP_BATCH_MAX_DELAY: Duration = Duration::from_millis(16);

struct ProviderStepBatcher<'a> {
    ingress: Option<&'a dyn crate::runtime_surface::RuntimeProviderResponseIngress>,
    identity: ModelResponseIdentity,
    pending: Vec<ProviderStep>,
    started_at: Instant,
    cancel: &'a CancelToken,
    delivered: PartialReply,
}

impl<'a> ProviderStepBatcher<'a> {
    fn new(
        ingress: Option<&'a dyn crate::runtime_surface::RuntimeProviderResponseIngress>,
        identity: &ModelResponseIdentity,
        cancel: &'a CancelToken,
    ) -> Self {
        Self {
            ingress,
            identity: identity.clone(),
            pending: Vec::with_capacity(PROVIDER_STEP_BATCH_LIMIT),
            started_at: Instant::now(),
            cancel,
            delivered: PartialReply {
                content: String::new(),
                reasoning: None,
            },
        }
    }

    fn push(&mut self, step: ProviderStep) -> io::Result<()> {
        if self.ingress.is_none() {
            extend_partial_reply(&mut self.delivered, &step);
            return Ok(());
        }
        if self.pending.is_empty() {
            self.started_at = Instant::now();
        }
        self.pending.push(step);
        if self.pending.len() >= PROVIDER_STEP_BATCH_LIMIT
            || self.started_at.elapsed() >= PROVIDER_STEP_BATCH_MAX_DELAY
        {
            self.flush()?;
        }
        Ok(())
    }

    fn flush_if_due(&mut self) -> io::Result<()> {
        if !self.pending.is_empty() && self.started_at.elapsed() >= PROVIDER_STEP_BATCH_MAX_DELAY {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let Some(ingress) = self.ingress else {
            self.pending.clear();
            return Ok(());
        };
        // Only acknowledge text that the surface accepted before cancellation.
        match ingress.publish_provider_steps(&self.identity, &self.pending) {
            Ok(()) => {
                for step in &self.pending {
                    extend_partial_reply(&mut self.delivered, step);
                }
            }
            Err(_) if self.cancel.is_cancelled() => {}
            Err(error) => return Err(error),
        }
        self.pending.clear();
        self.started_at = Instant::now();
        Ok(())
    }
}

pub(crate) fn extend_partial_reply(reply: &mut PartialReply, step: &ProviderStep) {
    match step {
        ProviderStep::MessageDelta(text) => reply.content.push_str(text),
        ProviderStep::ReasoningDelta(text) if !text.is_empty() => {
            reply
                .reasoning
                .get_or_insert_with(String::new)
                .push_str(text);
        }
        _ => {}
    }
}

pub(crate) struct RuntimeProviderCycleInput<'a, 'runtime, W: io::Write> {
    pub(crate) actor: &'a mut RuntimeTaskActor<'runtime>,
    pub(crate) operation: &'a mut OperationContext,
    pub(crate) provider: ProviderKind,
    pub(crate) continuation: Option<RuntimeTurnContinuation>,
    pub(crate) turn_context: RuntimeTurnContext<'a>,
    pub(crate) turn_provider_config: &'a ProviderConfig,
    pub(crate) image_route: ImageRouteDecision,
    pub(crate) runtime_system_messages: &'a [String],
    pub(crate) context_config: &'a context::ContextConfig,
    pub(crate) capabilities: RuntimeStepCapabilitySnapshot<'a>,
    pub(crate) cost_tracker: &'a mut CostTracker,
    pub(crate) events: &'a mut EventFactory,
    pub(crate) sink: &'a mut EventSink<W>,
    pub(crate) conversation: &'a mut RuntimePreparedConversation<'runtime>,
    pub(crate) config: &'a RunConfig,
    pub(crate) tool_policy: AgentToolPolicyContext<'a>,
    pub(crate) policy: &'a ApprovalPolicy,
    pub(crate) extensions: RuntimeExtensionContext<'a>,
    pub(crate) background_workflows: &'a mut Vec<BackgroundWorkflowRun>,
}

pub(crate) struct RuntimeProviderTurnInput<'a, 'runtime, W: io::Write> {
    pub(crate) actor: &'a mut RuntimeTaskActor<'runtime>,
    pub(crate) operation: &'a mut OperationContext,
    pub(crate) provider: ProviderKind,
    pub(crate) runtime_system_messages: &'a [String],
    pub(crate) provider_config: &'a ProviderConfig,
    pub(crate) image_route: ImageRouteDecision,
    pub(crate) turn_context: RuntimeTurnContext<'a>,
    pub(crate) hooks: &'a HookRunner,
    pub(crate) cancel: &'a CancelToken,
    /// This request's budget: the reply reservation to trim per request, and
    /// the compaction line the local `context.updated` event reports against.
    pub(crate) context_config: &'a context::ContextConfig,
    pub(crate) io: RuntimeProviderTurnIo<'a, W>,
}

pub(crate) struct RuntimeProviderTurnIo<'a, W: io::Write> {
    pub(crate) conversation: &'a mut Conversation,
    pub(crate) cost_tracker: &'a mut CostTracker,
    pub(crate) events: &'a mut EventFactory,
    pub(crate) sink: &'a mut EventSink<W>,
    pub(crate) history_writer: Option<&'a mut SessionWriter>,
}

#[cfg(test)]
pub(crate) use request_observation::observe_provider_requests;

#[cfg(test)]
mod request_observation {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, OnceLock, mpsc};

    use deepanvil_core::conversation::Message;

    type RequestSender = mpsc::Sender<(String, Vec<Message>)>;
    static OBSERVERS: OnceLock<Mutex<HashMap<PathBuf, RequestSender>>> = OnceLock::new();

    pub(crate) fn observe_provider_requests(path: &Path) -> mpsc::Receiver<(String, Vec<Message>)> {
        let (sender, receiver) = mpsc::channel();
        OBSERVERS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap()
            .insert(path.to_owned(), sender);
        receiver
    }

    pub(super) fn publish(path: &Path, prompt: &str, messages: &[Message]) {
        let Some(observers) = OBSERVERS.get() else {
            return;
        };
        let mut observers = observers.lock().unwrap();
        if let Some(sender) = observers.get(path)
            && sender.send((prompt.to_owned(), messages.to_vec())).is_err()
        {
            observers.remove(path);
        }
    }
}

pub(crate) struct RuntimeProviderResponseInput<'a, W: io::Write> {
    pub(crate) step_context: RuntimeStepContext<'a>,
    pub(crate) sampling_state: &'a mut RuntimeSamplingRequestState,
    pub(crate) operation: &'a mut OperationContext,
    pub(crate) io: RuntimeProviderResponseIo<'a, W>,
}

pub(crate) struct RuntimeProviderResponseIo<'a, W: io::Write> {
    pub(crate) events: &'a mut EventFactory,
    pub(crate) sink: &'a mut EventSink<W>,
    pub(crate) conversation: &'a mut Conversation,
    pub(crate) history_writer: Option<&'a mut SessionWriter>,
    pub(crate) cost_tracker: &'a mut CostTracker,
    pub(crate) background_workflows: &'a mut Vec<BackgroundWorkflowRun>,
    pub(crate) checkpoint_observer:
        Option<&'a dyn crate::child_agent_types::ChildAgentCheckpointSink>,
}

pub(crate) struct RuntimeProviderResponseExecutors {
    pub(crate) workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
    pub(crate) batch_child_executor: ChildAgentExecutor<io::Sink>,
}

pub(crate) enum RuntimeProviderTurnOutput {
    Response(RuntimeModelResponse),
    Terminal(RuntimeTurnStartError),
    Suspended(RuntimeProviderSuspension),
}

pub(crate) enum RuntimeProviderErrorOutcome {
    ContinueAfterCompaction,
    Failed(String),
    NoError,
}

pub(crate) enum RuntimeProviderResponseOutcome {
    Continue,
    Success {
        final_message: Option<String>,
    },
    Return {
        status: RunStatus,
        error: Option<String>,
        /// Typed operation terminal when the tool turn ended in a budget
        /// stop (already committed durably by the operation context).
        terminal: Option<deepanvil_core::budget::OperationTerminal>,
    },
}

pub(crate) enum RuntimeProviderErrorStepOutcome {
    ContinueAfterCompaction,
    Failed(RuntimeTurnStartError),
    NoError,
}

pub(crate) enum RuntimeProviderErrorResult {
    ContinueTurn,
    ContinueLoop,
    Return(AgentLoopResult),
}

pub(crate) enum RuntimeProviderTurnResultOutcome {
    Response(RuntimeModelResponse),
    Failed(RuntimeTurnStartError),
    Suspended(RuntimeProviderSuspension),
}

pub(crate) enum RuntimeProviderTurnResultResult {
    Response(RuntimeModelResponse),
    Return(AgentLoopResult),
    Suspended(RuntimeProviderSuspension),
}

pub(crate) enum RuntimeProviderResponseResult {
    Continue,
    Return(AgentLoopResult),
}

pub(crate) enum RuntimeTurnProviderCycleResult {
    ContinueLoop,
    ContinueTurn,
    Return(AgentLoopResult),
    Suspended(RuntimeProviderSuspension),
}

impl RuntimeProviderErrorResultStep {
    pub(crate) fn new() -> Self {
        Self
    }

    pub(crate) fn fold(
        &self,
        outcome: RuntimeProviderErrorStepOutcome,
    ) -> RuntimeProviderErrorResult {
        match outcome {
            RuntimeProviderErrorStepOutcome::NoError => RuntimeProviderErrorResult::ContinueTurn,
            RuntimeProviderErrorStepOutcome::ContinueAfterCompaction => {
                RuntimeProviderErrorResult::ContinueLoop
            }
            RuntimeProviderErrorStepOutcome::Failed(error) => {
                RuntimeProviderErrorResult::Return(AgentLoopResult::from(error))
            }
        }
    }
}

impl RuntimeProviderErrorStep {
    pub(crate) fn new() -> Self {
        Self {
            compaction_retry: RuntimeCompactionRetryState::default(),
        }
    }

    pub(crate) fn handle<W: io::Write>(
        &mut self,
        response: &ProviderResponse,
        compaction: &mut RuntimeCompactionStep<'_, W>,
        conversation: &mut Conversation,
    ) -> io::Result<RuntimeProviderErrorStepOutcome> {
        match RuntimeProviderTurnStep::new().handle_provider_error(
            response,
            compaction,
            conversation,
            &self.compaction_retry,
        )? {
            RuntimeProviderErrorOutcome::ContinueAfterCompaction => {
                self.compaction_retry.record_prompt_too_long_retry();
                Ok(RuntimeProviderErrorStepOutcome::ContinueAfterCompaction)
            }
            RuntimeProviderErrorOutcome::Failed(message) => {
                self.compaction_retry.reset();
                Ok(RuntimeProviderErrorStepOutcome::Failed(
                    RuntimeTurnStartError {
                        status: RunStatus::Failed,
                        reason: TurnEndReason::Unclassified,
                        message,
                        max_cost_usd_micros: 0,
                        terminal: None,
                    },
                ))
            }
            RuntimeProviderErrorOutcome::NoError => {
                self.compaction_retry.reset();
                Ok(RuntimeProviderErrorStepOutcome::NoError)
            }
        }
    }
}

impl RuntimeProviderTurnResultStep {
    pub(crate) fn new() -> Self {
        Self
    }

    pub(crate) fn fold<W: io::Write>(
        &mut self,
        provider_turn: RuntimeProviderTurnOutput,
        events: &mut EventFactory,
        sink: &mut EventSink<W>,
        emit_deltas: bool,
    ) -> io::Result<RuntimeProviderTurnResultOutcome> {
        match provider_turn {
            RuntimeProviderTurnOutput::Response(response) => {
                Ok(RuntimeProviderTurnResultOutcome::Response(response))
            }
            RuntimeProviderTurnOutput::Terminal(error) => {
                if emit_deltas && error.status != RunStatus::Cancelled {
                    sink.emit(events.error(&error.message))?;
                }
                Ok(RuntimeProviderTurnResultOutcome::Failed(error))
            }
            RuntimeProviderTurnOutput::Suspended(suspension) => {
                Ok(RuntimeProviderTurnResultOutcome::Suspended(suspension))
            }
        }
    }
}

impl RuntimeProviderTurnResultResultStep {
    pub(crate) fn new() -> Self {
        Self
    }

    pub(crate) fn fold(
        &self,
        outcome: RuntimeProviderTurnResultOutcome,
    ) -> RuntimeProviderTurnResultResult {
        match outcome {
            RuntimeProviderTurnResultOutcome::Response(response) => {
                RuntimeProviderTurnResultResult::Response(response)
            }
            RuntimeProviderTurnResultOutcome::Failed(error) => {
                RuntimeProviderTurnResultResult::Return(AgentLoopResult::from(error))
            }
            RuntimeProviderTurnResultOutcome::Suspended(suspension) => {
                RuntimeProviderTurnResultResult::Suspended(suspension)
            }
        }
    }
}

impl RuntimeProviderTurnStep {
    pub(crate) fn new() -> Self {
        Self
    }

    pub(crate) fn run<W: io::Write>(
        &mut self,
        input: RuntimeProviderTurnInput<'_, '_, W>,
    ) -> io::Result<RuntimeProviderTurnOutput> {
        let RuntimeProviderTurnIo {
            conversation,
            cost_tracker,
            events,
            sink,
            mut history_writer,
        } = input.io;
        crate::instructions::refresh_nested_instructions(conversation, input.turn_context.cwd);
        let cwd_display = input.turn_context.cwd.display().to_string();
        let emit_deltas = input.turn_context.emit_deltas;
        let pre_model_outcome = match input.actor.run_pre_model_hook_with_cancel(
            input.hooks,
            &cwd_display,
            Some(input.cancel),
        ) {
            Ok(outcome) => outcome,
            Err(error) => return Ok(RuntimeProviderTurnOutput::terminal(error)),
        };
        if input.cancel.is_cancelled() {
            return cancelled_provider_turn(emit_deltas, events, sink);
        }

        RuntimeSteerStep::new().apply(RuntimeSteerInput {
            turn_context: input.turn_context.clone(),
            conversation,
            history_writer: history_writer.as_deref_mut(),
        })?;
        let mut image_io_error = None;
        let mut image_usage_error = None;
        let mut image_budget_stop = None;
        let prepared_images = prepare_image_conversation_with_usage(
            conversation,
            input.image_route,
            input.provider,
            input.provider_config,
            input.cancel,
            |usage| {
                let settled = (|| -> io::Result<()> {
                    if let Some(usage) = usage.filter(|usage| !usage.is_empty()) {
                        let main_model = input.provider_config.model.as_deref();
                        let spent_before =
                            crate::cost::usd_to_micros(cost_tracker.totals().estimated_cost_usd);
                        cost_tracker.set_model(Some(VISION_MODEL));
                        let recorded = input.actor.record_usage(usage, cost_tracker, None);
                        cost_tracker.set_model(main_model);
                        let totals = match recorded {
                            Ok(totals) => totals,
                            Err(error) => {
                                image_usage_error = Some(error);
                                return Ok(());
                            }
                        };
                        let spent_total = crate::cost::usd_to_micros(totals.estimated_cost_usd);
                        let delta = spent_total.saturating_sub(spent_before);
                        if delta > 0 {
                            // Each returned response is a separate bill, even
                            // when this turn is retried after preparation fails.
                            let accounting_id = format!(
                                "image-analysis:{}",
                                deepanvil_core::thread_identity::ConversationItemId::new()
                            );
                            if let Err(stop) = input
                                .operation
                                .record_cost_usd_micros(delta, &accounting_id)?
                            {
                                image_budget_stop = Some(stop);
                            }
                        }
                        // The response that exhausted the budget (or failed)
                        // still publishes its confirmed cumulative usage.
                        if emit_deltas {
                            sink.emit(events.usage_updated(totals))?;
                            if let Some(writer) = history_writer.as_deref_mut() {
                                writer.append_usage(totals)?;
                            }
                        }
                    }
                    if image_budget_stop.is_none()
                        && let Err(stop) = input.operation.sync_wall_time()?
                    {
                        image_budget_stop = Some(stop);
                    }
                    Ok(())
                })();
                if let Err(error) = settled {
                    image_io_error = Some(error);
                }
                if image_io_error.is_some()
                    || image_usage_error.is_some()
                    || image_budget_stop.is_some()
                {
                    Err("image analysis stopped during usage settlement".to_string())
                } else {
                    Ok(())
                }
            },
        );
        if let Some(error) = image_io_error {
            return Err(error);
        }
        if let Some(stop) = image_budget_stop {
            let terminal = input.operation.commit_budget_stop_with_boundary(
                input.turn_context.turn_id.as_str(),
                events.run_id(),
                history_writer.as_deref_mut(),
                &cost_tracker.totals(),
                None,
                stop,
            )?;
            return Ok(RuntimeProviderTurnOutput::terminal(RuntimeTurnStartError {
                status: RunStatus::Failed,
                reason: TurnEndReason::CostBudgetExhausted,
                message: "budget stopped during image analysis".to_string(),
                max_cost_usd_micros: 0,
                terminal: Some(terminal),
            }));
        }
        if let Some(error) = image_usage_error {
            return Ok(RuntimeProviderTurnOutput::terminal(error));
        }
        let mut prepared_images = match prepared_images {
            Ok(prepared) => prepared,
            Err(error) => {
                return Ok(RuntimeProviderTurnOutput::terminal(RuntimeTurnStartError {
                    status: if input.cancel.is_cancelled() {
                        RunStatus::Cancelled
                    } else {
                        RunStatus::Failed
                    },
                    reason: TurnEndReason::Unclassified,
                    message: error.message,
                    max_cost_usd_micros: 0,
                    terminal: None,
                }));
            }
        };
        for analysis in prepared_images.persisted_analyses {
            if let Some(writer) = history_writer.as_deref_mut() {
                writer.append_message(&analysis)?;
            }
            conversation.messages.push(analysis);
        }
        // A description of a tool image from outside is read in this turn,
        // even when the image came back in an earlier one.
        for source in &prepared_images.external_reads {
            conversation.note_external_read(source);
        }
        if input.provider == ProviderKind::DeepSeek
            && let Some(context) = context::pending_context_message(conversation)
        {
            if let Some(writer) = history_writer.as_deref_mut() {
                writer.append_message(&context)?;
            }
            prepared_images.conversation.messages.push(context.clone());
            conversation.messages.push(context);
        }
        // The persisted messages this request is built from; the usage
        // anchor measures against them.
        let request_message_count = conversation.messages.len();

        let model_conversation =
            conversation_with_hook_context(&prepared_images.conversation, &pre_model_outcome);
        let mut model_conversation = conversation_with_runtime_system_messages(
            &model_conversation,
            input.runtime_system_messages,
        );
        if input.provider == ProviderKind::DeepSeek {
            deepanvil_provider::deepseek_http::bind_replay_source(&mut model_conversation, conversation);
        }
        let measurement = context::measure_prompt(&model_conversation, input.provider_config);
        let request_config = context::with_request_reply_budget(
            input.provider_config,
            input.context_config,
            measurement.tokens,
        );
        if input.provider == ProviderKind::DeepSeek
            && let Some(writer) = history_writer.as_deref_mut()
        {
            let checkpoint = deepanvil_provider::prompt_cache::checkpoint_for_deepseek_transcript(
                &model_conversation,
                input.provider_config,
            )
            .map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("failed to calculate DeepSeek prompt-cache checkpoint: {error}"),
                )
            })?;
            if let Some(checkpoint) = checkpoint {
                writer.append_prompt_cache_checkpoint(
                    input.turn_context.turn_id.clone(),
                    checkpoint,
                )?;
            }
        }
        // The read-only final report is asked for through a bounded request.
        // After an empty reply the provider asks again only for a turn, so the
        // policy of the report has the runtime do it, once.
        let final_report =
            crate::investigation_convergence::summary_prompt_present(&model_conversation);
        let retry_policy = if final_report {
            ProviderRetryPolicy::for_final_report()
        } else {
            ProviderRetryPolicy::default()
        };
        // Refresh live wall time after hooks/image preparation before deriving
        // the request deadline from the operation's remaining budget.
        let _ = input.operation.controller.sync_wall_time();
        let remaining_wall_time = input
            .operation
            .controller
            .spec()
            .max_wall_time_ms
            .map(|limit| {
                Duration::from_millis(
                    limit.saturating_sub(input.operation.controller.usage().wall_time_ms),
                )
            });
        let retry_deadline = retry_deadline_from_remaining(Instant::now(), remaining_wall_time);
        let retry_budget = deepanvil_provider::http_client::RetryBudget::new(
            5,
            Duration::from_secs(120),
            retry_deadline,
        );
        let request_started = Instant::now();
        let mut first_delta = None;
        let mut completed_attempts = 0_u32;
        let mut failed_attempt_usage = None;
        let mut retry_report_error = None;
        let mut attempt_usage;
        let (mut response, response_identity, delivered) = loop {
            completed_attempts = completed_attempts.saturating_add(1);
            let sends_before = retry_budget.attempts();
            let response_identity = ModelResponseIdentity::new(input.turn_context.turn_id.clone());
            #[cfg(test)]
            if let Some(writer) = history_writer.as_ref() {
                request_observation::publish(
                    writer.path(),
                    input.turn_context.prompt,
                    &model_conversation.messages,
                );
            }
            let mut stream = if final_report {
                deepanvil_provider::start_streaming_bounded_with_retry_budget(
                    input.provider,
                    &model_conversation,
                    &request_config,
                    input.cancel.clone(),
                    crate::investigation_convergence::FINAL_REPORT_MAX_TOKENS,
                    crate::investigation_convergence::FINAL_REPORT_TIMEOUT,
                    retry_budget.clone(),
                )
            } else {
                deepanvil_provider::start_streaming_with_retry_budget(
                    input.provider,
                    &model_conversation,
                    &request_config,
                    input.cancel.clone(),
                    retry_budget.clone(),
                )
            };
            let mut step_batcher = ProviderStepBatcher::new(
                input.turn_context.provider_response_ingress(),
                &response_identity,
                input.cancel,
            );
            let response = loop {
                match stream.recv_timeout(Duration::from_millis(10)) {
                    Ok(ProviderStreamEvent::Step(delivery)) => {
                        if retry_report_error.is_some() {
                            continue;
                        }
                        if first_delta.is_none() {
                            let kind = match delivery.step() {
                                ProviderStep::ReasoningDelta(text) if !text.is_empty() => {
                                    Some("reasoning")
                                }
                                ProviderStep::MessageDelta(text) if !text.is_empty() => {
                                    Some("text")
                                }
                                ProviderStep::ToolCallProgress(_) | ProviderStep::ToolCall(_) => {
                                    Some("tool")
                                }
                                _ => None,
                            };
                            if let Some(kind) = kind {
                                first_delta = Some((elapsed_millis(request_started), kind));
                            }
                        }
                        if let ProviderStep::Retry(retry) = delivery.step() {
                            let reported = (|| {
                                step_batcher.flush()?;
                                if let Some(ingress) =
                                    input.turn_context.provider_response_ingress()
                                {
                                    ingress.commit_provider_step(
                                        &response_identity,
                                        delivery.step(),
                                    )?;
                                }
                                if let Some(retry) = retry
                                    && emit_deltas
                                {
                                    sink.emit(events.provider_retry(retry))?;
                                }
                                Ok(())
                            })();
                            if let Err(error) = reported {
                                retry_report_error = Some(error);
                                // Stop the next send and collect the worker's billed usage.
                                stream.cancel();
                            }
                            continue;
                        }
                        step_batcher.push(delivery.step().clone())?;
                        emit_provider_delta(
                            delivery.step(),
                            &response_identity,
                            None,
                            emit_deltas,
                            events,
                            sink,
                        )?;
                    }
                    Ok(ProviderStreamEvent::Completed(response)) => break response,
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        if retry_report_error.is_none() {
                            step_batcher.flush_if_due()?;
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        break provider_stream_disconnected_response();
                    }
                }
                if retry_report_error.is_none()
                    && input
                        .turn_context
                        .provider_suspension_control
                        .is_some_and(|control| control.take_suspension_request())
                {
                    step_batcher.flush()?;
                    return Ok(RuntimeProviderTurnOutput::Suspended(
                        RuntimeProviderSuspension::new(
                            stream,
                            input.provider_config.model.clone(),
                            response_identity,
                            step_batcher.delivered,
                        )
                        .with_operation(
                            crate::provider_stream::SuspendedOperationHandle {
                                journal_path: input.operation.journal.path().to_path_buf(),
                                operation_id: input.operation.journal.operation_id().to_string(),
                                budget_spec: *input.operation.controller.spec(),
                            },
                        ),
                    ));
                }
            };
            attempt_usage = stream.attempt_usage(&response);
            if retry_report_error.is_some() {
                break (response, response_identity, step_batcher.delivered);
            }
            step_batcher.flush()?;
            let mut delivered = step_batcher.delivered;

            let Some(error) = response.error() else {
                break (response, response_identity, delivered);
            };
            let ProviderRetryDecision::RetryAfter(delay) =
                retry_policy.decide_with_budget(error, completed_attempts, &retry_budget)
            else {
                break (response, response_identity, delivered);
            };
            if retry_budget.attempts() == sends_before {
                break (response, response_identity, delivered);
            }
            let ingress = input.turn_context.provider_response_ingress();
            let waited = retry_budget.wait_before_retry(delay, input.cancel, error, |retry| {
                if let Some(ingress) = ingress {
                    ingress.commit_provider_attempt_failure(&response_identity, &retry)?;
                }
                // The scheduled retry supersedes this attempt’s delivered text.
                delivered.content.clear();
                if emit_deltas {
                    sink.emit(events.provider_retry(&retry))?;
                }
