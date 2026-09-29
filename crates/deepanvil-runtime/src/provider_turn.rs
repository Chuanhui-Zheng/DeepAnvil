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
                Ok(())
            });
            match waited.and_then(|waited| {
                if !waited || input.cancel.is_cancelled() {
                    return Ok(false);
                }
                if let Some(ingress) = ingress {
                    ingress.commit_provider_step(&response_identity, &ProviderStep::Retry(None))?;
                }
                Ok(true)
            }) {
                Ok(true) => merge_provider_usage(&mut failed_attempt_usage, response.usage),
                Ok(false) => break (response, response_identity, delivered),
                Err(error) => {
                    retry_report_error = Some(error);
                    break (response, response_identity, delivered);
                }
            }
        };
        let observation = crate::model_response::ProviderResponseObservation {
            elapsed_ms: elapsed_millis(request_started),
            first_delta_ms: first_delta.map(|(ms, _)| ms),
            first_delta_kind: first_delta.map(|(_, kind)| kind),
        };
        merge_provider_usage(&mut response.usage, failed_attempt_usage);
        if retry_report_error.is_none() && response.error().is_none() {
            record_request_usage_anchor(
                conversation,
                attempt_usage,
                measurement.estimated,
                request_message_count,
            );
        }

        let mut usage_error = None;
        let mut budget_stop = None;
        let usage_settlement = (|| -> io::Result<()> {
            if let Some(usage) = response.usage
                && !usage.is_empty()
            {
                let spent_before =
                    crate::cost::usd_to_micros(cost_tracker.totals().estimated_cost_usd);
                // The operation's controller owns the cost dimension; the legacy
                // actor-side ceiling check is disabled here so every dimension is
                // enforced by the one controller (and journaled with the terminal).
                let totals = match input.actor.record_usage(usage, cost_tracker, None) {
                    Ok(totals) => totals,
                    Err(error) => {
                        usage_error = Some(error);
                        cost_tracker.totals()
                    }
                };
                let spent_total = crate::cost::usd_to_micros(totals.estimated_cost_usd);
                // Derive this exchange's delta from the in-memory tracker before
                // and after record_usage. The operation controller may have been
                // restored from a journal with a different cumulative baseline.
                let delta = spent_total.saturating_sub(spent_before);
                if delta > 0 {
                    let accounting_id = format!(
                        "provider-response:{}",
                        response_identity.item_ids.agent_message_item_id()
                    );
                    match input
                        .operation
                        .record_cost_usd_micros(delta, &accounting_id)?
                    {
                        Ok(()) => {}
                        Err(stop) => budget_stop = Some(stop),
                    }
                }
                if emit_deltas {
                    if retry_report_error.is_none() {
                        sink.emit(events.usage_updated(totals))?;
                    }
                    if let Some(writer) = history_writer.as_deref_mut() {
                        writer.append_usage(totals)?;
                    }
                    if retry_report_error.is_some() {
                        sink.emit(events.usage_updated(totals))?;
                    }
                    if let Some(attempt_usage) = attempt_usage.filter(|usage| !usage.is_empty())
                        && response.error().is_none()
                    {
                        sink.emit(events.context_updated(
                            attempt_usage.input_tokens as usize,
                            input.context_config.soft_limit(),
                        ))?;
                    }
                }
            }
            Ok(())
        })();
        if let Some(error) = retry_report_error {
            if let Err(settlement_error) = usage_settlement {
                tracing::warn!(%settlement_error, "could not finish provider usage settlement");
            }
            return Err(error);
        }
        usage_settlement?;

        // Wall time is synced after EVERY completed provider exchange —
        // a provider that returns no usage (or fails after a long request)
        // must still land a wall-time stop promptly, not only at the next
        // turn admit.
        if budget_stop.is_none() {
            match input.operation.sync_wall_time()? {
                Ok(()) => {}
                Err(stop) => budget_stop = Some(stop),
            }
        }

        if input.cancel.is_cancelled() {
            record_cut_short_reply(
                delivered,
                &response_identity,
                CutShort::Interrupted,
                &input.turn_context,
                conversation,
                events,
                sink,
            )?;
            return cancelled_provider_turn(emit_deltas, events, sink);
        }
        if let Some(stop) = budget_stop {
            // Commit the stop durably before surfacing: the session
            // checkpoint (real durable message boundary) first, then the
            // journal's checkpoint + terminal. The surfaced terminal carries
            // the real checkpoint and resumability.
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
                message: format!(
                    "budget stopped: {} (turns={}, tool_calls={})",
                    stop.reason.as_str(),
                    stop.usage.turns,
                    stop.usage.tool_calls
                ),
                max_cost_usd_micros: 0,
                terminal: Some(terminal),
            }));
        }
        if let Some(error) = usage_error {
            return Ok(RuntimeProviderTurnOutput::terminal(error));
        }

        if let Some(warning) = input.actor.run_post_model_hook_with_cancel(
            input.hooks,
            &cwd_display,
            response.usage.as_ref(),
            Some(input.cancel),
        ) && emit_deltas
        {
            sink.emit(events.error(&warning))?;
        }
        if input.cancel.is_cancelled() {
            record_cut_short_reply(
                delivered,
                &response_identity,
                CutShort::Interrupted,
                &input.turn_context,
                conversation,
                events,
                sink,
            )?;
            return cancelled_provider_turn(emit_deltas, events, sink);
        }

        if let Some(partial) = response
            .error()
            .and_then(|error| error.partial_reply.clone())
        {
            record_cut_short_reply(
                partial,
                &response_identity,
                CutShort::OutputLimit,
                &input.turn_context,
                conversation,
                events,
                sink,
            )?;
        }

        let mut response = RuntimeModelResponse::from_parts(response, response_identity);
        response.attempt_usage = attempt_usage;
        response.observation = Some(observation);
        response.delivered = Some(delivered);
        Ok(RuntimeProviderTurnOutput::response(response))
    }

    pub(crate) fn handle_provider_error<W: io::Write>(
        &mut self,
        response: &ProviderResponse,
        compaction: &mut RuntimeCompactionStep<'_, W>,
        conversation: &mut Conversation,
        compaction_retry: &RuntimeCompactionRetryState,
    ) -> io::Result<RuntimeProviderErrorOutcome> {
        let provider_error = response.steps.iter().find_map(|step| match step {
            ProviderStep::Error(message) => Some(message.clone()),
            _ => None,
        });

        let Some(error) = provider_error else {
            return Ok(RuntimeProviderErrorOutcome::NoError);
        };

        match RuntimeCompactionPolicy::decide_for_provider_error(&error, compaction_retry) {
            RuntimeCompactionRetryDecision::CompactAndRetry { trigger, reason: _ } => {
                if compaction.compact_after_provider_error_retry(conversation, trigger)? {
                    Ok(RuntimeProviderErrorOutcome::ContinueAfterCompaction)
                } else {
                    let message = crate::compaction::unrecoverable_overflow_message(&error.message);
                    compaction.emit_error(&message)?;
                    Ok(RuntimeProviderErrorOutcome::Failed(message))
                }
            }
            RuntimeCompactionRetryDecision::SurfaceError => {
                compaction.emit_error(&error.message)?;
                Ok(RuntimeProviderErrorOutcome::Failed(error.message))
            }
        }
    }
}

impl RuntimeProviderResponseStep {
    pub(crate) fn new() -> Self {
        Self
    }

    pub(crate) fn handle<W: io::Write>(
        &mut self,
        response: RuntimeModelResponse,
        input: RuntimeProviderResponseInput<'_, W>,
        executors: RuntimeProviderResponseExecutors,
    ) -> io::Result<RuntimeProviderResponseOutcome> {
        let mut response = response;
        let RuntimeProviderResponseInput {
            step_context,
            sampling_state,
            operation,
            io,
        } = input;
        let RuntimeProviderResponseIo {
            events,
            sink,
            conversation,
            mut history_writer,
            cost_tracker,
            background_workflows,
            checkpoint_observer,
        } = io;
        let RuntimeProviderResponseExecutors {
            workflow_child_executor,
            batch_child_executor,
        } = executors;
        let step_snapshot = step_context.snapshot();
        let delivered = response.delivered.take();
        if let Some(ingress) = step_snapshot.turn_context.provider_response_ingress() {
            // The ingress answers with the names the surface recorded: a tool
            // call whose provider id the session already used is renamed there
            // (issue #67), and the conversation must use the same name.
            if let Err(error) = ingress.commit_response(&mut response) {
                if error.kind() == io::ErrorKind::Interrupted
                    && step_snapshot.capabilities.cancel.is_cancelled()
                    && let Some(delivered) = delivered
                {
                    record_cut_short_reply(
                        delivered,
                        &response.identity,
                        CutShort::Interrupted,
                        &step_snapshot.turn_context,
                        conversation,
                        events,
                        sink,
                    )?;
                }
                return Err(error);
            }
        }
        let completed_response = response.completed();
        let mut completion_event = events.model_response_completed(&completed_response);
        attach_provider_observation(&mut completion_event, &response);
        let response = response.response;
        // Validate before publishing; a failed semantic append must not leave
        // a live-only assistant message or advance the plan's assistant age.
        if !assistant_message_has_payload(
            completed_response.assistant_content.as_deref(),
            &completed_response.tool_calls,
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "assistant response did not contain content or tool calls",
            ));
        }
        if step_snapshot.turn_context.emit_deltas {
            if !events.has_publication_store()
                && let Some(writer) = history_writer.as_deref_mut()
            {
                writer.append_message(&completed_response.assistant_message())?;
            }
            sink.emit(completion_event)?;
        }
        record_assistant_response_for_agent(
            conversation,
            &completed_response,
            false,
            events,
            sink,
        )?;
        if response.tool_calls.is_empty() {
            let final_message = response.assistant_content.clone();
            return Ok(RuntimeProviderResponseOutcome::Success { final_message });
        }

        let tool_requests = tool_requests_from_provider_steps(&response.steps);
        let instructions = step_snapshot.capabilities().instructions;
        let outcome = run_tool_turns(RuntimeToolTurnsContext {
            step_context,
            sampling_state,
            operation: Some(operation),
            io: RuntimeToolTurnsIo {
                events,
                sink,
                conversation,
                history_writer: history_writer.as_deref_mut(),
                cost_tracker,
                background_workflows,
            },
            tool_requests: &tool_requests,
            checkpoint_observer,
            executors: RuntimeToolTurnsExecutors {
                workflow_child_executor,
                batch_child_executor,
            },
        });
        instructions.append_nested_for_touches(conversation, history_writer);
        match outcome? {
            ToolTurnOutcome::Continue => Ok(RuntimeProviderResponseOutcome::Continue),
            ToolTurnOutcome::Return {
                status,
                error,
                terminal,
            } => Ok(RuntimeProviderResponseOutcome::Return {
                status,
                error,
                terminal,
            }),
        }
    }
}

impl RuntimeProviderResponseResultStep {
    pub(crate) fn new() -> Self {
        Self
    }

    pub(crate) fn fold(
        &self,
        outcome: RuntimeProviderResponseOutcome,
    ) -> RuntimeProviderResponseResult {
        match outcome {
            RuntimeProviderResponseOutcome::Continue => RuntimeProviderResponseResult::Continue,
            RuntimeProviderResponseOutcome::Success { final_message } => {
                RuntimeProviderResponseResult::Return(AgentLoopResult::success(final_message))
            }
            RuntimeProviderResponseOutcome::Return {
                status,
                error,
                terminal,
            } => {
                let mut result = match status {
                    RunStatus::Blocked { blocker } => AgentLoopResult::blocked(blocker),
                    status => {
                        AgentLoopResult::terminal(status, TurnEndReason::Unclassified, error, None)
                    }
                };
                if let Some(terminal) = terminal {
                    result.terminal = terminal;
                }
                RuntimeProviderResponseResult::Return(result)
            }
        }
    }
}

impl RuntimeTurnProviderCycleStep {
    pub(crate) fn new() -> Self {
        Self {
            provider_error_step: RuntimeProviderErrorStep::new(),
        }
    }

    pub(crate) fn run<W: io::Write>(
        &mut self,
        mut input: RuntimeProviderCycleInput<'_, '_, W>,
        workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
        batch_child_executor: ChildAgentExecutor<io::Sink>,
    ) -> io::Result<RuntimeTurnProviderCycleResult> {
        let capabilities = input.capabilities;
        let turn_context = input.turn_context.clone();
        let emit_deltas = turn_context.emit_deltas;
        let continuation = input.continuation.take();
        let preapproved_tool_call_id = continuation
            .as_ref()
            .and_then(RuntimeTurnContinuation::preapproved_tool_call_id)
            .map(str::to_string);
        let preapproved_patch = continuation
            .as_ref()
            .and_then(|continuation| continuation.response.background_patch)
            .and_then(|patch| patch.fingerprint);
        let preapproved_kind = continuation
            .as_ref()
            .and_then(|continuation| continuation.preapproved_kind);
        let response = if let Some(continuation) = continuation {
            continuation.response
        } else {
            let provider_turn = {
                let (conversation, history_writer) = input.conversation.parts_mut();
                RuntimeProviderTurnStep::new().run(RuntimeProviderTurnInput {
                    actor: input.actor,
                    operation: &mut *input.operation,
                    provider: input.provider,
                    runtime_system_messages: input.runtime_system_messages,
                    provider_config: input.turn_provider_config,
                    image_route: input.image_route,
                    turn_context: turn_context.clone(),
                    hooks: capabilities.hooks,
                    cancel: capabilities.cancel,
                    context_config: input.context_config,
                    io: RuntimeProviderTurnIo {
                        conversation,
                        cost_tracker: input.cost_tracker,
                        events: input.events,
                        sink: input.sink,
                        history_writer,
                    },
                })?
            };
            match RuntimeProviderTurnResultResultStep::new().fold(
                RuntimeProviderTurnResultStep::new().fold(
                    provider_turn,
                    input.events,
                    input.sink,
                    emit_deltas,
                )?,
            ) {
                RuntimeProviderTurnResultResult::Response(response) => response,
                RuntimeProviderTurnResultResult::Return(result) => {
                    return Ok(RuntimeTurnProviderCycleResult::Return(result));
                }
                RuntimeProviderTurnResultResult::Suspended(suspension) => {
                    return Ok(RuntimeTurnProviderCycleResult::Suspended(suspension));
                }
            }
        };

        let provider_error_outcome = {
            let (conversation, history_writer) = input.conversation.parts_mut();
            self.provider_error_step.handle(
                &response.response,
                &mut RuntimeCompactionStep::new(
                    input.provider,
                    input.context_config,
                    input.turn_provider_config,
                    turn_context.clone(),
                    capabilities.hooks,
                    input.events,
                    input.sink,
                    history_writer,
                )
                .with_cancel(capabilities.cancel)
                .with_deadline(input.operation.remaining_deadline()?)
                .with_cost_tracker(input.cost_tracker)
                .with_operation(input.operation),
                conversation,
            )?
        };
        if let Err(stop) = input.operation.sync_wall_time()? {
            let (_, history_writer) = input.conversation.parts_mut();
            let terminal = input.operation.commit_budget_stop_with_boundary(
                turn_context.turn_id.as_str(),
                input.events.run_id(),
                history_writer,
                &input.cost_tracker.totals(),
                None,
                stop,
            )?;
            return Ok(RuntimeTurnProviderCycleResult::Return(
                AgentLoopResult::budget_stop(terminal, stop),
            ));
        }
        if let RuntimeProviderErrorStepOutcome::Failed(error) = &provider_error_outcome
            && let Some(ingress) = turn_context.provider_response_ingress()
        {
            ingress.commit_provider_failure(&response.identity, &error.message)?;
        }
        if matches!(
            &provider_error_outcome,
            RuntimeProviderErrorStepOutcome::ContinueAfterCompaction
        ) {
            record_provider_retry(
                capabilities.task_registry,
                turn_context
                    .task_id
                    .as_deref()
                    .or(turn_context.root_task_id),
                input.events,
                input.sink,
            )?;
        }
        match RuntimeProviderErrorResultStep::new().fold(provider_error_outcome) {
            RuntimeProviderErrorResult::ContinueLoop => {
                return Ok(RuntimeTurnProviderCycleResult::ContinueLoop);
            }
            RuntimeProviderErrorResult::Return(result) => {
                return Ok(RuntimeTurnProviderCycleResult::Return(result));
            }
            RuntimeProviderErrorResult::ContinueTurn => {}
        }

        let (conversation, history_writer, checkpoint_observer) =
            input.conversation.parts_mut_with_checkpoint_observer();
        let mut kernel = RuntimeTurnKernel::from_extension_stores(input.extensions.stores());
        kernel.set_preapproved_tool_call_id(
            preapproved_tool_call_id,
            preapproved_patch,
            preapproved_kind,
        );
        let step_context =
            RuntimeStepContext::from_snapshot(RuntimeStepSnapshot::new_with_capabilities(
                input.config,
                turn_context,
                input.tool_policy,
                input.policy,
                capabilities,
            ));
        let response_input = kernel.provider_response_input(
            step_context,
            input.extensions.registry(),
            &mut *input.operation,
            input.events,
            input.sink,
            conversation,
            history_writer,
            input.cost_tracker,
            input.background_workflows,
            checkpoint_observer,
        );
        self.handle_response(
            response,
            response_input,
            RuntimeProviderResponseExecutors {
                workflow_child_executor,
                batch_child_executor,
            },
        )
    }

    pub(crate) fn handle_response<W: io::Write>(
        &mut self,
        response: RuntimeModelResponse,
        input: RuntimeProviderResponseInput<'_, W>,
        executors: RuntimeProviderResponseExecutors,
    ) -> io::Result<RuntimeTurnProviderCycleResult> {
        let provider_response_outcome =
            RuntimeProviderResponseStep::new().handle(response, input, executors)?;

        Ok(
            match RuntimeProviderResponseResultStep::new().fold(provider_response_outcome) {
                RuntimeProviderResponseResult::Continue => {
                    RuntimeTurnProviderCycleResult::ContinueTurn
                }
                RuntimeProviderResponseResult::Return(result) => {
                    RuntimeTurnProviderCycleResult::Return(result)
                }
            },
        )
    }
}

fn record_cut_short_reply<W: io::Write>(
    partial: PartialReply,
    identity: &ModelResponseIdentity,
    reason: CutShort,
    turn_context: &RuntimeTurnContext<'_>,
    conversation: &mut Conversation,
    events: &mut EventFactory,
    sink: &mut EventSink<W>,
) -> io::Result<()> {
    let Some(mut response) = cut_short_response(partial, identity, reason) else {
        return Ok(());
    };
    if let Some(ingress) = turn_context.provider_response_ingress() {
        match ingress.commit_response(&mut response) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => return Ok(()),
            Err(error)
                if reason == CutShort::Interrupted
                    && matches!(
                        error.kind(),
                        io::ErrorKind::NotConnected | io::ErrorKind::BrokenPipe
                    ) =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        }
    }
    let completed = response.completed();
    if turn_context.emit_deltas {
        sink.emit(events.model_response_completed(&completed))?;
    }
    record_assistant_response_for_agent(conversation, &completed, false, events, sink)
}

pub(crate) fn cut_short_response(
    partial: PartialReply,
    identity: &ModelResponseIdentity,
    reason: CutShort,
) -> Option<RuntimeModelResponse> {
    if !partial_reply_has_visible_text(&partial.content) {
        return None;
    }
    let mut response = RuntimeModelResponse::from_parts(
        ProviderResponse {
            steps: Vec::new(),
            assistant_content: Some(partial.content),
            assistant_reasoning: partial.reasoning,
            tool_calls: Vec::new(),
            usage: None,
        },
        identity.clone(),
    );
    response.cut_short = Some(reason);
    Some(response)
}

pub(crate) fn partial_reply_has_visible_text(content: &str) -> bool {
    use deepanvil_core::proposed_plan::{ProposedPlanSegment, ProposedPlanStreamParser};

    let mut parser = ProposedPlanStreamParser::default();
    let segments = parser.push(content);
    segments
        .into_iter()
        .chain(parser.finish())
        .any(|segment| match segment {
            ProposedPlanSegment::Agent(text) | ProposedPlanSegment::Plan(text) => {
                !text.trim().is_empty()
            }
        })
}

fn record_provider_retry<W: io::Write>(
    task_registry: &TaskRegistry,
    root_task_id: Option<&str>,
    events: &mut EventFactory,
    sink: &mut EventSink<W>,
) -> io::Result<()> {
    let Some(task_id) = root_task_id else {
        return Ok(());
    };
    task_registry
        .record_retry(
            task_id,
            "provider context limit reached; compacted context and retrying",
        )
        .map_err(io::Error::other)?;
    let task = task_registry.summary(task_id).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("root task '{task_id}' disappeared after recording retry"),
        )
    })?;
    sink.emit(events.task_status_updated(&task))
}

fn cancelled_provider_turn<W: io::Write>(
    _emit_deltas: bool,
    _events: &mut EventFactory,
    _sink: &mut EventSink<W>,
) -> io::Result<RuntimeProviderTurnOutput> {
    Ok(RuntimeProviderTurnOutput::terminal(RuntimeTurnStartError {
        status: RunStatus::Cancelled,
        reason: TurnEndReason::Cancelled,
        message: "turn cancelled".to_string(),
        max_cost_usd_micros: 0,
        terminal: None,
    }))
}

fn provider_stream_disconnected_response() -> ProviderResponse {
    ProviderResponse {
        steps: vec![ProviderStep::Error(ProviderError::new(
            ProviderErrorKind::Transport,
            "provider stream disconnected before completion",
        ))],
        assistant_content: None,
        assistant_reasoning: None,
        tool_calls: Vec::new(),
        usage: None,
    }
}

fn merge_provider_usage(total: &mut Option<Usage>, usage: Option<Usage>) {
    let Some(usage) = usage else {
        return;
    };
    let total = total.get_or_insert_with(Usage::default);
    total.input_tokens = total.input_tokens.saturating_add(usage.input_tokens);
    total.output_tokens = total.output_tokens.saturating_add(usage.output_tokens);
    total.cache_tokens = total.cache_tokens.saturating_add(usage.cache_tokens);
}

/// Anchors the next request's measurement on this one: the provider's prompt
/// count for the attempt that answered, against DeepAnvil's estimate of the same
/// request. Usage merged across failed attempts would overstate the prompt,
/// so callers pass the answering attempt's usage.
pub(crate) fn record_request_usage_anchor(
    conversation: &mut Conversation,
    usage: Option<deepanvil_core::provider_types::Usage>,
    estimated: usize,
    message_count: usize,
) {
    match usage.filter(|usage| usage.input_tokens > 0) {
        Some(usage) => {
            conversation.record_usage_anchor(usage.input_tokens, estimated, message_count)
        }
        None => conversation.clear_usage_anchor(),
    }
}

fn emit_provider_delta<W: io::Write>(
    step: &ProviderStep,
    identity: &ModelResponseIdentity,
    semantic_ingress: Option<&dyn crate::runtime_surface::RuntimeProviderResponseIngress>,
    emit_deltas: bool,
    events: &mut EventFactory,
    sink: &mut EventSink<W>,
) -> io::Result<()> {
    if let Some(ingress) = semantic_ingress {
        ingress.commit_provider_step(identity, step)?;
    }
    if !emit_deltas {
        return Ok(());
    }
    match step {
        ProviderStep::ReasoningDelta(text) => {
            let _ = sink.emit(events.assistant_reasoning_delta(identity, text));
        }
        ProviderStep::MessageDelta(text) => {
            let _ = sink.emit(events.assistant_message_delta(identity, text));
        }
        ProviderStep::ToolCallProgress(progress) => {
            let _ = sink.emit(events.tool_call_progress(progress));
        }
        ProviderStep::ReplayState(replay) => {
            let _ = sink.emit(events.provider_replay_updated(replay));
        }
        _ => {}
    }
    Ok(())
}

impl RuntimeProviderTurnOutput {
    fn response(response: RuntimeModelResponse) -> Self {
        Self::Response(response)
    }

    fn terminal(error: RuntimeTurnStartError) -> Self {
        Self::Terminal(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Mutex;

    use deepanvil_core::approval_rules::PermissionRules;
    use deepanvil_core::approval_types::ApprovalMode;
    use deepanvil_core::config::{
        HistoryMode, ModelRuntimeConfig, OutputFormat, ThemeName, ToolConfig, WorkflowConfig,
    };
    use deepanvil_core::conversation::{Conversation, Message};
    use deepanvil_core::external_config::ExternalToolConfig;
    use deepanvil_core::hook_types::HookConfig;
    use deepanvil_core::mcp_types::McpServerConfig;
    use deepanvil_core::model::ModelSelection;
    use deepanvil_core::subagent_config::SubagentConfig;

    use crate::agent_child::{ChildAgentRequest, ChildAgentResult, ChildAgentRuntime};
    use crate::tool_execution::policy_for_tool_execution;

    #[derive(Debug)]
    struct FailingProviderStepIngress;

    impl crate::runtime_surface::RuntimeProviderResponseIngress for FailingProviderStepIngress {
        fn commit_response(&self, _response: &mut RuntimeModelResponse) -> io::Result<()> {
            Ok(())
        }

        fn commit_provider_step(
            &self,
            _identity: &ModelResponseIdentity,
            _step: &ProviderStep,
        ) -> io::Result<()> {
            Err(io::Error::other("semantic stream unavailable"))
        }

        fn commit_tool_results(
            &self,
            _results: &[deepanvil_core::tool_types::ToolResult],
        ) -> io::Result<()> {
            Ok(())
        }
    }

    fn runtime_response(response: ProviderResponse) -> RuntimeModelResponse {
        RuntimeModelResponse::new(response, deepanvil_core::thread_identity::TurnId::new())
    }

    fn response_identity() -> ModelResponseIdentity {
        ModelResponseIdentity::new(deepanvil_core::thread_identity::TurnId::new())
    }

    #[derive(Debug)]
    struct ClosedProviderIngress(io::ErrorKind);

    impl crate::runtime_surface::RuntimeProviderResponseIngress for ClosedProviderIngress {
        fn commit_response(&self, _: &mut RuntimeModelResponse) -> io::Result<()> {
            Err(io::Error::new(self.0, "runtime thread is shutting down"))
        }

        fn commit_provider_step(
            &self,
            _: &ModelResponseIdentity,
            _: &ProviderStep,
        ) -> io::Result<()> {
            Err(io::Error::new(self.0, "runtime thread is shutting down"))
        }

        fn commit_tool_results(&self, _: &[deepanvil_core::tool_types::ToolResult]) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn provider_step_batcher_preserves_cancellation_when_publication_fails() {
        for kind in [
            io::ErrorKind::NotConnected,
            io::ErrorKind::BrokenPipe,
            io::ErrorKind::Other,
        ] {
            for cancelled in [false, true] {
                let ingress = ClosedProviderIngress(kind);
                let identity = response_identity();
                let cancel = CancelToken::new();
                if cancelled {
                    cancel.cancel();
                }
                let mut batcher = ProviderStepBatcher::new(Some(&ingress), &identity, &cancel);
                batcher.delivered.content = "earlier text".to_string();
                let result = batcher
