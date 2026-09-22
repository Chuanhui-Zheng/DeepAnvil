use std::io;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::OutputFormat;
use deepanvil_core::event_schema::EventFactory;
use deepanvil_core::event_sink::{EventObserver, EventSink};
use deepanvil_core::hook_types::HookEvent;
use deepanvil_core::provider_types::{
    ProviderError, ProviderErrorKind, ProviderResponse, ProviderStep, Usage,
};
use deepanvil_core::subagent_types::SubagentType;
use deepanvil_provider::{ProviderConfig, context};

use crate::budget_controller::BudgetClock;
use crate::cost::CostTracker;
use crate::hooks::{HookContext, HookRunner, conversation_with_hook_context};
use crate::lifecycle::RuntimeTurnContext;
use crate::session::InteractiveSession;
use crate::thread_store::SessionWriter;
use deepanvil_core::conversation::Conversation;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeCompactionTrigger {
    SoftLimit,
    HardLimit,
    Overflow,
    PromptTooLong,
}

impl RuntimeCompactionTrigger {
    pub(crate) fn reason(self) -> RuntimeCompactionReason {
        match self {
            Self::SoftLimit => RuntimeCompactionReason::ApproachingContextLimit,
            Self::HardLimit | Self::Overflow => RuntimeCompactionReason::ExceededContextLimit,
            Self::PromptTooLong => RuntimeCompactionReason::PromptTooLongRecovery,
        }
    }

    /// A request with no room for a minimal reply, and one the provider
    /// rejected as too long, must make room: they force a real reduction.
    /// Pressure past the hard line is ordinary compaction; at the default Max
    /// effort that line is the soft line.
    fn is_emergency(self) -> bool {
        matches!(self, Self::Overflow | Self::PromptTooLong)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeCompactionStrategy {
    LocalTruncation,
    RemoteSummary,
    /// The compacted history did not shrink and was discarded: the history
    /// stays as it was.
    None,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeCompactionReason {
    ApproachingContextLimit,
    ExceededContextLimit,
    PromptTooLongRecovery,
}

impl RuntimeCompactionReason {
    pub(crate) fn status_text(&self) -> &'static str {
        match self {
            Self::ApproachingContextLimit => "compacted context near token limit",
            Self::ExceededContextLimit => "compacted context at token limit",
            Self::PromptTooLongRecovery => "compacted context after prompt-too-long",
        }
    }

    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::ApproachingContextLimit => "approaching_context_limit",
            Self::ExceededContextLimit => "exceeded_context_limit",
            Self::PromptTooLongRecovery => "prompt_too_long_recovery",
        }
    }
}

impl RuntimeCompactionStrategy {
    pub(crate) fn from_compaction_kind(kind: &context::CompactionKind) -> Self {
        match kind {
            context::CompactionKind::LocalTruncation => Self::LocalTruncation,
            context::CompactionKind::RemoteSummary(_) => Self::RemoteSummary,
        }
    }

    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::LocalTruncation => "local_truncation",
            Self::RemoteSummary => "remote_summary",
            Self::None => "none",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RuntimeCompactionDetails {
    pub(crate) trigger: RuntimeCompactionTrigger,
    pub(crate) reason: RuntimeCompactionReason,
    pub(crate) strategy: RuntimeCompactionStrategy,
    pub(crate) before_messages: usize,
    pub(crate) after_messages: usize,
    pub(crate) collapsed_messages: usize,
    pub(crate) status_text: &'static str,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RuntimeCompactionRetryState {
    prompt_too_long_retried: bool,
}

impl RuntimeCompactionRetryState {
    pub(crate) fn record_prompt_too_long_retry(&mut self) {
        self.prompt_too_long_retried = true;
    }

    #[cfg(test)]
    pub(crate) fn has_prompt_too_long_retry(&self) -> bool {
        self.prompt_too_long_retried
    }

    pub(crate) fn reset(&mut self) {
        self.prompt_too_long_retried = false;
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TuiAgentTurnCompactionState {
    retry: RuntimeCompactionRetryState,
}

impl TuiAgentTurnCompactionState {
    pub fn new() -> Self {
        Self::default()
    }
}

pub struct TuiAgentTurnCompactionInput<'a, W: io::Write> {
    pub provider: deepanvil_core::config::ProviderKind,
    pub context_config: &'a context::ContextConfig,
    pub provider_config: &'a ProviderConfig,
    pub cwd: &'a Path,
    pub prompt: &'a str,
    pub subagent_depth: u32,
    pub subagent_type: &'a SubagentType,
    pub emit_deltas: bool,
    pub cancel: &'a CancelToken,
    pub events: &'a mut EventFactory,
    pub event_observer: Option<Arc<dyn EventObserver>>,
    pub writer: &'a mut W,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TuiAgentTurnCompactionOutcome {
    pub used_tokens: usize,
    pub limit_tokens: usize,
    pub compacted: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TuiAgentProviderErrorAction {
    NoError,
    RetryAfterCompaction,
    SurfaceError(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeCompactionRetryDecision {
    CompactAndRetry {
        trigger: RuntimeCompactionTrigger,
        reason: RuntimeCompactionReason,
    },
    SurfaceError,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RuntimeCompactionOutcome {
    trigger: RuntimeCompactionTrigger,
    before_messages: usize,
    after_messages: usize,
    strategy: RuntimeCompactionStrategy,
    observation: Option<serde_json::Value>,
}

// Pricing stays in runtime, beside the existing price book; provider keeps the
// actual response usage even when the summary is not adopted.
pub(crate) fn compaction_observation_payload(
    observation: &context::CompactionObservation,
) -> serde_json::Value {
    let mut payload =
        serde_json::to_value(observation).expect("serializable compaction observation");
    let mut known = None::<Usage>;
    let mut complete = true;
    let mut cost = 0.0;
    for (request, item) in observation.summary_requests.iter().zip(
        payload["summary_requests"]
            .as_array_mut()
            .expect("summary request array"),
    ) {
        if !request.summary_cache_hit {
            if let Some(usage) = request.usage {
                let total = known.get_or_insert(Usage::default());
                total.input_tokens = total.input_tokens.saturating_add(usage.input_tokens);
                total.output_tokens = total.output_tokens.saturating_add(usage.output_tokens);
                total.cache_tokens = total.cache_tokens.saturating_add(usage.cache_tokens);
            } else {
                complete = false;
            }
        }
        let request_cost = if request.summary_cache_hit {
            Some(0.0)
        } else {
            request.usage.map(|usage| {
                let mut tracker = crate::cost::CostTracker::new(Some(&request.model));
                tracker.add_usage(usage).estimated_cost_usd
            })
        };
        if let Some(request_cost) = request_cost {
            cost += request_cost;
        }
        item["estimated_cost_usd"] = serde_json::json!(request_cost);
        item["cache_hit_ratio"] = serde_json::json!(request.usage.and_then(|usage| {
            (usage.input_tokens > 0).then(|| usage.cache_tokens as f64 / usage.input_tokens as f64)
        }));
    }
    payload["summary_usage"] = serde_json::json!(known);
    payload["summary_usage_complete"] = serde_json::json!(complete);
    payload["estimated_cost_usd"] = serde_json::json!(complete.then_some(cost));
    // A partial set of requests is not an aggregate service cache hit ratio.
    payload["cache_hit_ratio"] = serde_json::json!(
        known
            .filter(|usage| complete && usage.input_tokens > 0)
            .map(|usage| usage.cache_tokens as f64 / usage.input_tokens as f64)
    );
    payload
}

impl RuntimeCompactionOutcome {
    pub(crate) fn trigger(&self) -> RuntimeCompactionTrigger {
        self.trigger
    }

    pub(crate) fn before_messages(&self) -> usize {
        self.before_messages
    }

    pub(crate) fn after_messages(&self) -> usize {
        self.after_messages
    }

    pub(crate) fn strategy(&self) -> RuntimeCompactionStrategy {
        self.strategy
    }

    pub(crate) fn reason(&self) -> RuntimeCompactionReason {
        self.trigger().reason()
    }

    pub(crate) fn details(&self) -> RuntimeCompactionDetails {
        let reason = self.reason();
        RuntimeCompactionDetails {
            trigger: self.trigger(),
            reason,
            strategy: self.strategy(),
            before_messages: self.before_messages(),
            after_messages: self.after_messages(),
            collapsed_messages: self.before_messages().saturating_sub(self.after_messages()),
            status_text: match self.strategy() {
                RuntimeCompactionStrategy::None => {
                    "context compaction could not shrink the conversation"
                }
                RuntimeCompactionStrategy::LocalTruncation
                | RuntimeCompactionStrategy::RemoteSummary => reason.status_text(),
            },
        }
    }

    pub(crate) fn should_persist_summary_state(&self, _emit_deltas: bool) -> bool {
        match (self.trigger(), self.strategy()) {
            (
                RuntimeCompactionTrigger::SoftLimit
                | RuntimeCompactionTrigger::HardLimit
                | RuntimeCompactionTrigger::Overflow
                | RuntimeCompactionTrigger::PromptTooLong,
                RuntimeCompactionStrategy::LocalTruncation
                | RuntimeCompactionStrategy::RemoteSummary,
            ) => true,
            (
                RuntimeCompactionTrigger::SoftLimit
                | RuntimeCompactionTrigger::HardLimit
                | RuntimeCompactionTrigger::Overflow
                | RuntimeCompactionTrigger::PromptTooLong,
                RuntimeCompactionStrategy::None,
            ) => false,
        }
    }
}

/// Whether a compaction replaced history, and what the next request measures.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RuntimeCompactionAdoption {
    pub(crate) adopted: bool,
    pub(crate) prompt_tokens: usize,
}

/// A request with no room for a minimal reply even after emergency
/// compaction. The caller words it for its audience.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RuntimeContextOverflow {
    /// What the prompt measures: after the compaction when it was adopted,
    /// before it otherwise.
    pub(crate) prompt_tokens: usize,
}

pub(crate) fn context_overflow_message(prompt_tokens: usize) -> String {
    format!(
        "The conversation no longer fits the model's context window (about {prompt_tokens} \
         tokens) and compaction cannot shrink it further. Start a new conversation with /new."
    )
}

pub(crate) fn unrecoverable_overflow_message(provider_message: &str) -> String {
    format!(
        "{provider_message} Compaction cannot shrink the conversation further; start a new \
         conversation with /new."
    )
}

// A sub-agent that runs out of room fails alone. Its parent session is fine,
// so the advice is a narrower task rather than a new conversation.
pub(crate) fn child_context_overflow_message(prompt_tokens: usize) -> String {
    format!(
        "The sub-agent's context no longer fits the model's context window (about \
         {prompt_tokens} tokens) and compaction cannot shrink it further. Retry with a \
         narrower task."
    )
}

pub(crate) fn child_unrecoverable_overflow_message(provider_message: &str) -> String {
    format!(
        "{provider_message} Compaction cannot shrink the sub-agent's context further; retry \
         with a narrower task."
    )
}

/// After a pressure compaction found nothing worth keeping, the next one waits
/// until the prompt has grown by this share past where it was tried.
const PRESSURE_COMPACTION_RETRY_GROWTH_PERCENT: usize = 10;

fn pressure_compaction_held(conversation: &Conversation, measured_tokens: usize) -> bool {
    conversation.compaction_hold.is_some_and(|hold| {
        measured_tokens
            < hold
                .saturating_add(hold.saturating_mul(PRESSURE_COMPACTION_RETRY_GROWTH_PERCENT) / 100)
    })
}

pub(crate) struct RuntimeCompactionPolicy<'a> {
    context_config: &'a context::ContextConfig,
    provider_config: &'a ProviderConfig,
}

impl<'a> RuntimeCompactionPolicy<'a> {
    pub(crate) fn new(
        context_config: &'a context::ContextConfig,
        provider_config: &'a ProviderConfig,
    ) -> Self {
        Self {
            context_config,
            provider_config,
        }
    }

    pub(crate) fn decide(&self, conversation: &Conversation) -> Option<RuntimeCompactionTrigger> {
        let pressure =
            context::context_pressure(conversation, self.context_config, self.provider_config);
        Self::decide_for_pressure(pressure)
    }

    pub(crate) fn decide_for_pressure(
        pressure: context::ContextPressure,
    ) -> Option<RuntimeCompactionTrigger> {
        // Single trigger line: the soft line is the one that fires compaction.
        // Since the soft line is always <= the hard ceiling, it fires first in
        // normal use. The hard ceiling only refines the event label for the
        // pathological case where a single compaction could not get us back
        // under the soft line and tokens kept climbing past the ceiling.
        if !pressure.should_soft_compact {
            return None;
        }
        if pressure.should_hard_compact {
            Some(RuntimeCompactionTrigger::HardLimit)
        } else {
            Some(RuntimeCompactionTrigger::SoftLimit)
        }
    }

    pub(crate) fn decide_for_provider_error(
        error: &ProviderError,
        retry_state: &RuntimeCompactionRetryState,
    ) -> RuntimeCompactionRetryDecision {
        let context_exceeded = error.kind == ProviderErrorKind::ContextExceeded
            || (error.http_status.is_none() && context::is_prompt_too_long_error(&error.message));
        if context_exceeded && !retry_state.prompt_too_long_retried {
            RuntimeCompactionRetryDecision::CompactAndRetry {
                trigger: RuntimeCompactionTrigger::PromptTooLong,
                reason: RuntimeCompactionReason::PromptTooLongRecovery,
            }
        } else {
            RuntimeCompactionRetryDecision::SurfaceError
        }
    }
}

pub fn run_tui_agent_turn_compaction<W: io::Write>(
    session: &mut InteractiveSession,
    input: TuiAgentTurnCompactionInput<'_, W>,
) -> io::Result<TuiAgentTurnCompactionOutcome> {
    let runtime_parts = session.runtime_parts();
    let mut sink = EventSink::new(input.writer, OutputFormat::Jsonl)
        .with_optional_observer(input.event_observer);
    let turn_context = RuntimeTurnContext::new(
        input.cwd,
        input.prompt,
        input.subagent_depth,
        input.emit_deltas,
        input.subagent_type,
    );
    let mut compaction = RuntimeCompactionStep::new(
        input.provider,
        input.context_config,
        input.provider_config,
        turn_context,
        runtime_parts.hooks,
        input.events,
        &mut sink,
        runtime_parts.writer,
    )
    .with_cancel(input.cancel)
    .with_cost_tracker(runtime_parts.cost_tracker);
    let compacted = compaction.compact_if_needed(runtime_parts.conversation)?;
    let pressure = context::context_pressure(
        runtime_parts.conversation,
        input.context_config,
        input.provider_config,
    );
    Ok(TuiAgentTurnCompactionOutcome {
        used_tokens: pressure.wire_tokens,
        limit_tokens: pressure.soft_limit,
        compacted,
    })
}

pub fn handle_tui_agent_provider_error<W: io::Write>(
    session: &mut InteractiveSession,
    state: &mut TuiAgentTurnCompactionState,
    response: &ProviderResponse,
    input: TuiAgentTurnCompactionInput<'_, W>,
) -> io::Result<TuiAgentProviderErrorAction> {
    let Some(error) = response.steps.iter().find_map(|step| match step {
        ProviderStep::Error(message) => Some(message.clone()),
        _ => None,
    }) else {
        state.retry.reset();
        return Ok(TuiAgentProviderErrorAction::NoError);
    };

    match RuntimeCompactionPolicy::decide_for_provider_error(&error, &state.retry) {
        RuntimeCompactionRetryDecision::CompactAndRetry { trigger, .. } => {
            let runtime_parts = session.runtime_parts();
            let mut sink = EventSink::new(input.writer, OutputFormat::Jsonl)
                .with_optional_observer(input.event_observer);
            let turn_context = RuntimeTurnContext::new(
                input.cwd,
                input.prompt,
                input.subagent_depth,
                input.emit_deltas,
                input.subagent_type,
            );
            let mut compaction = RuntimeCompactionStep::new(
                input.provider,
                input.context_config,
                input.provider_config,
                turn_context,
                runtime_parts.hooks,
                input.events,
                &mut sink,
                runtime_parts.writer,
            )
            .with_cancel(input.cancel)
            .with_cost_tracker(runtime_parts.cost_tracker);
            let shrunk = compaction
                .compact_after_provider_error_retry(runtime_parts.conversation, trigger)?;
            if shrunk {
                state.retry.record_prompt_too_long_retry();
                Ok(TuiAgentProviderErrorAction::RetryAfterCompaction)
            } else {
                state.retry.reset();
                Ok(TuiAgentProviderErrorAction::SurfaceError(
                    unrecoverable_overflow_message(&error.message),
                ))
            }
        }
        RuntimeCompactionRetryDecision::SurfaceError => {
            state.retry.reset();
            Ok(TuiAgentProviderErrorAction::SurfaceError(error.message))
        }
    }
}

pub(crate) struct RuntimeCompactionTask {
    trigger: RuntimeCompactionTrigger,
    before_messages: usize,
}

impl RuntimeCompactionTask {
    pub(crate) fn start(trigger: RuntimeCompactionTrigger, before_messages: usize) -> Self {
        Self {
            trigger,
            before_messages,
        }
    }

    pub(crate) fn finish(
        &self,
        after_messages: usize,
        kind: &context::CompactionKind,
    ) -> RuntimeCompactionOutcome {
        RuntimeCompactionOutcome {
            trigger: self.trigger(),
            before_messages: self.before_messages(),
            after_messages,
            strategy: RuntimeCompactionStrategy::from_compaction_kind(kind),
            observation: None,
        }
    }

    /// A compaction whose result did not shrink the history: nothing was
    /// compacted, and the outcome says so.
    pub(crate) fn unchanged(&self) -> RuntimeCompactionOutcome {
        RuntimeCompactionOutcome {
            trigger: self.trigger(),
            before_messages: self.before_messages(),
            after_messages: self.before_messages(),
            strategy: RuntimeCompactionStrategy::None,
            observation: None,
        }
    }

    pub(crate) fn trigger(&self) -> RuntimeCompactionTrigger {
        self.trigger
    }

    pub(crate) fn before_messages(&self) -> usize {
        self.before_messages
    }
}

/// Own the deadline for the whole compaction, including hooks and every
/// hierarchical summary request. Cancelling this token never cancels the
/// operation token; manual compaction keeps using its original token directly.
struct CompactionDeadlineCancellation {
    token: CancelToken,
    stop: mpsc::Sender<()>,
    watcher: Option<std::thread::JoinHandle<()>>,
}

impl CompactionDeadlineCancellation {
    fn new(source: Option<&CancelToken>, deadline: Instant) -> Self {
        let token = CancelToken::new();
        if BudgetClock::now() >= deadline || source.is_some_and(CancelToken::is_cancelled) {
            token.cancel();
        }
        let source = source.cloned();
        let watched_token = token.clone();
        let (stop, stopped) = mpsc::channel();
        let watch = move || loop {
            let remaining = deadline.saturating_duration_since(BudgetClock::now());
            if remaining.is_zero() || source.as_ref().is_some_and(CancelToken::is_cancelled) {
                watched_token.cancel();
                return;
            }
            match stopped.recv_timeout(remaining.min(Duration::from_millis(5))) {
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => return,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        };
        #[cfg(test)]
        let watch = {
            let clock = BudgetClock::current();
            move || BudgetClock::run(clock, watch)
        };
        let watcher = std::thread::spawn(watch);
        Self {
            token,
            stop,
            watcher: Some(watcher),
        }
    }
}

impl Drop for CompactionDeadlineCancellation {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(watcher) = self.watcher.take() {
            let _ = watcher.join();
        }
    }
}

pub(crate) struct RuntimeCompactionStep<'a, W: io::Write> {
    provider: deepanvil_core::config::ProviderKind,
    context_config: &'a context::ContextConfig,
    provider_config: &'a ProviderConfig,
    turn_context: RuntimeTurnContext<'a>,
    hooks: &'a HookRunner,
    events: &'a mut EventFactory,
    sink: &'a mut EventSink<W>,
    history_writer: Option<&'a mut SessionWriter>,
    cost_tracker: Option<&'a mut CostTracker>,
    operation: Option<&'a mut crate::operation_context::OperationContext>,
    max_cost_usd_micros: Option<u64>,
    cancel: Option<&'a CancelToken>,
    deadline: Option<Instant>,
    deadline_cancel: Option<CompactionDeadlineCancellation>,
}

impl<'a, W: io::Write> RuntimeCompactionStep<'a, W> {
    pub(crate) fn new(
        provider: deepanvil_core::config::ProviderKind,
        context_config: &'a context::ContextConfig,
        provider_config: &'a ProviderConfig,
        turn_context: RuntimeTurnContext<'a>,
        hooks: &'a HookRunner,
        events: &'a mut EventFactory,
        sink: &'a mut EventSink<W>,
        history_writer: Option<&'a mut SessionWriter>,
    ) -> Self {
        Self {
            provider,
            context_config,
            provider_config,
            turn_context,
            hooks,
            events,
            sink,
            history_writer,
            cost_tracker: None,
            operation: None,
            max_cost_usd_micros: None,
            cancel: None,
            deadline: None,
            deadline_cancel: None,
        }
    }

    pub(crate) fn with_cancel(mut self, cancel: &'a CancelToken) -> Self {
        self.cancel = Some(cancel);
        self.deadline_cancel = None;
        self
    }

    pub(crate) fn with_deadline(mut self, deadline: Option<Instant>) -> Self {
        self.deadline = deadline;
        self.deadline_cancel = None;
        self
    }

    pub(crate) fn with_cost_tracker(mut self, tracker: &'a mut CostTracker) -> Self {
        self.cost_tracker = Some(tracker);
        self
    }

    pub(crate) fn with_operation(
        mut self,
        operation: &'a mut crate::operation_context::OperationContext,
    ) -> Self {
        self.operation = Some(operation);
        self
    }

    pub(crate) fn with_max_cost(mut self, limit: Option<u64>) -> Self {
        self.max_cost_usd_micros = limit;
        self
    }

    fn start_deadline_cancellation(&mut self) {
        if self.deadline_cancel.is_none() {
            self.deadline_cancel = self
                .deadline
                .map(|deadline| CompactionDeadlineCancellation::new(self.cancel, deadline));
        }
    }

    fn cancel_token(&self) -> Option<&CancelToken> {
        self.deadline_cancel
            .as_ref()
            .map(|scope| {
                // Close the watcher scheduling gap between summary requests.
                if self.cancel.is_some_and(CancelToken::is_cancelled)
                    || self
                        .deadline
                        .is_some_and(|deadline| BudgetClock::now() >= deadline)
                {
                    scope.token.cancel();
                }
                &scope.token
            })
            .or(self.cancel)
    }

    pub(crate) fn compact_if_needed(
        &mut self,
        conversation: &mut Conversation,
    ) -> io::Result<bool> {
        let policy = RuntimeCompactionPolicy::new(self.context_config, self.provider_config);
        let Some(trigger) = policy.decide(conversation) else {
            return Ok(false);
        };
        if pressure_compaction_held(
            conversation,
            context::measure_prompt(conversation, self.provider_config).tokens,
        ) {
            return Ok(false);
        }
        self.emit_compaction_started(trigger, conversation.messages.len())?;
        Ok(self
            .compact_with_budget_hooks(conversation, trigger)?
            .adopted)
    }

    /// Before a request: compact when pressure calls for it, and as an
    /// emergency when the prompt leaves no room for a minimal reply. `Err`
    /// when not even that makes room.
    pub(crate) fn prepare_request(
        &mut self,
        conversation: &mut Conversation,
    ) -> io::Result<Result<(), RuntimeContextOverflow>> {
        let measured = context::measure_prompt(conversation, self.provider_config).tokens;
        let trigger = if self.context_config.request_reply_budget(measured).is_none() {
            Some(RuntimeCompactionTrigger::Overflow)
        } else {
            RuntimeCompactionPolicy::decide_for_pressure(context::context_pressure_for_tokens(
                measured,
                self.context_config,
            ))
        };
        let Some(trigger) = trigger else {
            return Ok(Ok(()));
        };
        // The emergency path must make room and is never held back.
        if !trigger.is_emergency() && pressure_compaction_held(conversation, measured) {
            return Ok(Ok(()));
        }
        self.emit_compaction_started(trigger, conversation.messages.len())?;
        let adoption = self.compact_with_budget_hooks(conversation, trigger)?;
        Ok(
            if self
                .context_config
                .request_reply_budget(adoption.prompt_tokens)
                .is_some()
            {
                Ok(())
            } else {
                Err(RuntimeContextOverflow {
                    prompt_tokens: adoption.prompt_tokens,
                })
            },
        )
    }

    pub(crate) fn compact_after_provider_error_retry(
        &mut self,
        conversation: &mut Conversation,
        trigger: RuntimeCompactionTrigger,
    ) -> io::Result<bool> {
        self.emit_compaction_started(trigger, conversation.messages.len())?;
        let (outcome, adoption) = self.compact_and_persist(conversation, trigger)?;
        self.emit_compaction_completed(&outcome)?;
        Ok(adoption.adopted)
    }

    fn emit_compaction_started(
        &mut self,
        trigger: RuntimeCompactionTrigger,
        before_messages: usize,
    ) -> io::Result<()> {
        if self.turn_context.emit_deltas {
            self.sink.emit(
                self.events
                    .context_compaction_started(trigger.reason().as_str(), before_messages),
            )?;
        }
        Ok(())
    }

    pub(crate) fn emit_error(&mut self, error: &str) -> io::Result<()> {
        if self.turn_context.emit_deltas {
            self.sink.emit(self.events.error(error))?;
        }
        Ok(())
    }

    fn compact_with_budget_hooks(
        &mut self,
        conversation: &mut Conversation,
        trigger: RuntimeCompactionTrigger,
    ) -> io::Result<RuntimeCompactionAdoption> {
        self.start_deadline_cancellation();
        let before_messages = conversation.messages.len();
        let budget_hook_context = HookContext {
            cwd: &self.turn_context.cwd.display().to_string(),
            session_status: None,
            tool_request: None,
            tool_result: None,
            before_messages: Some(before_messages),
            after_messages: None,
            usage: None,
        };
        let budget_hook = if let Some(cancel) = self.cancel_token() {
            self.hooks
                .run_with_cancel(HookEvent::OnBudgetWarning, budget_hook_context, cancel)
        } else {
            self.hooks
                .run(HookEvent::OnBudgetWarning, budget_hook_context)
        };
        match budget_hook {
            Ok(outcome) if !outcome.injected_context.is_empty() => {
                let updated = conversation_with_hook_context(conversation, &outcome);
                conversation.adopt(updated);
            }
            Err(error) if self.turn_context.emit_deltas => {
                self.sink.emit(
                    self.events
                        .error(&format!("on_budget_warning hook failed: {error}")),
                )?;
            }
            _ => {}
