#![deny(deprecated)]

pub mod context;
pub mod deepseek_fixture;
pub mod deepseek_http;
pub mod http_client;
pub mod key_check;
pub mod prompt_cache;
mod replay_prefix;
pub mod streaming;
pub mod summary_cache;
pub mod tool_schema;

pub use context::{
    DISPLAY_SUMMARY_INPUT_TOKENS, DISPLAY_SUMMARY_OUTPUT_TOKENS, DisplaySummaryError,
    DisplaySummaryEvidence, DisplaySummaryResult, RangeSummary, request_display_summary,
    summarize_range,
};

use std::collections::VecDeque;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use deepanvil_core::approval_types::ActionKind;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{ProviderKind, ReasoningEffort};
use deepanvil_core::conversation::{Conversation, Message, RawToolCall};
use deepanvil_core::external_config::ExternalToolConfig;
use deepanvil_core::provider_types::{
    ProviderError, ProviderErrorKind, ProviderResponse, ProviderStep, Usage,
};
use deepanvil_core::tool_types::{ToolName, ToolRequest};
use deepanvil_mcp::McpRegistry;

#[derive(Clone)]
pub struct ProviderConfig {
    pub api_key: Option<String>,
    pub base_url: Option<String>,
    pub model: Option<String>,
    pub reasoning_effort: ReasoningEffort,
    pub tools_override: Option<Vec<tool_schema::ProviderToolDefinition>>,
    pub mcp_registry: Option<McpRegistry>,
    pub external_tools: Vec<ExternalToolConfig>,
    /// Reply tokens this request reserves (`max_tokens`). The runtime sets it
    /// per request from the context budget; `None` falls back to the
    /// reasoning-effort default.
    pub max_output_tokens: Option<u32>,
}

pub enum ProviderStreamEvent {
    Step(ProviderStreamDelivery),
    Completed(ProviderResponse),
}

pub struct ProviderStreamDelivery {
    step: ProviderStep,
    acknowledged: Option<mpsc::SyncSender<()>>,
}

impl ProviderStreamDelivery {
    pub fn step(&self) -> &ProviderStep {
        &self.step
    }
}

impl Drop for ProviderStreamDelivery {
    fn drop(&mut self) {
        if let Some(acknowledged) = self.acknowledged.take() {
            let _ = acknowledged.send(());
        }
    }
}

pub struct ProviderStreamingCall {
    receiver: Option<mpsc::Receiver<ProviderWorkerStep>>,
    worker: Option<JoinedProviderWorker>,
    replay_steps: VecDeque<ProviderStep>,
    completed: Option<ProviderResponse>,
    attempt_usage: Option<Option<Usage>>,
}

impl ProviderStreamingCall {
    pub fn attempt_usage(&self, response: &ProviderResponse) -> Option<Usage> {
        self.attempt_usage.unwrap_or(response.usage)
    }

    pub fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<ProviderStreamEvent, mpsc::RecvTimeoutError> {
        if let Some(step) = self.replay_steps.pop_front() {
            return Ok(ProviderStreamEvent::Step(ProviderStreamDelivery {
                step,
                acknowledged: None,
            }));
        }
        if let Some(response) = self.completed.take() {
            return Ok(ProviderStreamEvent::Completed(response));
        }

        let delivery = self
            .receiver
            .as_ref()
            .ok_or(mpsc::RecvTimeoutError::Disconnected)
            .and_then(|receiver| receiver.recv_timeout(timeout));
        match delivery {
            Ok(ProviderWorkerStep {
                step: ProviderStep::AttemptUsage(usage),
                acknowledged,
            }) => {
                self.attempt_usage = Some(usage);
                let _ = acknowledged.send(());
                self.recv_timeout(timeout)
            }
            Ok(delivery) => Ok(ProviderStreamEvent::Step(ProviderStreamDelivery {
                step: delivery.step,
                acknowledged: Some(delivery.acknowledged),
            })),
            Err(mpsc::RecvTimeoutError::Timeout) => Err(mpsc::RecvTimeoutError::Timeout),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                self.receiver.take();
                let worker = self
                    .worker
                    .take()
                    .ok_or(mpsc::RecvTimeoutError::Disconnected)?;
                match worker.join() {
                    Ok(response) => Ok(ProviderStreamEvent::Completed(response)),
                    Err(_) => {
                        let response =
                            provider_worker_error("provider worker panicked".to_string());
                        self.replay_steps.extend(response.steps.iter().cloned());
                        self.completed = Some(response);
                        self.recv_timeout(timeout)
                    }
                }
            }
        }
    }

    pub fn cancel(&self) {
        if let Some(worker) = self.worker.as_ref() {
            worker.cancel();
        }
    }

    pub fn cancel_and_join(&mut self) {
        self.cancel();
        self.receiver.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Drop for ProviderStreamingCall {
    fn drop(&mut self) {
        self.cancel_and_join();
    }
}

pub fn call(
    kind: ProviderKind,
    conversation: &Conversation,
    config: &ProviderConfig,
) -> ProviderResponse {
    match kind {
        ProviderKind::Mock => {
            mock_offered_tools(conversation, config).unwrap_or_else(|| mock_call(conversation))
        }
        ProviderKind::DeepSeekFixture => {
            let has_tool_results = conversation
                .messages
                .iter()
                .any(|m| matches!(m, Message::Tool { .. }));

            if has_tool_results {
                let msg =
                    "DeepSeek fixture completed after reading repository context.".to_string();
                ProviderResponse {
                    steps: vec![ProviderStep::MessageDelta(msg.clone())],
                    assistant_content: Some(msg),
                    assistant_reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                }
            } else {
                let steps = deepseek_fixture::plan();
                let tool_calls: Vec<RawToolCall> = steps
                    .iter()
                    .filter_map(|s| {
                        if let ProviderStep::ToolCall(req) = s {
                            Some(RawToolCall {
                                id: req.id.clone(),
                                function_name: req.name.as_str().to_string(),
                                arguments: req.raw_arguments.clone().unwrap_or_default(),
                            })
                        } else {
                            None
                        }
                    })
                    .collect();
                ProviderResponse {
                    steps,
                    assistant_content: None,
                    assistant_reasoning: Some(
                        "DeepSeek fixture reasoning: inspect the repository context before answering."
                            .to_string(),
                    ),
                    tool_calls,
                    usage: None,
                }
            }
        }
        ProviderKind::DeepSeek => deepseek_http::call(conversation, config),
    }
}

pub fn call_streaming(
    kind: ProviderKind,
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: &CancelToken,
    on_step: &mut dyn FnMut(&ProviderStep),
) -> ProviderResponse {
    const STREAM_EVENT_POLL_INTERVAL: Duration = Duration::from_millis(50);
    let mut stream = start_streaming(kind, conversation, config, cancel.clone());
    let callback_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        loop {
            match stream.recv_timeout(STREAM_EVENT_POLL_INTERVAL) {
                Ok(ProviderStreamEvent::Step(delivery)) => on_step(delivery.step()),
                Ok(ProviderStreamEvent::Completed(response)) => return response,
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    let response = provider_worker_error(
                        "provider stream disconnected before completion".to_string(),
                    );
                    send_response_steps_to_callback(&response, on_step);
                    return response;
                }
            }
        }
    }));
    match callback_result {
        Ok(response) => response,
        Err(payload) => {
            stream.cancel_and_join();
            std::panic::resume_unwind(payload);
        }
    }
}

pub fn start_streaming(
    kind: ProviderKind,
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: CancelToken,
) -> ProviderStreamingCall {
    start_streaming_with_output_budget(kind, conversation, config, cancel, None, None, None)
}

/// Reuse this budget for every retry of one logical provider operation.
pub fn start_streaming_with_retry_budget(
    kind: ProviderKind,
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: CancelToken,
    retry_budget: http_client::RetryBudget,
) -> ProviderStreamingCall {
    start_streaming_with_output_budget(
        kind,
        conversation,
        config,
        cancel,
        None,
        None,
        Some(retry_budget),
    )
}

/// Starts a normal provider stream with a bounded completion budget. DeepSeek
/// uses its production bounded-summary request path (thinking disabled and at
/// most 2,048 tokens); providers without a bounded path keep their normal
/// deterministic behavior.
pub fn start_streaming_bounded(
    kind: ProviderKind,
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: CancelToken,
    max_output_tokens: u32,
    timeout: Duration,
) -> ProviderStreamingCall {
    start_streaming_with_output_budget(
        kind,
        conversation,
        config,
        cancel,
        Some(max_output_tokens.clamp(1, 2_048)),
        Some(timeout),
        None,
    )
}

/// Bounded finalization reuses the logical retry budget, including its deadline.
pub fn start_streaming_bounded_with_retry_budget(
    kind: ProviderKind,
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: CancelToken,
    max_output_tokens: u32,
    timeout: Duration,
    retry_budget: http_client::RetryBudget,
) -> ProviderStreamingCall {
    start_streaming_with_output_budget(
        kind,
        conversation,
        config,
        cancel,
        Some(max_output_tokens.clamp(1, 2_048)),
        Some(timeout),
        Some(retry_budget),
    )
}

fn start_streaming_with_output_budget(
    kind: ProviderKind,
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: CancelToken,
    max_output_tokens: Option<u32>,
    bounded_timeout: Option<Duration>,
    retry_budget: Option<http_client::RetryBudget>,
) -> ProviderStreamingCall {
    let conversation = conversation.clone_for_provider_request();
    let config = config.clone();
    let worker_cancel = cancel.clone();
    let (step_tx, step_rx) = mpsc::sync_channel(0);
    let worker = match thread::Builder::new()
        .name("deepanvil-provider-stream".to_string())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    let response = provider_worker_error(format!(
                        "failed to start async provider runtime: {error}"
                    ));
                    send_response_steps(&step_tx, &worker_cancel, &response);
                    return response;
                }
            };
            let step_cancel = worker_cancel.clone();
            runtime.block_on(call_streaming_async_with_output_budget(
                kind,
                &conversation,
                &config,
                &worker_cancel,
                max_output_tokens,
                bounded_timeout,
                retry_budget.as_ref(),
                move |step| {
                    let _ = send_worker_step(&step_tx, &step_cancel, step);
                },
            ))
        }) {
        Ok(worker) => worker,
        Err(error) => {
            let response =
                provider_worker_error(format!("failed to start provider worker: {error}"));
            return ProviderStreamingCall {
                receiver: None,
                worker: None,
                replay_steps: response.steps.iter().cloned().collect(),
                completed: Some(response),
                attempt_usage: None,
            };
        }
    };
    ProviderStreamingCall {
        receiver: Some(step_rx),
        worker: Some(JoinedProviderWorker::new(worker, cancel)),
        replay_steps: VecDeque::new(),
        completed: None,
        attempt_usage: None,
    }
}

pub async fn call_streaming_async(
    kind: ProviderKind,
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: &CancelToken,
    on_step: impl FnMut(&ProviderStep) + Send,
) -> ProviderResponse {
    call_streaming_async_with_output_budget(
        kind,
        conversation,
        config,
        cancel,
        None,
        None,
        None,
        on_step,
    )
    .await
}

async fn call_streaming_async_with_output_budget(
    kind: ProviderKind,
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: &CancelToken,
    max_output_tokens: Option<u32>,
    bounded_timeout: Option<Duration>,
    retry_budget: Option<&http_client::RetryBudget>,
    mut on_step: impl FnMut(&ProviderStep) + Send,
) -> ProviderResponse {
    match kind {
        ProviderKind::Mock => {
            if let Some(budget) = retry_budget
                && let Err(error) = budget.charge_send()
            {
                return provider_worker_error(error);
            }
            if let Some((case, marker)) = conversation
                .last_user_message()
                .and_then(|prompt| prompt.strip_prefix("mock_stage3 "))
                .and_then(|prompt| prompt.split_once(' '))
            {
                if matches!(case, "hold" | "raw" | "second" | "steer") {
                    on_step(&ProviderStep::MessageDelta(format!(
                        "stage3 started {case}"
                    )));
                    while !std::path::Path::new(marker).exists() {
                        if !sleep_with_cancel(Duration::from_millis(10), cancel).await {
                            break;
                        }
                    }
                }
                let tokens = match case {
                    "hold" | "raw" => 11,
                    "second" => 22,
                    "steer" => 33,
                    "steered" => 44,
                    _ => 55,
                };
                let reply = (case != "textless").then(|| format!("stage3 reply {case}"));
                if let Some(reply) = &reply {
                    on_step(&ProviderStep::MessageDelta(reply.clone()));
                }
                return ProviderResponse {
                    steps: Vec::new(),
                    assistant_content: reply,
                    assistant_reasoning: None,
                    tool_calls: Vec::new(),
                    usage: Some(Usage {
                        input_tokens: tokens,
                        output_tokens: tokens + 1,
                        cache_tokens: 1,
                    }),
                };
            }
            let gated_tool = mock_stream_tool_release_marker(conversation);
            let results = current_turn_tool_results(conversation).count();
            if results > 0
                && let Some((marker, _)) = mock_stage3_textless_parent(conversation)
            {
                while !std::path::Path::new(marker).exists()
                    && sleep_with_cancel(Duration::from_millis(10), cancel).await
                {}
                return ProviderResponse {
                    steps: Vec::new(),
                    assistant_content: None,
                    assistant_reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                };
            }
            let first_tool = gated_tool
                .as_ref()
                .and_then(|fixture| fixture.first_tool_prompt.as_deref());
            if results == 0
                && let Some(first) = first_tool
                && let Some(response) = mock_stream_tool_response(
                    ProviderStep::ReasoningDelta("Mock first tool.".into()),
                    first,
                    "mock-tool-1",
                )
            {
                for step in &response.steps {
                    on_step(step);
                }
                return response;
            }
            if results > usize::from(first_tool.is_some()) {
                let response = mock_call(conversation);
                for step in &response.steps {
                    on_step(step);
                }
                return response;
            }
            if let Some(key) = conversation
                .last_user_message()
                .and_then(|prompt| prompt.trim().strip_prefix("mock_stream_flaky_once "))
            {
                if mock_flaky_once_should_fail(key) {
                    let partial = ProviderStep::ReasoningDelta(
                        "Mock transient attempt emitted partial reasoning.".to_string(),
                    );
                    let error = ProviderStep::Error(ProviderError::new(
                        ProviderErrorKind::Transport,
                        format!("mock stream transport failure requested for {key}"),
                    ));
                    on_step(&partial);
                    on_step(&error);
                    return ProviderResponse {
                        steps: vec![partial, error],
                        assistant_content: None,
                        assistant_reasoning: None,
                        tool_calls: Vec::new(),
                        usage: None,
                    };
                }
                let message = format!("Mock runtime completed after stream recovery for {key}.");
                let completed = ProviderStep::MessageDelta(message.clone());
                on_step(&completed);
                return ProviderResponse {
                    steps: vec![completed],
                    assistant_content: Some(message),
                    assistant_reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                };
            }
            if let Some((key, recovers_after_retry)) =
                conversation.last_user_message().and_then(|prompt| {
                    let prompt = prompt.trim();
                    prompt
                        .strip_prefix("mock_stream_closed_once ")
                        .map(|key| (key, true))
                        .or_else(|| {
                            prompt
                                .strip_prefix("mock_stream_closed_always ")
                                .map(|key| (key, false))
                        })
                })
            {
                if !recovers_after_retry || mock_flaky_once_should_fail(key) {
                    let partial = ProviderStep::ReasoningDelta(
                        "Mock truncated attempt emitted partial reasoning.".to_string(),
                    );
                    let error = ProviderStep::Error(ProviderError::new(
                        ProviderErrorKind::StreamClosed,
                        format!("mock truncated stream requested for {key}"),
                    ));
                    on_step(&partial);
                    on_step(&error);
                    return ProviderResponse {
                        steps: vec![partial, error],
                        assistant_content: None,
                        assistant_reasoning: None,
                        tool_calls: Vec::new(),
                        usage: Some(Usage {
                            input_tokens: 101,
                            output_tokens: 17,
                            cache_tokens: 9,
                        }),
                    };
                }
                let message =
                    format!("Mock runtime completed after truncated stream recovery for {key}.");
                let completed = ProviderStep::MessageDelta(message.clone());
                on_step(&completed);
                return ProviderResponse {
                    steps: vec![completed],
                    assistant_content: Some(message),
                    assistant_reasoning: None,
                    tool_calls: Vec::new(),
                    usage: Some(Usage {
                        input_tokens: 103,
                        output_tokens: 19,
                        cache_tokens: 10,
                    }),
                };
            }
            if let Some(fixture) = gated_tool {
                let text = if fixture.retain_text {
                    "Mock slow tool stream started.\n"
                } else {
                    "Mock slow tool stream started."
                };
                let started = ProviderStep::MessageDelta(text.to_owned());
                on_step(&started);
                while !fixture.marker.exists() {
                    if !sleep_with_cancel(Duration::from_millis(10), cancel).await {
                        return ProviderResponse {
                            steps: vec![started],
                            assistant_content: Some(text.to_owned()),
                            assistant_reasoning: None,
                            tool_calls: Vec::new(),
                            usage: None,
                        };
                    }
                }
                let id = if fixture.first_tool_prompt.is_some() {
                    "mock-tool-2"
                } else {
                    "mock-tool-1"
                };
                if let Some(mut response) =
                    mock_stream_tool_response(started, &fixture.tool_prompt, id)
                {
                    if fixture.retain_text {
                        response.assistant_content = Some(text.to_owned());
                    }
                    return response;
                }
            }
            if let Some((delay_ms, tool_prompt)) = mock_stream_tool_delay_ms(conversation) {
                let started =
                    ProviderStep::MessageDelta("Mock slow tool stream started.".to_string());
                on_step(&started);
                if !sleep_with_cancel(Duration::from_millis(delay_ms), cancel).await {
                    return ProviderResponse {
                        steps: vec![started],
                        assistant_content: Some("Mock slow tool stream started.".to_string()),
                        assistant_reasoning: None,
                        tool_calls: Vec::new(),
                        usage: None,
                    };
                }
                if let Some(response) =
                    mock_stream_tool_response(started, &tool_prompt, "mock-tool-1")
                {
                    return response;
                }
            }
            if let Some(delay_ms) = mock_stream_delay_ms(conversation) {
                let started = ProviderStep::MessageDelta("Mock slow stream started.".to_string());
                on_step(&started);
                if !sleep_with_cancel(Duration::from_millis(delay_ms), cancel).await {
                    return ProviderResponse {
                        steps: vec![started],
                        assistant_content: Some("Mock slow stream started.".to_string()),
                        assistant_reasoning: None,
                        tool_calls: Vec::new(),
                        usage: None,
                    };
                }
                let completed =
                    ProviderStep::MessageDelta("Mock slow stream completed.".to_string());
                on_step(&completed);
                return ProviderResponse {
                    steps: vec![started, completed],
                    assistant_content: Some(
                        "Mock slow stream started.Mock slow stream completed.".to_string(),
                    ),
                    assistant_reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                };
            }
            // A stream that is slow to end once cancelled: it runs until it
            // is cancelled (30 s at most), then takes `delay_ms` more to end.
            if let Some(delay_ms) = mock_stream_slow_cancel_ms(conversation) {
                let started =
                    ProviderStep::MessageDelta("Mock slow-cancel stream started.".to_string());
                on_step(&started);
                if !sleep_with_cancel(Duration::from_secs(30), cancel).await {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    return ProviderResponse {
                        steps: vec![started],
                        assistant_content: Some("Mock slow-cancel stream started.".to_string()),
                        assistant_reasoning: None,
                        tool_calls: Vec::new(),
                        usage: None,
                    };
                }
                let completed =
                    ProviderStep::MessageDelta("Mock slow-cancel stream completed.".to_string());
                on_step(&completed);
                return ProviderResponse {
                    steps: vec![started, completed],
                    assistant_content: Some(
                        "Mock slow-cancel stream started.Mock slow-cancel stream completed."
                            .to_string(),
                    ),
                    assistant_reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                };
            }
            // A stream that, once cancelled, ends with usage, and only once
            // the marker exists: it runs until it is cancelled (30 s at most),
            // then waits for the marker (10 s at most) and ends with usage
            // for its caller to report. A cancelled stream sends no step, so
            // the usage is the one thing its caller can report after the
            // cancel.
            if let Some(marker) = mock_stream_usage_after_cancel_marker(conversation) {
                let started = ProviderStep::MessageDelta(
                    "Mock usage-after-cancel stream started.".to_string(),
                );
                on_step(&started);
                let cancelled = !sleep_with_cancel(Duration::from_secs(30), cancel).await;
                if cancelled {
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                    while !marker.exists() && tokio::time::Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
                return ProviderResponse {
                    steps: vec![started],
                    assistant_content: Some("Mock usage-after-cancel stream started.".to_string()),
                    assistant_reasoning: None,
                    tool_calls: Vec::new(),
                    usage: Some(Usage {
                        input_tokens: 120,
                        output_tokens: 30,
                        cache_tokens: 10,
                    }),
                };
            }
            if let Some(release_marker) = mock_stream_release_marker(conversation) {
                // A crashed test cannot release the marker. Report expiry as a
                // non-retryable error so the orphan ends at this deadline.
                return mock_release_marker_response(
                    &release_marker,
                    cancel,
                    Duration::from_secs(120),
                    on_step,
                )
                .await;
            }
            if let Some(delay_ms) = mock_stream_usage_delay_ms(conversation) {
                let started =
                    ProviderStep::ReasoningDelta("Mock delayed usage started.".to_string());
                on_step(&started);
                if !sleep_with_cancel(Duration::from_millis(delay_ms), cancel).await {
                    return ProviderResponse {
                        steps: vec![started],
                        assistant_content: None,
                        assistant_reasoning: Some("Mock delayed usage started.".to_string()),
                        tool_calls: Vec::new(),
                        usage: None,
                    };
                }
                let completed =
                    ProviderStep::MessageDelta("Mock delayed usage completed.".to_string());
                on_step(&completed);
                return ProviderResponse {
                    steps: vec![started, completed],
                    assistant_content: Some("Mock delayed usage completed.".to_string()),
                    assistant_reasoning: Some("Mock delayed usage started.".to_string()),
                    tool_calls: Vec::new(),
                    usage: Some(Usage {
                        input_tokens: 120,
                        output_tokens: 30,
                        cache_tokens: 10,
                    }),
                };
            }
            let response = call(kind, conversation, config);
            for step in &response.steps {
                on_step(step);
            }
            if conversation
                .last_user_message()
                .is_some_and(|prompt| prompt.trim() == "mock_usage_then_cancel")
            {
                cancel.cancel();
            }
            response
        }
        ProviderKind::DeepSeekFixture => {
            let response = call(kind, conversation, config);
            for step in &response.steps {
                on_step(step);
            }
            response
        }
        ProviderKind::DeepSeek => match max_output_tokens {
            Some(max_output_tokens) => {
                let timeout = bounded_timeout.expect("bounded output requires a bounded timeout");
                // The bounded facade owns its timeout and partial fallback.
                let default_budget = http_client::RetryBudget::new(5, timeout, None);
                deepseek_http::call_streaming_async_bounded_with_retry_budget(
                    conversation,
                    config,
                    cancel,
                    max_output_tokens,
                    timeout,
                    retry_budget.unwrap_or(&default_budget),
                    on_step,
                )
                .await
            }
            None => match retry_budget {
                Some(budget) => {
                    deepseek_http::call_streaming_async_with_retry_budget(
                        conversation,
                        config,
                        cancel,
                        budget,
                        on_step,
                    )
                    .await
                }
                None => {
                    deepseek_http::call_streaming_async(conversation, config, cancel, on_step).await
                }
            },
        },
    }
}

async fn mock_release_marker_response(
    path: &std::path::Path,
    cancel: &CancelToken,
    timeout: Duration,
    mut on_step: impl FnMut(&ProviderStep) + Send,
) -> ProviderResponse {
    const STARTED: &str = "Mock release-marker stream started.";
    const COMPLETED: &str = "Mock release-marker stream completed.";
    let started = ProviderStep::MessageDelta(STARTED.to_string());
    on_step(&started);
    let released = tokio::time::timeout(timeout, async {
        while !path.exists() {
            if !sleep_with_cancel(Duration::from_millis(10), cancel).await {
                return false;
            }
        }
        true
    })
    .await;
    let (last_step, assistant_content) = match released {
        Ok(true) => (
            Some(ProviderStep::MessageDelta(COMPLETED.to_string())),
            Some(format!("{STARTED}{COMPLETED}")),
        ),
        Ok(false) => (None, Some(STARTED.to_string())),
        Err(_) => (
            Some(ProviderStep::Error(ProviderError::new(
                ProviderErrorKind::Other,
                format!(
                    "Mock release-marker stream timed out after {timeout:?} waiting for its marker"
                ),
            ))),
            None,
        ),
    };
    let mut steps = vec![started];
    if let Some(step) = last_step {
        on_step(&step);
        steps.push(step);
    }
    ProviderResponse {
        steps,
        assistant_content,
        assistant_reasoning: None,
        tool_calls: Vec::new(),
        usage: None,
    }
}

async fn sleep_with_cancel(delay: Duration, cancel: &CancelToken) -> bool {
    tokio::select! {
        biased;
        _ = http_client::wait_for_cancel(cancel) => false,
        _ = tokio::time::sleep(delay) => true,
    }
}

fn provider_worker_error(message: String) -> ProviderResponse {
    ProviderResponse {
