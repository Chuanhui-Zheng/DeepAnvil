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
        steps: vec![ProviderStep::Error(ProviderError::new(
            ProviderErrorKind::Transport,
            format!("provider worker error: {message}"),
        ))],
        assistant_content: None,
        assistant_reasoning: None,
        tool_calls: Vec::new(),
        usage: None,
    }
}

struct ProviderWorkerStep {
    step: ProviderStep,
    acknowledged: mpsc::SyncSender<()>,
}

fn send_worker_step(
    sender: &mpsc::SyncSender<ProviderWorkerStep>,
    cancel: &CancelToken,
    step: &ProviderStep,
) -> bool {
    if cancel.is_cancelled() {
        return false;
    }
    let (acknowledged, acknowledgement) = mpsc::sync_channel(0);
    if sender
        .send(ProviderWorkerStep {
            step: step.clone(),
            acknowledged,
        })
        .is_err()
    {
        cancel.cancel();
        return false;
    }
    if acknowledgement.recv().is_err() {
        cancel.cancel();
        return false;
    }
    !cancel.is_cancelled()
}

fn send_response_steps(
    sender: &mpsc::SyncSender<ProviderWorkerStep>,
    cancel: &CancelToken,
    response: &ProviderResponse,
) {
    for step in &response.steps {
        if !send_worker_step(sender, cancel, step) {
            break;
        }
    }
}

fn send_response_steps_to_callback(
    response: &ProviderResponse,
    on_step: &mut dyn FnMut(&ProviderStep),
) {
    for step in &response.steps {
        on_step(step);
    }
}

struct JoinedProviderWorker {
    handle: Option<thread::JoinHandle<ProviderResponse>>,
    cancel: CancelToken,
}

impl JoinedProviderWorker {
    fn new(handle: thread::JoinHandle<ProviderResponse>, cancel: CancelToken) -> Self {
        Self {
            handle: Some(handle),
            cancel,
        }
    }

    fn join(mut self) -> thread::Result<ProviderResponse> {
        self.handle.take().expect("provider worker handle").join()
    }

    fn cancel(&self) {
        self.cancel.cancel();
    }
}

impl Drop for JoinedProviderWorker {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            self.cancel.cancel();
            let _ = handle.join();
        }
    }
}

fn mock_stream_tool_delay_ms(conversation: &Conversation) -> Option<(u64, String)> {
    let rest = conversation
        .last_user_message()
        .unwrap_or("")
        .trim()
        .strip_prefix("mock_stream_tool_delay_ms ")?;
    let (delay, tool_prompt) = rest.split_once(' ')?;
    let delay = delay.trim().parse::<u64>().ok()?.min(10_000);
    Some((delay, tool_prompt.trim().to_string()))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct MockToolRelease {
    marker: std::path::PathBuf,
    tool_prompt: String,
    first_tool_prompt: Option<String>,
    #[serde(default)]
    retain_text: bool,
}

fn mock_stream_tool_release_marker(conversation: &Conversation) -> Option<MockToolRelease> {
    let payload = conversation
        .last_user_message()
        .unwrap_or("")
        .trim()
        .strip_prefix("mock_stream_tool_release_marker ")?;
    let mut fixture: MockToolRelease = serde_json::from_str(payload).ok()?;
    fixture.marker = std::path::PathBuf::from(fixture.marker.to_str()?.trim());
    fixture.tool_prompt = fixture.tool_prompt.trim().to_owned();
    (!fixture.marker.as_os_str().is_empty() && !fixture.tool_prompt.trim().is_empty())
        .then_some(fixture)
}

fn mock_stream_tool_response(
    started: ProviderStep,
    tool_prompt: &str,
    id: &str,
) -> Option<ProviderResponse> {
    let mut tool_request = parse_mock_prompt(tool_prompt)?;
    tool_request.id = id.to_owned();
    let raw_call = RawToolCall {
        id: tool_request.id.clone(),
        function_name: tool_request.name.as_str().to_string(),
        arguments: tool_request.raw_arguments.clone().unwrap_or_default(),
    };
    Some(ProviderResponse {
        steps: vec![started, ProviderStep::ToolCall(tool_request)],
        assistant_content: None,
        assistant_reasoning: None,
        tool_calls: vec![raw_call],
        usage: None,
    })
}

fn mock_stream_delay_ms(conversation: &Conversation) -> Option<u64> {
    conversation
        .last_user_message()
        .unwrap_or("")
        .trim()
        .strip_prefix("mock_stream_delay_ms ")
        .and_then(|delay| delay.trim().parse::<u64>().ok())
        .map(|delay| delay.min(10_000))
}

fn mock_stream_slow_cancel_ms(conversation: &Conversation) -> Option<u64> {
    conversation
        .last_user_message()
        .unwrap_or("")
        .trim()
        .strip_prefix("mock_stream_slow_cancel_ms ")
        .and_then(|delay| delay.trim().parse::<u64>().ok())
        .map(|delay| delay.min(10_000))
}

fn mock_stream_usage_after_cancel_marker(
    conversation: &Conversation,
) -> Option<std::path::PathBuf> {
    let marker = conversation
        .last_user_message()
        .unwrap_or("")
        .trim()
        .strip_prefix("mock_stream_usage_after_cancel_marker ")?
        .trim();
    (!marker.is_empty()).then(|| std::path::PathBuf::from(marker))
}

fn mock_stream_release_marker(conversation: &Conversation) -> Option<std::path::PathBuf> {
    let marker = conversation
        .last_user_message()
        .unwrap_or("")
        .trim()
        .strip_prefix("mock_stream_release_marker ")?
        .trim();
    (!marker.is_empty()).then(|| std::path::PathBuf::from(marker))
}

fn mock_stream_usage_delay_ms(conversation: &Conversation) -> Option<u64> {
    conversation
        .last_user_message()
        .unwrap_or("")
        .trim()
        .strip_prefix("mock_stream_usage_delay_ms ")
        .and_then(|delay| delay.trim().parse::<u64>().ok())
        .map(|delay| delay.min(10_000))
}

fn mock_stage3_textless_parent(conversation: &Conversation) -> Option<(&str, &str)> {
    conversation
        .last_user_message()?
        .strip_prefix("mock_stage3_textless_parent ")?
        .split_once(' ')
}

fn current_turn_tool_results(conversation: &Conversation) -> impl Iterator<Item = &Message> {
    conversation
        .messages
        .iter()
        .rev()
        .take_while(|message| !matches!(message, Message::User { .. }))
        .filter(|message| matches!(message, Message::Tool { .. }))
}

fn mock_repeat_read_state(conversation: &Conversation) -> Option<(usize, usize, usize)> {
    let latest_user_index = conversation
        .messages
        .iter()
        .rposition(|message| matches!(message, Message::User { .. }))?;
    let prompt = match &conversation.messages[latest_user_index] {
        Message::User { content, .. } => content,
        _ => unreachable!("latest user index must point to a user message"),
    };
    let requested_tools = prompt
        .trim()
        .strip_prefix("mock_repeat_read ")?
        .trim()
        .parse::<usize>()
        .ok()?
        .clamp(1, 256);
    let request_number = conversation
        .messages
        .iter()
        .take(latest_user_index + 1)
        .filter(|message| {
            matches!(
                message,
                Message::User { content, .. }
                    if content.trim().starts_with("mock_repeat_read ")
            )
        })
        .count();
    let completed_tools = conversation
        .messages
        .iter()
        .skip(latest_user_index + 1)
        .filter(|message| {
            matches!(
                message,
                Message::Tool { tool_call_id, .. }
                    if tool_call_id.starts_with("mock-repeat-read-")
            )
        })
        .count();
    Some((requested_tools, request_number, completed_tools))
}

/// `mock_offered_tools`: a reply that names the tools the request offers
/// the model, its `tools_override`, in order, as `Mock offered tools: a, b`.
/// Every other mock reply ignores the tools offered, so this is how a test
/// sees which tools a request carried.
fn mock_offered_tools(
    conversation: &Conversation,
    config: &ProviderConfig,
) -> Option<ProviderResponse> {
    if conversation.last_user_message()?.trim() != "mock_offered_tools" {
        return None;
    }
    let names = config
        .tools_override
        .iter()
        .flatten()
        .map(|tool| tool.name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let message = format!("Mock offered tools: {names}");
    Some(ProviderResponse {
        steps: vec![ProviderStep::MessageDelta(message.clone())],
        assistant_content: Some(message),
        assistant_reasoning: None,
        tool_calls: Vec::new(),
        usage: None,
    })
}

fn mock_call(conversation: &Conversation) -> ProviderResponse {
    let has_tool_results = current_turn_tool_results(conversation).next().is_some();
    let prompt = conversation.last_user_message().unwrap_or("");
    if let Some(child_prompt) = prompt.strip_prefix("mock_wait_for_subagent ") {
        if !has_tool_results
            && let Some(response) = mock_stream_tool_response(
                ProviderStep::ReasoningDelta("Mock launches a child.".into()),
                &format!("subagent async {child_prompt}"),
                "mock-tool-1",
            )
        {
            return response;
        }
        if let Some(Message::Tool { content, .. }) = current_turn_tool_results(conversation).next()
            && let Ok(result) = serde_json::from_str::<serde_json::Value>(content)
            && let Some(id) = result["agent_id"].as_str()
            && let Some(response) = mock_stream_tool_response(
                ProviderStep::ReasoningDelta("Mock waits for its child.".into()),
                &format!("task_wait {id}"),
                "mock-tool-2",
            )
        {
            return response;
        }
    }
    if let Some((_, child)) = mock_stage3_textless_parent(conversation)
        && let Some(response) = mock_stream_tool_response(
            ProviderStep::ReasoningDelta("Mock launches a child.".into()),
            &format!("subagent async {child}"),
            "mock-tool-1",
        )
    {
        return response;
    }

    if prompt == "mock_echo_task_notifications" {
        let message = conversation
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::System { content, .. } if content.starts_with("<task-notification>") => {
                    Some(content.as_str())
                }
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        return ProviderResponse {
            steps: vec![ProviderStep::MessageDelta(message.clone())],
            assistant_content: Some(message),
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if conversation.messages.iter().any(|message| {
        matches!(
            message,
            Message::System { content, .. } if content.starts_with("AUTO_MEMORY_EXTRACTOR_V3")
        )
    }) {
        let msg = if prompt.contains("mock_auto_memory_malformed") {
            "malformed automatic memory response".to_string()
        } else {
            "- project: Release qualification requires a clean install smoke test.".to_string()
        };
        return ProviderResponse {
            steps: vec![ProviderStep::MessageDelta(msg.clone())],
            assistant_content: Some(msg),
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if let Some((requested_tools, request_number, completed_tools)) =
        mock_repeat_read_state(conversation)
        && completed_tools < requested_tools
    {
        let tool_request = ToolRequest {
            id: format!("mock-repeat-read-{request_number}-{}", completed_tools + 1),
            name: ToolName::ReadFile,
            action: ActionKind::Read,
            target: Some("README.md".to_string()),
            raw_arguments: Some(serde_json::json!({ "path": "README.md" }).to_string()),
        };
        let raw_call = RawToolCall {
            id: tool_request.id.clone(),
            function_name: tool_request.name.as_str().to_string(),
            arguments: tool_request.raw_arguments.clone().unwrap_or_default(),
        };
        return ProviderResponse {
            steps: vec![ProviderStep::ToolCall(tool_request)],
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls: vec![raw_call],
            usage: None,
        };
    }

    if prompt.trim() == "mock_provider_error" {
        return ProviderResponse {
            steps: vec![ProviderStep::Error(ProviderError::other(
                "mock provider error: api_key=super-secret",
            ))],
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if prompt.trim() == "bad_plan_then_fix" && has_tool_results {
        let has_fixed_plan = conversation.messages.iter().any(|m| match m {
            Message::Tool { content, .. } => content.contains("Plan updated"),
            _ => false,
        });
        if has_fixed_plan {
            let msg = "Mock completed after fixing malformed tool arguments.".to_string();
            return ProviderResponse {
                steps: vec![ProviderStep::MessageDelta(msg.clone())],
                assistant_content: Some(msg),
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            };
        }
        let saw_schema_error = conversation.messages.iter().any(|m| match m {
            Message::Tool { content, .. } => {
                content.contains("tool arguments failed schema validation")
            }
            _ => false,
        });
        if saw_schema_error {
            let mut tool_request =
                valid_mock_plan_request(Some("Recovered from schema validation failure"));
            tool_request.id = "mock-tool-2".to_string();
            let raw_call = RawToolCall {
                id: tool_request.id.clone(),
                function_name: tool_request.name.as_str().to_string(),
                arguments: tool_request.raw_arguments.clone().unwrap_or_default(),
            };
            return ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool_request)],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![raw_call],
                usage: None,
            };
        }
    }

    if prompt.trim() == "unknown_tool_then_fix" {
        let saw_unknown_tool_error = conversation.messages.iter().any(|message| match message {
            Message::Tool { content, .. } => content.contains("unknown tool: wc -l"),
            _ => false,
        });
        if saw_unknown_tool_error {
            let message = "Mock completed after correcting unknown tool call.".to_string();
            return ProviderResponse {
                steps: vec![ProviderStep::MessageDelta(message.clone())],
                assistant_content: Some(message),
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            };
        }

        if !has_tool_results {
            let tool_request = ToolRequest {
                id: "mock-unknown-tool-1".to_string(),
                name: ToolName::External("wc -l".to_string()),
                action: ActionKind::Read,
                target: Some("wc -l".to_string()),
                raw_arguments: Some("{}".to_string()),
            };
            let raw_call = RawToolCall {
                id: tool_request.id.clone(),
                function_name: tool_request.name.as_str().to_string(),
                arguments: tool_request.raw_arguments.clone().unwrap_or_default(),
            };
            return ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool_request)],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![raw_call],
                usage: None,
            };
        }
    }

    if (prompt.trim().starts_with("workflow_read_messages ")
        || prompt.trim().starts_with("workflow_list_tasks "))
        && has_tool_results
    {
        let tool_outputs = conversation
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Tool { content, .. } => Some(content.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        let msg = format!("Workflow IPC result: {tool_outputs}");
        return ProviderResponse {
            steps: vec![ProviderStep::MessageDelta(msg.clone())],
            assistant_content: Some(msg),
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if prompt == "workflow draft action save" && has_tool_results {
        let action_completed = conversation.messages.iter().any(|message| match message {
            Message::Tool { content, .. } => serde_json::from_str::<serde_json::Value>(content)
                .ok()
                .is_some_and(|value| {
                    value.get("status").and_then(serde_json::Value::as_str) == Some("saved")
                        && value.get("action").and_then(serde_json::Value::as_str) == Some("save")
                }),
            _ => false,
        });
        if action_completed {
            let msg = "Mock saved workflow draft.".to_string();
            return ProviderResponse {
                steps: vec![ProviderStep::MessageDelta(msg.clone())],
                assistant_content: Some(msg),
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            };
        }

        let draft_id = conversation
            .messages
            .iter()
            .find_map(|message| match message {
                Message::Tool { content, .. } => serde_json::from_str::<serde_json::Value>(content)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("draftId")
                            .and_then(serde_json::Value::as_str)
                            .map(ToString::to_string)
                    }),
                _ => None,
            });
        if let Some(draft_id) = draft_id {
            let tool_request = ToolRequest {
                id: "mock-tool-2".to_string(),
                name: ToolName::WorkflowDraftAction,
                action: ActionKind::Write,
                target: Some(draft_id.clone()),
                raw_arguments: Some(
                    serde_json::json!({
                        "draftId": draft_id,
                        "action": "save",
                        "scope": "project"
                    })
                    .to_string(),
                ),
            };
            let raw_call = RawToolCall {
                id: tool_request.id.clone(),
                function_name: tool_request.name.as_str().to_string(),
                arguments: tool_request.raw_arguments.clone().unwrap_or_default(),
            };
            return ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool_request)],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![raw_call],
                usage: None,
            };
        }
    }

    if prompt == "mcp__broken__tool" && has_tool_results {
        return ProviderResponse {
            steps: vec![ProviderStep::Error(ProviderError::other(
                "mcp__broken__tool failed in mock provider",
            ))],
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if !has_tool_results && let Some(command) = prompt.trim().strip_prefix("force_bash ") {
        let tool_id = (1_u64..)
            .map(|index| format!("mock-tool-{index}"))
            .find(|candidate| {
                !conversation.messages.iter().any(|message| match message {
                    Message::Assistant { tool_calls, .. } => tool_calls
                        .iter()
                        .any(|tool_call| tool_call.id == *candidate),
                    Message::Tool { tool_call_id, .. } => tool_call_id == candidate,
                    Message::System { .. } | Message::User { .. } => false,
                })
            })
            .expect("mock tool id space is not exhausted");
        let bash = ToolRequest {
            id: tool_id,
            name: ToolName::Bash,
            action: ActionKind::Shell,
            target: Some(command.to_string()),
            raw_arguments: Some(serde_json::json!({ "command": command }).to_string()),
        };
        let raw_call = RawToolCall {
            id: bash.id.clone(),
            function_name: bash.name.as_str().to_string(),
            arguments: bash.raw_arguments.clone().unwrap_or_default(),
        };
        return ProviderResponse {
            steps: vec![ProviderStep::ToolCall(bash)],
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls: vec![raw_call],
            usage: None,
        };
    }

    if matches!(
        prompt,
        "task_stop_main_session" | "task_stop_main_session_with_siblings"
    ) && let Some(task_id) = find_mock_main_session_task_id(conversation)
    {
        let task_stop = ToolRequest {
            id: "mock-tool-2".to_string(),
            name: ToolName::TaskStop,
            action: ActionKind::Write,
            target: Some(task_id.clone()),
            raw_arguments: Some(serde_json::json!({ "task_id": task_id }).to_string()),
        };
        let mut requests = vec![task_stop];
        if prompt == "task_stop_main_session_with_siblings" {
            requests.extend(
                ["first", "second"]
                    .into_iter()
                    .enumerate()
                    .map(|(index, label)| ToolRequest {
                        id: format!("mock-tool-{}", index + 3),
                        name: ToolName::Bash,
                        action: ActionKind::Shell,
                        target: Some(format!("printf {label}")),
                        raw_arguments: Some(
                            serde_json::json!({ "command": format!("printf {label}") }).to_string(),
                        ),
                    }),
            );
        }
        let tool_calls = requests
            .iter()
            .map(|request| RawToolCall {
                id: request.id.clone(),
                function_name: request.name.as_str().to_string(),
                arguments: request.raw_arguments.clone().unwrap_or_default(),
            })
            .collect();
        return ProviderResponse {
            steps: requests.into_iter().map(ProviderStep::ToolCall).collect(),
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls,
            usage: None,
        };
    }

    if prompt
        .trim()
        .split_once(" ? ")
        .map_or(prompt.trim(), |(base, _)| base)
        == "subagent sync report_blocker"
        && has_tool_results
        && !conversation.messages.iter().any(|message| {
            matches!(message,
            Message::Tool { tool_call_id, .. } if tool_call_id == "mock-tool-2")
        })
    {
        let mut request = parse_mock_prompt("task_list").expect("task list request");
        request.id = "mock-tool-2".to_string();
        return ProviderResponse {
            steps: vec![ProviderStep::ToolCall(request.clone())],
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls: vec![RawToolCall {
                id: request.id,
                function_name: request.name.as_str().to_string(),
                arguments: request.raw_arguments.unwrap_or_default(),
            }],
            usage: None,
        };
    }

    if has_tool_results {
        let msg = "Mock completed after tool execution.".to_string();
        return ProviderResponse {
            steps: vec![
                ProviderStep::ReasoningDelta("Mock reasoning.".to_string()),
                ProviderStep::MessageDelta(msg.clone()),
            ],
            assistant_content: Some(msg),
            assistant_reasoning: Some("Mock reasoning.".to_string()),
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if prompt.trim() == "mock_fail" {
        return ProviderResponse {
            steps: vec![ProviderStep::Error(ProviderError::other(
                "mock child failure requested",
            ))],
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if let Some(key) = prompt.trim().strip_prefix("mock_flaky_once ") {
        if mock_flaky_once_should_fail(key) {
            return ProviderResponse {
                steps: vec![ProviderStep::Error(ProviderError::new(
                    ProviderErrorKind::Transport,
                    format!("mock transient failure requested for {key}"),
                ))],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            };
        }
        let message = format!("Mock runtime completed after transient failure for {key}.");
        return ProviderResponse {
            steps: vec![ProviderStep::MessageDelta(message.clone())],
            assistant_content: Some(message),
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if matches!(prompt.trim(), "mock_usage" | "mock_usage_then_cancel") {
        let reasoning = "Mock runtime is preserving the DeepSeek reasoning channel.";
        let message = "Mock runtime completed with usage accounting.";
        return ProviderResponse {
            steps: vec![
                ProviderStep::ReasoningDelta(reasoning.to_string()),
                ProviderStep::MessageDelta(message.to_string()),
            ],
            assistant_content: Some(message.to_string()),
            assistant_reasoning: Some(reasoning.to_string()),
            tool_calls: Vec::new(),
            usage: Some(Usage {
                input_tokens: 120,
                output_tokens: 30,
                cache_tokens: 10,
            }),
        };
    }

    if prompt.trim() == "mock_proposed_plan" {
        let message = "Preface\n<proposed_plan>\n# Final plan\n- first\n- second\n</proposed_plan>\nPostscript";
        return ProviderResponse {
            steps: vec![ProviderStep::MessageDelta(message.to_string())],
            assistant_content: Some(message.to_string()),
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if prompt
        .lines()
        .any(|line| line.trim() == "mock_history_echo")
    {
        let users = conversation
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::User { content, .. } => Some(content.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" | ");
        let message = format!("Mock history users: {users}");
        return ProviderResponse {
            steps: vec![ProviderStep::MessageDelta(message.clone())],
            assistant_content: Some(message),
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if prompt.trim() == "mock_system_echo" {
        let systems = conversation
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::System { content, .. } => Some(content.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" | ");
        let message = format!("Mock system messages: {systems}");
        return ProviderResponse {
            steps: vec![ProviderStep::MessageDelta(message.clone())],
            assistant_content: Some(message),
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if prompt.trim() == "mock_silent_final" {
        return ProviderResponse {
            steps: Vec::new(),
            assistant_content: Some("Mock silent final response.".to_string()),
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        };
    }

    if prompt.trim() == "subagent batch schema_fail" {
        let mut first = parse_mock_prompt("subagent sync schema_ok").expect("schema ok request");
        first.id = "mock-tool-1".to_string();
        let mut second =
            parse_mock_prompt("subagent sync schema_fail").expect("schema fail request");
        second.id = "mock-tool-2".to_string();
        let steps = vec![
            ProviderStep::ToolCall(first.clone()),
            ProviderStep::ToolCall(second.clone()),
        ];
        let tool_calls = vec![
            RawToolCall {
                id: first.id,
                function_name: first.name.as_str().to_string(),
                arguments: first.raw_arguments.unwrap_or_default(),
            },
            RawToolCall {
                id: second.id,
                function_name: second.name.as_str().to_string(),
                arguments: second.raw_arguments.unwrap_or_default(),
            },
        ];
        return ProviderResponse {
            steps,
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls,
            usage: None,
        };
    }

    // Two async children started in one response. A second line can give
    // the second child its own release marker.
    if let Some(child_prompt) = prompt.trim().strip_prefix("subagent batch async ") {
        let (first, second) = child_prompt
            .split_once("\nmock_second_child ")
            .unwrap_or((child_prompt, child_prompt));
        let requests =
            [("mock-tool-1", first), ("mock-tool-2", second)].map(|(id, child_prompt)| {
                let mut request = parse_mock_prompt(&format!("subagent async {child_prompt}"))
                    .expect("async subagent request");
                request.id = id.to_string();
                request
            });
        let tool_calls = requests
            .iter()
            .map(|request| RawToolCall {
                id: request.id.clone(),
                function_name: request.name.as_str().to_string(),
                arguments: request.raw_arguments.clone().unwrap_or_default(),
            })
            .collect();
        return ProviderResponse {
            steps: requests.into_iter().map(ProviderStep::ToolCall).collect(),
            assistant_content: None,
            assistant_reasoning: None,
            tool_calls,
            usage: None,
