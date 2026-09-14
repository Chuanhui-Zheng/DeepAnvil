use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use std::collections::HashSet;
use std::time::Duration;

use deepanvil_core::cancel::CancelToken;
use deepanvil_core::conversation::{
    Conversation, ImageDetail, ImageInput, ImageSource, Message, RawToolCall, SummaryState,
    assistant_message_has_payload, normalize_tool_boundaries,
};
use deepanvil_core::model::FLASH_MODEL;
use deepanvil_core::provider_types::{
    PartialReply, ProviderError, ProviderErrorKind, ProviderReplayState, ProviderResponse,
    ProviderStep, Usage,
};
use deepanvil_core::tool_images::{MAX_REQUEST_TOOL_IMAGES, keep_newest_tool_images};
use deepanvil_core::tool_types::{ToolName, ToolRequest};

use crate::ProviderConfig;
use crate::context::{pending_context_message, render_internal_context, render_mcp_instructions};
use crate::http_client::{RequestFailure, RetryBudget};
use crate::replay_prefix;
use crate::tool_schema::{
    DEEPSEEK_MAX_TOOLS, deepseek_strict_tools_schema_for_endpoint, deepseek_tools_schema,
    limit_tools_by_name,
};

pub(crate) const DEFAULT_BASE_URL: &str = "https://api.deepseek.com";
// 免费/第三方兼容端点示例（通过 DEEPANVIL_BASE_URL 或 config.toml base_url 配置）：
//   SiliconFlow:  "https://api.siliconflow.cn/v1"
//   OpenRouter:   "https://openrouter.ai/api/v1"
//   本地 Ollama:  "http://localhost:11434/v1"
// 注意：第三方端点通常不支持 /beta strict 模式，请勿加 /beta 后缀
pub(crate) const DEFAULT_MODEL: &str = FLASH_MODEL;
const EMPTY_RESPONSE_RETRIES: usize = 1;
const STREAM_INTEGRITY_RETRIES: usize = 1;
const EMPTY_RESPONSE_ERROR: &str = "response did not contain content or tool calls";
const EMPTY_RESPONSE_RECOVERY_PROMPT: &str = "Continue the current turn. The previous response ended without visible assistant content or tool calls. Return a user-facing answer in content, or call an available tool. Do not return reasoning only.";
const TEXT_TOOL_CALL_RETRIES: usize = 1;
/// A malformed response, so the runtime does not retry it again.
const TEXT_TOOL_CALL_ERROR: &str =
    "malformed response: the model wrote a tool call as text instead of calling the tool";
const TEXT_TOOL_CALL_RECOVERY_PROMPT: &str = "Continue the current turn. The previous response wrote a tool call as plain text in its content instead of calling the tool. To use a tool, call it through the tool-calling interface. Otherwise return a user-facing answer. Do not write tool-call markup in content.";

#[derive(Clone, Debug, Eq, PartialEq)]
struct DeepSeekRequestError {
    kind: ProviderErrorKind,
    message: String,
    usage: Option<Usage>,
    http_status: Option<u16>,
    request_id: Option<String>,
    partial_reply: Option<PartialReply>,
}

impl DeepSeekRequestError {
    fn new(message: impl Into<String>) -> Self {
        Self::with_usage(message, None)
    }

    fn with_usage(message: impl Into<String>, usage: Option<Usage>) -> Self {
        let message = message.into();
        Self {
            kind: classify_deepseek_error(&message),
            message,
            usage,
            partial_reply: None,
            http_status: None,
            request_id: None,
        }
    }

    fn from_request(error: RequestFailure, usage: Option<Usage>) -> Self {
        match error {
            RequestFailure::Other(message) => Self::with_usage(message, usage),
            RequestFailure::Http(failure) => {
                let status = failure.status.as_u16();
                let kind = match status {
                    429 => ProviderErrorKind::RateLimit,
                    500..=599 => ProviderErrorKind::Server,
                    400 | 413 if crate::context::is_prompt_too_long_error(&failure.body) => {
                        ProviderErrorKind::ContextExceeded
                    }
                    _ => ProviderErrorKind::Other,
                };
                Self {
                    kind,
                    message: failure.body,
                    usage,
                    http_status: Some(status),
                    request_id: failure.request_id,
                    partial_reply: None,
                }
            }
        }
    }

    fn at_output_limit(
        content: Option<String>,
        reasoning: Option<String>,
        usage: Option<Usage>,
    ) -> Self {
        let mut error = Self::with_usage(length_finish_reason_error(), usage);
        error.partial_reply = content
            .filter(|text| !text.trim().is_empty())
            .map(|content| PartialReply {
                content,
                reasoning: reasoning.filter(|text| !text.is_empty()),
            });
        error
    }

    fn into_provider_error(self) -> (ProviderError, Option<Usage>) {
        let mut message = match self.http_status {
            Some(401 | 403) => "DeepSeek rejected the API key",
            Some(402) => "DeepSeek reports an insufficient account balance",
            _ if self
                .message
                .to_ascii_lowercase()
                .contains("insufficient balance") =>
            {
                "DeepSeek reports an insufficient account balance"
            }
            _ => "DeepSeek provider error",
        }
        .to_string();
        let suffix = match (self.http_status, self.request_id.as_deref()) {
            (Some(status), Some(id)) => format!(" (HTTP {status}, request id {id})"),
            (Some(status), None) => format!(" (HTTP {status})"),
            (None, Some(id)) => format!(" (request id {id})"),
            (None, None) => String::new(),
        };
        if !self.message.is_empty() {
            message.push_str(": ");
            if self.http_status.is_some() {
                // Leave room for the status and request ID in the TUI diagnostic.
                const DIAGNOSTIC_LIMIT: usize = 4 * 1024;
                const TRUNCATED: &str = "… [truncated]";
                let available = DIAGNOSTIC_LIMIT - message.len() - suffix.len();
                if self.message.len() > available {
                    let prefix = self
                        .message
                        .floor_char_boundary(available - TRUNCATED.len());
                    message.push_str(&self.message[..prefix]);
                    message.push_str(TRUNCATED);
                } else {
                    message.push_str(&self.message);
                }
            } else {
                message.push_str(&self.message);
            }
        }
        message.push_str(&suffix);
        let mut diagnostic = if self.http_status.is_some() {
            // The HTTP client already redacted the bounded body before the metadata was added.
            ProviderError {
                kind: self.kind,
                message,
                http_status: self.http_status,
                request_id: self.request_id,
                partial_reply: None,
            }
        } else {
            ProviderError::new(self.kind, message)
        };
        diagnostic.partial_reply = self.partial_reply;
        (diagnostic, self.usage)
    }
}

impl From<String> for DeepSeekRequestError {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

impl std::fmt::Display for DeepSeekRequestError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

pub(crate) fn provider_request_error(error: RequestFailure) -> ProviderError {
    DeepSeekRequestError::from_request(error, None)
        .into_provider_error()
        .0
}

fn is_strict_schema_rejection(error: &RequestFailure) -> bool {
    let RequestFailure::Http(failure) = error else {
        return false;
    };
    if error.status() != Some(400) || crate::context::is_prompt_too_long_error(&failure.body) {
        return false;
    }
    let body = failure.body.to_ascii_lowercase();
    !body.contains("insufficient balance")
        && (body.contains("invalid tools")
            || ((body.contains("schema") || body.contains("strict"))
                && (body.contains("tool") || body.contains("function"))))
}

fn classify_deepseek_error(message: &str) -> ProviderErrorKind {
    let lower = message.to_ascii_lowercase();
    if lower.contains("request cancelled") || lower == "cancelled" {
        ProviderErrorKind::Cancelled
    } else if crate::context::is_prompt_too_long_error(message) {
        ProviderErrorKind::ContextExceeded
    } else if lower.contains("rate limit") {
        ProviderErrorKind::RateLimit
    } else if lower.contains("idle read timed out") || lower.contains("timed out") {
        ProviderErrorKind::Timeout
    } else if lower.contains("stream ended before terminal marker") {
        ProviderErrorKind::StreamClosed
    } else if lower.starts_with(crate::streaming::STREAM_ERROR_PREFIX) {
        // DeepSeek failed a generation it had started; its message asks for a
        // retry.
        ProviderErrorKind::Server
    } else if lower.contains("invalid sse data json")
        || lower.contains("invalid utf-8 in sse data")
        || lower.contains("malformed response")
    {
        ProviderErrorKind::MalformedResponse
    } else if lower.contains(EMPTY_RESPONSE_ERROR) {
        ProviderErrorKind::EmptyResponse
    } else if lower.contains("stream read error")
        || lower.contains("response body read failed")
        || lower.contains("error decoding response body")
        || lower.contains("request failed after")
        || lower.contains("failed to build streaming http client")
    {
        ProviderErrorKind::Transport
    } else {
        ProviderErrorKind::Other
    }
}

#[derive(Debug, Serialize)]
struct ChatRequest {
    model: String,
    messages: ChatMessages,
    thinking: ThinkingConfig,
    stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_options: Option<StreamOptions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_effort: Option<deepanvil_core::config::ReasoningEffort>,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum ChatMessages {
    Conversation(Vec<ApiMessage>),
    Replay(Vec<Box<RawValue>>),
    Fork(ForkMessages),
}

#[derive(Debug)]
struct ForkMessages {
    prefix: Vec<Box<RawValue>>,
    child: Vec<ApiMessage>,
}

impl Serialize for ForkMessages {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut sequence = serializer.serialize_seq(Some(self.prefix.len() + self.child.len()))?;
        for message in &self.prefix {
            sequence.serialize_element(message)?;
        }
        for message in &self.child {
            sequence.serialize_element(message)?;
        }
        sequence.end()
    }
}

fn chat_messages(conversation: &Conversation) -> Result<ChatMessages, serde_json::Error> {
    let child = conversation_to_api_messages(conversation);
    let Some(prefix) = &conversation.fork_prefix else {
        return Ok(ChatMessages::Conversation(child));
    };
    let prefix = prefix
        .messages
        .iter()
        .cloned()
        .map(RawValue::from_string)
        .collect::<Result<_, _>>()?;
    Ok(ChatMessages::Fork(ForkMessages { prefix, child }))
}

/// Associate an ordinary request prepared by the runtime with its live history.
pub fn bind_replay_source(prepared: &mut Conversation, source: &Conversation) {
    replay_prefix::bind(prepared, source);
}

pub fn captured_fork_prefix(
    conversation: &Conversation,
) -> Result<deepanvil_core::conversation::ProviderForkPrefix, &'static str> {
    replay_prefix::fork(conversation)
}

pub fn fork_prefix_matches_endpoint(
    prefix: &deepanvil_core::conversation::ProviderForkPrefix,
    base_url: Option<&str>,
) -> bool {
    prefix.endpoint == base_url.unwrap_or(DEFAULT_BASE_URL).trim_end_matches('/')
}

#[derive(Debug, Serialize)]
struct ThinkingConfig {
    #[serde(rename = "type")]
    thinking_type: &'static str,
}

impl Default for ThinkingConfig {
    fn default() -> Self {
        Self {
            thinking_type: "enabled",
        }
    }
}

/// Adds a recovery instruction to the request and keeps `recovery_edit` at
/// the earliest message it rewrote.
fn add_recovery_instruction(
    request: &mut ChatRequest,
    prompt: &str,
    recovery_edit: &mut Option<usize>,
) {
    let edit = recovery_instruction_edit(request, prompt);
    *recovery_edit = recovery_edit.iter().copied().chain(edit).min();
}

fn recovery_instruction_edit(request: &mut ChatRequest, prompt: &str) -> Option<usize> {
    let messages = match &mut request.messages {
        ChatMessages::Conversation(messages) => messages,
        ChatMessages::Fork(messages) => &mut messages.child,
        ChatMessages::Replay(_) => return None,
    };
    // Look past the trailing internal-context overlay to the prompt itself.
    if let Some((index, last)) = messages
        .iter_mut()
        .enumerate()
        .rev()
        .find(|(_, message)| message.role != "system")
        && last.role == "user"
        && let Some(content) = &mut last.content
    {
        content.push_str("\n\n");
        content.push_str(prompt);
        return Some(index);
    }

    messages.push(ApiMessage {
        role: "user".to_string(),
        content: Some(prompt.to_string()),
        images: Vec::new(),
        reasoning_content: None,
        tool_calls: None,
        tool_call_id: None,
    });
    None
}

/// Whether the whole reply is tool calls written as text, in the forms
/// DeepSeek uses: one or more complete call blocks with only whitespace
/// around and between them. Any prose makes it an answer, so replies that
/// only talk about the markup are not caught.
fn is_text_tool_call(content: &str, offered_tools: &[&str]) -> bool {
    let mut rest = content.trim();
    if rest.is_empty() {
        return false;
    }
    while !rest.is_empty() {
        let after = dsml_tool_call_block(rest)
            .or_else(|| tagged_tool_call_block(rest))
            .or_else(|| {
                named_tool_tags(offered_tools).find_map(|name| named_tool_call_block(rest, name))
            });
        let Some(after) = after else {
            return false;
        };
        rest = after.trim_start();
    }
    true
}

/// `<｜｜DSML｜｜ calls>…</｜｜DSML｜｜ calls>` with at least one `invoke`
/// at the start of `reply`; returns the text after it.
fn dsml_tool_call_block(reply: &str) -> Option<&str> {
    let opening = reply.strip_prefix('<').and_then(strip_dsml_marker)?;
    let (name, body) = opening.split_once('>')?;
    let name = name.trim();
    if !name.ends_with("calls") {
        return None;
    }
    // Match the name in place rather than scanning ahead for `>`, so a long
    // reply full of unmatched closing tags stays linear.
    let (body, after) = body.match_indices("</").find_map(|(start, _)| {
        let after = strip_dsml_marker(&body[start + 2..])?
            .trim_start()
            .strip_prefix(name)?
            .trim_start()
            .strip_prefix('>')?;
        Some((&body[..start], after))
    })?;
    body.match_indices('<')
        .any(|(start, _)| {
            strip_dsml_marker(&body[start + 1..])
                .is_some_and(|tag| tag.trim_start().starts_with("invoke"))
        })
        .then_some(after)
}

/// Strips `｜｜DSML｜｜` (full-width or ASCII bars, any number) from the start
/// of a tag.
fn strip_dsml_marker(tag: &str) -> Option<&str> {
    const BARS: [char; 2] = ['｜', '|'];
    let marked = tag.trim_start_matches(BARS);
    let rest = marked
        .strip_prefix("DSML")
        .filter(|_| marked.len() < tag.len())?;
    let name = rest.trim_start_matches(BARS);
    (name.len() < rest.len()).then_some(name)
}

/// `<tool_call><function=…>…</tool_call>` or `<tool_call>{"name": …}</tool_call>`
/// at the start of `reply`; returns the text after it.
fn tagged_tool_call_block(reply: &str) -> Option<&str> {
    let (call, after) = reply
        .strip_prefix("<tool_call>")?
        .split_once("</tool_call>")?;
    let call = call.trim_start();
    (call.starts_with("<function=") || call.starts_with('{')).then_some(after)
}

/// `<bash>…</bash>`, or the same with another offered tool's name, at the
/// start of `reply`; returns the text after it.
fn named_tool_call_block<'r>(reply: &'r str, name: &str) -> Option<&'r str> {
    let body = reply
        .strip_prefix('<')?
        .strip_prefix(name)?
        .strip_prefix('>')?;
    let (_, after) = body.split_once(&format!("</{name}>"))?;
    Some(after)
}

fn named_tool_tags<'a>(offered_tools: &'a [&'a str]) -> impl Iterator<Item = &'a str> {
    std::iter::once("bash").chain(offered_tools.iter().copied())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReplyStart {
    /// Too short to tell.
    Undecided,
    /// Opens like a tool call written as text; only the whole reply tells.
    Opened,
    /// Cannot be one.
    Answer,
}

fn reply_start(start: &str, offered_tools: &[&str]) -> ReplyStart {
    let start = start.trim_start();
    if start.is_empty() {
        return ReplyStart::Undecided;
    }
    let mut openings = ["<｜", "<|", "<tool_call>"]
        .into_iter()
        .map(str::to_owned)
        .chain(named_tool_tags(offered_tools).map(|name| format!("<{name}>")));
    let mut undecided = false;
    for opening in &mut openings {
        if start.starts_with(&opening) {
            return ReplyStart::Opened;
        }
        undecided |= opening.starts_with(start);
    }
    if undecided {
        ReplyStart::Undecided
    } else {
        ReplyStart::Answer
    }
}

/// Holds back the start of a reply while it may still be a tool call written
/// as text, so a reply that is retried never reaches the screen. Other
/// replies pass once they show they are not one.
struct ReplyStartHold<'a> {
    offered_tools: &'a [&'a str],
    held: String,
    start: ReplyStart,
}

impl<'a> ReplyStartHold<'a> {
    fn new(enabled: bool, offered_tools: &'a [&'a str]) -> Self {
        Self {
            offered_tools,
            held: String::new(),
            start: if enabled {
                ReplyStart::Undecided
            } else {
                ReplyStart::Answer
            },
        }
    }

    /// The text to show now, if any.
    fn push(&mut self, text: String) -> Option<String> {
        match self.start {
            ReplyStart::Answer => return Some(text),
            ReplyStart::Opened => {
                self.held.push_str(&text);
                return None;
            }
            ReplyStart::Undecided => self.held.push_str(&text),
        }
        self.start = reply_start(&self.held, self.offered_tools);
        (self.start == ReplyStart::Answer).then(|| std::mem::take(&mut self.held))
    }

    /// The text still held, once the reply is known to be shown.
    fn release(&mut self) -> Option<String> {
        self.start = ReplyStart::Answer;
        (!self.held.is_empty()).then(|| std::mem::take(&mut self.held))
    }
}

fn merge_usage(total: &mut Option<Usage>, usage: Option<Usage>) {
    let Some(usage) = usage else {
        return;
    };
    let total = total.get_or_insert_with(Usage::default);
    total.input_tokens = total.input_tokens.saturating_add(usage.input_tokens);
    total.output_tokens = total.output_tokens.saturating_add(usage.output_tokens);
    total.cache_tokens = total.cache_tokens.saturating_add(usage.cache_tokens);
}

#[derive(Debug, Serialize)]
struct StreamOptions {
    include_usage: bool,
}

#[derive(Debug)]
pub(crate) struct ApiMessage {
    pub(crate) role: String,
    pub(crate) content: Option<String>,
    pub(crate) images: Vec<ImageInput>,
    pub(crate) reasoning_content: Option<String>,
    tool_calls: Option<Vec<ApiToolCallRequest>>,
    pub(crate) tool_call_id: Option<String>,
}

impl ApiMessage {
    pub(crate) fn user(content: String) -> Self {
        Self {
            role: "user".to_string(),
            content: Some(content),
            images: Vec::new(),
            reasoning_content: None,
            tool_calls: None,
            tool_call_id: None,
        }
    }

    pub(crate) fn estimated_tokens(&self, counter: &impl crate::context::TokenCounter) -> usize {
        let mut tokens = 4 + self
            .content
            .as_deref()
            .map_or(0, |text| counter.count_text(text));
        tokens += self
            .images
            .iter()
            .map(crate::context::image_tokens)
            .sum::<usize>();
        tokens += self
            .reasoning_content
            .as_deref()
            .map_or(0, |text| counter.count_text(text));
        if let Some(calls) = &self.tool_calls {
            for call in calls {
                tokens += 8
                    + counter.count_text(&call.function.name)
                    + counter.count_text(&call.function.arguments);
            }
        }
        tokens
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ApiContentBlock {
    Text { text: String },
    ImageUrl { image_url: ApiImageUrl },
    File { file_id: String },
}

#[derive(Serialize)]
struct ApiImageUrl {
    url: String,
    detail: ImageDetail,
}

impl Serialize for ApiMessage {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("role", &self.role)?;
        if self.images.is_empty() {
            if let Some(content) = &self.content {
                map.serialize_entry("content", content)?;
            }
        } else {
            let mut blocks =
                Vec::with_capacity(self.images.len() + usize::from(self.content.is_some()));
            if let Some(content) = self.content.as_ref().filter(|content| !content.is_empty()) {
                blocks.push(ApiContentBlock::Text {
                    text: content.clone(),
                });
            }
            for image in &self.images {
                blocks.push(match &image.source {
                    ImageSource::Base64 { media_type, data } => ApiContentBlock::ImageUrl {
                        image_url: ApiImageUrl {
                            url: format!("data:{media_type};base64,{data}"),
                            detail: image.detail,
                        },
                    },
                    ImageSource::Url { url } => ApiContentBlock::ImageUrl {
                        image_url: ApiImageUrl {
                            url: url.clone(),
                            detail: image.detail,
                        },
                    },
                    ImageSource::File { file_id } => ApiContentBlock::File {
                        file_id: file_id.clone(),
                    },
                });
            }
            map.serialize_entry("content", &blocks)?;
        }
        if let Some(reasoning_content) = &self.reasoning_content {
            map.serialize_entry("reasoning_content", reasoning_content)?;
        }
        if let Some(tool_calls) = &self.tool_calls {
            map.serialize_entry("tool_calls", tool_calls)?;
        }
        if let Some(tool_call_id) = &self.tool_call_id {
            map.serialize_entry("tool_call_id", tool_call_id)?;
        }
        map.end()
    }
}

#[derive(Debug, Serialize)]
struct ApiToolCallRequest {
    id: String,
    #[serde(rename = "type")]
    call_type: String,
    function: ApiFunctionRequest,
}

#[derive(Debug, Serialize)]
struct ApiFunctionRequest {
    name: String,
    arguments: String,
}

#[derive(Debug, Deserialize)]
struct ChatResponse {
    choices: Vec<Choice>,
    usage: Option<ApiUsage>,
}

#[derive(Debug, Deserialize)]
struct Choice {
    message: AssistantMessage,
    finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct AssistantMessage {
    content: Option<String>,
    reasoning_content: Option<String>,
    tool_calls: Option<Vec<ApiToolCallResponse>>,
}

#[derive(Debug, Deserialize)]
struct ApiToolCallResponse {
    id: String,
    function: ApiFunctionResponse,
}

#[derive(Debug, Deserialize)]
struct ApiFunctionResponse {
    name: String,
    arguments: String,
}

#[derive(Debug, Deserialize)]
pub struct ApiUsage {
    prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    total_tokens: Option<u64>,
    prompt_cache_hit_tokens: Option<u64>,
    prompt_cache_miss_tokens: Option<u64>,
    prompt_tokens_details: Option<crate::streaming::PromptTokensDetails>,
}

impl From<ApiUsage> for Usage {
    fn from(usage: ApiUsage) -> Self {
        let input_tokens = usage.prompt_tokens.unwrap_or_else(|| {
            usage.prompt_cache_hit_tokens.unwrap_or(0) + usage.prompt_cache_miss_tokens.unwrap_or(0)
        });
        let output_tokens = usage.completion_tokens.unwrap_or_else(|| {
            usage
                .total_tokens
                .unwrap_or(input_tokens)
                .saturating_sub(input_tokens)
        });
        Self {
            input_tokens,
            output_tokens,
            cache_tokens: crate::streaming::prompt_cache_hit_tokens(
                usage.prompt_cache_hit_tokens,
                usage.prompt_tokens_details.as_ref(),
            ),
        }
    }
}

pub fn call(conversation: &Conversation, config: &ProviderConfig) -> ProviderResponse {
    match request_chat(conversation, config) {
        Ok(response) => response,
        Err(error) => {
            let (error, usage) = error.into_provider_error();
            ProviderResponse {
                steps: vec![ProviderStep::Error(error)],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage,
            }
        }
    }
}

pub async fn call_streaming_async(
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: &CancelToken,
    on_step: impl FnMut(&ProviderStep),
) -> ProviderResponse {
    call_streaming_async_with_retry_budget(
        conversation,
        config,
        cancel,
        &RetryBudget::default(),
        on_step,
    )
    .await
}

pub async fn call_streaming_async_with_retry_budget(
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: &CancelToken,
    budget: &RetryBudget,
    mut on_step: impl FnMut(&ProviderStep),
) -> ProviderResponse {
    match request_chat_streaming_with_budget(
        StreamingRequest::Turn(conversation),
        config,
        cancel,
        &mut on_step,
        budget,
    )
    .await
    {
        Ok(response) => response,
        Err(error) => {
            let (error, usage) = error.into_provider_error();
            let step = ProviderStep::Error(error);
            on_step(&step);
            ProviderResponse {
                steps: vec![step],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage,
            }
        }
    }
}

/// Runs a bounded, tool-free completion through the same streaming transport
/// and parser as a normal turn. The bounded request disables thinking and the
/// retry loop that can otherwise extend a concise finalization request.
pub async fn call_streaming_async_bounded(
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: &CancelToken,
    max_tokens: u32,
    timeout: Duration,
    on_step: impl FnMut(&ProviderStep),
) -> ProviderResponse {
    // The outer timeout owns this facade's partial-report fallback. Only a
    // caller-supplied operation budget also bounds the transport deadline.
    // One logical response may follow redirects; the transport does not retry it.
    let budget = RetryBudget::new(5, timeout, None);
    call_streaming_async_bounded_with_retry_budget(
        conversation,
        config,
        cancel,
        max_tokens,
        timeout,
        &budget,
        on_step,
    )
    .await
}

pub async fn call_streaming_async_bounded_with_retry_budget(
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: &CancelToken,
    max_tokens: u32,
    timeout: Duration,
    retry_budget: &RetryBudget,
    mut on_step: impl FnMut(&ProviderStep),
) -> ProviderResponse {
    let request = request_chat_streaming_with_budget(
        StreamingRequest::Auxiliary {
            conversation,
            max_tokens: max_tokens.clamp(1, 2_048),
            accept_truncated_partial: true,
        },
        config,
        cancel,
        &mut on_step,
        retry_budget,
    );
    match tokio::time::timeout(timeout.max(Duration::from_millis(1)), request).await {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            let (error, usage) = error.into_provider_error();
            let step = ProviderStep::Error(error);
            on_step(&step);
            ProviderResponse {
                steps: vec![step],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage,
            }
        }
        Err(_) => {
            let content = format!(
                "Status: partial\nResult: the read-only investigation reached its {timeout:?} final-report deadline after evidence collection. Use the completed tool evidence already attached to this task; unresolved claims remain open."
            );
            let step = ProviderStep::MessageDelta(content.clone());
            on_step(&step);
            ProviderResponse {
                steps: vec![step],
                assistant_content: Some(content),
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            }
        }
    }
}

#[cfg(test)]
async fn request_chat_streaming(
    conversation: &Conversation,
    config: &ProviderConfig,
    cancel: &CancelToken,
    on_step: &mut impl FnMut(&ProviderStep),
) -> Result<ProviderResponse, DeepSeekRequestError> {
    request_chat_streaming_with_budget(
        StreamingRequest::Turn(conversation),
        config,
        cancel,
        on_step,
        &RetryBudget::default(),
    )
    .await
}

/// The `max_tokens` a chat request reserves for its reply: the runtime's
/// per-request budget, or the reasoning-effort default.
fn chat_max_tokens(config: &ProviderConfig) -> u32 {
    config.max_output_tokens.unwrap_or_else(|| {
        let window = deepanvil_core::model::max_context_tokens(config.model.as_deref());
        u32::try_from(crate::context::default_reply_budget(
            config.reasoning_effort,
            window,
        ))
        .unwrap_or(u32::MAX)
    })
}

/// Runs a bounded auxiliary completion through the production serializer, SSE
/// parser and cancellation path, with one HTTP attempt and thinking disabled.
pub fn call_summary(
    conversation: &Conversation,
    config: &ProviderConfig,
    max_tokens: u32,
    cancel: Option<&CancelToken>,
) -> ProviderResponse {
    call_summary_request(
        StreamingRequest::Auxiliary {
            conversation,
            max_tokens: max_tokens.clamp(1, 2_048),
            accept_truncated_partial: false,
        },
        config,
        cancel,
    )
}

pub(crate) fn call_replay_summary(
    messages: Vec<Box<RawValue>>,
    tools: Vec<Value>,
    config: &ProviderConfig,
    max_tokens: u32,
    cancel: Option<&CancelToken>,
) -> ProviderResponse {
    call_summary_request(
        StreamingRequest::Replay {
            messages,
            tools,
            max_tokens,
        },
        config,
        cancel,
    )
}

fn call_summary_request(
    request: StreamingRequest<'_>,
    config: &ProviderConfig,
    cancel: Option<&CancelToken>,
) -> ProviderResponse {
    let default_cancel = CancelToken::new();
    let cancel = cancel.unwrap_or(&default_cancel);
    let result = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|error| DeepSeekRequestError::new(error.to_string()))?;
                runtime.block_on(request_chat_streaming_with_budget(
                    request,
                    config,
                    cancel,
                    &mut |_| {},
                    &RetryBudget::new(
                        5,
                        Duration::from_secs(120),
                        Some(std::time::Instant::now() + Duration::from_secs(120)),
                    ),
                ))
            })
            .join()
    });
    match result.unwrap_or_else(|_| Err(DeepSeekRequestError::new("summary worker panicked"))) {
        Ok(response) => response,
        Err(error) => {
            let (error, usage) = error.into_provider_error();
            ProviderResponse {
                steps: vec![ProviderStep::Error(error)],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![],
                usage,
            }
        }
    }
}

enum StreamingRequest<'a> {
    Turn(&'a Conversation),
    Auxiliary {
        conversation: &'a Conversation,
        max_tokens: u32,
        accept_truncated_partial: bool,
    },
    Replay {
        messages: Vec<Box<RawValue>>,
        tools: Vec<Value>,
        max_tokens: u32,
    },
}

async fn request_chat_streaming_with_budget(
    request: StreamingRequest<'_>,
    config: &ProviderConfig,
    cancel: &CancelToken,
    on_step: &mut impl FnMut(&ProviderStep),
    retry_budget: &RetryBudget,
) -> Result<ProviderResponse, DeepSeekRequestError> {
    let api_key = config
        .api_key
        .as_deref()
        .ok_or_else(missing_api_key_message)?;
    let base_url = config.base_url.as_deref().unwrap_or(DEFAULT_BASE_URL);
    let model = replay_prefix::model(config);
    let url = format!("{}/chat/completions", base_url.trim_end_matches('/'));
    let streaming_client = crate::http_client::streaming_client()?;

    let ordinary = match &request {
        StreamingRequest::Turn(conversation) => Some(*conversation),
        _ => None,
    };
    let interactive = ordinary.is_some();
    let definitions = config.tools_override.as_deref().unwrap_or_default();
    let mut strict_applied = ordinary
        .is_some_and(|conversation| conversation.fork_prefix.is_none())
        && deepseek_strict_tools_schema_for_endpoint(definitions, base_url).is_some();
    let accept_truncated_partial = matches!(
        request,
        StreamingRequest::Auxiliary {
            accept_truncated_partial: true,
            ..
        }
    );
    let auxiliary = matches!(request, StreamingRequest::Auxiliary { .. });
    let (messages, tools, max_tokens) = match request {
        StreamingRequest::Turn(conversation) => (
            chat_messages(conversation).map_err(|error| error.to_string())?,
            deepseek_conversation_tools(conversation, config),
            chat_max_tokens(config),
        ),
        StreamingRequest::Auxiliary {
            conversation,
            max_tokens,
            accept_truncated_partial,
        } => (
            if accept_truncated_partial {
                chat_messages(conversation).map_err(|error| error.to_string())?
            } else {
                ChatMessages::Conversation(conversation_to_api_messages(conversation))
            },
            Vec::new(),
            max_tokens,
        ),
        StreamingRequest::Replay {
            messages,
            tools,
            max_tokens,
        } => (ChatMessages::Replay(messages), tools, max_tokens),
    };

    let mut request = ChatRequest {
        model,
        messages,
        thinking: if auxiliary {
            ThinkingConfig {
                thinking_type: "disabled",
            }
        } else {
            ThinkingConfig::default()
        },
        stream: true,
        stream_options: Some(StreamOptions {
            include_usage: true,
        }),
        tools: Some(tools),
        max_tokens: Some(max_tokens),
        reasoning_effort: (!auxiliary).then_some(config.reasoning_effort),
    };

    let offered_tools = request
        .tools
        .iter()
        .flatten()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let offered_tools = offered_tools.iter().map(String::as_str).collect::<Vec<_>>();
    // Without tools there is no real call to ask for.
    let detect_text_tool_calls = interactive && !offered_tools.is_empty();

    let mut empty_response_retries = 0;
    let mut text_tool_call_retries = 0;
    let mut recovery_edit = None;
    let mut stream_integrity_retries = 0;
    let mut suppress_retry_reasoning = false;
    let mut accumulated_usage = None;
    let mut recovery: Option<DeepSeekRequestError> = None;
    loop {
        let pending_recovery = recovery.take();
        let sends_before = retry_budget.attempts();
        let response_result = if !interactive {
            crate::http_client::execute_streaming_once_with_budget(
                streaming_client
                    .post(&url)
                    .bearer_auth(api_key)
                    .json(&request),
                cancel,
                retry_budget,
            )
            .await
        } else {
            crate::http_client::execute_streaming_with_retry_details(
                &streaming_client,
                |client| client.post(&url).bearer_auth(api_key).json(&request),
                cancel,
                retry_budget,
                pending_recovery
                    .clone()
                    .map(|error| error.into_provider_error().0),
                crate::http_client::response_header_timeout(),
                |retry| on_step(&ProviderStep::Retry(retry)),
            )
            .await
        };
        let response = match response_result {
            Ok(response) => response,
            // Strict mode is Beta; if the server rejects the strict schema, retry
            // once with the plain tool list rather than failing the whole turn.
            Err(error)
                if strict_applied
                    && retry_budget.can_retry()
                    && !cancel.is_cancelled()
                    && is_strict_schema_rejection(&error) =>
            {
                strict_applied = false;
                request.tools = Some(deepseek_plain_request_tools(config));
                recovery = Some(DeepSeekRequestError::from_request(error, accumulated_usage));
                continue;
            }
            Err(error) => {
                if !cancel.is_cancelled()
                    && retry_budget.attempts() == sends_before
                    && let Some(recovery) = pending_recovery
                {
                    return Err(recovery);
                }
                return Err(DeepSeekRequestError::from_request(error, accumulated_usage));
            }
        };

        let mut steps = Vec::new();
        let mut emitted_step = false;
        let mut emitted_reasoning = false;
        let mut reply_start = ReplyStartHold::new(detect_text_tool_calls, &offered_tools);

        let stream_result = match crate::streaming::parse_sse_response_with_partial(
            response,
            cancel,
            crate::http_client::streaming_idle_read_timeout(),
            |delta| {
                let step = match provider_step_from_stream_event(delta) {
                    ProviderStep::MessageDelta(text) => match reply_start.push(text) {
                        Some(text) => ProviderStep::MessageDelta(text),
                        None => return,
                    },
                    step => step,
                };
                let is_reasoning_delta = matches!(&step, ProviderStep::ReasoningDelta(_));
                if is_reasoning_delta {
                    emitted_reasoning = true;
                }
                if !(suppress_retry_reasoning && is_reasoning_delta) {
                    emitted_step = true;
                    on_step(&step);
                }
                if stream_step_belongs_in_response_steps(&step) {
                    steps.push(step);
                }
            },
        )
        .await
        {
            Ok(result) => result,
            Err(error)
                if !emitted_step
                    && interactive
                    && stream_integrity_retries < STREAM_INTEGRITY_RETRIES
                    && retry_budget.can_retry()
                    && !cancel.is_cancelled()
                    && crate::streaming::is_stream_integrity_error(&error.message) =>
            {
                merge_usage(&mut accumulated_usage, error.usage);
                recovery = Some(DeepSeekRequestError::with_usage(
                    error.message,
                    accumulated_usage,
                ));
                stream_integrity_retries += 1;
                continue;
            }
            Err(error) => {
                // The request fails, so nothing is retried here: show what
                // was held, as it would have streamed, unless the request was
                // cancelled or the text is a tool call written as text.
                if !cancel.is_cancelled()
                    && let Some(text) = reply_start.release()
                    && !is_text_tool_call(&text, &offered_tools)
                {
                    on_step(&ProviderStep::MessageDelta(text));
                }
                merge_usage(&mut accumulated_usage, error.usage);
                return Err(DeepSeekRequestError::with_usage(
                    error.message,
                    accumulated_usage,
                ));
            }
        };

        merge_usage(&mut accumulated_usage, stream_result.usage);

        let text_tool_call = detect_text_tool_calls
            && stream_result.tool_calls.is_empty()
            && is_text_tool_call(&stream_result.content, &offered_tools);
        if !text_tool_call && let Some(text) = reply_start.release() {
            let step = ProviderStep::MessageDelta(text);
            on_step(&step);
            steps.push(step);
        }

        let bounded_summary_truncated =
            accept_truncated_partial && stream_result.finish_reason.as_deref() == Some("length");
        match stream_result.finish_reason.as_deref() {
            Some("length") if !bounded_summary_truncated => {
                return Err(DeepSeekRequestError::at_output_limit(
                    Some(stream_result.content),
                    Some(stream_result.reasoning),
                    accumulated_usage,
                ));
            }
            Some("content_filter") => {
                return Err(DeepSeekRequestError::with_usage(
                    "Response blocked by content filter",
                    accumulated_usage,
                ));
            }
            _ => {}
        }

        let mut raw_calls_for_history = Vec::new();
        for tc in &stream_result.tool_calls {
            raw_calls_for_history.push(RawToolCall {
                id: tc.id.clone(),
                function_name: tc.function_name.clone(),
                arguments: tc.arguments.clone(),
            });

            let tc_response = ApiToolCallResponse {
                id: tc.id.clone(),
                function: ApiFunctionResponse {
                    name: tc.function_name.clone(),
                    arguments: tc.arguments.clone(),
                },
            };
            steps.push(ProviderStep::ToolCall(parse_tool_call(&tc_response)));
        }

        let assistant_reasoning = if stream_result.reasoning.is_empty() {
            None
        } else {
            if !raw_calls_for_history.is_empty() {
                let tool_call_ids: Vec<String> = raw_calls_for_history
                    .iter()
                    .map(|tc| tc.id.clone())
                    .collect();
                let replay = ProviderStep::ReplayState(ProviderReplayState {
                    provider: "deepseek",
                    reasoning_content: stream_result.reasoning.clone(),
                    tool_call_ids,
                });
                // The runtime reports only streamed steps as events, so the
                // replay state streams too, before the response completes.
                on_step(&replay);
                steps.push(replay);
            }
            Some(stream_result.reasoning)
        };

        let mut assistant_content = if stream_result.content.is_empty() {
            None
        } else {
            Some(stream_result.content)
        };
        if bounded_summary_truncated && let Some(content) = assistant_content.as_mut() {
            content.push_str("\n\n[Partial report: runtime output limit reached.]");
        }

        if !assistant_message_has_payload(assistant_content.as_deref(), &raw_calls_for_history)
            && !steps
                .iter()
                .any(|step| matches!(step, ProviderStep::Error(_)))
        {
            if interactive
                && empty_response_retries < EMPTY_RESPONSE_RETRIES
                && retry_budget.can_retry()
                && !cancel.is_cancelled()
            {
                empty_response_retries += 1;
                suppress_retry_reasoning |= emitted_reasoning;
                add_recovery_instruction(
                    &mut request,
                    EMPTY_RESPONSE_RECOVERY_PROMPT,
                    &mut recovery_edit,
                );
                recovery = Some(DeepSeekRequestError::with_usage(
                    EMPTY_RESPONSE_ERROR,
                    accumulated_usage,
                ));
                continue;
            }
            return Err(DeepSeekRequestError::with_usage(
                EMPTY_RESPONSE_ERROR,
                accumulated_usage,
            ));
        }

        if text_tool_call {
            if text_tool_call_retries < TEXT_TOOL_CALL_RETRIES
                && retry_budget.can_retry()
                && !cancel.is_cancelled()
            {
                text_tool_call_retries += 1;
                suppress_retry_reasoning |= emitted_reasoning;
                add_recovery_instruction(
                    &mut request,
                    TEXT_TOOL_CALL_RECOVERY_PROMPT,
                    &mut recovery_edit,
                );
                recovery = Some(DeepSeekRequestError::with_usage(
                    TEXT_TOOL_CALL_ERROR,
                    accumulated_usage,
                ));
                continue;
            }
            return Err(DeepSeekRequestError::with_usage(
                TEXT_TOOL_CALL_ERROR,
                accumulated_usage,
            ));
        }

        if accumulated_usage != stream_result.usage {
            on_step(&ProviderStep::AttemptUsage(stream_result.usage));
        }
        if let Some(conversation) = ordinary {
            record_replay_source(conversation, config, &request, recovery_edit);
        }
        return Ok(ProviderResponse {
            steps,
            assistant_content,
            assistant_reasoning,
            tool_calls: raw_calls_for_history,
            usage: accumulated_usage,
        });
    }
}

fn record_replay_source(
    conversation: &Conversation,
    config: &ProviderConfig,
    request: &ChatRequest,
    recovery_edit: Option<usize>,
) {
    let messages = match &request.messages {
        ChatMessages::Conversation(messages) => Some(messages),
        ChatMessages::Fork(messages) => Some(&messages.child),
        ChatMessages::Replay(_) => None,
    };
    if let Some(messages) = messages {
        replay_prefix::record(
            conversation,
            config,
            &request.model,
            messages,
            recovery_edit,
            request.tools.as_deref().unwrap_or_default(),
        );
    }
}

fn provider_step_from_stream_event(delta: crate::streaming::StreamEvent<'_>) -> ProviderStep {
    use crate::streaming::StreamEvent;
    match delta {
        StreamEvent::Reasoning(text) => ProviderStep::ReasoningDelta(text.to_string()),
        StreamEvent::Content(text) => ProviderStep::MessageDelta(text.to_string()),
        StreamEvent::ToolCallProgress(progress) => ProviderStep::ToolCallProgress(progress),
    }
}

fn stream_step_belongs_in_response_steps(step: &ProviderStep) -> bool {
    !matches!(step, ProviderStep::ToolCallProgress(_))
}

fn missing_api_key_message() -> String {
    let path = deepanvil_core::config::file::auth_path()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|| "~/.deepanvil/auth.json".to_owned());
    format!("An API key is required (set DEEPANVIL_API_KEY or DEEPSEEK_API_KEY, or add it to {path})")
}

fn request_chat(
    conversation: &Conversation,
    config: &ProviderConfig,
) -> Result<ProviderResponse, DeepSeekRequestError> {
    let api_key = config
        .api_key
        .as_deref()
        .ok_or_else(missing_api_key_message)?;
    let base_url = config.base_url.as_deref().unwrap_or(DEFAULT_BASE_URL);
    let model = replay_prefix::model(config);
    let url = format!("{}/chat/completions", base_url.trim_end_matches('/'));

    let messages = chat_messages(conversation).map_err(|error| error.to_string())?;
    let definitions = config.tools_override.as_deref().unwrap_or(&[]);
    let tools = cap_tools_for_deepseek(deepseek_tools_schema(definitions));
    let mut strict_applied = conversation.fork_prefix.is_none()
        && deepseek_strict_tools_schema_for_endpoint(definitions, base_url).is_some();
    let primary_tools = deepseek_conversation_tools(conversation, config);

    let mut request = ChatRequest {
        model,
        messages,
        thinking: ThinkingConfig::default(),
        stream: false,
        stream_options: None,
        tools: Some(primary_tools),
        max_tokens: Some(chat_max_tokens(config)),
        reasoning_effort: Some(config.reasoning_effort),
    };

    let retry_budget = RetryBudget::default();
    let cancel = CancelToken::new();
    let mut accumulated_usage = None;
    let mut recovery_edit = None;
    for empty_attempt in 0..=EMPTY_RESPONSE_RETRIES {
        let response = match crate::http_client::execute_with_retry_details(
            |client| client.post(&url).bearer_auth(api_key).json(&request),
            &retry_budget,
            &cancel,
        ) {
            Ok(response) => response,
            // Strict mode is Beta; if the server rejects the strict schema, retry
            // once with the plain tool list rather than failing the whole turn.
            Err(error)
                if strict_applied
                    && retry_budget.can_retry()
                    && is_strict_schema_rejection(&error) =>
            {
                strict_applied = false;
                request.tools = Some(tools.clone());
                crate::http_client::execute_with_retry_details(
                    |client| client.post(&url).bearer_auth(api_key).json(&request),
                    &retry_budget,
                    &cancel,
                )
                .map_err(|error| DeepSeekRequestError::from_request(error, accumulated_usage))?
            }
            Err(error) => {
                return Err(DeepSeekRequestError::from_request(error, accumulated_usage));
            }
        };
        let response = response.json::<ChatResponse>().map_err(|error| {
            DeepSeekRequestError::with_usage(
                format!("invalid response: {error}"),
                accumulated_usage,
            )
        })?;

        let usage = response.usage.map(Usage::from);
        merge_usage(&mut accumulated_usage, usage);
        let Some(choice) = response.choices.into_iter().next() else {
            if empty_attempt < EMPTY_RESPONSE_RETRIES && retry_budget.can_retry() {
                add_recovery_instruction(
                    &mut request,
                    EMPTY_RESPONSE_RECOVERY_PROMPT,
                    &mut recovery_edit,
                );
                continue;
            }
            return Err(DeepSeekRequestError::with_usage(
                "response did not contain choices",
                accumulated_usage,
            ));
        };

        let message = choice.message;
        let finish_reason = choice.finish_reason.unwrap_or_default();

        let mut steps = Vec::new();

        match finish_reason.as_str() {
            "length" => {
                return Err(DeepSeekRequestError::at_output_limit(
                    message.content,
                    message.reasoning_content,
                    accumulated_usage,
                ));
            }
            "content_filter" => {
                return Err(DeepSeekRequestError::with_usage(
                    "Response blocked by content filter",
                    accumulated_usage,
                ));
            }
            "stop" | "tool_calls" | "" => {}
            other => {
                steps.push(ProviderStep::Error(ProviderError::other(format!(
                    "Unexpected finish_reason: {other}"
                ))));
            }
        }

        let assistant_reasoning = message
            .reasoning_content
            .filter(|text| !text.trim().is_empty());
        let assistant_content = message.content.filter(|text| !text.is_empty());

        if let Some(ref reasoning) = assistant_reasoning {
            steps.push(ProviderStep::ReasoningDelta(reasoning.clone()));
        }

        let raw_tool_calls = message.tool_calls.unwrap_or_default();
        let mut raw_calls_for_history = Vec::new();

        if !raw_tool_calls.is_empty() {
            let tool_call_ids: Vec<String> =
                raw_tool_calls.iter().map(|tc| tc.id.clone()).collect();

            if let Some(ref reasoning) = assistant_reasoning {
                steps.push(ProviderStep::ReplayState(ProviderReplayState {
                    provider: "deepseek",
                    reasoning_content: reasoning.clone(),
                    tool_call_ids,
                }));
            }

            for tc in &raw_tool_calls {
                raw_calls_for_history.push(RawToolCall {
                    id: tc.id.clone(),
                    function_name: tc.function.name.clone(),
                    arguments: tc.function.arguments.clone(),
                });

                steps.push(ProviderStep::ToolCall(parse_tool_call(tc)));
            }
        }

        if let Some(ref content) = assistant_content {
            steps.push(ProviderStep::MessageDelta(content.clone()));
        }

        if !assistant_message_has_payload(assistant_content.as_deref(), &raw_calls_for_history)
            && !steps
                .iter()
                .any(|step| matches!(step, ProviderStep::Error(_)))
        {
            if empty_attempt < EMPTY_RESPONSE_RETRIES && retry_budget.can_retry() {
                add_recovery_instruction(
                    &mut request,
                    EMPTY_RESPONSE_RECOVERY_PROMPT,
                    &mut recovery_edit,
                );
                continue;
            }
            return Err(DeepSeekRequestError::with_usage(
                EMPTY_RESPONSE_ERROR,
                accumulated_usage,
            ));
        }

        if !steps
            .iter()
            .any(|step| matches!(step, ProviderStep::Error(_)))
        {
            record_replay_source(conversation, config, &request, recovery_edit);
        }
        return Ok(ProviderResponse {
            steps,
            assistant_content,
            assistant_reasoning,
            tool_calls: raw_calls_for_history,
            usage: accumulated_usage,
        });
    }

    Err(DeepSeekRequestError::with_usage(
        EMPTY_RESPONSE_ERROR,
        accumulated_usage,
    ))
}

fn length_finish_reason_error() -> String {
    "Response truncated: model hit max_tokens limit (finish_reason=length); ask the model to continue in smaller chunks"
        .to_string()
}

fn parse_tool_call(tc: &ApiToolCallResponse) -> ToolRequest {
    let schema_name = tc.function.name.as_str();

    ToolRequest {
        id: tc.id.clone(),
        name: ToolName::from_str(schema_name)
            .unwrap_or_else(|| ToolName::External(schema_name.to_string())),
        action: deepanvil_core::approval_types::ActionKind::Read,
        target: None,
        raw_arguments: Some(tc.function.arguments.clone()),
    }
}

/// Returns the tool list in the primary preflight request. The beta strict
/// payload may fall back to the plain list after a server-side HTTP 400.
pub(crate) fn deepseek_primary_request_tools(config: &ProviderConfig) -> Vec<Value> {
    let definitions = config.tools_override.as_deref().unwrap_or(&[]);
    let base_url = config.base_url.as_deref().unwrap_or(DEFAULT_BASE_URL);
    deepseek_strict_tools_schema_for_endpoint(definitions, base_url)
        .map(cap_tools_for_deepseek)
        .unwrap_or_else(|| deepseek_plain_request_tools(config))
}

pub(crate) fn deepseek_conversation_tools(
    conversation: &Conversation,
    config: &ProviderConfig,
) -> Vec<Value> {
    let Some(prefix) = &conversation.fork_prefix else {
        return deepseek_primary_request_tools(config);
    };
    if config.tools_override.as_ref().is_some_and(Vec::is_empty) {
        return Vec::new();
    }
    let mut tools = prefix.tools.clone();
    let Some(registry) = &config.mcp_registry else {
        return tools;
    };
    let on_demand: HashSet<_> = registry
        .on_demand_loaders()
        .into_iter()
        .map(|(server, _)| server)
        .collect();
    if on_demand.is_empty() {
        return tools;
    }
    let captured: HashSet<_> = tools
        .iter()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect();
    let added: Vec<_> = config
        .tools_override
        .iter()
        .flatten()
        .filter(|definition| {
            !captured.contains(definition.name.as_str())
                && deepanvil_core::mcp_types::mcp_tool_server(&definition.name)
                    .is_some_and(|server| on_demand.contains(server))
                && registry.resolve_agent_tool(&definition.name).is_some()
        })
        .cloned()
        .collect();
    if !added.is_empty() {
        let added = cap_tools_for_deepseek(deepseek_tools_schema(&added));
        limit_tools_by_name(&mut tools, DEEPSEEK_MAX_TOOLS - added.len(), |tool| {
            tool["function"]["name"].as_str().unwrap_or_default()
        });
        tools.extend(added);
    }
    tools
}

pub(crate) fn deepseek_plain_request_tools(config: &ProviderConfig) -> Vec<Value> {
    cap_tools_for_deepseek(deepseek_tools_schema(
        config.tools_override.as_deref().unwrap_or_default(),
    ))
}

fn cap_tools_for_deepseek(mut tools: Vec<Value>) -> Vec<Value> {
    let removed = limit_tools_by_name(&mut tools, DEEPSEEK_MAX_TOOLS, |tool| {
        tool["function"]["name"].as_str().unwrap_or_default()
    });
    if !removed.is_empty() {
        tracing::warn!(
            left_out = removed.len(),
            "DeepSeek supports at most {DEEPSEEK_MAX_TOOLS} tools; some tools were left out"
        );
    }
    tools
}

/// The reasoning an assistant message is sent back with.
///
/// DeepSeek refuses a thinking-mode request unless every assistant message
/// after the last user message carries `reasoning_content`; an empty one is
/// accepted. `in_unfinished_turn` says the message is one of those, or was when
/// the request after it was made: it called tools, or the turn went on after it
/// without a new user message. Such a message keeps the field in every later
/// request too, so the request prefix it sits in never changes.
fn replayable_reasoning_content(
    reasoning_content: &Option<String>,
    in_unfinished_turn: bool,
) -> Option<String> {
    if !in_unfinished_turn {
        return None;
    }
    Some(
        reasoning_content
            .as_deref()
            .map(str::trim)
            .filter(|text| *text != "(reasoning omitted)")
            .unwrap_or_default()
            .to_string(),
    )
}

/// For each message, whether the turn went on after it without a new user
/// message: something follows it, and the next user or assistant message is
/// not a user one.
fn turn_went_on_after(messages: &[Message]) -> Vec<bool> {
    let mut went_on = vec![false; messages.len()];
    let mut next_is_user = false;
    for (index, message) in messages.iter().enumerate().rev() {
        went_on[index] = !next_is_user && index + 1 < messages.len();
        match message {
            Message::User { .. } => next_is_user = true,
            Message::Assistant { .. } => next_is_user = false,
            Message::System { .. } | Message::Tool { .. } => {}
        }
    }
    went_on
}

pub(crate) fn conversation_to_api_messages(conversation: &Conversation) -> Vec<ApiMessage> {
    serialize_conversation_messages(conversation, None)
}

/// `cut` is a unit boundary in the normalized compaction conversation.
#[cfg(test)]
pub(crate) fn conversation_prefix_to_api_messages(
    conversation: &Conversation,
    cut: usize,
) -> Vec<ApiMessage> {
    serialize_conversation_messages(conversation, Some(cut))
}

fn serialize_conversation_messages(
    conversation: &Conversation,
    cut: Option<usize>,
) -> Vec<ApiMessage> {
    let mut messages: Vec<ApiMessage> = Vec::new();
    let needs_normalization = conversation.messages.iter().any(|message| {
        matches!(message, Message::Tool { .. })
            || matches!(
                message,
                Message::Assistant {
                    content,
                    tool_calls,
                    ..
                } if !assistant_message_has_payload(content.as_deref(), tool_calls)
            )
            || matches!(
