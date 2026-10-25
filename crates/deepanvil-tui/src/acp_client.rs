//! Hosted renderer backend using the standard ACP SDK, never a local runtime host.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use agent_client_protocol::schema::v1::{
    CancelNotification, ClientCapabilities, ContentBlock, ImageContent, PermissionOption,
    PermissionOptionKind, PromptRequest, PromptResponse, RequestPermissionOutcome,
    RequestPermissionRequest, RequestPermissionResponse, SelectedPermissionOutcome,
    SessionConfigKind, SessionConfigOption, SessionId, SessionNotification, SessionUpdate,
    SetSessionConfigOptionRequest, StopReason, ToolCallContent, ToolCallStatus,
    ToolCallUpdateFields,
};
use base64::Engine as _;
use crossbeam_channel::{Receiver, Sender};
use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::cancel::OperationIdAllocator;
use deepanvil_core::config::ReasoningEffort;
use deepanvil_core::conversation::{ImageDetail, ImageInput, ImageSource};
use deepanvil_core::plan_types::{PlanItem, PlanStatus};
use deepanvil_runtime::acp::{
    PROJECTION_META,
    client::{AgentHandle, ClientHandler, Connection, readiness_warnings},
    legacy_model::SetSessionModelRequest,
};
use deepanvil_runtime::mentions::MentionBindings;
use deepanvil_runtime::runtime_permission::RuntimePermissionRequestKind;

use crate::action_dispatcher::InteractionResponseAck;
use crate::clipboard_image::{
    MAX_COMPOSER_IMAGE_BYTES, MAX_COMPOSER_IMAGE_COUNT, MAX_COMPOSER_IMAGE_PIXELS,
};
use crate::composer_images::{ComposerImageAttachment, ComposerImageState};
use crate::protocol::{
    AcpMetricsSnapshot, TuiEvent, TuiInteractionKey, TuiInteractionKind, TuiInteractionResponse,
    TuiPermissionDecision, UserAction,
};
use crate::transcript_state::ChatMessage;

const POLL_INTERVAL: Duration = Duration::from_millis(40);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RECONNECT_ATTEMPTS: u32 = 5;
const MAX_PENDING_PERMISSIONS: usize = 128;

#[derive(Clone)]
pub(crate) struct AttachOptions {
    pub socket: PathBuf,
    pub session: String,
}

#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectionMeta {
    version: u32,
    item_id: Option<String>,
    offset: Option<u64>,
    phase: Option<String>,
    active: Option<bool>,
    stop_reason: Option<StopReason>,
    error: Option<TerminalError>,
    terminal: Option<deepanvil_runtime::surface::OperationTerminal>,
    usage: Option<deepanvil_runtime::surface::UsageTotals>,
}

/// Why a turn failed, as projection metadata carries it.
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum TerminalError {
    Standard(agent_client_protocol::Error),
    /// What daemons up to v0.5.8 sent.
    Text(String),
}

impl std::fmt::Display for TerminalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Standard(error) => error.fmt(f),
            Self::Text(text) => f.write_str(text),
        }
    }
}

#[derive(Clone, Default, PartialEq)]
struct Settings {
    model: Option<String>,
    effort: Option<ReasoningEffort>,
    mode: Option<ApprovalMode>,
}

impl Settings {
    fn update(&mut self, options: Vec<SessionConfigOption>) {
        for option in options {
            let SessionConfigKind::Select(select) = option.kind else {
                continue;
            };
            let value = select.current_value.to_string();
            match option.id.to_string().as_str() {
                "model" => self.model = Some(value),
                "reasoning" => {
                    self.effort = match value.as_str() {
                        "low" => Some(ReasoningEffort::Low),
                        "high" => Some(ReasoningEffort::High),
                        "max" => Some(ReasoningEffort::Max),
                        _ => None,
                    };
                }
                "mode" => self.mode = approval_mode(&value),
                _ => {}
            }
        }
    }

    fn event(&self) -> Option<TuiEvent> {
        Some(TuiEvent::SettingsUpdated {
            model: self.model.clone()?,
            reasoning_effort: self.effort?,
            approval_mode: self.mode?,
        })
    }
}

fn approval_mode(value: &str) -> Option<ApprovalMode> {
    match value {
        "plan" => Some(ApprovalMode::Plan),
        "suggest" => Some(ApprovalMode::Suggest),
        "auto-edit" => Some(ApprovalMode::AutoEdit),
        "full-auto" => Some(ApprovalMode::FullAuto),
        _ => None,
    }
}

#[derive(Default)]
struct Projection {
    messages: Vec<ChatMessage>,
    indices: HashMap<String, usize>,
    plan_index: Option<usize>,
    image_bytes: usize,
    image_count: usize,
    ready: bool,
    dirty: bool,
    active: bool,
    terminal_seen: bool,
    terminal_diagnostic_seen: bool,
    metrics: AcpMetricsSnapshot,
    metrics_dirty: bool,
    settings: Settings,
    pending_startup_warnings: Vec<String>,
}

impl Projection {
    fn text(&mut self, id: String, offset: usize, text: String, kind: u8) -> Result<(), ()> {
        let key = format!("text:{id}");
        let index = if let Some(index) = self.indices.get(&key) {
            *index
        } else {
            if offset != 0 {
                return Err(());
            }
            let index = self.messages.len();
            self.messages.push(match kind {
                0 => ChatMessage::User(String::new()),
                1 => ChatMessage::Assistant(String::new()),
                _ => ChatMessage::Reasoning {
                    text: String::new(),
                    expanded: false,
                },
            });
            self.indices.insert(key, index);
            index
        };
        let buffer = match (&mut self.messages[index], kind) {
            (ChatMessage::User(value), 0)
            | (ChatMessage::Assistant(value), 1)
            | (ChatMessage::Reasoning { text: value, .. }, 2) => value,
            _ => return Err(()),
        };
        let existing = buffer.get(offset..).ok_or(())?;
        let overlap = existing.len().min(text.len());
        if existing.get(..overlap).ok_or(())? != text.get(..overlap).ok_or(())? {
            return Err(());
        }
        let suffix = text.get(overlap..).ok_or(())?;
        if !suffix.is_empty() {
            buffer.push_str(suffix);
            self.dirty = true;
        }
        Ok(())
    }

    fn image(&mut self, id: String, image: ImageContent) {
        let key = format!("image:{id}");
        if self.indices.contains_key(&key) {
            return;
        }
        let result = validate_image(&image, self.image_bytes).and_then(|bytes| {
            if self.image_count >= MAX_COMPOSER_IMAGE_COUNT {
                return Err("ACP image replay exceeds the attachment count limit".into());
            }
            let label = format!("[Image #{}]", self.image_count + 1);
            let (_, attachments) = ComposerImageState::restore_from_inputs(
                &label,
                vec![ImageInput {
                    source: ImageSource::Base64 {
                        media_type: image.mime_type,
                        data: image.data,
                    },
                    detail: ImageDetail::High,
                }],
            );
            self.image_bytes += bytes;
            self.image_count += 1;
            Ok(ChatMessage::Image(attachments[0].preview()))
        });
        self.indices.insert(key, self.messages.len());
        self.messages
            .push(result.unwrap_or_else(ChatMessage::Error));
        self.dirty = true;
    }

    fn plan(&mut self, plan: agent_client_protocol::schema::v1::Plan) {
        let message = ChatMessage::PlanUpdate {
            explanation: None,
            plan: plan
                .entries
                .into_iter()
                .map(|entry| PlanItem {
                    step: entry.content,
                    status: match entry.status {
                        agent_client_protocol::schema::v1::PlanEntryStatus::Pending => {
                            PlanStatus::Pending
                        }
                        agent_client_protocol::schema::v1::PlanEntryStatus::InProgress => {
                            PlanStatus::InProgress
                        }
                        agent_client_protocol::schema::v1::PlanEntryStatus::Completed => {
                            PlanStatus::Completed
                        }
                        _ => PlanStatus::Pending,
                    },
                })
                .collect(),
        };
        // ACP plans are display-only; they do not grant local plan execution.
        if let Some(index) = self.plan_index {
            self.messages[index] = message;
        } else {
            self.plan_index = Some(self.messages.len());
            self.messages.push(message);
        }
        self.dirty = true;
    }

    fn tool(&mut self, id: String, fields: ToolCallUpdateFields) {
        let index = *self.indices.entry(format!("tool:{id}")).or_insert_with(|| {
            self.messages.push(ChatMessage::ToolCall {
                id,
                name: "tool".into(),
                target: None,
                status: "pending".into(),
                output: None,
                diff: None,
                kind: None,
                memory_heading: None,
                expanded: false,
            });
            self.messages.len() - 1
        });
        if let ChatMessage::ToolCall {
            name,
            status,
            output,
            ..
        } = &mut self.messages[index]
        {
            if let Some(title) = fields.title {
                *name = title;
            }
            if let Some(value) = fields.status {
                *status = match value {
                    ToolCallStatus::Pending => "pending",
                    ToolCallStatus::InProgress => "running",
                    ToolCallStatus::Completed => "completed",
                    ToolCallStatus::Failed => "failed",
                    _ => "unknown",
                }
                .into();
            }
            if let Some(content) = fields.content {
                *output = Some(
                    content
                        .into_iter()
                        .filter_map(|content| match content {
                            ToolCallContent::Content(content) => match content.content {
                                ContentBlock::Text(text) => Some(text.text),
                                _ => None,
                            },
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                );
            }
            self.dirty = true;
        }
    }

    fn usage(
        &mut self,
        update: agent_client_protocol::schema::v1::UsageUpdate,
        meta: &ProjectionMeta,
    ) {
        self.metrics.context_used_tokens = usize::try_from(update.used).unwrap_or(usize::MAX);
        self.metrics.context_limit_tokens = usize::try_from(update.size).unwrap_or(usize::MAX);
        if let Some(usage) = &meta.usage {
            self.metrics.usage = usage.to_core();
        } else if let Some(cost) = update.cost
            && cost.currency == "USD"
            && cost.amount.is_finite()
            && cost.amount >= 0.0
        {
            // Context occupancy is not cumulative token usage.
            self.metrics.usage.estimated_cost_usd = cost.amount;
        }
        self.metrics_dirty = true;
    }
}

struct PendingPermission {
    reply: tokio::sync::oneshot::Sender<RequestPermissionOutcome>,
    options: Vec<PermissionOption>,
}

struct TuiClient {
    events: Sender<TuiEvent>,
    acks: Sender<InteractionResponseAck>,
    ids: Rc<OperationIdAllocator>,
    session: RefCell<Option<SessionId>>,
    projection: RefCell<Projection>,
    pending: RefCell<HashMap<TuiInteractionKey, PendingPermission>>,
    awaiting_result: RefCell<Vec<TuiInteractionKey>>,
    permission_gate: tokio::sync::Mutex<()>,
    permissions_cancelled: Cell<bool>,
    reload: Cell<bool>,
    closed: Cell<bool>,
}

impl TuiClient {
    fn new(
        events: Sender<TuiEvent>,
        acks: Sender<InteractionResponseAck>,
        ids: Rc<OperationIdAllocator>,
    ) -> Self {
        Self {
            events,
            acks,
            ids,
            session: RefCell::new(None),
            projection: RefCell::new(Projection::default()),
            pending: RefCell::new(HashMap::new()),
            awaiting_result: RefCell::new(Vec::new()),
            permission_gate: tokio::sync::Mutex::new(()),
            permissions_cancelled: Cell::new(false),
            reload: Cell::new(false),
            closed: Cell::new(false),
        }
    }

    fn flush(&self) {
        let mut projection = self.projection.borrow_mut();
        if !projection.ready || self.reload.get() {
            return;
        }
        if projection.metrics_dirty {
            projection.metrics_dirty = false;
            let _ = self
                .events
                .send(TuiEvent::AcpMetricsUpdated(projection.metrics.clone()));
        }
        if projection.dirty {
            projection.dirty = false;
            let _ = self.events.send(TuiEvent::AcpTranscriptSynced {
                messages: projection.messages.clone(),
            });
        }
    }

    fn record_error(&self, message: String) {
        let mut projection = self.projection.borrow_mut();
        projection.messages.push(ChatMessage::Error(message));
        projection.dirty = true;
    }

    fn reject_operation(&self, message: String) {
        self.record_error(message.clone());
        let _ = self.events.send(TuiEvent::OperationRejected(message));
        // A denied observer action must not hide genuine remote work.
        if self.projection.borrow().active {
            let _ = self.events.send(TuiEvent::TurnStarted {
                started_at_ms: None,
                turn: 1,
                task: None,
            });
        }
        self.flush();
    }

    fn reject_submission(&self, submission: Submission, message: String) {
        let _ = self.events.send(TuiEvent::SubmissionRejected {
            routing_refusal: false,
            token: None,
            reset_turn: true,
            queued_id: submission.queued_id,
            prompt: submission.text,
            bindings: submission.bindings,
            images: submission.images,
            message: message.clone(),
        });
        self.record_error(message);
        self.flush();
    }

    fn acknowledge(&self, ack: InteractionResponseAck) {
        if self.acks.try_send(ack).is_err() {
            self.reject_operation("ACP interaction acknowledgement could not be delivered".into());
        }
    }

    fn respond(&self, key: TuiInteractionKey, response: TuiInteractionResponse) {
        let request = self.pending.borrow_mut().remove(&key);
        let Some(request) = request else {
            self.acknowledge(InteractionResponseAck::NoLongerPending {
                key,
                message: "ACP permission is no longer pending".into(),
            });
            return;
        };
        let outcome = match response {
            TuiInteractionResponse::Permission(decision) => {
                permission_outcome(&request.options, decision)
            }
            _ => None,
        };
        let Some(outcome) = outcome else {
            let _ = request.reply.send(RequestPermissionOutcome::Cancelled);
            self.acknowledge(InteractionResponseAck::Failed {
                key,
                message: "The ACP agent did not offer that permission choice; request cancelled"
                    .into(),
            });
            return;
        };
        if request.reply.send(outcome).is_err() {
            self.acknowledge(InteractionResponseAck::NoLongerPending {
                key,
                message: "ACP permission expired before the response was delivered".into(),
            });
        } else {
            // The SDK has no successful response-write receipt (its outgoing
            // broadcast even fires on write errors). Await the prompt result.
            self.awaiting_result.borrow_mut().push(key);
        }
    }

    fn settle_permissions(&self, confirmed: bool, message: &str) {
        let awaiting = std::mem::take(&mut *self.awaiting_result.borrow_mut());
        for key in awaiting {
            self.acknowledge(if confirmed {
                InteractionResponseAck::Committed { key }
            } else {
                InteractionResponseAck::Failed {
                    key,
                    message: message.into(),
                }
            });
        }
    }

    fn cancel_permissions(&self, message: &str) {
        self.permissions_cancelled.set(true);
        let pending = std::mem::take(&mut *self.pending.borrow_mut());
        for (key, request) in pending {
            let _ = request.reply.send(RequestPermissionOutcome::Cancelled);
            self.acknowledge(InteractionResponseAck::NoLongerPending {
                key,
                message: message.into(),
            });
        }
    }

    fn finish_turn(&self, status: &str) {
        let mut projection = self.projection.borrow_mut();
        projection.active = false;
        if projection.terminal_seen {
            return;
        }
        projection.terminal_seen = true;
        drop(projection);
        self.flush();
        let _ = self.events.send(TuiEvent::SessionCompleted {
            status: status.into(),
        });
    }

    fn disconnect(&self, prompt: &mut Option<PendingPrompt>) {
        self.closed.set(true);
        self.projection.borrow_mut().active = false;
        self.cancel_permissions("ACP disconnected; permission request was cancelled");
        self.settle_permissions(
            false,
            "ACP disconnected; permission delivery is unconfirmed",
        );
        // This is local cleanup, not a claim that the remote turn stopped.
        let _ = self.events.send(TuiEvent::SessionCompleted {
            status: "disconnected".into(),
        });
        if let Some(prompt) = prompt.take() {
            prompt.task.abort();
            self.reject_submission(prompt.submission,
                "ACP disconnected; prompt delivery is uncertain. Inspect the reloaded session before resubmitting. Nothing was resent.".into());
        }
    }
}

fn permission_outcome(
    options: &[PermissionOption],
    decision: TuiPermissionDecision,
) -> Option<RequestPermissionOutcome> {
    let kind = match decision {
        TuiPermissionDecision::AllowOnce => PermissionOptionKind::AllowOnce,
        TuiPermissionDecision::AllowSession => PermissionOptionKind::AllowAlways,
        TuiPermissionDecision::Deny => PermissionOptionKind::RejectOnce,
    };
    options
        .iter()
        .find(|option| option.kind == kind)
        .map(|option| {
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
                option.option_id.clone(),
            ))
        })
        .or_else(|| {
            (decision == TuiPermissionDecision::Deny).then_some(RequestPermissionOutcome::Cancelled)
        })
}

#[async_trait::async_trait(?Send)]
impl ClientHandler for TuiClient {
    async fn request_permission(
        &self,
        args: RequestPermissionRequest,
    ) -> agent_client_protocol::Result<RequestPermissionResponse> {
        let _guard = self.permission_gate.lock().await;
        if self.closed.get()
            || self.permissions_cancelled.get()
            || self.session.borrow().as_ref() != Some(&args.session_id)
            || self.awaiting_result.borrow().len() >= MAX_PENDING_PERMISSIONS
        {
            return Ok(RequestPermissionResponse::new(
                RequestPermissionOutcome::Cancelled,
            ));
        }
        let key = TuiInteractionKey::new(
            self.ids.allocate(),
            uuid::Uuid::new_v4().to_string(),
            TuiInteractionKind::Permission,
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.pending.borrow_mut().insert(
            key.clone(),
            PendingPermission {
                reply: tx,
                options: args.options,
            },
        );
        let sent = self.events.send(TuiEvent::PermissionApprovalNeeded {
            key: key.clone(),
            tool: args
                .tool_call
                .fields
                .title
                .clone()
                .unwrap_or_else(|| "ACP tool permission".into()),
            target: None,
            preview: Some(serde_json::to_string(&args.tool_call).unwrap_or_default()),
            permission_kind: RuntimePermissionRequestKind::CapabilityBoundary,
        });
        let outcome = if sent.is_ok() {
            tokio::time::timeout(Duration::from_secs(110), rx)
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or(RequestPermissionOutcome::Cancelled)
        } else {
            RequestPermissionOutcome::Cancelled
        };
        let expired = self.pending.borrow_mut().remove(&key).is_some();
        if expired {
            self.acknowledge(InteractionResponseAck::NoLongerPending {
                key,
                message: "ACP permission request expired or was cancelled".into(),
            });
            self.finish_turn("permission expired");
        }
        Ok(RequestPermissionResponse::new(outcome))
    }

    async fn session_notification(
        &self,
        note: SessionNotification,
    ) -> agent_client_protocol::Result<()> {
        if self.closed.get() {
            return Ok(());
        }
        if let Some(session) = self.session.borrow().as_ref()
            && session != &note.session_id
        {
            return Ok(());
        }
        let meta = match note
            .meta
            .as_ref()
            .and_then(|meta| meta.get(PROJECTION_META))
        {
            Some(value) => match serde_json::from_value::<ProjectionMeta>(value.clone()) {
                Ok(meta) if meta.version == 1 => meta,
                _ => {
                    self.reload.set(true);
                    return Ok(());
                }
            },
            None => ProjectionMeta::default(),
        };
        let mut projection = self.projection.borrow_mut();
        let mut lifecycle = None;
        if let Some(phase) = meta.phase.as_deref() {
            match phase {
                "reset" => {
                    *projection = Projection::default();
                    *self.session.borrow_mut() = Some(note.session_id.clone());
                }
                "ready" if !projection.ready => {
                    projection.ready = true;
                    projection.dirty = true;
                    projection.metrics_dirty = true;
                    projection.messages.push(ChatMessage::System {
                        text: format!("ACP session {}", note.session_id),
                        expanded: false,
                    });
                }
                "reload_required" => self.reload.set(true),
                _ => {}
            }
            if let Some(active) = meta.active {
                if projection.ready && active && (!projection.active || phase == "ready") {
                    projection.terminal_seen = false;
                    projection.terminal_diagnostic_seen = false;
                    lifecycle = Some(TuiEvent::TurnStarted {
                        started_at_ms: None,
                        turn: 1,
                        task: None,
                    });
                } else if projection.ready
                    && !active
                    && (phase == "ready" || phase == "terminal")
                    && !projection.terminal_seen
                {
                    projection.terminal_seen = true;
                    let status = if let Some(terminal) = &meta.terminal {
                        if let Some(diagnostic) =
                            crate::diagnostics::TuiDiagnostic::from_surface_terminal(terminal)
                        {
                            let line = crate::approval_actions::closing_line(
                                diagnostic,
                                &projection.messages,
                                false,
                            );
                            projection.messages.push(line);
                            projection.dirty = true;
                            projection.terminal_diagnostic_seen = true;
                        }
                        crate::surface_projection::operation_terminal_status(terminal)
                            .unwrap_or("failed")
                    } else if let Some(error) = &meta.error {
                        projection
                            .messages
                            .push(ChatMessage::Error(error.to_string()));
                        projection.dirty = true;
                        projection.terminal_diagnostic_seen = true;
                        "failed"
                    } else {
                        meta.stop_reason.as_ref().map_or("success", stop_status)
                    };
                    lifecycle = Some(TuiEvent::SessionCompleted {
                        status: status.into(),
                    });
                }
                projection.active = active;
            }
        }
        let settings_before = projection.settings.clone();
        match note.update {
            SessionUpdate::UserMessageChunk(chunk) => {
                self.content(&mut projection, chunk.content, &meta, 0)
            }
            SessionUpdate::AgentMessageChunk(chunk) => {
                self.content(&mut projection, chunk.content, &meta, 1)
            }
            SessionUpdate::AgentThoughtChunk(chunk) => {
                self.content(&mut projection, chunk.content, &meta, 2)
            }
            SessionUpdate::ToolCall(call) => {
                projection.tool(
                    call.tool_call_id.to_string(),
                    ToolCallUpdateFields::new()
                        .title(call.title)
                        .status(call.status)
                        .content(call.content),
                );
            }
            SessionUpdate::ToolCallUpdate(call) => {
                projection.tool(call.tool_call_id.to_string(), call.fields);
            }
            SessionUpdate::Plan(plan) => projection.plan(plan),
            SessionUpdate::UsageUpdate(update) => projection.usage(update, &meta),
            SessionUpdate::ConfigOptionUpdate(update) => {
                projection
                    .pending_startup_warnings
                    .extend(readiness_warnings(update.meta.as_ref()));
                projection.settings.update(update.config_options);
            }
            SessionUpdate::CurrentModeUpdate(update) => {
                projection.settings.mode = approval_mode(&update.current_mode_id.to_string());
            }
            _ => {}
        }
        if projection.settings != settings_before
            && let Some(event) = projection.settings.event()
        {
            let _ = self.events.send(event);
        }
        let startup_warnings = if projection.ready {
            std::mem::take(&mut projection.pending_startup_warnings)
        } else {
            Vec::new()
        };
        drop(projection);
        if let Some(event) = lifecycle {
            self.flush();
            let _ = self.events.send(event);
        }
        for warning in startup_warnings {
            let _ = self.events.send(TuiEvent::StartupWarning(warning));
        }
        Ok(())
    }
}

impl TuiClient {
    fn content(
        &self,
        projection: &mut Projection,
        content: ContentBlock,
        meta: &ProjectionMeta,
        kind: u8,
    ) {
        let Some((id, offset)) = meta
            .item_id
            .as_ref()
            .zip(meta.offset.and_then(|offset| usize::try_from(offset).ok()))
        else {
            self.reload.set(true);
            return;
        };
        match content {
            ContentBlock::Text(text) => {
                if projection
                    .text(id.clone(), offset, text.text, kind)
                    .is_err()
                {
                    self.reload.set(true);
                }
            }
            ContentBlock::Image(image) if offset == 0 => projection.image(id.clone(), image),
            _ => {
                projection
                    .messages
                    .push(ChatMessage::Error("Unsupported ACP content block".into()));
                projection.dirty = true;
            }
        }
    }
}

fn stop_status(reason: &StopReason) -> &'static str {
    match reason {
        StopReason::EndTurn => "success",
        StopReason::Cancelled => "cancelled",
        StopReason::Refusal => "refused",
        StopReason::MaxTokens => "token limit",
        StopReason::MaxTurnRequests => "turn limit",
        _ => "stopped",
    }
}

struct Submission {
    text: String,
    bindings: MentionBindings,
    images: Vec<ComposerImageAttachment>,
    queued_id: Option<u64>,
}

impl Submission {
    fn text(text: String) -> Self {
        Self {
            text,
            bindings: MentionBindings::default(),
            images: Vec::new(),
            queued_id: None,
        }
    }

    fn content(&self) -> Result<Vec<ContentBlock>, String> {
        if !self.bindings.is_empty() {
            return Err(
                "Bound mentions are not supported by this ACP attachment; input was not sent"
                    .into(),
            );
        }
        if self.images.len() > MAX_COMPOSER_IMAGE_COUNT {
            return Err("ACP prompt exceeds the image attachment count limit".into());
        }
        let text = ComposerImageState::text_without_labels(&self.text, &self.images);
        let mut content = Vec::new();
        if !text.is_empty() {
            content.push(text.into());
        }
        let mut bytes = 0;
        for input in ComposerImageState::image_inputs(&self.images) {
            let ImageSource::Base64 { media_type, data } = input.source else {
                return Err(
                    "ACP prompts require inline images; URL/file images were not sent".into(),
                );
            };
            let image = ImageContent::new(data, media_type);
            bytes += validate_image(&image, bytes)?;
            content.push(ContentBlock::Image(image));
        }
        if content.is_empty() {
            return Err("ACP prompt is empty; input was not sent".into());
        }
        Ok(content)
    }
}

fn validate_image(image: &ImageContent, used_bytes: usize) -> Result<usize, String> {
    let remaining = MAX_COMPOSER_IMAGE_BYTES.saturating_sub(used_bytes);
    if image.data.len() > remaining.div_ceil(3).saturating_mul(4) {
        return Err("ACP inline images exceed the 5 MiB limit".into());
    }
    if !matches!(
        image.mime_type.as_str(),
        "image/png" | "image/jpeg" | "image/webp" | "image/gif"
    ) {
        return Err("Unsupported ACP image media type".into());
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&image.data)
        .map_err(|_| "Invalid ACP image base64".to_string())?;
    if bytes.len() > remaining {
        return Err("ACP inline images exceed the 5 MiB limit".into());
    }
    let reader = image::ImageReader::new(io::Cursor::new(&bytes))
        .with_guessed_format()
        .map_err(|_| "Invalid ACP image".to_string())?;
    if reader
        .format()
        .is_none_or(|format| format.to_mime_type() != image.mime_type)
    {
        return Err("ACP image data does not match its media type".into());
    }
    let (width, height) = reader
        .into_dimensions()
        .map_err(|_| "Invalid ACP image".to_string())?;
    if width == 0 || height == 0 || u64::from(width) * u64::from(height) > MAX_COMPOSER_IMAGE_PIXELS
    {
        return Err("ACP image exceeds the preview pixel limit".into());
    }
    Ok(bytes.len())
}

struct PendingPrompt {
    submission: Submission,
    task: tokio::task::JoinHandle<agent_client_protocol::Result<PromptResponse>>,
}

fn submit(
    connection: &Connection,
    id: &SessionId,
    submission: Submission,
    pending: &mut Option<PendingPrompt>,
    client: &TuiClient,
) {
    if pending.is_some() || client.projection.borrow().active {
        client.reject_submission(
            submission,
            "An ACP turn is already running; input was not sent".into(),
        );
        let _ = client.events.send(TuiEvent::TurnStarted {
            started_at_ms: None,
            turn: 1,
            task: None,
        });
        return;
    }
    let content = match submission.content() {
        Ok(content) => content,
        Err(error) => {
            client.reject_submission(submission, error);
            return;
        }
    };
    client.projection.borrow_mut().terminal_seen = false;
    client.permissions_cancelled.set(false);
    let agent = connection.agent.clone();
    let id = id.clone();
    *pending = Some(PendingPrompt {
        submission,
        task: tokio::task::spawn_local(async move {
            agent.prompt(PromptRequest::new(id, content)).await
        }),
    });
}

fn finish_prompt(
    client: &TuiClient,
    submission: Submission,
    result: Result<agent_client_protocol::Result<PromptResponse>, tokio::task::JoinError>,
) {
    match result {
        Ok(Ok(response)) => {
            client.settle_permissions(true, "");
            client.finish_turn(stop_status(&response.stop_reason));
            if response.stop_reason == StopReason::Refusal {
                client.reject_submission(submission, "ACP agent refused this prompt".into());
            }
        }
        result => {
            let message = match result {
                Ok(Err(error)) => error.to_string(),
                Err(error) => format!("ACP prompt task failed: {error}"),
                _ => unreachable!(),
            };
            client.cancel_permissions("ACP prompt ended before permission was resolved");
            client.settle_permissions(
                false,
                "ACP prompt failed; permission delivery is unconfirmed",
            );
            let (terminal_seen, terminal_diagnostic_seen) = {
                let projection = client.projection.borrow();
                (
                    projection.terminal_seen,
                    projection.terminal_diagnostic_seen,
                )
            };
            if terminal_seen {
                if !terminal_diagnostic_seen {
                    client.record_error(message);
                    client.flush();
                }
                return;
            }
            client.finish_turn("failed");
            client.reject_submission(submission, message);
        }
    }
}

fn reject_action(client: &TuiClient, action: UserAction, message: &str) {
    match action {
        UserAction::Submit(text, ..) => {
            client.reject_submission(Submission::text(text), message.into())
        }
        UserAction::SubmitWithMentions {
            prompt,
            bindings,
            images,
            ..
        }
        | UserAction::QueuePrompt {
            prompt,
            bindings,
            images,
            ..
        }
        | UserAction::SubmitNow {
            prompt,
            bindings,
            images,
            ..
        } => {
            client.reject_submission(
                Submission {
                    text: prompt,
                    bindings,
                    images,
                    queued_id: None,
                },
                message.into(),
            );
        }
        UserAction::SubmitQueued {
            id,
            prompt,
            bindings,
            images,
            ..
        } => {
            client.reject_submission(
                Submission {
                    text: prompt,
                    bindings,
                    images,
                    queued_id: Some(id),
                },
                message.into(),
            );
        }
        UserAction::PasteImages { request_id, .. } => {
            let _ = client.events.send(TuiEvent::ClipboardImagePasteCompleted {
                request_id,
                result: Err(message.into()),
            });
        }
        UserAction::RespondToInteraction { key, .. } => {
            client.acknowledge(InteractionResponseAck::NoLongerPending {
                key,
                message: message.into(),
            });
        }
        // An ACP agent gives no recap. The one the TUI asks for on its own
        // when focus returns is dropped; `/recap` says it is unavailable here
        // instead of waiting for a summary that never comes.
        UserAction::SetModel(encoded) => {
            if let Some(id) = crate::hosted_settings::QueuedSettings::reply_id(&encoded) {
                let _ = client.events.send(TuiEvent::SettingsReply {
                    id,
                    result: Err(message.into()),
                });
            } else {
                client.reject_operation(message.into());
            }
        }
        UserAction::RequestAutomaticRecap { .. } => {}
        UserAction::RequestRecap => {
            // It answers the `/recap` still only requested, which no request
            // id or attachment names yet.
            let _ = client.events.send(TuiEvent::RecapSkipped {
                request_id: deepanvil_runtime::recap::RecapRequestId(0),
                attachment: crate::protocol::SessionAttachmentId::new(1),
                reason: deepanvil_runtime::recap::RecapSkipReason::Ineligible,
            });
        }
        _ => client.reject_operation(message.into()),
    }
}

async fn while_detached<T>(
    future: impl Future<Output = io::Result<T>>,
    client: &TuiClient,
    actions: &Receiver<UserAction>,
    stop: &AtomicBool,
) -> io::Result<T> {
    tokio::pin!(future);
    loop {
        if stop.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "ACP client stopped",
            ));
        }
        while let Ok(action) = actions.try_recv() {
            if matches!(action, UserAction::Cancel) {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "ACP client stopped",
                ));
            }
            reject_action(
                client,
                action,
                "ACP is disconnected or loading; input was not sent",
            );
        }
        tokio::select! {
            result = &mut future => return result,
            _ = tokio::time::sleep(POLL_INTERVAL) => {}
        }
    }
}

fn retry_delay(attempts: &mut u32) -> Option<Duration> {
    if *attempts >= MAX_RECONNECT_ATTEMPTS {
        return None;
    }
    let delay = Duration::from_millis(250 * (1_u64 << *attempts));
    *attempts += 1;
    Some(delay)
}

async fn control_request(
    agent: &AgentHandle,
    session: SessionId,
    action: UserAction,
) -> Result<(), String> {
    tokio::time::timeout(CONTROL_TIMEOUT, async {
        match action {
            UserAction::SetModel(value) => {
                let (model, effort, mode) =
                    match crate::slash_command_actions::decode_settings_intent(&value) {
                        Some(intent)
                            if intent.approval_mode != Some(ApprovalMode::FullAuto)
                                || intent.full_access_confirmed =>
                        {
                            (intent.model, intent.reasoning_effort, intent.approval_mode)
                        }
                        Some(_) => return Err("Full Access requires confirmation.".into()),
                        None => {
                            deepanvil_core::model::validate_model(&value)
                                .map_err(|error| error.to_string())?;
                            (
                                Some(deepanvil_core::model::canonical_model_name(&value).to_string()),
                                None,
                                None,
                            )
                        }
                    };
                if let Some(mode) = mode {
                    agent
                        .set_session_config_option(SetSessionConfigOptionRequest::new(
                            session.clone(),
                            "mode",
                            mode.as_str(),
                        ))
                        .await
                        .map_err(|error| error.to_string())?;
                }
                let model_changed = model.is_some();
                if let Some(model) = model {
                    agent
                        .set_session_model(SetSessionModelRequest::new(session.clone(), model))
                        .await
                        .map_err(|error| error.to_string())?;
                }
                if let Some(effort) = effort {
                    agent
                        .set_session_config_option(SetSessionConfigOptionRequest::new(
                            session,
                            "reasoning",
                            effort.as_str(),
                        ))
                        .await
                        .map_err(|error| {
                            if model_changed {
                                format!("ACP model changed, but reasoning update failed: {error}")
                            } else {
                                format!("ACP reasoning update failed: {error}")
                            }
                        })?;
                }
                Ok(())
            }
            UserAction::Interrupt => agent
                .cancel(CancelNotification::new(session))
                .await
                .map_err(|error| error.to_string()),
            _ => Err("Unsupported ACP control request".into()),
        }
    })
    .await
    .map_err(|_| "ACP control request timed out; outcome is unconfirmed".to_string())?
}

pub(crate) fn run(
    options: AttachOptions,
    cwd: PathBuf,
    actions: Receiver<UserAction>,
    events: Sender<TuiEvent>,
    acks: Sender<InteractionResponseAck>,
    stop: Arc<AtomicBool>,
) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    tokio::task::LocalSet::new().block_on(&runtime, async {
        let mut selector = options.session;
        let ids = Rc::new(OperationIdAllocator::new());
        let mut attempts = 0;
        while !stop.load(Ordering::Acquire) {
            let client = Rc::new(TuiClient::new(events.clone(), acks.clone(), ids.clone()));
            if selector != "new" {
                *client.session.borrow_mut() = Some(SessionId::new(selector.clone()));
            }
            let capabilities = ClientCapabilities::new().meta(serde_json::Map::from_iter([
                (PROJECTION_META.into(), serde_json::json!({"version": 1})),
            ]));
            let attached = while_detached(async {
                let connection = Connection::connect(&options.socket, client.clone(), capabilities).await?;
                let attached = connection.attach_with_metadata(&cwd, &selector).await?;
                tokio::time::timeout(CONTROL_TIMEOUT, async {
                    while !client.projection.borrow().ready {
                        if connection.is_closed() || client.reload.get() {
                            return Err(io::Error::other("ACP snapshot delivery was interrupted"));
                        }
                        tokio::time::sleep(POLL_INTERVAL).await;
                    }
                    Ok(())
                }).await??;
                Ok((connection, attached))
            }, &client, &actions, &stop).await;
            let (connection, attached) = match attached {
                Ok(attached) => attached,
                Err(error) => {
                    client.disconnect(&mut None);
                    if error.kind() == io::ErrorKind::Interrupted {
                        return Ok(());
                    }
                    // Never repeat session/new when its response might be lost.
                    let delay = (selector != "new").then(|| retry_delay(&mut attempts)).flatten();
                    let Some(delay) = delay else {
                        client.reject_operation(format!("ACP attachment failed: {error}"));
                        return Err(error);
                    };
                    let _ = events.send(TuiEvent::Notice(format!(
                        "ACP reconnect attempt {attempts}/{MAX_RECONNECT_ATTEMPTS}: {error}"
                    )));
                    if while_detached(async { tokio::time::sleep(delay).await; Ok(()) },
                        &client, &actions, &stop).await.is_err()
                    {
                        return Ok(());
                    }
                    continue;
                }
            };
            for warning in attached.startup_warnings {
                let _ = events.send(TuiEvent::StartupWarning(warning));
            }
            let id = attached.session_id;
            selector = id.to_string();
            *client.session.borrow_mut() = Some(id.clone());
            client.flush();
            let connected_at = tokio::time::Instant::now();
            let mut prompt: Option<PendingPrompt> = None;
            let mut control: Option<tokio::task::JoinHandle<Result<(), String>>> = None;
            let mut settings_reply = None;
            loop {
                if connected_at.elapsed() >= Duration::from_secs(10) {
                    attempts = 0;
                }
                if stop.load(Ordering::Acquire) {
                    client.disconnect(&mut prompt);
                    if let Some(control) = control { control.abort(); }
                    return Ok(());
                }
                // Checked before the prompt: a prompt the daemon hung up on is
                // a lost turn, not a failed one, and the hangup shows here first.
                if connection.is_closed() || client.reload.get() {
                    client.disconnect(&mut prompt);
                    if let Some(control) = control.take() { control.abort(); }
                    if let Some(id) = settings_reply.take() {
                        let _ = events.send(TuiEvent::SettingsReply { id, result: Err("ACP disconnected during the settings change.".into()) });
                    }
                    let Some(delay) = retry_delay(&mut attempts) else {
                        client.reject_operation("ACP reconnect limit reached; attach again explicitly".into());
                        return Err(io::Error::other("ACP reconnect limit reached"));
                    };
                    let _ = events.send(TuiEvent::Notice("ACP disconnected; reloading the authoritative session. The last prompt will not be resent.".into()));
                    drop(connection);
                    if while_detached(async { tokio::time::sleep(delay).await; Ok(()) },
                        &client, &actions, &stop).await.is_err()
                    {
                        return Ok(());
                    }
                    break;
                }
                if prompt.as_ref().is_some_and(|prompt| prompt.task.is_finished()) {
                    let pending = prompt.take().expect("finished prompt");
                    finish_prompt(&client, pending.submission, pending.task.await);
                }
                if control.as_ref().is_some_and(|task| task.is_finished()) {
                    let result = control.take().expect("finished control").await
                        .map_err(|error| format!("ACP control task failed: {error}"))
                        .and_then(|result| result);
                    client.flush();
                    if let Some(id) = settings_reply.take() {
                        let _ = events.send(TuiEvent::SettingsReply { id, result });
                    } else if let Err(error) = result {
                        client.reject_operation(error);
                    }
                }
                while let Ok(action) = actions.try_recv() {
                    match action {
                        UserAction::Cancel => {
                            client.disconnect(&mut prompt);
                            if let Some(control) = control { control.abort(); }
                            return Ok(());
                        }
                        UserAction::RespondToInteraction { key, response } => {
                            client.respond(key, response);
                        }
                        UserAction::Submit(text, ..) =>
                            submit(&connection, &id, Submission::text(text), &mut prompt, &client),
                        UserAction::SubmitWithMentions { prompt: text, bindings, images, .. } =>
                            submit(&connection, &id, Submission { text, bindings, images, queued_id: None }, &mut prompt, &client),
                        action @ (UserAction::SetModel(_) | UserAction::Interrupt) => {
                            if control.is_some() {
                                reject_action(&client, action, "An ACP settings/cancel request is already pending");
                                continue;
                            }
                            if matches!(action, UserAction::Interrupt) {
                                client.cancel_permissions("ACP permission cancelled by user");
                            }
                            settings_reply = match &action {
                                UserAction::SetModel(encoded) => crate::hosted_settings::QueuedSettings::reply_id(encoded),
                                _ => None,
                            };
                            let agent = connection.agent.clone();
                            let session = id.clone();
                            control = Some(tokio::task::spawn_local(async move {
                                control_request(&agent, session, action).await
                            }));
                        }
                        UserAction::PasteImages { request_id, request } => {
                            let events = events.clone();
                            tokio::task::spawn_blocking(move || {
                                let result = crate::clipboard_image::read_image_request(request)
                                    .map_err(|error| error.to_string());
                                let _ = events.send(TuiEvent::ClipboardImagePasteCompleted { request_id, result });
                            });
                        }
                        action => reject_action(&client, action,
                            "This action is unavailable on the ACP attachment; prompts, inline images, permissions, model selection and interrupt are supported."),
                    }
                }
                client.flush();
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::schema::v1::{
        ContentChunk, Cost, Plan, PlanEntry, PlanEntryPriority, PlanEntryStatus, SessionInfoUpdate,
        ToolCallUpdate, UsageUpdate,
    };
    use image::ImageEncoder as _;
    use serde_json::json;

    const SESSION: &str = "00000000-0000-4000-8000-000000000001";

    fn client() -> (
        Rc<TuiClient>,
        Receiver<TuiEvent>,
        Receiver<InteractionResponseAck>,
    ) {
        let (events, event_rx) = crossbeam_channel::unbounded();
        let (acks, ack_rx) = crossbeam_channel::unbounded();
        let client = Rc::new(TuiClient::new(
            events,
            acks,
            Rc::new(OperationIdAllocator::new()),
        ));
        *client.session.borrow_mut() = Some(SessionId::new(SESSION));
        (client, event_rx, ack_rx)
    }

    #[test]
    fn recap_on_an_acp_attachment_is_unavailable_rather_than_an_error() {
        let (client, events, _acks) = client();
        let (tx, _rx) = crossbeam_channel::unbounded();
        let mut state = crate::types::AppState::new(tx, "test".into(), "acp".into(), "/tmp".into());

        // The recap the TUI asks for on its own when focus returns is
        // skipped quietly: the agent has no recap to give.
        reject_action(
            &client,
            UserAction::RequestAutomaticRecap { focus_cycle: 1 },
            "unavailable",
        );
        // `/recap` says so instead of waiting for a summary forever.
        state.recap = crate::types::RecapState::Requested;
        reject_action(&client, UserAction::RequestRecap, "unavailable");

        for event in events.try_iter() {
            assert!(
                !matches!(event, TuiEvent::OperationRejected(_) | TuiEvent::Error(_)),
                "{event:?}"
            );
            state.update(event);
        }
        assert!(matches!(
            &state.recap,
            crate::types::RecapState::Notice(message) if message == "unavailable for this conversation"
        ));
    }

    // These are the negotiated observer.rs v1 fields, carried on ordinary SDK
    // notifications. No test-only protocol or extra metadata is introduced.
    fn note(update: SessionUpdate, meta: serde_json::Value) -> SessionNotification {
        SessionNotification::new(SESSION, update)
            .meta(serde_json::Map::from_iter([(PROJECTION_META.into(), meta)]))
    }

    fn phase(name: &str, active: bool) -> SessionNotification {
        note(
            SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new()),
            json!({"version": 1, "phase": name, "active": active}),
        )
    }

    fn text(id: &str, offset: u64, value: &str) -> SessionNotification {
        note(
            SessionUpdate::AgentMessageChunk(ContentChunk::new(value.into())),
            json!({"version": 1, "itemId": id, "offset": offset}),
        )
    }

    fn permission(options: Vec<PermissionOption>) -> RequestPermissionRequest {
        RequestPermissionRequest::new(
            SESSION,
            ToolCallUpdate::new("tool-1", ToolCallUpdateFields::new().title("Write a file")),
            options,
        )
    }

    fn permission_options() -> Vec<PermissionOption> {
        vec![
            PermissionOption::new("once", "Allow once", PermissionOptionKind::AllowOnce),
            PermissionOption::new(
                "session",
                "Allow for this session",
                PermissionOptionKind::AllowAlways,
            ),
