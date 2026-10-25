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
