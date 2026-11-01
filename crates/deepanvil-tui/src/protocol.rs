//! TUI protocol values crossing the renderer, runtime, and action boundaries.
//!
//! These values are deliberately kept separate from [`crate::types::AppState`].
//! Producers and consumers import the protocol owner directly.

use std::path::PathBuf;

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::cancel::OperationId;
use deepanvil_core::mcp_types::McpServerConfig;
use deepanvil_core::plan_types::PlanItem;
use deepanvil_core::rewind::{RewindCheckpointView, RewindMode, RewindOutcome};
use deepanvil_runtime::mentions::MentionBindings;
use deepanvil_runtime::runtime_permission::RuntimePermissionRequestKind;
use deepanvil_runtime::surface::{
    RuntimeSurfaceThreadHandle, SurfaceOperationId, SurfaceReadError, SurfaceReadErrorCode,
    SurfaceReadResult, SurfaceReadRevision, TaskTranscriptSnapshot,
};
use deepanvil_runtime::workflow_notice::WorkflowResultNotice;

use crate::clipboard_image::ImagePasteRequest;
use crate::composer_images::ComposerImageAttachment;
use crate::diagnostics::TuiDiagnostic;
use crate::transcript_state::ChatMessage;
use crate::types::SideParentStatus;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SessionAttachmentId(u64);

impl SessionAttachmentId {
    pub(crate) const fn new(value: u64) -> Self {
        assert!(value != 0, "session attachment ids start at one");
        Self(value)
    }

    pub(crate) fn next(self) -> Self {
        Self(self.0.wrapping_add(1).max(1))
    }

    pub(crate) const fn value(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone)]
pub enum TuiMemoryScope {
    User,
    Project,
}

#[doc(hidden)]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GoalDraft {
    pub objective: String,
    pub pending_pastes: Vec<(String, String)>,
}

impl From<String> for GoalDraft {
    fn from(objective: String) -> Self {
        Self {
            objective,
            pending_pastes: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingWorkflowNotification {
    pub id: String,
    /// The result, which the runtime delivers to the conversation as a
    /// notice, not as a prompt.
    pub notice: WorkflowResultNotice,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TuiInteractionKind {
    Approval,
    Permission,
    UserInput,
    McpElicitation,
}

/// Input mode requested by an MCP elicitation event.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TuiMcpElicitationMode {
    Form,
    Url,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct TuiInteractionKey {
    pub operation_id: OperationId,
    pub request_id: String,
    pub kind: TuiInteractionKind,
}

impl TuiInteractionKey {
    pub fn new(
        operation_id: OperationId,
        request_id: impl Into<String>,
        kind: TuiInteractionKind,
    ) -> Self {
        Self {
            operation_id,
            request_id: request_id.into(),
            kind,
        }
    }
}

/// Typed outcome of a permission prompt. The bool wire form could only say
/// allow/deny for the current turn; this preserves the user's scope choice
/// (allow once vs. allow for the rest of the session) so the runtime receives
/// the real [`PermissionGrantScope`] instead of a hard-coded `Turn`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TuiPermissionDecision {
    /// Allow this request for the current turn only.
    AllowOnce,
    /// Allow this request and remember it for the rest of the session.
    AllowSession,
    /// Reject this request.
    Deny,
}

impl TuiPermissionDecision {
    pub fn is_allow(self) -> bool {
        matches!(self, Self::AllowOnce | Self::AllowSession)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TuiUserInputOption {
    pub label: String,
    pub description: String,
    pub preview: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TuiUserInputQuestion {
    pub id: String,
    pub header: String,
    pub question: String,
    pub options: Vec<TuiUserInputOption>,
    pub multi_select: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TuiUserInputQuestionnaire {
    pub questions: Vec<TuiUserInputQuestion>,
}

impl TuiUserInputQuestionnaire {
    #[cfg(test)]
    pub(crate) fn single(question: impl Into<String>, choices: Vec<String>) -> Self {
        Self {
            questions: vec![TuiUserInputQuestion {
                id: "question-1".to_string(),
                header: "Question".to_string(),
                question: question.into(),
                options: choices
                    .into_iter()
                    .map(|label| TuiUserInputOption {
                        label,
                        description: String::new(),
                        preview: None,
                    })
                    .collect(),
                multi_select: false,
            }],
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TuiUserInputAnswer {
    pub question_id: String,
    pub answers: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TuiUserInputResponse {
    Submitted { answers: Vec<TuiUserInputAnswer> },
    Chat { message: String },
    Cancelled,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TuiInteractionResponse {
    Approval(bool),
    Permission(TuiPermissionDecision),
    /// Legacy single-answer response retained for non-questionnaire clients.
    UserInput(String),
    UserQuestionnaire(TuiUserInputResponse),
    McpElicitation {
        accepted: bool,
        content_json: Option<String>,
    },
}

impl TuiInteractionResponse {
    pub fn kind(&self) -> TuiInteractionKind {
        match self {
            Self::Approval(_) => TuiInteractionKind::Approval,
            Self::Permission(_) => TuiInteractionKind::Permission,
            Self::UserInput(_) | Self::UserQuestionnaire(_) => TuiInteractionKind::UserInput,
            Self::McpElicitation { .. } => TuiInteractionKind::McpElicitation,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PendingTuiInput {
    UserInput(TuiInteractionKey),
    McpElicitation(TuiInteractionKey),
}

impl PendingTuiInput {
    pub fn key(&self) -> &TuiInteractionKey {
        match self {
            Self::UserInput(key) | Self::McpElicitation(key) => key,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AttachedTuiEvent {
    pub(crate) attachment: Option<SessionAttachmentId>,
    pub(crate) event: TuiEvent,
}

/// Ordered ACP usage/context snapshot, without inventing runtime revisions.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AcpMetricsSnapshot {
    pub usage: deepanvil_core::cost_types::UsageTotals,
    pub context_used_tokens: usize,
    pub context_limit_tokens: usize,
}

#[derive(Clone, Debug)]
pub struct LifecycleDelivery {
    pub(crate) owner: deepanvil_runtime::surface::SurfaceOperationId,
    pub(crate) cursor: deepanvil_runtime::surface::SurfaceCursor,
    pub(crate) delivered: Option<deepanvil_runtime::surface::SequenceNumber>,
    pub(crate) live: bool,
}

impl TuiEvent {
    pub(crate) fn tool_requested(
        id: String,
        name: String,
        target: Option<String>,
        arguments: Option<&str>,
    ) -> Self {
        match arguments.and_then(|args| deepanvil_core::memory_display::memory_row(&name, args, true)) {
            Some(heading) => Self::MemoryToolRequested {
                id,
                name,
                target,
                heading,
            },
            None => Self::ToolRequested { id, name, target },
        }
    }

    #[cfg(test)]
    pub(crate) fn into_test_payload(self) -> Self {
        match self {
            Self::Attached(attached) => attached.event.into_test_payload(),
            Self::SurfaceDelivery(delivery) => delivery.1,
            event => event,
        }
    }

    pub(crate) fn accepts_lifecycle(
        &self,
        previous: Option<&LifecycleDelivery>,
        owner: &deepanvil_runtime::surface::SurfaceOperationId,
        cursor: &deepanvil_runtime::surface::SurfaceCursor,
        waiting: bool,
    ) -> bool {
        let Some(previous) = previous.filter(|previous| {
            previous.cursor.thread_id == cursor.thread_id
                && previous.cursor.incarnation == cursor.incarnation
        }) else {
            return !matches!(self, Self::OperationReleased);
        };
        if matches!(self, Self::OperationReleased) {
            return previous.owner == *owner
                && previous
                    .delivered
                    .is_none_or(|last| last <= cursor.next_seq);
        }
        if previous.cursor.next_seq > cursor.next_seq {
            return false;
        }
        match self {
            Self::SessionCompleted { .. }
            | Self::TerminalRecoveryNeeded(_)
            | Self::Compacted { .. }
            | Self::Diagnostic(_) => !previous.live || previous.owner == *owner,
            Self::TurnStarted { .. } | Self::RuntimeTurnStarted { .. }
                if previous.owner == *owner =>
            {
                !waiting
            }
            _ => true,
        }
    }

    pub(crate) fn lifecycle_delivery(
        &self,
        owner: deepanvil_runtime::surface::SurfaceOperationId,
        cursor: deepanvil_runtime::surface::SurfaceCursor,
        previous: Option<&LifecycleDelivery>,
    ) -> LifecycleDelivery {
        if matches!(self, Self::OperationReleased)
            && let Some(previous) = previous
        {
            return LifecycleDelivery {
                cursor: if cursor.next_seq > previous.cursor.next_seq {
                    cursor
                } else {
                    previous.cursor.clone()
                },
                live: false,
                ..previous.clone()
            };
        }
        LifecycleDelivery {
            owner,
            delivered: Some(cursor.next_seq),
            cursor,
            live: !matches!(
                self,
                Self::SessionCompleted { .. }
                    | Self::TerminalRecoveryNeeded(_)
                    | Self::OperationReleased
            ),
        }
    }

    pub(crate) fn at_operation_cursor(
        self,
        routed: bool,
        cursor: &deepanvil_runtime::surface::SurfaceCursor,
        operation: &deepanvil_runtime::surface::SurfaceOperationId,
    ) -> Self {
        if routed
            && (self.owns_operation_status()
                || matches!(
                    self,
                    Self::Diagnostic(_) | Self::Compacted { .. } | Self::OperationUsageFinalized(_)
                ))
        {
            Self::SurfaceDelivery(Box::new((cursor.clone(), self, Some(operation.clone()))))
        } else {
            self.at_surface_cursor(routed, cursor)
        }
    }

    fn owns_operation_status(&self) -> bool {
        matches!(
            self,
            Self::TurnStarted { .. }
                | Self::RuntimeTurnStarted { .. }
                | Self::SessionCompleted { .. }
                | Self::ApprovalNeeded { .. }
                | Self::PermissionApprovalNeeded { .. }
                | Self::McpElicitationRequested { .. }
                | Self::UserInputRequested { .. }
                | Self::TerminalRecoveryNeeded(_)
                | Self::OperationReleased
        )
    }

    pub(crate) fn at_surface_cursor(
        self,
        routed: bool,
        cursor: &deepanvil_runtime::surface::SurfaceCursor,
    ) -> Self {
        if routed {
            Self::SurfaceDelivery(Box::new((cursor.clone(), self, None)))
        } else {
            self
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct McpAttachmentConfigs(pub(crate) Vec<deepanvil_core::mcp_types::McpServerConfig>);

impl std::fmt::Debug for McpAttachmentConfigs {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpAttachmentConfigs")
            .field("server_count", &self.0.len())
            .finish()
    }
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum TuiEvent {
    #[doc(hidden)]
    ThreadsCatalogLoaded(Box<crate::console::catalog_loading::CatalogCompletion>),
    #[doc(hidden)]
    SavedCatalogLoaded(Box<crate::surfaces::sessions::SavedCatalogCompletion>),
    #[doc(hidden)]
    ConversationPreviewLoaded {
        session_id: String,
        token: u64,
        result: Result<crate::console::preview::PreviewHistory, String>,
    },
    #[doc(hidden)]
    ReviewLoaded {
        token: u64,
        result: Result<Option<Box<crate::console::review::ReviewSnapshot>>, String>,
    },
    #[doc(hidden)]
    ReviewDiffLoaded {
        token: u64,
        path: String,
        result: Result<crate::console::review::ReviewDiff, String>,
    },
    #[doc(hidden)]
    ReviewPrepared {
        token: u64,
        result: Result<crate::console::review::PreparedReviewAction, String>,
    },
    #[doc(hidden)]
    ReviewWriteFinished {
        token: u64,
        result: Result<String, String>,
    },
    #[doc(hidden)]
    WorktreesLoaded {
        token: u64,
        result: Result<crate::worktrees::ProjectWorktrees, String>,
        root_trusted: bool,
    },
    #[doc(hidden)]
    WorktreeCreated {
        token: u64,
        result: Result<crate::worktrees::DeepAnvilWorktree, String>,
    },
    #[doc(hidden)]
    WorktreeRemoved {
        token: u64,
        name: String,
        result: Result<crate::worktrees::Removal, String>,
    },
    #[doc(hidden)]
    BranchesLoaded {
        token: u64,
        result: Result<crate::branches::FolderBranches, String>,
    },
    #[doc(hidden)]
    BranchSwitched {
        token: u64,
        folder: PathBuf,
        result: Result<crate::workspace_status::GitIdentity, String>,
    },
    ToolImagesLoaded {
        call_id: String,
        result: Result<Vec<deepanvil_core::conversation::ImageInput>, String>,
    },
    #[doc(hidden)]
    Attached(Box<AttachedTuiEvent>),
    #[doc(hidden)]
    SurfaceDelivery(
        Box<(
            deepanvil_runtime::surface::SurfaceCursor,
            TuiEvent,
            Option<deepanvil_runtime::surface::SurfaceOperationId>,
        )>,
    ),
    TerminalRecoveryNeeded(String),
    #[doc(hidden)]
    SessionAttachmentActivated,
    SideConversationChanged {
        active: bool,
        available: bool,
        parent_thread_id: String,
        parent_title: String,
        parent_status: SideParentStatus,
    },
    SideParentStatusChanged(SideParentStatus),
    /// The hosted controller changed the visible conversation between the
    /// parent thread and one of its live delegated children.  The task id is
    /// the only identity exposed to the TUI; the child thread id remains a
    /// runtime-owned surface binding.
    ChildFocusChanged {
        task_id: Option<String>,
    },
    #[doc(hidden)]
    SurfaceProjectionSynced(Box<crate::surface_projection::SurfaceProjectionState>),
    #[doc(hidden)]
    BackgroundReplyLanded(Box<crate::surface_projection::BackgroundReply>),
    #[doc(hidden)]
    BackgroundReplyHandoff(deepanvil_runtime::surface::SurfaceOperationId),
    #[doc(hidden)]
    BackgroundReplyDiscarded(deepanvil_runtime::surface::SurfaceOperationId),
    #[doc(hidden)]
    BackgroundTurnDiagnostic(Box<crate::surface_projection::BackgroundTurnDiagnostic>),
    #[doc(hidden)]
    BackgroundReplySnapshot(deepanvil_runtime::surface::SurfaceCursor),
    TurnStarted {
        turn: u32,
        task: Option<TuiTaskLifecycle>,
        started_at_ms: Option<u64>,
    },
    QueuedSubmissionStarted {
        id: u64,
    },
    /// The controller has an operation active: its surface is installed, so a
    /// follow-up queued from now on goes straight to the runtime's queue, behind
    /// it, and the queue shows it. Sent for each operation, ahead of the events
    /// of its turn. `token` is the one the submit that started it carried, if
    /// it was one that carried a token: the operations of nothing else have it.
    OperationActive {
        token: Option<SubmitToken>,
    },
    /// The controller finished handling a message submitted to it without an
    /// operation having become active for it: it was rejected, it failed, or
    /// the runtime queued it behind a turn that was already running. Sent
    /// after whatever it said of that (a rejection, an error), and for every
    /// message submitted that did not start a turn. `token` is the one the
    /// message carried, if any.
    TurnNotStarted {
        token: Option<SubmitToken>,
    },
    PromptQueueUpdated(deepanvil_runtime::prompt_queue::PromptQueueSnapshot),
    AlarmsUpdated(Option<deepanvil_runtime::AlarmsView>),
    SchedulesUpdated(Option<deepanvil_runtime::schedules::SchedulesView>),
    Delivery(deepanvil_runtime::schedules::delivery::PresentedDelivery),
    AlarmLimitReached,
    /// The running turn accepted a `SubmitNow` follow-up; the model sees it
    /// before its next request.
    PromptSteered {
        prompt: String,
    },
    PromptQueueControlUpdated {
        deleted_id: Option<deepanvil_runtime::prompt_queue::QueuedSubmissionId>,
        snapshot: deepanvil_runtime::prompt_queue::PromptQueueSnapshot,
    },
    ReasoningDelta(String),
    MessageDelta(String),
    OpenMessageRestored(String),
    RuntimeTurnRestored(deepanvil_runtime::surface::SurfaceTurnId),
    /// Text of the plan the model proposes, which the runtime streams apart
    /// from its message; in Plan mode, a completed turn's plan opens the
    /// plan approval.
    ProposedPlanDelta(String),
    AssistantAttemptDiscarded,
    ProviderRetry(Option<deepanvil_core::provider_types::ProviderRetry>),
    WorkflowProviderRetry {
        operation_id: SurfaceOperationId,
        retry: Option<deepanvil_core::provider_types::ProviderRetry>,
    },
    AssistantResponseCompleted(Option<String>, Option<String>),
    AssistantStreamClosed,
    AssistantReplyKept(deepanvil_core::conversation::CutShort),
    ToolRequested {
        id: String,
        name: String,
        target: Option<String>,
    },
    /// A memory request retains its ordinary target until its outcome is known.
    MemoryToolRequested {
        id: String,
        name: String,
        target: Option<String>,
        heading: String,
    },
    /// The script a `run_script` request was made with. Follows the
    /// request's `ToolRequested`.
    ToolScript {
        id: String,
        script: String,
    },
    ToolCallProgress {
        id: String,
        name: Option<String>,
        arguments_bytes: usize,
    },
    ToolOutputDelta {
        id: String,
        chunk: String,
    },
    /// Output as the tool's record holds it from `offset` on. It takes the
    /// place of whatever the row held from there, so a row that already
    /// received the same output as it was written shows it once.
    ToolOutputAt {
        id: String,
        offset: usize,
        chunk: String,
    },
    ToolCompleted {
        id: String,
        name: String,
        status: String,
        output: String,
        diff: Option<String>,
        kind: Option<String>,
    },
    /// Calls whose turn ended before they did, as the runtime's record has
    /// them: the row of each that still runs ends as the call did. A call
    /// with no row gets none.
    CallsEndedWithTheirTurn(Vec<crate::surface_projection::CallEndedWithItsTurn>),
    PlanUpdated {
        explanation: Option<String>,
        plan: Vec<PlanItem>,
    },
    WorkflowTasksUpdated(Vec<deepanvil_core::task_types::BackgroundTaskSummary>),
    /// Task state from an inactive attachment. It updates the agent dock but
    /// must not replace the visible child conversation transcript.
    BackgroundTasksUpdated(Vec<deepanvil_core::task_types::BackgroundTaskSummary>),
    TaskStatusUpdated(deepanvil_core::task_types::BackgroundTaskSummary),
    BackgroundTaskOutputAttached {
        task_id: String,
    },
    /// Result of a checkpoint-backed child transcript read. The payload is
    /// deliberately typed so the renderer never needs to inspect runtime
    /// stores or continuation paths.
    TaskTranscriptResult {
        request: TaskTranscriptRequest,
        result: TaskTranscriptResult,
    },
    /// The main conversation's background commands, and a page of one.
    TerminalRead {
        request: TerminalReadRequest,
        result: Result<TerminalReadResult, String>,
    },
    /// Whether a background command was stopped: `false` when it had ended.
    TerminalStopped {
        task_id: String,
        result: Result<bool, String>,
    },
    WorkflowNotification {
        id: String,
        notice: WorkflowResultNotice,
        status: String,
        summary: String,
    },
    ApprovalNeeded {
        key: TuiInteractionKey,
        tool: String,
        target: Option<String>,
        preview: Option<String>,
        /// The runtime says this call is to an MCP tool whose definition
        /// changed since the person last confirmed it. Only the person may
        /// answer it: no session "always allow" does, whatever the MCP
        /// catalog says yet.
        mcp_definition_changed: bool,
    },
    SurfaceRequestSettled(String),
    OperationReleased,
    PermissionApprovalNeeded {
        key: TuiInteractionKey,
        tool: String,
        target: Option<String>,
        preview: Option<String>,
        permission_kind: RuntimePermissionRequestKind,
    },
    UserInputRequested {
        key: TuiInteractionKey,
        questionnaire: TuiUserInputQuestionnaire,
    },
    McpElicitationRequested {
        key: TuiInteractionKey,
        server_name: String,
        mode: TuiMcpElicitationMode,
        message: String,
        url: Option<String>,
        requested_schema_json: Option<String>,
    },
    HistoryLoaded {
        agent_lines: crate::subagent_lines::AnnouncedAgentLines,
        messages: Vec<ChatMessage>,
        plan: Option<(Option<String>, Vec<PlanItem>)>,
        label: String,
    },
    ConversationReprojected {
        agent_lines: crate::subagent_lines::AnnouncedAgentLines,
        messages: Vec<ChatMessage>,
        plan: Option<(Option<String>, Vec<PlanItem>)>,
    },
    /// The conversation a rewind or Esc kept, read again from the surface
    /// after the runtime removed the turns it cut.
    ConversationRewound {
        cursor: deepanvil_runtime::surface::SurfaceCursor,
        agent_lines: crate::subagent_lines::AnnouncedAgentLines,
        messages: Vec<ChatMessage>,
        plan: Option<(Option<String>, Vec<PlanItem>)>,
    },
    /// Authoritative ACP replica replacement; preserves live interaction state.
    AcpTranscriptSynced {
        messages: Vec<ChatMessage>,
    },
    AcpMetricsUpdated(AcpMetricsSnapshot),
    NewSessionStarted,
    WorkspaceFolder {
        path: PathBuf,
    },
    WorkspaceStatusRead {
        path: PathBuf,
        status: crate::workspace_status::WorkspaceStatus,
    },
    SessionProjectionReset(Box<crate::surface_projection::SurfaceProjectionState>),
    ReturnedMainProjection(
        Box<crate::surface_projection::SurfaceProjectionState>,
        Option<LifecycleDelivery>,
    ),
    /// Opens a finished task's read-only view without a live child subscription.
    FinishedChildProjection {
        task_id: String,
        main_status: crate::types::SideParentStatus,
        projection: Option<Box<crate::surface_projection::SurfaceProjectionState>>,
        closed_queue: Option<deepanvil_runtime::prompt_queue::PromptQueueSnapshot>,
    },
    /// Installs a live child projection. Subscription recovery keeps the
    /// existing input context and sends no `input_context`.
    ChildProjectionReset {
        task_id: String,
        main_status: Option<SideParentStatus>,
        projection: Box<crate::surface_projection::SurfaceProjectionState>,
        input_context: Option<ChildInputContext>,
    },
    SavedSessionsUpdated {
        sessions: Vec<deepanvil_runtime::history::SessionSummary>,
        next_offset: Option<usize>,
        backfill_complete: bool,
        notice: String,
    },
    SavedSessionActionFailed(String),
    StartupWarning(String),
    Notice(String),
    /// The runtime would not move the running turn to the background: the
    /// turn goes on in the foreground, and the text says why.
    TurnKeptInForeground(String),
    /// A round of a turn the runtime started by itself (the next queued
    /// message, or a wake for background agents that finished); `turn_id`
    /// names the turn, the same for each of its rounds.
    RuntimeTurnStarted {
        turn_id: String,
        wake: Option<deepanvil_runtime::runtime_host::RuntimeWake>,
