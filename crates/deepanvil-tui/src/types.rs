use crate::command_surface::{CommandSurface, ConfirmRequest};
use crate::surface_view::SurfaceGeometry;
use crossbeam_channel as mpsc;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
#[cfg(test)]
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::conversation::ConversationTarget;
#[cfg(test)]
use deepanvil_core::cost_types::UsageTotals;
#[cfg(test)]
use deepanvil_core::goal_types::ThreadGoal;
use deepanvil_core::mcp_types::McpServerConfig;
#[cfg(test)]
use deepanvil_core::plan_types::PlanItem;
use deepanvil_core::proposed_plan::ProposedPlanStreamParser;
use deepanvil_core::rewind::{RewindCheckpointView, RewindMode, RewindReport};
use deepanvil_core::task_types::BackgroundTaskSummary;
use deepanvil_file_search::{SearchPhase, SearchProgress};
use deepanvil_mcp::oauth::McpLoginCancel;
use deepanvil_runtime::mentions::{MentionBindings, MentionCandidate};
use deepanvil_runtime::onboarding::FirstRunState;
use deepanvil_runtime::runtime_permission::RuntimePermissionRequestKind;
use deepanvil_runtime::surface::SurfaceOperationId;

use crate::agent_workspace::AgentWorkspaceState;
use crate::composer_images::{ComposerImageAttachment, ComposerImageState};
use crate::diagnostics::{DiagnosticContext, TuiDiagnostic};
use crate::edit_highlight::EditHighlightState;
#[cfg(test)]
use crate::edit_highlight::parsed_diff_structure_matches_target;
use crate::image_preview::{ImageHitArea, ImageRenderState, ImageViewerState};
use crate::input_history::load_input_history;
use crate::interaction_state::InteractionState;
use crate::plan_panel::PlanPanelState;
use crate::queued_input::{HeldSubmission, QueuedSubmissionState};
#[cfg(test)]
use crate::surface_projection::SurfaceProjectionState;
use crate::surface_projection::{
    McpCatalogView, McpServerStatusView, SurfaceGoalProjectionState, SurfaceMetricsState,
    SurfaceOperationProjectionState, SurfaceSessionProjectionState,
    SurfaceWorkflowTaskProjectionState,
};
use crate::transcript_hit::{CollapsibleHitArea, is_collapsible};
use crate::transcript_state::{ChatMessage, TranscriptState};
use crate::transcript_view::TranscriptRenderCache;
#[cfg(test)]
use crate::transcript_view::TranscriptRenderContext;
use crate::user_input_dialog::UserInputDialog;
use crate::viewport_state::{CopyNotice, ViewportState};
use crate::welcome_art::WelcomeArtAnimation;
#[cfg(test)]
use crate::workflow_panel::sort_workflow_tasks_for_panel;
use crate::workflow_panel::{WorkflowPanelState, push_pending_workflow_notification_unique};
use crate::workspace_status::GitIdentity;

use crate::interaction_state::PendingInteractionSubmission;
use crate::protocol::{
    PendingWorkflowNotification, SessionAttachmentId, SubmitToken, TaskTranscriptRequest,
    TaskTranscriptResult, TuiInteractionKey, UserAction,
};

/// Local read-only state for the child transcript detail view. The runtime
/// remains the source of truth; this cache only remembers the latest request
/// and typed reply for rendering and stale-response handling.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct TaskTranscriptViewState {
    pub(crate) request: TaskTranscriptRequest,
    pub(crate) result: Option<TaskTranscriptResult>,
    pub(crate) scroll: u16,
}

/// What the recap strip under the transcript (and its detail panel) shows.
/// Display-only: none of it reaches the transcript, scrollback or runtime.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum RecapState {
    #[default]
    Hidden,
    /// `/recap` was sent and the controller has not started a request yet.
    Requested,
    Pending {
        request_id: deepanvil_runtime::recap::RecapRequestId,
        attachment: SessionAttachmentId,
        source: deepanvil_runtime::recap::RecapSourceFence,
        trigger: deepanvil_runtime::recap::RecapTrigger,
    },
    Ready {
        attachment: SessionAttachmentId,
        source: deepanvil_runtime::recap::RecapSourceFence,
        text: String,
        usage: deepanvil_runtime::recap::RecapUsage,
        transcript_index: Option<usize>,
    },
    Failed {
        attachment: SessionAttachmentId,
        source: deepanvil_runtime::recap::RecapSourceFence,
        message: String,
    },
    /// Why `/recap` could not run just now.
    Notice(String),
}
#[derive(Debug, Clone, Default)]
pub struct PendingWorkflowNotificationQueue {
    inner: Arc<Mutex<VecDeque<PendingWorkflowNotification>>>,
}

impl PendingWorkflowNotificationQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_unique(&self, notification: PendingWorkflowNotification) -> bool {
        let Ok(mut queue) = self.inner.lock() else {
            return false;
        };
        push_pending_workflow_notification_unique(&mut queue, notification)
    }

    pub fn drain_into(&self, target: &mut VecDeque<PendingWorkflowNotification>) {
        let Ok(mut queue) = self.inner.lock() else {
            return;
        };
        while let Some(notification) = queue.pop_front() {
            target.push_back(notification);
        }
    }

    pub fn pop_notification(&self) -> Option<PendingWorkflowNotification> {
        self.inner.lock().ok()?.pop_front()
    }

    pub fn is_empty(&self) -> bool {
        self.inner
            .lock()
            .map(|queue| queue.is_empty())
            .unwrap_or(true)
    }

    pub fn clear(&self) {
        if let Ok(mut queue) = self.inner.lock() {
            queue.clear();
        }
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .map(|queue| queue.len())
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub fn pop_front(&self) -> Option<PendingWorkflowNotification> {
        self.inner.lock().ok()?.pop_front()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppStatus {
    Setup,
    Idle,
    Running,
    Compacting,
    WaitingApproval,
    WaitingUserInput,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SideParentStatus {
    Idle,
    Running,
    NeedsApproval,
    NeedsInput,
    Finished,
    Failed,
    Interrupted,
    Closed,
}

impl SideParentStatus {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Idle => "main idle",
            Self::Running => "main running",
            Self::NeedsApproval => "main needs approval",
            Self::NeedsInput => "main needs input",
            Self::Finished => "main finished",
            Self::Failed => "main failed",
            Self::Interrupted => "main interrupted",
            Self::Closed => "main closed",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SideConversationUiState {
    pub(crate) parent_thread_id: String,
    pub(crate) parent_title: String,
    pub(crate) parent_status: SideParentStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanApprovalDialog {
    pub plan: String,
    pub selected: usize,
}

/// The entry of `configs` for the MCP server the catalog names `server`:
/// the one whose name is `server` once made canonical. `None` when no
/// entry, or more than one, is.
pub(crate) fn mcp_server_config_in<'a>(
    configs: &'a [McpServerConfig],
    server: &str,
) -> Option<&'a McpServerConfig> {
    let mut entries = configs
        .iter()
        .filter(|config| deepanvil_mcp::canonical_server_name(&config.name) == server);
    let entry = entries.next()?;
    entries.next().is_none().then_some(entry)
}

/// What the user calls the MCP server the catalog names `server`: the name
/// its entry in `configs` gives it, as `deepanvil mcp list` shows it, or else the
/// catalog's.
pub(crate) fn mcp_config_name<'a>(configs: &'a [McpServerConfig], server: &'a str) -> &'a str {
    mcp_server_config_in(configs, server).map_or(server, |config| config.name.as_str())
}

/// Centered confirmation for a file restore.
#[derive(Debug, Clone)]
pub(crate) struct RewindState {
    pub(crate) checkpoint: Option<RewindCheckpointView>,
    pub(crate) mode: RewindMode,
    pub(crate) report: RewindReport,
    pub(crate) selected: usize,
    pub(crate) show_preview: bool,
    pub(crate) preview_scroll: usize,
    pub(crate) pending: bool,
    pub(crate) error: Option<String>,
}

#[cfg(test)]
impl RewindState {
    pub(crate) fn new(checkpoint: Option<RewindCheckpointView>) -> Self {
        Self {
            checkpoint,
            mode: RewindMode::Both,
            report: RewindReport::default(),
            selected: 0,
            show_preview: false,
            preview_scroll: 0,
            pending: false,
            error: None,
        }
    }
}

/// A server as `/mcp` lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct McpPanelServer {
    /// The catalog's name for the server, which keys its tools, prompts,
    /// config entry and running action.
    pub(crate) key: String,
    /// What the panel calls it: the name its config entry gives it.
    pub(crate) name: String,
    pub(crate) status: McpServerStatusView,
}

/// A reconnect, login or logout `/mcp` runs for a server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum McpActionInFlight {
    Reconnecting,
    /// Logging in, with the authorization url once the login has asked the
    /// browser to open it. `l` again stops it with `cancel` until the browser
    /// comes back with a code; from then on it finishes, reconnect included.
    LoggingIn {
        authorization_url: Option<String>,
        cancel: McpLoginCancel,
    },
    LoggingOut,
}

/// An MCP prompt run in the conversation `attachment`, whose expansion has
/// not come back yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingMcpPrompt {
    pub(crate) target: crate::protocol::SubmissionTarget,
    /// What its run and its expansion carry, to find each other by.
    pub(crate) token: u64,
    pub(crate) attachment: Option<crate::protocol::SessionAttachmentId>,
    /// `/mcp__{server}__{prompt}`.
    pub(crate) command: String,
    /// `Esc` cancelled it: its expansion is dropped when it comes.
    pub(crate) cancelled: bool,
}

impl McpActionInFlight {
    /// What `/mcp` shows as the server's status while the action runs.
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::Reconnecting => "reconnecting…",
            Self::LoggingIn { cancel, .. } if cancel.is_cancelled() => "cancelling login…",
            Self::LoggingIn { cancel, .. } if cancel.is_finishing() => "finishing login…",
            Self::LoggingIn { .. } => "waiting for browser login… (l to cancel)",
            Self::LoggingOut => "logging out…",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FullAccessConfirmation {
    pub reply_id: Option<u64>,
    pub selected: usize,
    pub model: Option<String>,
    pub reasoning_effort: Option<deepanvil_core::config::ReasoningEffort>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalOption {
    /// Approve this single call.
    Once,
    /// Approve and remember this tool for the rest of the session.
    AlwaysTool,
    /// Approve and remember this tool + target for the rest of the session.
    AlwaysTarget,
    /// Approve, remember this tool + target for the session, and save an
    /// allow rule with the target as its pattern to the user config.
    AlwaysTargetSaved,
    /// MCP and computer tools: approve, remember this tool for the rest of
    /// the session, and save an allow rule to the user config so future
    /// sessions skip the prompt too. The computer rule covers every app
    /// with the pattern `*`, so password entry keeps its own approval.
    AlwaysToolSaved,
    /// MCP tools only: approve, remember every tool on this server for the
    /// rest of the session, and save a server-wide allow rule to the user
    /// config.
    AlwaysServerSaved,
    /// Reject this call.
    Deny,
}

impl ApprovalOption {
    pub fn key(self) -> char {
        match self {
            ApprovalOption::Once => '1',
            ApprovalOption::AlwaysTarget => '2',
            ApprovalOption::AlwaysTool => '3',
            ApprovalOption::Deny => '4',
            ApprovalOption::AlwaysToolSaved => '5',
            ApprovalOption::AlwaysServerSaved => '6',
            ApprovalOption::AlwaysTargetSaved => '7',
        }
    }

    pub fn legacy_key(self) -> char {
        match self {
            ApprovalOption::Once => 'y',
            ApprovalOption::AlwaysTool => 'a',
            ApprovalOption::AlwaysTarget => 'A',
            ApprovalOption::Deny => 'n',
            ApprovalOption::AlwaysToolSaved => '5',
            ApprovalOption::AlwaysServerSaved => '6',
            ApprovalOption::AlwaysTargetSaved => '7',
        }
    }

    pub fn matches_key(self, key: char) -> bool {
        key == self.key() || key == self.legacy_key()
    }

    pub fn label(self) -> &'static str {
        match self {
            ApprovalOption::Once => "allow this once",
            ApprovalOption::AlwaysTool => "allow for this session",
            ApprovalOption::AlwaysTarget => "always allow this exact call",
            ApprovalOption::AlwaysToolSaved => "always allow this tool (saved)",
            ApprovalOption::AlwaysServerSaved => "always allow this server (saved)",
            ApprovalOption::AlwaysTargetSaved => "always allow this target (saved)",
            ApprovalOption::Deny => "deny",
        }
    }

    /// Whether choosing this option lets the tool run.
    pub fn is_approve(self) -> bool {
        !matches!(self, ApprovalOption::Deny)
    }
}

#[derive(Debug, Clone)]
pub struct ApprovalDialog {
    pub id: String,
    pub interaction: Option<TuiInteractionKey>,
    pub tool: String,
    pub target: Option<String>,
    pub permission_kind: Option<RuntimePermissionRequestKind>,
    pub background_task_id: Option<String>,
    /// On a parked call's card that shows what changed in its MCP tool, the
    /// digest of that changed definition: allowing the card gives it back,
    /// which confirms the definition. A card that does not show the change
    /// has none, and its call asks again when it goes on.
    pub shown_mcp_definition_digest: Option<String>,
    pub selected: usize,
    pub options: Vec<ApprovalOption>,
    pub diff: Option<String>,
    /// First diff line the preview shows: PgUp/PgDn page through a diff the
    /// panel can't hold at once.
    pub diff_scroll: usize,
}

impl ApprovalDialog {
    /// A card the person confirms or refuses, with what it would do shown in
    /// full: a recurring task, or a memory change in a turn that read
    /// external content. It offers no "always", no session grant answers it,
    /// and refusing it lets the turn go on.
    pub(crate) fn is_confirmation_preview(tool: &str, preview: Option<&str>) -> bool {
        matches!(tool, "schedule" | "memory_write") && preview.is_some()
    }

    pub(crate) fn is_confirmation_card(&self) -> bool {
        Self::is_confirmation_preview(&self.tool, self.diff.as_deref())
    }

    /// Tools whose target is inherently dynamic (e.g. search queries) —
    /// the "always allow this exact call" option would never match again,
    /// so we hide it to reduce noise.
    const DYNAMIC_TARGET_TOOLS: &[&str] = &["web_search", "search", "grep"];

    /// Returns the set of options to display. An MCP tool call (`mcp__<server>__<tool>`)
    /// always gets the same five options, in place of `AlwaysTarget`: an MCP
    /// call's target is its own tool name, so remembering it adds nothing to
    /// `AlwaysTool`, and the two saved options, persisted to the user config, take its place.
    /// Computer approvals offer session and saved grants for the app; grants
    /// for every app are only offered when the app cannot run commands.
    /// Missing app targets and secure-field input only offer a single approval
    /// or denial. One of the user's existing windows offers only this call or this session.
    /// For every other tool, `AlwaysTarget` is only shown when a target is
    /// present AND the tool is likely to be called again with the same
    /// target (e.g. reading a fixed file path).
    pub fn options_for(tool: &str, target: Option<&str>) -> Vec<ApprovalOption> {
        if tool == "computer" {
            let target = target.map(deepanvil_core::computer_apps::ComputerTarget::parse);
            return match target {
                None => vec![ApprovalOption::Once, ApprovalOption::Deny],
                Some(target) if target.secure => vec![ApprovalOption::Once, ApprovalOption::Deny],
                // One of the user's own windows: this call or this session; a
                // window id does not outlive its app, so nothing is saved.
                Some(target) if target.window.is_some() => vec![
                    ApprovalOption::Once,
                    ApprovalOption::AlwaysTarget,
                    ApprovalOption::Deny,
                ],
                Some(target) if deepanvil_core::computer_apps::runs_commands(&target.app) => vec![
                    ApprovalOption::Once,
                    ApprovalOption::AlwaysTarget,
                    ApprovalOption::AlwaysTargetSaved,
                    ApprovalOption::Deny,
                ],
                Some(_) => vec![
                    ApprovalOption::Once,
                    ApprovalOption::AlwaysTarget,
                    ApprovalOption::AlwaysTool,
                    ApprovalOption::AlwaysTargetSaved,
                    ApprovalOption::AlwaysToolSaved,
                    ApprovalOption::Deny,
                ],
            };
        }
        if deepanvil_core::mcp_types::mcp_tool_server(tool).is_some() {
            return vec![
                ApprovalOption::Once,
                ApprovalOption::AlwaysTool,
                ApprovalOption::AlwaysToolSaved,
                ApprovalOption::AlwaysServerSaved,
                ApprovalOption::Deny,
            ];
        }

        let show_always_target =
            target.is_some() && !Self::DYNAMIC_TARGET_TOOLS.iter().any(|t| tool.contains(t));

        if show_always_target {
            vec![
                ApprovalOption::Once,
                ApprovalOption::AlwaysTarget,
                ApprovalOption::AlwaysTool,
                ApprovalOption::Deny,
            ]
        } else {
            vec![
                ApprovalOption::Once,
                ApprovalOption::AlwaysTool,
                ApprovalOption::Deny,
            ]
        }
    }

    pub fn current(&self) -> ApprovalOption {
        self.options
            .get(self.selected)
            .copied()
            .unwrap_or(ApprovalOption::Deny)
    }

    pub fn option_for_key(&self, key: char) -> Option<ApprovalOption> {
        self.options
            .iter()
            .copied()
            .find(|option| option.matches_key(key))
    }

    pub fn title(&self) -> &'static str {
        match self.permission_kind {
            Some(RuntimePermissionRequestKind::NetworkBlock) => " Network Permission Required ",
            Some(RuntimePermissionRequestKind::CapabilityBoundary) => " Capability Boundary ",
            None => " Approval Required ",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PanelMode {
    Conversation,
    Agents,
}

#[derive(Debug, Clone)]
pub struct SlashMenuItem {
    pub command: String,
    pub description: String,
}

#[derive(Debug, Clone)]
pub struct SlashMenu {
    pub items: Vec<SlashMenuItem>,
    pub selected: usize,
}

#[derive(Debug, Clone, Default)]
pub struct MentionPopupState {
    pub candidates: Vec<MentionCandidate>,
    pub selected: usize,
    pub selected_identity: Option<String>,
    pub manual_selection: bool,
    pub sigil: Option<deepanvil_runtime::mentions::MentionSigil>,
    pub phase: Option<SearchPhase>,
    pub progress: SearchProgress,
    pub pending_query: Option<String>,
    pub dismissed_query: Option<String>,
}

impl MentionPopupState {
    pub(crate) fn clear_projection(&mut self) {
        self.candidates.clear();
        self.selected = 0;
        self.selected_identity = None;
        self.manual_selection = false;
        self.phase = None;
        self.progress = SearchProgress::default();
        self.pending_query = None;
    }
}

pub(crate) enum EditorOrigin {
    Review,
    Memory(String),
}

pub struct AppState {
    pub(crate) conversation_target: ConversationTarget,
    pub(crate) transcript: TranscriptState,
    pub(crate) welcome_art: WelcomeArtAnimation,
    pub(crate) image_viewer: Option<ImageViewerState>,
    pub(crate) pending_tool_image_call_id: Option<String>,
    pub(crate) image_renderer: ImageRenderState,
    pub(crate) image_hit_areas: Vec<ImageHitArea>,
    pub(crate) collapsible_hit_areas: Vec<CollapsibleHitArea>,
    pub(crate) agent_hit_areas: Vec<crate::agent_workspace::AgentHitArea>,
    pub status: AppStatus,
    pub running_started_at: Option<Instant>,
    pub(crate) viewport: ViewportState,
    pub app_version: String,
    pub model_name: String,
    pub reasoning_effort: deepanvil_core::config::ReasoningEffort,
    pub approval_mode: ApprovalMode,
    pub pre_plan_approval_mode: Option<ApprovalMode>,
    pub(crate) settings_receipts:
        HashMap<u64, crate::full_access_confirmation_actions::SettingsReceipt>,
    pub cwd: String,
    /// The launch project's folder. It stays fixed when the conversation changes.
    pub(crate) project_path: String,
    /// The conversation's absolute folder. `cwd` is how the status bar shows it.
    pub(crate) workspace_path: String,
    pub(crate) surface_session: SurfaceSessionProjectionState,
    pub(crate) main_session_behind_child: SurfaceSessionProjectionState,
    pub(crate) side_conversation: Option<SideConversationUiState>,
    pub(crate) side_conversation_visible: bool,
    pub(crate) active_session_attachment: Option<SessionAttachmentId>,
    pub(crate) lifecycle_cursor: Option<crate::protocol::LifecycleDelivery>,
    pub(crate) workspace_git: Option<GitIdentity>,
    #[allow(dead_code)]
    pub event_tx: mpsc::Sender<UserAction>,
    pub(crate) console_event_tx: Option<mpsc::Sender<crate::protocol::TuiEvent>>,
    pub approval_dialog: Option<ApprovalDialog>,
    pub plan_approval_dialog: Option<PlanApprovalDialog>,
    /// The `/rewind` picker, while it is open.
    pub(crate) rewind: Option<RewindState>,
    /// The MCP servers of the thread in view, with their tools and prompts,
    /// from its latest projection; before a thread, those that started with
    /// the TUI, as they stand.
    pub(crate) mcp_catalog: McpCatalogView,
    /// Whether a thread's catalog has been in view: from then on, it is the
    /// one `/mcp` shows.
    pub(crate) surface_mcp_catalog_applied: bool,
    /// The MCP server entries of the TUI's config when `/mcp` last opened:
    /// the panel names servers and shows tool filters from them, and logs
    /// in and out with them.
    pub(crate) mcp_server_configs: Vec<McpServerConfig>,
    /// The reconnect, login or logout `/mcp` still runs for a server, by the
    /// server's catalog name. Each worker's `McpActionFinished` clears its
    /// entry, however the action went.
    pub(crate) mcp_actions_in_flight: std::collections::HashMap<String, McpActionInFlight>,
    /// The MCP prompts run whose expansions have not come back, oldest
    /// first.
    pub(crate) pending_mcp_prompts: Vec<PendingMcpPrompt>,
    /// The token the next MCP prompt run gets.
    pub(crate) next_mcp_prompt_token: u64,
    /// The session belongs to a daemon this TUI attached to (`deepanvil attach`),
    /// whose MCP servers it cannot manage.
    pub(crate) attached_session: bool,
    pub full_access_confirmation: Option<FullAccessConfirmation>,
    pub(crate) command_surface: Option<CommandSurface>,
    pub(crate) schedule_run_visit: Option<crate::surfaces::schedule::RunVisit>,
    pub(crate) schedule_parent_composer:
        Option<crate::runtime_event_actions::ScheduleParentComposer>,
    pub(crate) console: Option<crate::console::ConsoleState>,
    pub(crate) preview_load: Option<u64>,
    pub(crate) catalog_read: Option<u64>,
    pub(crate) review_work: Option<u64>,
    pub(crate) side_draft_projection: Option<(String, String)>,
    pub(crate) conversation_drafts:
        std::collections::HashMap<String, crate::queued_input::QueuedComposerState>,
    pub(crate) review_comment_waits_for_enter: bool,
    pub(crate) review_editor: Option<(crate::console::review::EditorCommand, EditorOrigin)>,
    pub(crate) review_write: Option<crate::console::review::PendingWrite>,
    pub(crate) confirm: Option<ConfirmRequest>,
    pub(crate) confirm_visible: bool,
    pub(crate) confirm_body_scroll: usize,
    pub(crate) surface_geometry: Option<SurfaceGeometry>,
    pub(crate) painted_surface_area: Option<ratatui::layout::Rect>,
    pub(crate) user_input_dialog: Option<UserInputDialog>,
    pub(crate) interaction: InteractionState,
    /// Tool / "tool\u{0}target" keys the user chose to always allow this
    /// session. Checked when a new approval arrives so the dialog is skipped.
    pub approval_allowlist: std::collections::HashSet<String>,
    /// Parked background tool calls already resumed on the session's policy.
    /// Kept for the conversation in view only: some providers name the calls
    /// of every conversation the same.
    pub(crate) continued_background_approvals: std::collections::HashSet<String>,
    /// Parked calls the mode let go on but could not: they wait for the
    /// person, and the mode does not try again. Kept for the conversation in
    /// view only, as `continued_background_approvals` is.
    pub(crate) calls_the_mode_could_not_let_go: std::collections::HashSet<String>,
    /// Whether the settings of the conversation in view have reached the
    /// view since it came into view: until they have, the approval mode
    /// here is the config's or another conversation's, and no parked call
    /// goes on by itself.
    pub(crate) conversation_settings_in_view: bool,
    /// Parked calls whose card was opened by itself or answered: a call of
    /// a turn in the foreground that parks opens its card once, and waits
    /// in the dock if the person closes it. Kept for the conversation in
    /// view only, as `continued_background_approvals` is.
    pub(crate) asked_parked_calls: std::collections::HashSet<String>,
    /// The main conversation the sets above were kept for.
    pub(crate) parked_calls_conversation: Option<String>,
    /// The definition of each changed MCP tool the person accepted last in
    /// `/mcp` this session, by tool: a call parked on it no longer waits for
    /// the person on its account. One accepted before it no longer counts.
    pub(crate) accepted_mcp_definitions: std::collections::HashMap<String, String>,
    /// Parked calls to an MCP tool the person accepted another definition
    /// of while the call waited: the definition the call parked with is not
    /// the one trusted now, so it waits for the person. By turn and call:
    /// another conversation's call may have the same id, and the call still
    /// waits when its conversation is in view again.
    pub(crate) parked_on_a_replaced_definition: std::collections::HashSet<(String, String)>,
    /// The user just denied an approval, so the turn's "approval required"
    /// stop is their answer, not a failure to ask.
    pub(crate) denied_approval_stops_turn: bool,
    /// The turn the runtime last started by itself, so its later tool rounds
    /// are not taken for a new turn.
    pub(crate) runtime_turn_id: Option<String>,
    /// The conversation `--resume` or `--continue` named has not loaded: its
    /// history, when it comes, takes the place of what the conversation
    /// shows, and the prompt given with it is sent then. What the user sends
    /// meanwhile is held in `held_submissions`.
    pub(crate) startup_history_pending: bool,
    /// A turn was started between turns, with a message sent then, the prompt
    /// given on the command line after the resumed history loaded, or the
    /// first message held, and it is not active yet; the token is the name
    /// the submit that started it carries. What the user sends is held,
    /// until the operation of that submit is active
    /// (`TuiEvent::OperationActive` with the token) and a message can be
    /// queued behind it, or until it is known that it will not be
    /// (`TuiEvent::TurnNotStarted` with the token). The events of any other
    /// submit or operation, which come in the controller's own order, change
    /// nothing. Sent at once, a message took the controller's line behind
    /// the whole turn, where nothing shows it, and one sent a moment later,
    /// once the turn was active, the runtime's queue ahead of it.
    pub(crate) awaited_turn: Option<SubmitToken>,
    pub(crate) optimistic_submit: Option<(SubmitToken, u64)>,
    pub(crate) returned_queue_entries: HashSet<deepanvil_runtime::prompt_queue::QueuedSubmissionId>,
    pub(crate) returned_queue_notices: Vec<String>,
    /// Since when the TUI has sat idle with `awaited_turn` still set, for
    /// [`crate::idle_submit_actions::release_stale_turn_hold`].
    pub(crate) turn_hold_idle_since: Option<std::time::Instant>,
    /// How many tokens have been given to submits.
    pub(crate) next_submit_token: u64,
    /// What the user sent while the hold lasted, in order.
    pub(crate) held_submissions: Vec<HeldSubmission>,
    pub setup_step: u8,
    pub setup_selection: u8,
    /// Runtime-owned first-run disclosure state. The TUI may render and
    /// acknowledge it, but never mutates folder trust as a side effect.
    pub(crate) first_run: Option<FirstRunState>,
    pub(crate) first_run_error: Option<String>,
    pub input_history: Vec<String>,
    pub(crate) pending_pastes: Vec<(String, String)>,
    /// The draft Esc or Ctrl+U last cleared, with its pastes, images and
    /// mentions: ↑ on the empty composer brings it back, and sending a
    /// message forgets it.
    pub(crate) cleared_draft: Option<crate::queued_input::QueuedComposerState>,
    /// What of the drafts and of the texts cut or copied the person did not
    /// type, so that an undo, a redo or a yank brings it back untyped.
    pub(crate) untyped_memory: crate::untyped_memory::UntypedMemory,
    pub(crate) composer_images: ComposerImageState,
    pub(crate) queued_submission: QueuedSubmissionState,
    pub(crate) alarms: Option<deepanvil_runtime::AlarmsView>,
    pub(crate) schedules: Option<deepanvil_runtime::schedules::SchedulesView>,
    pub(crate) schedule_now_ms: Option<Box<dyn Fn() -> Option<i64> + Send>>,
    pub(crate) alarm_now_ms: Option<Box<dyn Fn() -> Option<i64> + Send>>,
    #[cfg(test)]
    pub(crate) alarm_time_zone: Option<chrono::FixedOffset>,
    pub history_cursor: Option<usize>,
    pub draft_before_history: Option<String>,
    /// The bindings of `draft_before_history`, with what of it the person
    /// did not type.
    pub(crate) bindings_before_history: Option<MentionBindings>,
    pub last_ctrl_c: Option<Instant>,
    pub last_completed_at: Option<Instant>,
    pub(crate) surface_metrics: SurfaceMetricsState,
    pub(crate) provider_retry: Option<deepanvil_core::provider_types::ProviderRetry>,
    pub(crate) workflow_provider_retries:
        BTreeMap<SurfaceOperationId, deepanvil_core::provider_types::ProviderRetry>,
    pub slash_menu: Option<SlashMenu>,
    pub(crate) slash_menu_filter: String,
    pub mention: MentionPopupState,
    pub mention_bindings: MentionBindings,
    pub atomic_skill_tokens: MentionBindings,
    pub(crate) plan_panel: PlanPanelState,
    pub(crate) surface_goal: SurfaceGoalProjectionState,
    pub(crate) surface_operation: SurfaceOperationProjectionState,
    pub(crate) surface_workflow_tasks: SurfaceWorkflowTaskProjectionState,
    /// Parent/root task snapshot retained while a child conversation is
    /// visible. Child projections are merged into this list for the agent
    /// dock instead of replacing sibling activity.
    pub(crate) background_workflow_tasks: Vec<BackgroundTaskSummary>,
    /// Latest task snapshot from the focused child surface. This remains
    /// separate from the parent baseline so either attachment can refresh
    /// without resurrecting stale tasks from the other.
    pub(crate) focused_workflow_tasks: Vec<BackgroundTaskSummary>,
    /// How the shell commands that outlived their calls ended, and which of
    /// them this DeepAnvil saw running; the ends are written into the rows that
    /// still show them running.
    pub(crate) command_ends: crate::command_ends::CommandEnds,
    pub recovery_prompt_visible: bool,
    pub recovery_prompt_selected: usize,
    pub panel_mode: PanelMode,
    pub(crate) workflow_panel: WorkflowPanelState,
    pub(crate) agent_workspace: AgentWorkspaceState,
    pub(crate) agent_dock_selected_task_id: Option<String>,
    /// What the main conversation is doing while a child's is on screen;
    /// `None` when main itself is on screen.
    pub(crate) main_behind_child: Option<SideParentStatus>,
    pub(crate) pending_console_command: Option<(crate::protocol::OptimisticCommand, AppStatus)>,
    pub(crate) finished_child: bool,
    pub(crate) child_queue: QueuedSubmissionState,
    pub(crate) returned_child_edit: Option<crate::queued_input::QueuedComposerState>,
    pub(crate) child_input: Option<crate::protocol::ChildInputContext>,
    pub(crate) child_mcp_catalog: McpCatalogView,
    /// Whether `/tasks` has expanded the background-task dock in the
    /// activity area above the composer. Distinct from `panel_mode`: the
    /// dock stays layered above the transcript instead of replacing it.
    pub tasks_dock_expanded: bool,
    pub(crate) announced_startup_warnings: std::collections::HashSet<String>,
    pub(crate) announced_subagent_batches: std::collections::HashSet<String>,
    pub(crate) announced_subagent_terminals: std::collections::HashSet<String>,
    pub(crate) task_transcript: Option<TaskTranscriptViewState>,
    pub(crate) recap: RecapState,
    pub(crate) focus_cycle: u64,
    pub pending_workflow_notifications: VecDeque<PendingWorkflowNotification>,
    /// The turn under way, or the one that just ended, has shown a diagnostic
    /// the runtime reported, or the notice shown for it after the user denied
    /// an approval, so its end needs no generic one (see
    /// `TuiEvent::SessionCompleted`). An error the TUI shows for something the
    /// user did (`ChatMessage::Error`) is not one. Cleared when a turn starts
    /// and when one ends.
    pub(crate) turn_diagnostic_seen: bool,
    /// Why the TUI exits on its own, printed once the terminal is restored.
    pub(crate) exit_message: Option<String>,
    /// The terminal hung up: nothing more is drawn on it, and no resume hint
    /// is printed to it.
    pub(crate) terminal_lost: bool,
    pub tick: u64,
    pub(crate) edit_highlights: EditHighlightState,
    /// Current vim mode label for the status bar (e.g. `"NORMAL"`), kept in
    /// sync with the composer's `VimState` by `sync_vim_mode_label`. `None`
    /// when vim mode is off.
    pub vim_mode_label: Option<&'static str>,
}

pub trait ScrollAmount {
    fn as_usize(self) -> usize;
}

impl ScrollAmount for usize {
    fn as_usize(self) -> usize {
        self
    }
}

impl ScrollAmount for u16 {
    fn as_usize(self) -> usize {
        self as usize
    }
}

impl ScrollAmount for u32 {
    fn as_usize(self) -> usize {
        self as usize
    }
}

impl ScrollAmount for i32 {
    fn as_usize(self) -> usize {
        self.max(0) as usize
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlockingLayer {
    Setup,
    FullAccess,
    Approval,
    PlanApproval,
    Recovery,
    Questionnaire,
    ImageViewer,
    Confirm,
    CommandSurface,
}

impl AppState {
    const AUTO_RECAP_QUIET_PERIOD: std::time::Duration = std::time::Duration::from_secs(180);

    pub(crate) fn conversation_target(&self) -> &ConversationTarget {
        &self.conversation_target
    }

    pub(crate) fn main_can_take_action(&self) -> bool {
        let parent_status = if self.conversation_target.task_id().is_some() {
            self.main_behind_child
        } else if self.status != AppStatus::Idle {
            return false;
        } else if self.side_conversation_visible {
            self.side_conversation
                .as_ref()
                .map(|side| side.parent_status)
        } else {
            return true;
        };
        // A closed or unknown parent cannot accept an action from this view.
        matches!(
            parent_status,
            Some(
                SideParentStatus::Idle
                    | SideParentStatus::Finished
                    | SideParentStatus::Failed
                    | SideParentStatus::Interrupted
            )
        )
    }

    pub(crate) fn task_transcript(&self) -> Option<&TaskTranscriptViewState> {
        self.task_transcript.as_ref()
    }

    pub(crate) fn tracks_main_turn_usage(&self) -> bool {
        self.conversation_target == ConversationTarget::Main && !self.side_conversation_active()
    }

    pub(crate) fn main_alarm_view_visible(&self) -> bool {
        self.tracks_main_turn_usage()
            && self.panel_mode == PanelMode::Conversation
            && self.status != AppStatus::Setup
            && (self.console_layout() == crate::console::ConsoleLayout::Off
                || (!crate::ui::command_surface_visible(self)
                    && !self.details_overlay_visible()
                    && self
                        .console
                        .as_ref()
                        .is_some_and(|console| console.preview.active.is_none())))
    }

    pub(crate) fn set_conversation_target(&mut self, target: ConversationTarget) {
        if self.conversation_target != target {
            crate::console::review::conversation_changed(self);
            self.surface_metrics.discard_turn();
        }
        self.finished_child = false;
        self.conversation_target = target;
        if !self.tracks_main_turn_usage() {
            self.alarms = None;
            self.schedules = None;
            self.refresh_agent_display_tasks();
        }
    }

    pub(crate) fn clear_task_transcript(&mut self) {
        self.task_transcript = None;
    }

    pub(crate) fn invalidate_recap(&mut self) {
        self.recap = RecapState::Hidden;
    }

    pub(crate) fn blocking_layer(&self) -> Option<BlockingLayer> {
        // Image viewer keys run in preflight. The remaining layers follow
        // status-key precedence.
        use BlockingLayer::*;
        [
            (self.image_viewer.is_some(), ImageViewer),
            (self.status == AppStatus::Setup, Setup),
            (self.full_access_confirmation.is_some(), FullAccess),
            (self.status == AppStatus::WaitingApproval, Approval),
            (
                self.status == AppStatus::Idle && self.plan_approval_dialog.is_some(),
                PlanApproval,
            ),
            (
                self.status == AppStatus::Idle && self.recovery_prompt_visible,
                Recovery,
            ),
            (self.user_input_dialog.is_some(), Questionnaire),
            (self.rewind.is_some() || self.confirm.is_some(), Confirm),
            (self.command_surface.is_some(), CommandSurface),
        ]
        .into_iter()
        .find_map(|(open, layer)| open.then_some(layer))
    }

    pub(crate) fn clear_command_surface(&mut self) {
        self.command_surface = None;
        self.confirm = None;
        self.confirm_visible = false;
        self.confirm_body_scroll = 0;
        self.surface_geometry = None;
    }

    /// Focus return is only an opportunity for automatic recap.  Keep the
    /// renderer-side gate conservative; the hosted controller still checks
    /// the runtime evidence count and content marker before starting a worker.
    pub(crate) fn can_request_auto_recap(&self, now: std::time::Instant) -> bool {
        self.status == AppStatus::Idle
            && self.recap == RecapState::Hidden
            && self.blocking_layer().is_none()
            && self.task_transcript.is_none()
            && !self.side_conversation_visible
            && self.conversation_target.task_id().is_none()
            && !self
                .workflow_tasks()
                .iter()
                .any(|task| task.status.is_active() || task.status.requires_attention())
            && self
                .last_completed_at
                .and_then(|completed| now.checked_duration_since(completed))
                .is_some_and(|elapsed| elapsed >= Self::AUTO_RECAP_QUIET_PERIOD)
    }

    pub(crate) fn mark_focus_cycle(&mut self) -> u64 {
        self.focus_cycle = self.focus_cycle.wrapping_add(1).max(1);
        self.focus_cycle
    }

    /// The recap to draw. One produced for another attachment -- a side
    /// conversation, a focused child, a session since replaced -- never shows.
    pub(crate) fn visible_recap(&self) -> &RecapState {
        static HIDDEN: RecapState = RecapState::Hidden;
        match &self.recap {
            RecapState::Pending { attachment, .. }
            | RecapState::Ready { attachment, .. }
            | RecapState::Failed { attachment, .. }
                if self.active_session_attachment != Some(*attachment) =>
            {
                &HIDDEN
            }
            recap => recap,
        }
    }

    pub(crate) fn show_recap_in_transcript(&mut self) {
        let RecapState::Ready {
            text,
            transcript_index,
            ..
        } = self.visible_recap()
        else {
            return;
        };
        let text = format!("{}{text}", crate::recap_view::TRANSCRIPT_HEADER);
        if let Some(index) = *transcript_index
            && let Some(ChatMessage::System {
                text: existing,
                expanded,
            }) = self.transcript.messages.get(index)
            && *existing == text
        {
            if !expanded {
                self.toggle_expandable_at(index);
            }
        } else {
            let index = self.transcript.messages.len();
            self.push_message(ChatMessage::System {
                text,
                expanded: true,
            });
            if let RecapState::Ready {
                transcript_index, ..
            } = &mut self.recap
            {
                *transcript_index = Some(index);
            }
        }
        self.scroll_to_bottom();
    }

    pub(crate) fn push_action_receipt(&mut self, text: &str) {
        self.push_notice(crate::command_surface::single_line(text));
    }

    pub(crate) fn push_notice(&mut self, text: String) {
        let before_content = self.transcript.has_only_welcome_notices();
        self.push_message(ChatMessage::System {
            text,
            expanded: false,
        });
        if before_content {
            self.transcript.welcome_notice_count += 1;
        }
    }

    pub(crate) fn begin_recap(
        &mut self,
        request_id: deepanvil_runtime::recap::RecapRequestId,
        attachment: SessionAttachmentId,
        source: deepanvil_runtime::recap::RecapSourceFence,
        trigger: deepanvil_runtime::recap::RecapTrigger,
    ) {
        self.recap = RecapState::Pending {
            request_id,
            attachment,
            source,
            trigger,
        };
    }

    pub(crate) fn begin_task_transcript_request(&mut self, request: TaskTranscriptRequest) {
        self.task_transcript = Some(TaskTranscriptViewState {
            request,
            result: None,
            scroll: 0,
        });
    }

    pub(crate) fn task_transcript_scroll(&self) -> u16 {
        self.task_transcript
            .as_ref()
            .map(|view| view.scroll)
            .unwrap_or_default()
    }

    pub(crate) fn scroll_task_transcript_up(&mut self) {
        if let Some(view) = self.task_transcript.as_mut() {
            view.scroll = view.scroll.saturating_sub(1);
        }
    }

    pub(crate) fn scroll_task_transcript_down(&mut self) {
        if let Some(view) = self.task_transcript.as_mut() {
            view.scroll = view.scroll.saturating_add(1);
        }
    }

    #[cfg(test)]
    pub(crate) fn stage_pending_interaction_submission(
        &mut self,
        visible_text: String,
    ) -> Option<TuiInteractionKey> {
        self.stage_pending_interaction_submission_with_composer(
            visible_text,
            self.mention_bindings.clone(),
            self.atomic_skill_tokens.clone(),
            self.pending_pastes.clone(),
        )
    }

    pub(crate) fn stage_pending_interaction_submission_with_composer(
        &mut self,
        visible_text: String,
        mention_bindings: MentionBindings,
        atomic_skill_tokens: MentionBindings,
        pending_pastes: Vec<(String, String)>,
    ) -> Option<TuiInteractionKey> {
        let pending_input = self.interaction.pending_input.clone()?;
        let key = pending_input.key().clone();
        self.interaction.pending_submission = Some(PendingInteractionSubmission {
            key: key.clone(),
            pending_input,
            mcp_mode: self.interaction.pending_mcp_elicitation_mode.clone(),
            visible_text,
            mention_bindings,
            atomic_skill_tokens,
            pending_pastes,
            user_input_dialog: self.user_input_dialog.clone(),
            response_summary: None,
        });
        Some(key)
    }

    pub(crate) fn discard_pending_interaction_submission(
        &mut self,
        key: &TuiInteractionKey,
    ) -> bool {
        if self
            .interaction
            .pending_submission
            .as_ref()
            .is_some_and(|submission| &submission.key == key)
        {
            self.interaction.pending_submission = None;
            true
        } else {
            false
        }
    }

    pub(crate) fn restore_pending_interaction_submission(
        &mut self,
        key: &TuiInteractionKey,
        message: String,
    ) -> Option<String> {
        let submission = self.interaction.pending_submission.take()?;
        if submission.key != *key {
            self.interaction.pending_submission = Some(submission);
            return None;
        }
        self.interaction.pending_input = Some(submission.pending_input);
        self.interaction.pending_mcp_elicitation_mode = submission.mcp_mode;
        self.mention_bindings = submission.mention_bindings;
        self.atomic_skill_tokens = submission.atomic_skill_tokens;
        self.pending_pastes = submission.pending_pastes;
        self.user_input_dialog = submission.user_input_dialog;
        self.reset_assistant_stream();
        self.clear_receiving_tool_progress();
        self.push_message(ChatMessage::Diagnostic(TuiDiagnostic::from_message(
            DiagnosticContext::Interaction,
            message,
        )));
        self.set_status(AppStatus::WaitingUserInput);
        Some(submission.visible_text)
    }

    pub(crate) fn side_conversation_active(&self) -> bool {
        self.side_conversation_visible
    }

    pub(crate) fn side_conversation_available(&self) -> bool {
        self.side_conversation.is_some()
    }

    /// The config entry of the MCP server the catalog names `server`: the
    /// one entry whose name is `server` once made canonical. `None` when no
    /// entry, or more than one, is.
    pub(crate) fn mcp_server_config(&self, server: &str) -> Option<&McpServerConfig> {
        mcp_server_config_in(&self.mcp_server_configs, server)
    }

    /// What `/mcp` calls the MCP server the catalog names `server`: the name
    /// its config entry gives it, as `deepanvil mcp list` shows it, or else the
    /// catalog's.
    pub(crate) fn mcp_server_display_name<'a>(&'a self, server: &'a str) -> &'a str {
        mcp_config_name(&self.mcp_server_configs, server)
    }

    /// Whether no thread is in view yet, its catalog with it: before the
    /// first message, `/mcp` shows the MCP servers that started with the
    /// TUI.
    pub(crate) fn mcp_servers_before_start(&self) -> bool {
        !self.surface_mcp_catalog_applied
    }

    /// The servers `/mcp` lists: the catalog's, under the names their config
    /// entries give them.
    pub(crate) fn mcp_panel_servers(&self) -> Vec<McpPanelServer> {
        self.mcp_catalog
            .servers
            .iter()
            .map(|server| McpPanelServer {
                key: server.name.clone(),
                name: self.mcp_server_display_name(&server.name).to_string(),
                status: server.status.clone(),
            })
            .collect()
    }

    pub fn new(
        event_tx: mpsc::Sender<UserAction>,
        app_version: String,
        model_name: String,
        cwd: String,
    ) -> Self {
        Self {
            transcript: TranscriptState::new(),
            welcome_art: WelcomeArtAnimation::default(),
            image_viewer: None,
            pending_tool_image_call_id: None,
            image_renderer: ImageRenderState::default(),
            image_hit_areas: Vec::new(),
            collapsible_hit_areas: Vec::new(),
            agent_hit_areas: Vec::new(),
            status: AppStatus::Idle,
            running_started_at: None,
            app_version,
            model_name,
            reasoning_effort: deepanvil_core::config::ReasoningEffort::default(),
            approval_mode: ApprovalMode::default(),
            pre_plan_approval_mode: None,
            settings_receipts: HashMap::new(),
            project_path: cwd.clone(),
            workspace_path: cwd.clone(),
            cwd,
            surface_session: SurfaceSessionProjectionState::default(),
            main_session_behind_child: SurfaceSessionProjectionState::default(),
            side_conversation: None,
            side_conversation_visible: false,
            active_session_attachment: None,
            lifecycle_cursor: None,
            workspace_git: None,
            event_tx,
            console_event_tx: None,
            approval_dialog: None,
            plan_approval_dialog: None,
            rewind: None,
            mcp_catalog: McpCatalogView::default(),
            surface_mcp_catalog_applied: false,
            mcp_server_configs: Vec::new(),
            mcp_actions_in_flight: std::collections::HashMap::new(),
            pending_mcp_prompts: Vec::new(),
            next_mcp_prompt_token: 1,
            attached_session: false,
            full_access_confirmation: None,
            command_surface: None,
            schedule_run_visit: None,
            schedule_parent_composer: None,
            console: None,
            preview_load: None,
            catalog_read: None,
            review_work: None,
            side_draft_projection: None,
            conversation_drafts: Default::default(),
            review_comment_waits_for_enter: false,
            review_editor: None,
            review_write: None,
            confirm: None,
            confirm_visible: false,
            confirm_body_scroll: 0,
            surface_geometry: None,
            painted_surface_area: None,
            user_input_dialog: None,
            interaction: InteractionState::default(),
            approval_allowlist: std::collections::HashSet::new(),
            continued_background_approvals: std::collections::HashSet::new(),
            calls_the_mode_could_not_let_go: std::collections::HashSet::new(),
            conversation_settings_in_view: false,
            asked_parked_calls: std::collections::HashSet::new(),
            parked_calls_conversation: None,
            accepted_mcp_definitions: std::collections::HashMap::new(),
            parked_on_a_replaced_definition: std::collections::HashSet::new(),
            denied_approval_stops_turn: false,
            runtime_turn_id: None,
            startup_history_pending: false,
            awaited_turn: None,
            optimistic_submit: None,
            returned_queue_entries: HashSet::new(),
            returned_queue_notices: Vec::new(),
            turn_hold_idle_since: None,
            next_submit_token: 0,
            held_submissions: Vec::new(),
            setup_step: 0,
            setup_selection: 0,
            first_run: None,
            first_run_error: None,
            input_history: load_input_history(),
            pending_pastes: Vec::new(),
            cleared_draft: None,
            untyped_memory: Default::default(),
            composer_images: ComposerImageState::default(),
            queued_submission: QueuedSubmissionState::default(),
            alarms: None,
            schedules: None,
            schedule_now_ms: None,
            alarm_now_ms: None,
            #[cfg(test)]
            alarm_time_zone: None,
            history_cursor: None,
            draft_before_history: None,
            bindings_before_history: None,
            last_ctrl_c: None,
            last_completed_at: None,
            surface_metrics: SurfaceMetricsState::default(),
            provider_retry: None,
            workflow_provider_retries: BTreeMap::new(),
            slash_menu: None,
            slash_menu_filter: String::new(),
            mention: MentionPopupState::default(),
            mention_bindings: MentionBindings::default(),
            atomic_skill_tokens: MentionBindings::default(),
            plan_panel: PlanPanelState::default(),
            surface_goal: SurfaceGoalProjectionState::default(),
            surface_operation: SurfaceOperationProjectionState::default(),
            surface_workflow_tasks: SurfaceWorkflowTaskProjectionState::default(),
            background_workflow_tasks: Vec::new(),
            focused_workflow_tasks: Vec::new(),
            command_ends: Default::default(),
            conversation_target: ConversationTarget::Main,
            recovery_prompt_visible: false,
            recovery_prompt_selected: 0,
            panel_mode: PanelMode::Conversation,
            workflow_panel: WorkflowPanelState::default(),
            agent_workspace: AgentWorkspaceState::default(),
            agent_dock_selected_task_id: None,
            main_behind_child: None,
            pending_console_command: None,
            finished_child: false,
            child_input: None,
            child_queue: QueuedSubmissionState::default(),
            returned_child_edit: None,
            child_mcp_catalog: McpCatalogView::default(),
            tasks_dock_expanded: false,
            announced_startup_warnings: std::collections::HashSet::new(),
            announced_subagent_batches: std::collections::HashSet::new(),
            announced_subagent_terminals: std::collections::HashSet::new(),
            task_transcript: None,
            recap: RecapState::Hidden,
            focus_cycle: 0,
            pending_workflow_notifications: VecDeque::new(),
            turn_diagnostic_seen: false,
            exit_message: None,
            terminal_lost: false,
            tick: 0,
            viewport: ViewportState::default(),
            edit_highlights: EditHighlightState::default(),
            vim_mode_label: None,
        }
    }

    /// Map a mouse position to transcript content space; `None` outside the
    /// transcript area (or before the first frame rendered it).
    pub(crate) fn transcript_pos_at(
        &self,
        column: u16,
        row: u16,
    ) -> Option<crate::selection::SelectionPos> {
        let area = self.viewport.transcript_area?;
        crate::selection::screen_to_selection_pos(
            area,
            self.viewport.viewport_base_row,
            column,
            row,
        )
    }

    /// Like [`Self::transcript_pos_at`] but clamps to the nearest transcript
    /// cell, so drags that leave the area keep tracking.
    pub(crate) fn transcript_pos_at_clamped(
        &self,
        column: u16,
        row: u16,
    ) -> Option<crate::selection::SelectionPos> {
        let area = self.viewport.transcript_area?;
        crate::selection::screen_to_selection_pos_clamped(
            area,
            self.viewport.viewport_base_row,
            column,
            row,
        )
    }

    pub(crate) fn welcome_visible(&self) -> bool {
        self.status != AppStatus::Setup
            && !self.startup_history_pending
            && !self.transcript.awaiting_conversation
            && self.transcript.has_only_welcome_notices()
    }

    /// Mouse interaction reads from the same cache as the renderer.
    pub(crate) fn active_transcript_cache(&self) -> &TranscriptRenderCache {
        if self.welcome_visible() {
            &self.transcript.welcome_render_cache
        } else {
            &self.transcript.render_cache
        }
    }

    pub(crate) fn extract_selection_text(
        &self,
        selection: &crate::selection::TranscriptSelection,
    ) -> String {
        self.active_transcript_cache().extract_text(selection)
    }

    pub(crate) fn selection_word_bounds(
        &self,
        pos: crate::selection::SelectionPos,
    ) -> Option<(
        crate::selection::SelectionPos,
        crate::selection::SelectionPos,
    )> {
        self.active_transcript_cache().word_bounds_at(pos)
    }

    pub(crate) fn selection_line_bounds(
        &self,
        pos: crate::selection::SelectionPos,
    ) -> Option<(
        crate::selection::SelectionPos,
        crate::selection::SelectionPos,
    )> {
        self.active_transcript_cache().line_bounds_at(pos)
    }

    /// How long the "copied N chars" notice stays on the status line.
    pub(crate) const COPY_NOTICE_TTL: std::time::Duration = std::time::Duration::from_secs(4);

    /// Stage `text` for the clipboard and start the status-line notice.
    pub(crate) fn stage_clipboard_copy(&mut self, text: String, now: Instant) {
        self.viewport.copy_notice = Some(CopyNotice {
            chars: text.chars().count(),
            at: now,
            // Terminals cap OSC 52 length; the app loop will skip the remote
            // write for oversized text, so the notice must not overclaim.
            local_only: text.len() > crate::clipboard::OSC52_MAX_TEXT_BYTES,
        });
        self.viewport.pending_clipboard_copy = Some(text);
    }

    pub(crate) fn finish_response_copy(&mut self) -> bool {
        let Some((position, result)) = self.viewport.response_copies.take_result() else {
            return false;
        };
        match result {
            Ok(()) => self.push_action_receipt(&format!("Copied response {position}.")),
            Err(error) => self.push_message(ChatMessage::Error(format!("Copy failed: {error}"))),
        }
        true
    }

    /// The staged copy notice while it is still fresh.
    pub fn copy_notice_at(&self, now: Instant) -> Option<CopyNotice> {
        self.viewport
            .copy_notice
            .filter(|notice| now.duration_since(notice.at) < Self::COPY_NOTICE_TTL)
    }

    /// One animation-tick step of edge-drag auto-scroll: scroll a line and
    /// grow the selection head one content row in the drag direction. The
    /// head moves in content space, so it stays glued to what it selected.
    pub(crate) fn apply_drag_edge_scroll(&mut self) {
        let Some((direction, column)) = self.viewport.drag_edge_scroll else {
            return;
        };
        let col = self
            .viewport
            .transcript_area
            .map(|area| column.saturating_sub(area.x) as usize)
            .unwrap_or(0);
        let Some(mut selection) = self
            .viewport
            .selection
            .filter(|selection| selection.dragging)
        else {
            return;
        };
        if direction < 0 {
            self.scroll_up(1usize);
            selection.head.row = selection.head.row.saturating_sub(1);
        } else {
            self.scroll_down(1usize);
            let last_row = self.viewport.total_lines.saturating_sub(1);
            selection.head.row = selection.head.row.saturating_add(1).min(last_row);
        }
        selection.head.col = col;
        self.viewport.selection = Some(selection);
    }

    /// Drop the mouse selection (and any armed edge auto-scroll).
    ///
    /// Called whenever the transcript's visual row space changes shape —
    /// terminal resize (re-wrap), message removal/replacement, or an in-place
    /// rewrite of a non-tail message. Positions kept from the old row space
    /// would highlight and copy unrelated content.
    pub(crate) fn invalidate_selection(&mut self) {
        self.viewport.selection = None;
        self.viewport.drag_edge_scroll = None;
    }

    fn allocate_message_revision(&mut self) -> u64 {
        let revision = self.transcript.next_message_revision;
        self.transcript.next_message_revision =
            self.transcript.next_message_revision.wrapping_add(1).max(1);
        revision
    }

    pub(crate) fn reconcile_message_tracking(&mut self) {
        let structure_changed =
            self.transcript.message_revisions.len() != self.transcript.messages.len();
        if self.transcript.message_revisions.len() > self.transcript.messages.len() {
            self.transcript
                .message_revisions
                .truncate(self.transcript.messages.len());
            self.transcript
                .render_cache
                .truncate(self.transcript.messages.len());
            self.invalidate_selection();
        }
        while self.transcript.message_revisions.len() < self.transcript.messages.len() {
            let revision = self.allocate_message_revision();
            self.transcript.message_revisions.push(revision);
        }
        self.transcript
            .render_cache
            .reconcile_len(self.transcript.messages.len());
        if structure_changed {
            self.rebuild_tool_call_indices();
            self.assert_tool_call_index_consistent();
        }
    }

    fn reset_message_tracking(&mut self) {
        self.viewport.background_reply_anchor = None;
        self.transcript.background_reply_revisions.clear();
        self.transcript.message_revisions.clear();
        self.transcript.render_cache.clear();
        while self.transcript.message_revisions.len() < self.transcript.messages.len() {
            let revision = self.allocate_message_revision();
            self.transcript.message_revisions.push(revision);
        }
        self.transcript
            .render_cache
            .reconcile_len(self.transcript.messages.len());
        self.rebuild_tool_call_indices();
        self.assert_tool_call_index_consistent();
    }

    fn rebuild_tool_call_indices(&mut self) {
        self.transcript.tool_call_indices.clear();
        for (index, message) in self.transcript.messages.iter().enumerate() {
            if let ChatMessage::ToolCall { id, .. } = message {
                self.transcript
                    .tool_call_indices
                    .entry(id.clone())
                    .or_insert(index);
            }
        }
        // A run belongs to its row: once the row is gone, so is the run.
        let indices = &self.transcript.tool_call_indices;
        self.transcript
            .script_runs
            .retain(|id, _| indices.contains_key(id));
    }

    pub(crate) fn tool_call_message_index(&self, id: &str) -> Option<usize> {
        self.transcript.tool_call_indices.get(id).copied()
    }

    #[cfg(any(test, debug_assertions))]
    fn assert_tool_call_index_consistent(&self) {
        let mut canonical = HashMap::new();
        for (index, message) in self.transcript.messages.iter().enumerate() {
            if let ChatMessage::ToolCall { id, .. } = message {
                canonical.entry(id.clone()).or_insert(index);
            }
        }
        debug_assert_eq!(self.transcript.tool_call_indices, canonical);
    }

    #[cfg(not(any(test, debug_assertions)))]
    fn assert_tool_call_index_consistent(&self) {}

    #[cfg(test)]
    fn assert_surface_projection_consistent(&self, projection: &SurfaceProjectionState) {
        self.surface_session.assert_matches_projection(projection);
        self.surface_metrics.assert_matches_projection(projection);
        self.surface_workflow_tasks
            .assert_matches_projection(projection);
        debug_assert_eq!(
            self.workflow_tasks(),
            sort_workflow_tasks_for_panel(
                projection
                    .workflow_tasks
                    .iter()
                    .filter(|task| task.task_type != deepanvil_core::task_types::TaskType::Shell)
                    .cloned()
                    .collect()
            )
        );
        self.surface_goal.assert_matches_projection(projection);
        self.surface_operation.assert_matches_projection(projection);
    }

    /// A turn DeepAnvil started on its own begins its first model call here,
    /// below every row shown so far, so its reply cannot take the place of
    /// an earlier reply when no row comes between them.
    pub(crate) fn start_deepanvil_turn_call(&mut self) {
        self.reconcile_message_tracking();
        self.transcript.call_start = self.transcript.messages.len();
    }

    pub(crate) fn push_message(&mut self, message: ChatMessage) {
        self.reconcile_message_tracking();
        if self.welcome_visible() {
            self.invalidate_selection();
        }
        if matches!(&message, ChatMessage::Diagnostic(_)) {
            self.turn_diagnostic_seen = true;
        }
        if let ChatMessage::ToolCall { id, .. } = &message {
            let reused_tool_id = self.tool_call_message_index(id).is_some();
            self.remove_applied_highlights_for_tool_id(id);
            if reused_tool_id {
                self.clear_pending_edit_highlights();
            }
        }
        let revision = self.allocate_message_revision();
        if let ChatMessage::ToolCall { id, .. } = &message {
            self.transcript
                .tool_call_indices
                .entry(id.clone())
                .or_insert(self.transcript.messages.len());
        }
        self.transcript.messages.push(message);
        self.transcript.message_revisions.push(revision);
        self.transcript
            .render_cache
            .reconcile_len(self.transcript.messages.len());
        // A message landed below the viewport while the user was scrolled
        // up: feed the jump pill's unread count.
        if !self.viewport.auto_scroll {
            self.viewport.unseen_messages = self.viewport.unseen_messages.saturating_add(1);
        }
    }

    pub(crate) fn anchor_background_reply_view(&mut self) {
        if self.viewport.auto_scroll || self.viewport.background_reply_anchor.is_some() {
            return;
        }
        let cache = &self.transcript.render_cache;
        if let Some(start) = cache.message_row_range(self.transcript.flushed_count)
            && let Some((message, line)) =
                cache.row_anchor(start.start.saturating_add(self.viewport.scroll_offset))
        {
            self.viewport.background_reply_anchor = Some(crate::viewport_state::TranscriptAnchor {
                message,
                line,
                messages: 1,
                text: None,
            });
        }
    }

    pub(crate) fn splice_background_reply_rows(
        &mut self,
        at: usize,
        position: u64,
        rows: Vec<ChatMessage>,
    ) {
        self.reconcile_message_tracking();
        let count = rows.len();
        let inserted = at < self.transcript.messages.len();
        if let Some(anchor) = &mut self.viewport.background_reply_anchor {
            if anchor.message == at
                && let (Some(message), Some(previous)) =
                    (self.transcript.messages.get(at), rows.last())
            {
                let old_previous = at
                    .checked_sub(1)
                    .and_then(|before| self.transcript.messages.get(before));
                let old_blank = crate::ui::leading_blank(old_previous, message);
                let new_blank = crate::ui::leading_blank(Some(previous), message);
                anchor.line =
                    (anchor.line + usize::from(new_blank)).saturating_sub(usize::from(old_blank));
            }
            if at <= anchor.message {
                anchor.message += count;
            }
        }
        let mut revisions = Vec::with_capacity(count);
        for _ in &rows {
            let revision = self.allocate_message_revision();
            self.transcript
                .background_reply_revisions
                .insert(revision, position);
            revisions.push(revision);
        }
        self.transcript.messages.splice(at..at, rows);
        self.transcript.message_revisions.splice(at..at, revisions);
        if inserted {
            self.transcript.render_cache.insert_rows(at, count);
