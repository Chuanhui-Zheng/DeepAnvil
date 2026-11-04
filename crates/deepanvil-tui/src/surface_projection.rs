#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use deepanvil_core::approval_types::ActionKind;
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::goal_types::ThreadGoal;
use deepanvil_core::plan_types::{PlanItem, PlanStatus};
use deepanvil_core::task_types::{
    BackgroundTaskSummary, PendingToolCallSummary, TaskLifetime, TaskStatus, TaskType,
    WorkflowAgentTaskSummary, WorkflowPhaseTaskSummary, WorkflowTaskProgress,
};
use deepanvil_core::workflow_types::{WorkflowAgentStatus, WorkflowRunStatus};
use deepanvil_runtime::surface::{
    AssistantChannel, AssistantPatch, ByteOffset, ItemPatch, OperationPatch, OperationTerminal,
    SurfaceAssistantStream, SurfaceAssistantStreamState, SurfaceCommitBatch,
    SurfaceCompletedModelResponse, SurfaceCursor, SurfaceEvent, SurfaceFileChange, SurfaceGoal,
    SurfaceGoalPauseReason, SurfaceGoalReceiptState, SurfaceGoalState, SurfaceInputPresentation,
    SurfaceItem, SurfaceMcpCatalogSnapshot, SurfaceMcpServerStatus, SurfaceOperationFence,
    SurfaceOperationId, SurfaceReduceMode, SurfaceReduceResult, SurfaceReducerErrorCode,
    SurfaceReducerState, SurfaceStreamId, SurfaceTaskStatus, SurfaceToolRequest,
    SurfaceToolResultKind, SurfaceUserInputState, SurfaceWorkflow, SurfaceWorkflowAgentStatus,
    SurfaceWorkflowStatus, ThreadPersistence, ToolPatch, UnixMillis,
};

use crate::protocol::{TuiEvent, TuiTaskLifecycle};
use crate::types::AppState;

/// Runtime-derived values that the TUI must keep in lockstep with the
/// authoritative surface reducer after each projected batch.
#[derive(Clone, Debug, PartialEq)]
#[doc(hidden)]
pub struct SurfaceProjectionState {
    pub(crate) cursor: SurfaceCursor,
    pub(crate) session_id: Option<String>,
    pub(crate) title: String,
    pub(crate) usage_revision: u64,
    pub(crate) usage: UsageTotals,
    pub(crate) context_revision: u64,
    pub(crate) context_used_tokens: usize,
    pub(crate) context_limit_tokens: usize,
    pub(crate) workflow_tasks: Vec<BackgroundTaskSummary>,
    pub(crate) current_goal: Option<ThreadGoal>,
    pub(crate) foreground_operation_id: Option<SurfaceOperationId>,
    pub(crate) recoverable_operation_id: Option<SurfaceOperationId>,
    pub(crate) goal_presentation: Option<GoalProjectionPresentation>,
    pub(crate) session_presentation: Option<SessionProjectionPresentation>,
    pub(crate) mcp_catalog: McpCatalogView,
}

/// The thread's MCP servers as `/mcp` shows them, with the tools and prompts
/// of the connected ones. Servers, tools and prompts are all keyed by the
/// catalog's server name, which is canonical (`My-Server` is `my_server`).
#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[doc(hidden)]
pub struct McpCatalogView {
    pub(crate) servers: Vec<McpServerView>,
    pub(crate) tools: Vec<McpToolView>,
    pub(crate) prompts: Vec<McpPromptView>,
    pub(crate) attachment_configs: Option<crate::protocol::McpAttachmentConfigs>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct McpServerView {
    pub(crate) name: String,
    pub(crate) status: McpServerStatusView,
    /// Why its prompts could not be listed, when it connected but
    /// `prompts/list` failed.
    pub(crate) prompts_error: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum McpServerStatusView {
    Connected,
    Failed(String),
    NeedsLogin,
    Disabled,
    Starting,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct McpToolView {
    pub(crate) server: String,
    /// The server's own name for the tool, which `enabled_tools` and
    /// `disabled_tools` take.
    pub(crate) name: String,
    /// The tool's name in DeepAnvil (`mcp__<server>__<tool>`, canonical), which
    /// a permission rule names it by.
    pub(crate) rule_name: String,
    pub(crate) read_only: bool,
    /// What changed in the tool's definition since the person last
    /// confirmed it, such as `Changed since 2026-12-21: description.`,
    /// while it is not confirmed.
    pub(crate) definition_change: Option<String>,
    /// Which definition `definition_change` describes, so that accepting
    /// it accepts that one only.
    pub(crate) definition_digest: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct McpPromptView {
    pub(crate) server: String,
    pub(crate) name: String,
    pub(crate) description: Option<String>,
    /// Each argument's name and whether it is required, in the order the
    /// server declared them.
    pub(crate) arguments: Vec<(String, bool)>,
}

impl McpCatalogView {
    pub(crate) fn from_surface(catalog: &SurfaceMcpCatalogSnapshot) -> Self {
        Self {
            attachment_configs: None,
            servers: catalog
                .servers
                .iter()
                .map(|server| McpServerView {
                    name: server.name.as_str().to_string(),
                    status: McpServerStatusView::from_surface(&server.status),
                    prompts_error: server
                        .prompts_error
                        .as_ref()
                        .map(|reason| reason.as_str().to_string()),
                })
                .collect(),
            tools: catalog
                .tools
                .iter()
                .map(|tool| McpToolView {
                    server: tool.server.as_str().to_string(),
                    name: tool.name.as_str().to_string(),
                    rule_name: tool.schema_name.as_str().to_string(),
                    read_only: tool.read_only,
                    definition_change: tool
                        .definition_change
                        .as_ref()
                        .map(|change| change.as_str().to_string()),
                    definition_digest: tool
                        .definition_digest
                        .as_ref()
                        .map(|digest| digest.as_str().to_string()),
                })
                .collect(),
            prompts: catalog
                .prompts
                .iter()
                .map(|prompt| McpPromptView {
                    server: prompt.server.as_str().to_string(),
                    name: prompt.name.as_str().to_string(),
                    description: prompt
                        .description
                        .as_ref()
                        .map(|description| description.as_str().to_string()),
                    arguments: prompt
                        .arguments
                        .iter()
                        .map(|argument| (argument.name.as_str().to_string(), argument.required))
                        .collect(),
                })
                .collect(),
        }
    }

    /// The catalog of `registry`, the MCP servers that started with the
    /// TUI, before a thread has taken them: as the thread that takes them
    /// will list them.
    pub(crate) fn from_registry(registry: &deepanvil_mcp::McpRegistry) -> Self {
        Self::from_surface(&deepanvil_runtime::mcp_catalog_snapshot(registry))
    }

    /// The tools of the server the catalog names `server`.
    pub(crate) fn server_tools<'a>(
        &'a self,
        server: &'a str,
    ) -> impl Iterator<Item = &'a McpToolView> + 'a {
        self.tools.iter().filter(move |tool| tool.server == server)
    }

    /// The prompts of the server the catalog names `server`.
    pub(crate) fn server_prompts<'a>(
        &'a self,
        server: &'a str,
    ) -> impl Iterator<Item = &'a McpPromptView> + 'a {
        self.prompts
            .iter()
            .filter(move |prompt| prompt.server == server)
    }
}

impl McpServerStatusView {
    pub(crate) fn from_surface(status: &SurfaceMcpServerStatus) -> Self {
        match status {
            SurfaceMcpServerStatus::Ready => Self::Connected,
            SurfaceMcpServerStatus::Failed { message } => {
                Self::Failed(message.as_str().to_string())
            }
            SurfaceMcpServerStatus::NeedsLogin => Self::NeedsLogin,
            SurfaceMcpServerStatus::Disabled => Self::Disabled,
            SurfaceMcpServerStatus::Starting => Self::Starting,
        }
    }

    /// How `/mcp`'s list words the status of a server with `tools` tools:
    /// `connected · 2 tools` for a connected one, or else as [`Self::label`]
    /// does. With `tools` unknown, a connected one is just `connected`.
    pub(crate) fn summary(&self, tools: Option<usize>) -> String {
        match (self, tools) {
            (Self::Connected, Some(tools)) => {
                let noun = if tools == 1 { "tool" } else { "tools" };
                format!("{} · {tools} {noun}", self.label())
            }
            _ => self.label(),
        }
    }

    /// How `/mcp` words the status: `connected`, `failed: {message}`,
    /// `needs login`, `disabled` or `starting`.
    pub(crate) fn label(&self) -> String {
        match self {
            Self::Connected => "connected".to_string(),
            Self::Failed(message) => format!("failed: {message}"),
            Self::NeedsLogin => "needs login".to_string(),
            Self::Disabled => "disabled".to_string(),
            Self::Starting => "starting".to_string(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SessionProjectionPresentation {
    Renamed,
    Forked,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SurfaceSessionProjectionEffect {
    Renamed { title: String },
    Forked { title: String },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SurfaceSessionProjectionApply {
    Rejected,
    Accepted(Option<SurfaceSessionProjectionEffect>),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SurfaceSessionProjectionState {
    session_id: Option<String>,
    title: Option<String>,
    cursor: Option<SurfaceCursor>,
    presented_cursor: Option<SurfaceCursor>,
}

impl SurfaceSessionProjectionState {
    pub(crate) fn accepts_reset(projection: &SurfaceProjectionState) -> bool {
        projection.session_presentation.is_none() || projection.session_id.is_some()
    }

    pub(crate) fn reset(&mut self) {
        *self = Self::default();
    }

    pub(crate) fn thread_id(&self) -> Option<String> {
        self.cursor
            .as_ref()
            .map(|cursor| uuid::Uuid::from_bytes(*cursor.thread_id.as_bytes()).to_string())
    }

    pub(crate) fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    pub(crate) fn title(&self) -> Option<&str> {
        self.title.as_deref()
    }

    pub(crate) fn apply_projection(
        &mut self,
        projection: &SurfaceProjectionState,
    ) -> SurfaceSessionProjectionApply {
        if projection.session_presentation.is_some() && projection.session_id.is_none() {
            return SurfaceSessionProjectionApply::Rejected;
        }

        match self.cursor.as_ref() {
            None => {}
            Some(current)
                if current.thread_id != projection.cursor.thread_id
                    || current.incarnation != projection.cursor.incarnation =>
            {
                return SurfaceSessionProjectionApply::Rejected;
            }
            Some(current) if projection.cursor.next_seq < current.next_seq => {
                return SurfaceSessionProjectionApply::Rejected;
            }
            Some(current) if projection.cursor.next_seq == current.next_seq => {
                if current != &projection.cursor
                    || self.session_id != projection.session_id
                    || self.title.as_deref() != Some(projection.title.as_str())
                {
                    return SurfaceSessionProjectionApply::Rejected;
                }
            }
            Some(_) => {}
        }

        if self.cursor.as_ref() != Some(&projection.cursor) {
            self.session_id.clone_from(&projection.session_id);
            self.title = Some(projection.title.clone());
            self.cursor = Some(projection.cursor.clone());
        }

        let effect = projection.session_presentation.and_then(|presentation| {
            if self.presented_cursor.as_ref() == Some(&projection.cursor) {
                return None;
            }
            let title = self.title.clone()?;
            self.presented_cursor = Some(projection.cursor.clone());
            Some(match presentation {
                SessionProjectionPresentation::Renamed => {
                    SurfaceSessionProjectionEffect::Renamed { title }
                }
                SessionProjectionPresentation::Forked => {
                    SurfaceSessionProjectionEffect::Forked { title }
                }
            })
        });
        SurfaceSessionProjectionApply::Accepted(effect)
    }

    pub(crate) fn assert_matches_projection(&self, projection: &SurfaceProjectionState) {
        #[cfg(any(test, debug_assertions))]
        {
            debug_assert_eq!(self.cursor.as_ref(), Some(&projection.cursor));
            debug_assert_eq!(self.session_id, projection.session_id);
            debug_assert_eq!(self.title.as_deref(), Some(projection.title.as_str()));
        }
        #[cfg(not(any(test, debug_assertions)))]
        let _ = projection;
    }

    #[cfg(test)]
    pub(crate) fn replace_for_test(&mut self, session_id: Option<String>, title: Option<String>) {
        self.session_id = session_id;
        self.title = title;
        self.cursor = None;
        self.presented_cursor = None;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GoalProjectionPresentation {
    Updated,
    Cleared,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SurfaceGoalProjectionEffect {
    Updated(ThreadGoal),
    Cleared,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SurfaceGoalProjectionState {
    current: Option<ThreadGoal>,
    cursor: Option<SurfaceCursor>,
    presented_cursor: Option<SurfaceCursor>,
}

impl SurfaceGoalProjectionState {
    pub(crate) fn reset(&mut self) {
        *self = Self::default();
    }

    pub(crate) fn current(&self) -> Option<&ThreadGoal> {
        self.current.as_ref()
    }

    pub(crate) fn apply_projection(
        &mut self,
        projection: &SurfaceProjectionState,
    ) -> Option<SurfaceGoalProjectionEffect> {
        let accepts_projection = match self.cursor.as_ref() {
            None => true,
            Some(current)
                if current.thread_id != projection.cursor.thread_id
                    || current.incarnation != projection.cursor.incarnation =>
            {
                false
            }
            Some(current) if projection.cursor.next_seq < current.next_seq => false,
            Some(current) if projection.cursor.next_seq == current.next_seq => {
                self.current == projection.current_goal
            }
            Some(_) => true,
        };
        if !accepts_projection {
            return None;
        }

        if self.cursor.as_ref() != Some(&projection.cursor) {
            self.current = projection.current_goal.clone();
            self.cursor = Some(projection.cursor.clone());
        }

        let presentation = projection.goal_presentation?;
        if self.cursor.as_ref() != Some(&projection.cursor)
            || self.presented_cursor.as_ref() == Some(&projection.cursor)
        {
            return None;
        }
        let effect = match (presentation, self.current.as_ref()) {
            (GoalProjectionPresentation::Updated, Some(goal)) => {
                SurfaceGoalProjectionEffect::Updated(goal.clone())
            }
            (GoalProjectionPresentation::Cleared, None) => SurfaceGoalProjectionEffect::Cleared,
            _ => return None,
        };
        self.presented_cursor = Some(projection.cursor.clone());
        Some(effect)
    }

    pub(crate) fn assert_matches_projection(&self, projection: &SurfaceProjectionState) {
        #[cfg(any(test, debug_assertions))]
        {
            debug_assert_eq!(self.cursor.as_ref(), Some(&projection.cursor));
            debug_assert_eq!(self.current, projection.current_goal);
        }
        #[cfg(not(any(test, debug_assertions)))]
        let _ = projection;
    }

    #[cfg(test)]
    pub(crate) fn replace_for_test(&mut self, goal: Option<ThreadGoal>) {
        self.current = goal;
        self.cursor = None;
        self.presented_cursor = None;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SurfaceOperationProjectionEffect {
    RecoveryPromptShown,
    RecoveryPromptCleared,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SurfaceOperationProjectionApply {
    Rejected,
    Accepted(Option<SurfaceOperationProjectionEffect>),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SurfaceOperationProjectionState {
    foreground_operation_id: Option<SurfaceOperationId>,
    recoverable_operation_id: Option<SurfaceOperationId>,
    cursor: Option<SurfaceCursor>,
}

impl SurfaceOperationProjectionState {
    pub(crate) fn accepts_reset(projection: &SurfaceProjectionState) -> bool {
        projection
            .recoverable_operation_id
            .as_ref()
            .is_none_or(|recovery| projection.foreground_operation_id.as_ref() == Some(recovery))
    }

    pub(crate) fn reset(&mut self) {
        *self = Self::default();
    }

    pub(crate) fn foreground_operation_id(&self) -> Option<&SurfaceOperationId> {
        self.foreground_operation_id.as_ref()
    }

    pub(crate) fn recoverable_operation_id(&self) -> Option<&SurfaceOperationId> {
        self.recoverable_operation_id.as_ref()
    }

    pub(crate) fn apply_projection(
        &mut self,
        projection: &SurfaceProjectionState,
    ) -> SurfaceOperationProjectionApply {
        if !Self::accepts_reset(projection) {
            return SurfaceOperationProjectionApply::Rejected;
        }
        match self.cursor.as_ref() {
            None => {}
            Some(current)
                if current.thread_id != projection.cursor.thread_id
                    || current.incarnation != projection.cursor.incarnation
                    || projection.cursor.next_seq < current.next_seq =>
            {
                return SurfaceOperationProjectionApply::Rejected;
            }
            Some(current) if projection.cursor.next_seq == current.next_seq => {
                if current != &projection.cursor
                    || self.foreground_operation_id != projection.foreground_operation_id
                    || self.recoverable_operation_id != projection.recoverable_operation_id
                {
                    return SurfaceOperationProjectionApply::Rejected;
                }
                return SurfaceOperationProjectionApply::Accepted(None);
            }
            Some(_) => {}
        }

        let recovery_changed = self.recoverable_operation_id != projection.recoverable_operation_id;
        self.foreground_operation_id
            .clone_from(&projection.foreground_operation_id);
        self.recoverable_operation_id
            .clone_from(&projection.recoverable_operation_id);
        self.cursor = Some(projection.cursor.clone());
        let effect = recovery_changed.then(|| {
            if self.recoverable_operation_id.is_some() {
                SurfaceOperationProjectionEffect::RecoveryPromptShown
            } else {
                SurfaceOperationProjectionEffect::RecoveryPromptCleared
            }
        });
        SurfaceOperationProjectionApply::Accepted(effect)
    }

    pub(crate) fn assert_matches_projection(&self, projection: &SurfaceProjectionState) {
        #[cfg(any(test, debug_assertions))]
        {
            debug_assert_eq!(self.cursor.as_ref(), Some(&projection.cursor));
            debug_assert_eq!(
                self.foreground_operation_id,
                projection.foreground_operation_id
            );
            debug_assert_eq!(
                self.recoverable_operation_id,
                projection.recoverable_operation_id
            );
        }
        #[cfg(not(any(test, debug_assertions)))]
        let _ = projection;
    }

    #[cfg(test)]
    pub(crate) fn replace_for_test(
        &mut self,
        foreground_operation_id: Option<SurfaceOperationId>,
        recoverable_operation_id: Option<SurfaceOperationId>,
    ) {
        self.foreground_operation_id = foreground_operation_id;
        self.recoverable_operation_id = recoverable_operation_id;
        self.cursor = None;
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SurfaceWorkflowTaskProjectionState {
    tasks: Vec<BackgroundTaskSummary>,
    cursor: Option<SurfaceCursor>,
}

impl SurfaceWorkflowTaskProjectionState {
    pub(crate) fn reset(&mut self) {
        *self = Self::default();
    }

    pub(crate) fn apply_projection(&mut self, projection: &SurfaceProjectionState) -> bool {
        match self.cursor.as_ref() {
            None => {}
            Some(current)
                if current.thread_id != projection.cursor.thread_id
                    || current.incarnation != projection.cursor.incarnation
                    || projection.cursor.next_seq < current.next_seq =>
            {
                return false;
            }
            Some(current) if projection.cursor.next_seq == current.next_seq => {
                return current == &projection.cursor && self.tasks == projection.workflow_tasks;
            }
            Some(_) => {}
        }

        self.tasks.clone_from(&projection.workflow_tasks);
        self.cursor = Some(projection.cursor.clone());
        true
    }

    pub(crate) fn assert_matches_projection(&self, projection: &SurfaceProjectionState) {
        #[cfg(any(test, debug_assertions))]
        {
            debug_assert_eq!(self.cursor.as_ref(), Some(&projection.cursor));
            debug_assert_eq!(self.tasks, projection.workflow_tasks);
        }
        #[cfg(not(any(test, debug_assertions)))]
        let _ = projection;
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct TurnUsage {
    pub index: usize,
    pub cost_usd: f64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_tokens: u64,
    pub peak: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SurfaceMetricsState {
    usage: UsageTotals,
    turn_peak: Option<bool>,
    terminal_usage: Option<UsageTotals>,
    turns: std::collections::VecDeque<TurnUsage>,
    usage_revision: Option<u64>,
    context_revision: Option<u64>,
    context_used_tokens: usize,
    context_limit_tokens: usize,
}

impl SurfaceMetricsState {
    pub(crate) fn reset_view(&mut self) {
        *self = Self {
            turns: std::mem::take(&mut self.turns),
            ..Self::default()
        };
    }

    pub(crate) fn begin_turn(&mut self, peak: bool) {
        self.turn_peak.get_or_insert(peak);
    }

    pub(crate) fn discard_turn(&mut self) {
        self.turn_peak = None;
        self.terminal_usage = None;
    }

    pub(crate) fn reset_turns(&mut self) {
        self.discard_turn();
        self.turns = Default::default();
    }

    pub(crate) fn set_terminal_usage(&mut self, usage: UsageTotals) {
        if self.turn_peak.is_some() {
            self.terminal_usage = Some(usage);
        }
    }

    pub(crate) fn finish_turn(&mut self) {
        let (Some(peak), Some(usage)) = (self.turn_peak.take(), self.terminal_usage.take()) else {
            return;
        };
        let index = self.turns.back().map_or(1, |previous| previous.index + 1);
        if self.turns.len() == 100 {
            self.turns.pop_front();
        }
        self.turns.push_back(TurnUsage {
            index,
            cost_usd: usage.estimated_cost_usd,
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            cache_tokens: usage.cache_tokens,
            peak,
        });
    }

    pub(crate) fn turns(&self) -> &std::collections::VecDeque<TurnUsage> {
        &self.turns
    }

    pub(crate) fn rejects_usage_revision(&self, revision: u64) -> bool {
        self.usage_revision
            .is_some_and(|current| revision < current)
    }

    pub(crate) fn apply_projection(&mut self, projection: &SurfaceProjectionState) {
        self.usage = projection.usage.clone();
        self.usage_revision = Some(projection.usage_revision);
        if self
            .context_revision
            .is_none_or(|current| projection.context_revision > current)
        {
            self.context_revision = Some(projection.context_revision);
            self.context_used_tokens = projection.context_used_tokens;
            self.context_limit_tokens = projection.context_limit_tokens;
        }
    }

    pub(crate) fn apply_acp_metrics(&mut self, metrics: crate::protocol::AcpMetricsSnapshot) {
        self.usage = metrics.usage;
        self.context_used_tokens = metrics.context_used_tokens;
        self.context_limit_tokens = metrics.context_limit_tokens;
        self.usage_revision = None;
        self.context_revision = None;
    }

    pub(crate) fn usage(&self) -> &UsageTotals {
        &self.usage
    }

    pub(crate) fn context_used_tokens(&self) -> usize {
        self.context_used_tokens
    }

    pub(crate) fn context_limit_tokens(&self) -> usize {
        self.context_limit_tokens
    }

    pub(crate) fn assert_matches_projection(&self, projection: &SurfaceProjectionState) {
        #[cfg(any(test, debug_assertions))]
        {
            debug_assert_eq!(self.usage, projection.usage);
            debug_assert_eq!(self.usage_revision, Some(projection.usage_revision));
            debug_assert_eq!(self.context_revision, Some(projection.context_revision));
            debug_assert_eq!(self.context_used_tokens, projection.context_used_tokens);
            debug_assert_eq!(self.context_limit_tokens, projection.context_limit_tokens);
        }
        #[cfg(not(any(test, debug_assertions)))]
        let _ = projection;
    }
}

impl AppState {
    /// Returns the recorded session id from the latest accepted surface snapshot.
    pub fn current_session_id(&self) -> Option<&str> {
        self.surface_session.session_id()
    }

    /// Returns the title from the latest accepted surface snapshot.
    pub fn current_session_title(&self) -> Option<&str> {
        self.surface_session.title()
    }

    /// Returns usage from the latest committed runtime surface snapshot.
    pub fn usage(&self) -> &UsageTotals {
        self.surface_metrics.usage()
    }

    /// Returns context usage from the latest committed context revision.
    pub fn context_used_tokens(&self) -> usize {
        self.surface_metrics.context_used_tokens()
    }

    /// Returns the context limit from the latest committed context revision.
    pub fn context_limit_tokens(&self) -> usize {
        self.surface_metrics.context_limit_tokens()
    }

    /// Returns the latest Goal from an accepted runtime surface snapshot.
    pub fn current_goal(&self) -> Option<&ThreadGoal> {
        self.surface_goal.current()
    }

    /// Returns the foreground operation from the latest accepted surface snapshot.
    pub fn foreground_operation_id(&self) -> Option<&SurfaceOperationId> {
        self.surface_operation.foreground_operation_id()
    }

    /// Returns the recoverable operation from the latest accepted surface snapshot.
    pub fn recoverable_operation_id(&self) -> Option<&SurfaceOperationId> {
        self.surface_operation.recoverable_operation_id()
    }

    #[cfg(test)]
    pub(crate) fn replace_current_goal_for_test(&mut self, goal: Option<ThreadGoal>) {
        self.surface_goal.replace_for_test(goal);
    }

    #[cfg(test)]
    pub(crate) fn replace_surface_operation_for_test(
        &mut self,
        foreground_operation_id: Option<SurfaceOperationId>,
        recoverable_operation_id: Option<SurfaceOperationId>,
    ) {
        self.surface_operation
