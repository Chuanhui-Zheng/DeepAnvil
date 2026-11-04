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
            .replace_for_test(foreground_operation_id, recoverable_operation_id);
    }

    #[cfg(test)]
    pub(crate) fn replace_session_identity_for_test(
        &mut self,
        session_id: Option<String>,
        title: Option<String>,
    ) {
        self.surface_session.replace_for_test(session_id, title);
    }
}

/// The turns of `operation`, in order.
fn operation_turn_ids(
    operation: &deepanvil_runtime::surface::OperationRecord,
) -> Vec<deepanvil_runtime::surface::SurfaceTurnId> {
    let mut turn_ids = operation
        .generations
        .iter()
        .map(|generation| generation.logical_turn_id.clone())
        .chain(
            operation
                .agent_loop_turns
                .iter()
                .map(|turn| turn.turn_id.clone()),
        )
        .collect::<Vec<_>>();
    if let Some(turn_id) = operation.initial_logical_turn_id.clone() {
        turn_ids.push(turn_id);
    }
    turn_ids.sort();
    turn_ids.dedup();
    turn_ids
}

/// A call that had not ended when its turn did, and how its row ends.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CallEndedWithItsTurn {
    pub(crate) id: String,
    /// `denied` for the call a person refused, which ended the turn;
    /// `cancelled` for any other.
    pub(crate) status: &'static str,
    pub(crate) output: &'static str,
}

/// The calls of the ended operations of `snapshot`, of `operation_id`
/// only when it is given, that never ended themselves, each with its tool
/// view, in the order they were requested. The runtime commits no end for
/// the calls of a reply that waits for an answer to its first call when
/// the turn ends without running them: the person denies that call, here
/// or in another terminal, or stops the turn.
fn calls_ended_with_their_turn<'a>(
    snapshot: &'a deepanvil_runtime::surface::SurfaceSnapshot,
    operation_id: Option<&SurfaceOperationId>,
) -> Vec<(
    &'a deepanvil_runtime::surface::SurfaceToolView,
    CallEndedWithItsTurn,
)> {
    use deepanvil_runtime::surface::{
        SurfaceInteractionLifecycle, SurfaceInteractionRequest, SurfaceInteractionSafeProjection,
        SurfaceToolViewState,
    };
    let ended = snapshot
        .foreground_operation
        .iter()
        .chain(&snapshot.queued_operations)
        .chain(&snapshot.operation_history)
        .filter(|operation| {
            operation.terminal.is_some()
                && operation_id.is_none_or(|id| &operation.operation_id == id)
        })
        .map(|operation| (operation, operation_turn_ids(operation)))
        .collect::<Vec<_>>();
    if ended.is_empty() {
        return Vec::new();
    }
    snapshot
        .tools
        .iter()
        .filter(|tool| tool.state != SurfaceToolViewState::Completed)
        .filter_map(|tool| {
            let (operation, _) = ended
                .iter()
                .find(|(_, turn_ids)| turn_ids.contains(&tool.request.turn_id))?;
            let refused = snapshot.interactions.iter().any(|interaction| {
                interaction.fence.operation_id == operation.operation_id
                    && matches!(
                        &interaction.request,
                        SurfaceInteractionRequest::BackgroundApproval { tool: asked, .. }
                            if asked.tool_call_id == tool.request.tool_call_id
                    )
                    && matches!(
                        &interaction.lifecycle,
                        SurfaceInteractionLifecycle::Resolved { receipt }
                            if matches!(
                                receipt.safe_projection,
                                SurfaceInteractionSafeProjection::BackgroundApproval {
                                    allowed: false
                                }
                            )
                    )
            });
            let started =
                tool.state == SurfaceToolViewState::Running || tool.invocation_started.is_some();
            let (status, output) = match (refused, started) {
                (true, _) => ("denied", "The call was denied, so it did not run."),
                (false, false) => ("cancelled", "The turn ended before this call ran."),
                (false, true) => ("cancelled", "The turn ended before this call finished."),
            };
            Some((
                tool,
                CallEndedWithItsTurn {
                    id: tool.request.tool_call_id.as_str().to_string(),
                    status,
                    output,
                },
            ))
        })
        .collect()
}

/// What the TUI shows of the request of a call: its row, and a script
/// tool's script.
fn tool_request_events(request: &SurfaceToolRequest) -> Vec<TuiEvent> {
    let mut events = vec![TuiEvent::tool_requested(
        request.tool_call_id.as_str().to_string(),
        request.name.as_str().to_string(),
        tool_row_target(request),
        Some(request.raw_arguments.as_str()),
    )];
    if request.name.as_str() == crate::script_run::SCRIPT_TOOL
        && let Some(script) =
            crate::script_run::script_from_arguments(request.raw_arguments.as_str())
    {
        events.push(TuiEvent::ToolScript {
            id: request.tool_call_id.as_str().to_string(),
            script,
        });
    }
    events
}

fn tool_row_target(request: &SurfaceToolRequest) -> Option<String> {
    crate::hosted_session::alarm_or_schedule_row_target(
        request.name.as_str(),
        request.raw_arguments.as_str(),
    )
    .or_else(|| {
        request
            .target
            .as_ref()
            .map(|target| target.as_str().to_string())
    })
}

pub(crate) fn history_messages_from_surface_snapshot(
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
) -> Vec<crate::transcript_state::ChatMessage> {
    positioned_history_from_surface_snapshot(snapshot)
        .into_iter()
        .map(|row| row.message)
        .collect()
}

pub(crate) struct PositionedHistoryRow<'a> {
    pub(crate) message: crate::transcript_state::ChatMessage,
    pub(crate) position: Option<u64>,
    pub(crate) system_text: Option<&'a str>,
    /// The turn of the item the row shows; none for a system message or an
    /// agent's line.
    pub(crate) turn_id: Option<&'a deepanvil_runtime::surface::SurfaceTurnId>,
}

pub(crate) fn positioned_history_from_surface_snapshot(
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
) -> Vec<PositionedHistoryRow<'_>> {
    positioned_history_after_rewinds(snapshot, &BTreeSet::new())
}

/// [`positioned_history_from_surface_snapshot`], for a conversation whose
/// saved rewinds cut inside the turns `cut_inside`, at a message given while
/// the turn ran. A call that ended with its turn belongs to the turn's last
/// reply, which came after every such message, so it went with the cut: the
/// rewind removes nothing from the surface for it, and it gets no row.
pub(crate) fn positioned_history_after_rewinds<'a>(
    snapshot: &'a deepanvil_runtime::surface::SurfaceSnapshot,
    cut_inside: &BTreeSet<deepanvil_runtime::surface::SurfaceTurnId>,
) -> Vec<PositionedHistoryRow<'a>> {
    let mut rows = Vec::new();
    let mut start = 0;
    for (boundary, position, text) in crate::subagent_lines::positioned_lines(snapshot) {
        rows.extend(positioned_rows(snapshot, &snapshot.items[start..boundary]));
        rows.push(PositionedHistoryRow {
            message: crate::transcript_state::ChatMessage::System {
                text,
                expanded: false,
            },
            position: position.map(|position| position.get()),
            system_text: None,
            turn_id: None,
        });
        start = boundary;
    }
    rows.extend(positioned_rows(snapshot, &snapshot.items[start..]));
    let mut rows = with_calls_ended_with_their_turn(snapshot, rows, cut_inside);
    let mut labels = background_replies(snapshot, None)
        .into_iter()
        .filter_map(|reply| Some((reply.position, reply.label?)))
        .collect::<BTreeMap<_, _>>();
    let mut index = 0;
    while index < rows.len() {
        let position = rows[index].position;
        if let Some(label) = position.and_then(|position| labels.remove(&position)) {
            rows.insert(
                index,
                PositionedHistoryRow {
                    message: background_reply_rule(label),
                    position,
                    system_text: None,
                    turn_id: None,
                },
            );
            index += 1;
        }
        index += 1;
    }
    rows
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct BackgroundReply {
    pub(crate) operation: SurfaceOperationId,
    pub(crate) id: deepanvil_runtime::surface::SurfaceItemId,
    pub(crate) position: u64,
    pub(crate) label: Option<String>,
    pub(crate) rows: Vec<crate::transcript_state::ChatMessage>,
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct BackgroundTurnDiagnostic {
    pub(crate) operation: SurfaceOperationId,
    pub(crate) position: u64,
    pub(crate) reply_position: Option<u64>,
    pub(crate) label: Option<String>,
    pub(crate) diagnostic: crate::diagnostics::TuiDiagnostic,
}

pub(crate) fn background_reply_rule(label: String) -> crate::transcript_state::ChatMessage {
    crate::transcript_state::ChatMessage::System {
        text: label,
        expanded: false,
    }
}

pub(crate) fn background_reply_label(prompt: Option<&str>) -> String {
    match prompt {
        Some(prompt) => format!(
            "── Reply to “{}” ──",
            prompt.lines().next().unwrap_or_default()
        ),
        None => "── Reply of a background turn ──".to_owned(),
    }
}

fn background_reply_label_after(
    before: &[SurfaceItem],
    own_turn: &deepanvil_runtime::surface::SurfaceTurnId,
    turn: &deepanvil_runtime::surface::SurfaceTurnId,
) -> Option<String> {
    let prompt_at = before.iter().position(|item| {
        matches!(item, SurfaceItem::UserMessage { turn_id, .. } if turn_id == own_turn || turn_id == turn)
    });
    deepanvil_runtime::background_turn::reply_is_separated(
        prompt_at.is_some(),
        own_turn,
        turn,
        before
            .iter()
            .skip(prompt_at.map_or(0, |index| index + 1))
            .map(deepanvil_runtime::background_turn::reply_context_item),
    )
    .then(|| {
        let prompt = before.iter().find_map(|item| match item {
            SurfaceItem::UserMessage {
                turn_id,
                origin: deepanvil_runtime::surface::SurfaceItemOrigin::UserInput,
                ..
            } if turn_id == own_turn => match history_message_from_surface_item(item, &[]) {
                Some(crate::transcript_state::ChatMessage::User(text)) => Some(text),
                _ => None,
            },
            _ => None,
        });
        background_reply_label(prompt.as_deref())
    })
}

pub(crate) fn background_replies(
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
    operation_id: Option<&SurfaceOperationId>,
) -> Vec<BackgroundReply> {
    use crate::transcript_state::ChatMessage;
    if snapshot.background_reply_items.is_empty() {
        return Vec::new();
    }
    let turns = snapshot
        .operation_history
        .iter()
        .filter(|operation| operation_id.is_none_or(|id| id == &operation.operation_id))
        .flat_map(|operation| {
            operation_turn_ids(operation).into_iter().map(move |turn| {
                (
                    turn,
                    (
                        operation.initial_logical_turn_id.as_ref(),
                        &operation.operation_id,
                    ),
                )
            })
        })
        .collect::<BTreeMap<_, _>>();
    let position = |id: &deepanvil_runtime::surface::SurfaceItemId| {
        snapshot
            .transcript_positions
            .get(&format!("item:{}", id.as_str()))
            .map(|seq| seq.get())
    };
    let mut replies = Vec::new();
    let mut index = 0;
    while index < snapshot.items.len() {
        let first = &snapshot.items[index];
        let start = index;
        index += 1;
        let Some(turn) = assistant_item_turn_id(first) else {
            continue;
        };
        let Some((initial, operation)) = turns.get(turn) else {
            continue;
        };
        let id = assistant_item_id(first).expect("assistant item");
        if !snapshot.background_reply_items.contains(id) {
            continue;
        }
        let Some(at) = position(id) else { continue };
        while snapshot
            .items
            .get(index)
            .and_then(assistant_item_id)
            .is_some_and(|id| position(id) == Some(at))
        {
            index += 1;
        }
        let label =
            background_reply_label_after(&snapshot.items[..start], initial.unwrap_or(turn), turn);
        let rows =
            history_messages_from_surface_items(&snapshot.items[start..index], &snapshot.tools);
        if rows.iter().any(|row| {
            matches!(
                row,
                ChatMessage::Assistant(_) | ChatMessage::ProposedPlan(_)
            )
        }) {
            replies.push(BackgroundReply {
                operation: (*operation).clone(),
                id: id.clone(),
                position: at,
                label,
                rows,
            });
        }
    }
    replies
}

/// `rows`, and after the last row of a turn the rows of its calls that ended
/// with it, which nothing in the record shows: the live conversation showed
/// them as they were requested, and ended them with the turn. A turn a
/// rewind cut inside (`cut_inside`) lost them with its last reply.
fn with_calls_ended_with_their_turn<'a>(
    snapshot: &'a deepanvil_runtime::surface::SurfaceSnapshot,
    rows: Vec<PositionedHistoryRow<'a>>,
    cut_inside: &BTreeSet<deepanvil_runtime::surface::SurfaceTurnId>,
) -> Vec<PositionedHistoryRow<'a>> {
    let last_row_of_turn = rows
        .iter()
        .enumerate()
        .filter_map(|(index, row)| row.turn_id.map(|turn_id| (turn_id, index)))
        .collect::<BTreeMap<_, _>>();
    let mut ended_after = BTreeMap::<usize, Vec<_>>::new();
    for (tool, call) in calls_ended_with_their_turn(snapshot, None) {
        if cut_inside.contains(&tool.request.turn_id) {
            continue;
        }
        if let Some(index) = last_row_of_turn.get(&tool.request.turn_id) {
            ended_after.entry(*index).or_default().push(saved_tool_row(
                &call.id,
                Some(tool),
                call.status.to_string(),
                call.output,
            ));
        }
    }
    let mut positioned = Vec::with_capacity(rows.len());
    for (index, row) in rows.into_iter().enumerate() {
        let (position, turn_id) = (row.position, row.turn_id);
        positioned.push(row);
        for message in ended_after.remove(&index).into_iter().flatten() {
            positioned.push(PositionedHistoryRow {
                message,
                position,
                system_text: None,
                turn_id,
            });
        }
    }
    positioned
}

/// The rows of the snapshot's items alone, without the agents' lines, as a
/// side conversation shows them.
pub(crate) fn positioned_history_from_surface_items(
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
) -> Vec<PositionedHistoryRow<'_>> {
    positioned_rows(snapshot, &snapshot.items).collect()
}

fn positioned_rows<'a>(
    snapshot: &'a deepanvil_runtime::surface::SurfaceSnapshot,
    items: &'a [SurfaceItem],
) -> impl Iterator<Item = PositionedHistoryRow<'a>> {
    history_rows_from_surface_items(items, &snapshot.tools)
        .into_iter()
        .map(|(item, message)| {
            let (SurfaceItem::SystemMessage { id, .. }
            | SurfaceItem::UserMessage { id, .. }
            | SurfaceItem::AssistantMessage { id, .. }
            | SurfaceItem::AssistantReasoning { id, .. }
            | SurfaceItem::AssistantPlan { id, .. }
            | SurfaceItem::ToolResultMessage { id, .. }) = item;
            let position = snapshot
                .transcript_positions
                .get(&format!("item:{}", id.as_str()))
                .map(|position| position.get());
            let system_text = match item {
                SurfaceItem::SystemMessage { content, .. } => Some(content.as_str()),
                _ => None,
            };
            PositionedHistoryRow {
                message,
                position,
                system_text,
                turn_id: item_turn_id(item),
            }
        })
}

/// The turn that showed `item`, for the items a turn shows.
pub(crate) fn item_turn_id(item: &SurfaceItem) -> Option<&deepanvil_runtime::surface::SurfaceTurnId> {
    deepanvil_runtime::background_turn::reply_context_item(item).0
}

#[cfg(test)]
pub(crate) fn test_surface_cursor(next_seq: u64) -> SurfaceCursor {
    let mut thread_bytes = [1; 16];
    thread_bytes[6] = 0x71;
    thread_bytes[8] = 0x81;
    let mut incarnation_bytes = [2; 16];
    incarnation_bytes[6] = 0x72;
    incarnation_bytes[8] = 0x82;
    SurfaceCursor {
        thread_id: deepanvil_runtime::surface::SurfaceThreadId::try_from_bytes(thread_bytes)
            .expect("test surface thread id"),
        incarnation: deepanvil_runtime::surface::SurfaceIncarnation::try_from_bytes(incarnation_bytes)
            .expect("test surface incarnation"),
        next_seq: deepanvil_runtime::surface::SequenceNumber::new(next_seq),
        source_revision: deepanvil_runtime::surface::CursorSourceRevision::Recorded {
            durable_revision: deepanvil_runtime::surface::DurableRevision::try_new(next_seq.max(1))
                .expect("test durable revision"),
        },
    }
}

pub(crate) fn history_messages_from_surface_items(
    items: &[SurfaceItem],
    tools: &[deepanvil_runtime::surface::SurfaceToolView],
) -> Vec<crate::transcript_state::ChatMessage> {
    history_rows_from_surface_items(items, tools)
        .into_iter()
        .map(|(_, message)| message)
        .collect()
}

fn history_rows_from_surface_items<'a>(
    items: &'a [SurfaceItem],
    tools: &[deepanvil_runtime::surface::SurfaceToolView],
) -> Vec<(&'a SurfaceItem, crate::transcript_state::ChatMessage)> {
    let mut messages = Vec::new();
    let mut index = 0;
    while index < items.len() {
        let Some(turn_id) = assistant_item_turn_id(&items[index]) else {
            if let Some(message) = history_message_from_surface_item(&items[index], tools) {
                messages.push((&items[index], message));
            }
            index += 1;
            continue;
        };
        let start = index;
        while index < items.len()
            && assistant_item_turn_id(&items[index]).is_some_and(|candidate| candidate == turn_id)
        {
            index += 1;
        }
        for assistant_items in assistant_responses(&items[start..index]) {
            let of_kind = |kind: fn(&SurfaceItem) -> bool| {
                assistant_items
                    .iter()
                    .filter(move |item| kind(item))
                    .collect::<Vec<_>>()
            };
            let reasoning = of_kind(|item| matches!(item, SurfaceItem::AssistantReasoning { .. }));
            let replies = of_kind(|item| matches!(item, SurfaceItem::AssistantMessage { .. }));
            let plans = of_kind(|item| matches!(item, SurfaceItem::AssistantPlan { .. }));
            // A plan that recorded where it sat in its reply goes back there;
            // otherwise it follows the message.
            let placed = match (replies.as_slice(), plans.as_slice()) {
                (
                    [SurfaceItem::AssistantMessage { text, .. }],
                    [
                        SurfaceItem::AssistantPlan {
                            message_offset: Some(offset),
                            ..
                        },
                    ],
                ) => usize::try_from(offset.get())
                    .ok()
                    .filter(|offset| text.as_str().is_char_boundary(*offset))
                    .map(|offset| text.as_str().split_at(offset)),
                _ => None,
            };
            // Each entry is an item to show, or with `Some`, part of a reply.
            let mut ordered: Vec<(&SurfaceItem, Option<&str>)> =
                reasoning.iter().map(|item| (*item, None)).collect();
            match placed {
                Some((before, after)) => ordered.extend([
                    (replies[0], Some(before)),
                    (plans[0], None),
                    (replies[0], Some(after)),
                ]),
                None => ordered.extend(replies.iter().chain(&plans).map(|item| (*item, None))),
            }
            for (item, part) in ordered {
                let message = match part {
                    Some(text) => (!text.trim().is_empty())
                        .then(|| crate::transcript_state::ChatMessage::Assistant(text.to_string())),
                    None => history_message_from_surface_item(item, tools),
                };
                if let Some(message) = message {
                    messages.push((item, message));
                }
            }
            for item in replies.into_iter().chain(plans) {
                if let SurfaceItem::AssistantMessage {
                    cut_short: Some(reason),
                    ..
                }
                | SurfaceItem::AssistantPlan {
                    cut_short: Some(reason),
                    ..
                } = item
                {
                    messages.push((
                        item,
                        crate::transcript_state::ChatMessage::AssistantCutShort(*reason),
                    ));
                }
            }
        }
    }
    messages
}

/// Splits one turn's consecutive assistant items into the responses that
/// made them. A response records its reply before its reasoning and its plan
/// and holds one reply at most, so a second reply starts the next response.
/// Two responses follow each other with nothing between them when the turn
/// went on after a reply: a background agent's result reached the model and
/// it answered again.
fn assistant_responses(items: &[SurfaceItem]) -> Vec<&[SurfaceItem]> {
    let mut responses = Vec::new();
    let mut start = 0;
    let mut has_reply = false;
    for (index, item) in items.iter().enumerate() {
        if matches!(item, SurfaceItem::AssistantMessage { .. }) {
            if has_reply {
                responses.push(&items[start..index]);
                start = index;
            }
            has_reply = true;
        }
    }
    responses.push(&items[start..]);
    responses
}

fn assistant_item_id(item: &SurfaceItem) -> Option<&deepanvil_runtime::surface::SurfaceItemId> {
    match item {
        SurfaceItem::AssistantMessage { id, .. }
        | SurfaceItem::AssistantReasoning { id, .. }
        | SurfaceItem::AssistantPlan { id, .. } => Some(id),
        _ => None,
    }
}

fn assistant_item_turn_id(item: &SurfaceItem) -> Option<&deepanvil_runtime::surface::SurfaceTurnId> {
    match item {
        SurfaceItem::AssistantMessage { turn_id, .. }
        | SurfaceItem::AssistantReasoning { turn_id, .. }
        | SurfaceItem::AssistantPlan { turn_id, .. } => Some(turn_id),
        SurfaceItem::UserMessage { .. }
        | SurfaceItem::SystemMessage { .. }
        | SurfaceItem::ToolResultMessage { .. } => None,
    }
}

fn history_message_from_surface_item(
    item: &SurfaceItem,
    tools: &[deepanvil_runtime::surface::SurfaceToolView],
) -> Option<crate::transcript_state::ChatMessage> {
    match item {
        SurfaceItem::UserMessage { input, .. } => match input {
            SurfaceUserInputState::Pending { presentation, .. }
            | SurfaceUserInputState::ResolutionFailed { presentation, .. } => {
                visible_input_text(presentation)
            }
            SurfaceUserInputState::Resolved { fact } => match fact {
                deepanvil_runtime::surface::SurfaceResolvedInputFact::Replayable { input, .. } => {
                    Some(input.canonical_text.as_str().to_string())
                }
                deepanvil_runtime::surface::SurfaceResolvedInputFact::NonReplayable {
                    presentation,
                    ..
                } => visible_input_text(presentation),
            },
        }
        .map(|text| {
            // Nobody typed the prompt of a turn the thread woke for: it is
            // shown as the note the turn was announced with while it ran.
            if let Some(wake) = deepanvil_runtime::runtime_host::runtime_wake_for_prompt(&text) {
                crate::state_reducer::runtime_wake_message(wake)
            } else {
                crate::transcript_state::ChatMessage::User(text)
            }
        }),
        SurfaceItem::SystemMessage { content, .. }
            if content
                .as_str()
                .starts_with(deepanvil_core::conversation::IMAGE_ANALYSIS_MESSAGE_PREFIX) =>
        {
            None
        }
        SurfaceItem::SystemMessage { content, .. } => {
            Some(crate::transcript_state::ChatMessage::System {
                text: content.as_str().to_string(),
                expanded: false,
            })
        }
        SurfaceItem::AssistantMessage { text, .. } => (!text.as_str().trim().is_empty())
            .then(|| crate::transcript_state::ChatMessage::Assistant(text.as_str().to_string())),
        SurfaceItem::AssistantReasoning {
            content, summary, ..
        } => {
            let text = if content.as_str().trim().is_empty() {
                summary.as_str()
            } else {
                content.as_str()
            };
            (!text.trim().is_empty()).then(|| crate::transcript_state::ChatMessage::Reasoning {
                text: text.to_string(),
                expanded: false,
            })
        }
        SurfaceItem::AssistantPlan { text, .. } => (!text.as_str().trim().is_empty())
            .then(|| crate::transcript_state::ChatMessage::ProposedPlan(text.as_str().to_string())),
        SurfaceItem::ToolResultMessage {
            tool_call_id,
            content,
            terminal,
            ..
        } => {
            // The item holds only the result; the tool's name, target,
            // arguments and diff live on its tool view, which a resumed
            // thread still has.
            let tool = tools
                .iter()
                .find(|tool| &tool.request.tool_call_id == tool_call_id);
            Some(saved_tool_row(
                tool_call_id.as_str(),
                tool,
                tool_result_status(terminal.kind).to_string(),
                content.as_str(),
            ))
        }
    }
}

/// The row of the call `tool_call_id`, with its tool view `tool`, as a
/// conversation rebuilt from its record shows it: ended `status`, with
/// `content` gone back to the model.
fn saved_tool_row(
    tool_call_id: &str,
    tool: Option<&deepanvil_runtime::surface::SurfaceToolView>,
    status: String,
    content: &str,
) -> crate::transcript_state::ChatMessage {
    let (diff, kind) = file_change_diff(
        tool.and_then(|tool| tool.result.as_ref())
            .and_then(|result| result.file_change.as_ref()),
    );
    let mut target = tool.and_then(|tool| tool_row_target(&tool.request));
    let mut output = (!content.is_empty()).then(|| content.to_string());
    // A script's row is arranged from its tool view: the script from
    // the request, its calls from what the runtime recorded with the
    // result, what went back from the result.
    if let Some(tool) =
        tool.filter(|tool| tool.request.name.as_str() == crate::script_run::SCRIPT_TOOL)
    {
        let text = if content.is_empty() {
            tool.result
                .as_ref()
                .and_then(|result| result.error.as_ref())
                .map_or_else(String::new, |error| error.as_str().to_string())
        } else {
            content.to_string()
        };
        let run = crate::script_run::ScriptRun::saved(
            crate::script_run::script_from_arguments(tool.request.raw_arguments.as_str()),
            tool.streamed_output.as_str(),
            crate::script_run::ScriptEnd::from_status(&status, text),
        );
        let body = run.body();
        output = (!body.is_empty()).then_some(body);
        target = run.summary().map(str::to_string);
    }
    crate::transcript_state::ChatMessage::ToolCall {
        id: tool_call_id.to_string(),
        name: tool.map_or_else(
            || format!("tool:{tool_call_id}"),
            |tool| tool.request.name.as_str().to_string(),
        ),
        target,
        memory_heading: tool.and_then(|tool| {
            deepanvil_core::memory_display::memory_row(
                tool.request.name.as_str(),
                tool.request.raw_arguments.as_str(),
                status == "completed",
            )
        }),
        status,
        output,
        diff,
        kind,
        expanded: false,
    }
}

fn visible_input_text(presentation: &SurfaceInputPresentation) -> Option<String> {
    match presentation {
        SurfaceInputPresentation::Visible { text } => Some(text.as_str().to_string()),
        SurfaceInputPresentation::Redacted => None,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SurfaceProjectionError {
    CursorGap {
        expected: SurfaceCursor,
        observed: SurfaceCursor,
    },
    UnknownAssistantStream {
        stream_id: SurfaceStreamId,
    },
    ReducerRejected {
        code: SurfaceReducerErrorCode,
    },
    MissingReducerSnapshot,
    InvalidDeliveryWatermark {
        stream_id: SurfaceStreamId,
        offset: ByteOffset,
    },
}

pub(crate) type TuiStreamDeliveryWatermark = BTreeMap<SurfaceStreamId, ByteOffset>;

impl SurfaceProjectionState {
    pub(crate) fn from_surface_snapshot(snapshot: &deepanvil_runtime::surface::SurfaceSnapshot) -> Self {
        Self {
            cursor: snapshot.cursor.clone(),
            session_id: matches!(
                snapshot.thread.persistence,
                ThreadPersistence::RecordedCatalogued
            )
            .then(|| surface_thread_id_text(&snapshot.thread.thread_id)),
            title: snapshot.thread.title.as_str().to_string(),
            usage_revision: snapshot.usage.revision.get(),
            usage: core_usage_totals(&snapshot.usage.thread_total),
            context_revision: snapshot.context.revision.get(),
            context_used_tokens: usize::try_from(snapshot.context.used_tokens)
                .unwrap_or(usize::MAX),
            context_limit_tokens: usize::try_from(snapshot.context.limit_tokens)
                .unwrap_or(usize::MAX),
            workflow_tasks: workflow_task_summaries(snapshot),
            current_goal: snapshot.goal.as_ref().map(|goal| {
                thread_goal_from_surface(
                    goal,
                    snapshot.thread.created_at,
                    snapshot.thread.updated_at,
                )
            }),
            foreground_operation_id: snapshot
                .foreground_operation
                .as_ref()
                .map(|operation| operation.operation_id.clone()),
            recoverable_operation_id: snapshot
                .recoverable_user_operation()
                .map(|operation| operation.operation_id().clone()),
            goal_presentation: None,
            session_presentation: None,
            mcp_catalog: McpCatalogView::from_surface(&snapshot.mcp_catalog),
        }
    }

    pub(crate) fn with_local_mcp_configs(mut self, registry: &deepanvil_mcp::McpRegistry) -> Self {
        self.mcp_catalog.attachment_configs = Some(crate::protocol::McpAttachmentConfigs(
            registry.server_configs(),
        ));
        self
    }

    pub(crate) fn with_goal_presentation(
        mut self,
        presentation: GoalProjectionPresentation,
    ) -> Self {
        self.goal_presentation = Some(presentation);
        self
    }

    pub(crate) fn with_session_presentation(
        mut self,
        presentation: SessionProjectionPresentation,
    ) -> Self {
        self.session_presentation = Some(presentation);
        self
    }
}

struct PendingTurnStart {
    task: Option<TuiTaskLifecycle>,
    started_at_ms: Option<u64>,
}

pub(crate) struct TuiSurfaceProjection {
    cursor: SurfaceCursor,
    assistant_streams: BTreeMap<SurfaceStreamId, SurfaceAssistantStream>,
    assistant_stream_order: Vec<SurfaceStreamId>,
    completed_items: Vec<SurfaceItem>,
    project_user_messages: bool,
    operation_turn_ids: BTreeMap<SurfaceOperationId, Vec<deepanvil_runtime::surface::SurfaceTurnId>>,
    focused_operation: Option<SurfaceOperationId>,
    pending_turn_started: Option<PendingTurnStart>,
    goal: Option<SurfaceGoal>,
    reducer_state: Option<SurfaceReducerState>,
}

impl TuiSurfaceProjection {
    pub(crate) fn background_replies_for(
        &self,
        operation_id: &SurfaceOperationId,
    ) -> Vec<BackgroundReply> {
        self.reducer_state.as_ref().map_or_else(Vec::new, |state| {
            background_replies(state.snapshot(), Some(operation_id))
        })
    }

    pub(crate) fn background_turn_diagnostic(
        &self,
        operation_id: &SurfaceOperationId,
        position: u64,
        kept_reply_position: Option<u64>,
    ) -> Option<BackgroundTurnDiagnostic> {
        let snapshot = self.reducer_state.as_ref()?.snapshot();
        let operation = snapshot
            .operation_history
            .iter()
            .find(|op| &op.operation_id == operation_id)?;
        let terminal = &operation.terminal.as_ref()?.terminal;
        if matches!(
            terminal,
            OperationTerminal::Cancelled {
                reason: deepanvil_runtime::surface::CancelReason::User
            }
        ) {
            return None;
        }
        let diagnostic = crate::diagnostics::TuiDiagnostic::from_surface_terminal(terminal)?;
        let label = if kept_reply_position.is_some() {
            None
        } else if let Some(turn) = operation.initial_logical_turn_id.as_ref() {
            let reply_turn = operation
                .agent_loop_turns
                .last()
                .map_or(turn, |step| &step.turn_id);
            background_reply_label_after(&snapshot.items, turn, reply_turn)
        } else {
            Some(background_reply_label(None))
        };
        Some(BackgroundTurnDiagnostic {
            operation: operation_id.clone(),
            position,
            reply_position: kept_reply_position,
            label,
            diagnostic,
        })
    }
    pub(crate) fn from_snapshot(cursor: SurfaceCursor, streams: &[SurfaceAssistantStream]) -> Self {
        Self {
            cursor,
            assistant_stream_order: streams
                .iter()
                .map(|stream| stream.stream_id.clone())
                .collect(),
            assistant_streams: streams
                .iter()
                .map(|stream| (stream.stream_id.clone(), stream.clone()))
                .collect(),
            completed_items: Vec::new(),
            project_user_messages: false,
            operation_turn_ids: BTreeMap::new(),
            focused_operation: None,
            pending_turn_started: None,
            goal: None,
            reducer_state: None,
        }
    }

    pub(crate) fn from_surface_snapshot(snapshot: &deepanvil_runtime::surface::SurfaceSnapshot) -> Self {
        Self::from_surface_snapshot_with_clock(snapshot, None, false)
    }

    pub(crate) fn for_conversation(
        snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
        started_at_ms: Option<u64>,
    ) -> Self {
        Self::from_surface_snapshot_with_clock(snapshot, started_at_ms, true)
    }

    pub(crate) fn for_child(
        snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
        started_at_ms: Option<u64>,
    ) -> Self {
        let mut projection = Self::for_conversation(snapshot, started_at_ms);
        projection.project_user_messages = true;
        projection
    }

    fn from_surface_snapshot_with_clock(
        snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
        started_at_ms: Option<u64>,
        include_unadmitted: bool,
    ) -> Self {
        let mut projection = Self::from_snapshot(
            snapshot.cursor.clone(),
            snapshot.assistant_streams.as_slice(),
        );
        projection.focused_operation = snapshot
            .foreground_operation
            .as_ref()
            .map(|operation| operation.operation_id.clone());
        projection.pending_turn_started = snapshot
            .foreground_operation
            .as_ref()
            .filter(|operation| operation.terminal.is_none())
            .and_then(|operation| {
                let task = operation
                    .agent_loop_turns
                    .last()
                    .map(|turn| TuiTaskLifecycle {
                        id: turn.task_id.as_str().to_string(),
                        kind: "agent".to_string(),
                        status: "running".to_string(),
                        turn: turn.ordinal,
                    });
                (include_unadmitted || task.is_some()).then_some(PendingTurnStart {
                    task,
                    started_at_ms,
                })
            });
        projection.goal = snapshot.goal.clone();
        projection.completed_items = snapshot.items.clone();
        projection.operation_turn_ids = snapshot
            .operation_history
            .iter()
            .map(|operation| {
                (
                    operation.operation_id.clone(),
                    operation_turn_ids(operation),
                )
            })
            .collect();
        projection.reducer_state = Some(SurfaceReducerState::new(snapshot.clone()));
        projection
    }

    pub(crate) fn hydrate_open_streams(&mut self) -> Vec<TuiEvent> {
        self.hydrate_streams(TuiEvent::MessageDelta)
    }

    pub(crate) fn hydrate_conversation(&mut self) -> Vec<TuiEvent> {
        self.hydrate_streams(TuiEvent::OpenMessageRestored)
    }

    fn operation_is_presented_in_background(&self, operation: &SurfaceOperationId) -> bool {
        self.reducer_state.as_ref().is_some_and(|state| {
            state.snapshot().tasks.iter().any(|task| {
                task.task_type == deepanvil_runtime::surface::SurfaceTaskType::MainSession
                    && task.backgrounded
                    && task.parent_operation.as_ref() == Some(operation)
            })
        })
    }

    fn hydrate_streams(&mut self, message: fn(String) -> TuiEvent) -> Vec<TuiEvent> {
        let mut projected = Vec::new();
        if let Some(start) = self.pending_turn_started.take() {
            projected.push(TuiEvent::TurnStarted {
                turn: start.task.as_ref().map_or(0, |task| task.turn),
                task: start.task,
                started_at_ms: start.started_at_ms,
            });
        }
        projected.extend(
            self.assistant_stream_order
                .iter()
                .filter_map(|stream_id| self.assistant_streams.get(stream_id))
                .filter(|stream| {
                    stream.state == SurfaceAssistantStreamState::Open
                        && !self.operation_is_presented_in_background(&stream.fence.operation_id)
                        && self
                            .focused_operation
                            .as_ref()
                            .is_none_or(|operation| &stream.fence.operation_id == operation)
                        && !stream.text.as_str().is_empty()
                })
                .map(|stream| match stream.channel {
                    AssistantChannel::Message => message(stream.text.as_str().to_string()),
                    AssistantChannel::Reasoning => {
                        TuiEvent::ReasoningDelta(stream.text.as_str().to_string())
                    }
                    AssistantChannel::Plan => {
                        TuiEvent::ProposedPlanDelta(stream.text.as_str().to_string())
                    }
                })
                .collect::<Vec<_>>(),
        );
        projected
    }

    pub(crate) fn delivery_watermark(
        &self,
        operation_id: &SurfaceOperationId,
    ) -> TuiStreamDeliveryWatermark {
        self.assistant_streams
            .values()
            .filter(|stream| {
                &stream.fence.operation_id == operation_id
                    && stream.state != SurfaceAssistantStreamState::Discarded
            })
            .map(|stream| (stream.stream_id.clone(), stream.next_offset))
            .collect()
    }

    /// The plan stream of `message`'s reply, and where the plan sat in the
    /// reply, when the plan's completed item recorded it. A response completes
    /// into its message, then any reasoning and plan, so the plan belongs to
    /// the message it follows before anything else does.
    fn plan_inside_reply<'a>(
        &self,
        message: &SurfaceAssistantStream,
        streams: &[&'a SurfaceAssistantStream],
    ) -> Option<(&'a SurfaceAssistantStream, usize)> {
        if message.channel != AssistantChannel::Message {
            return None;
        }
        let reply = self.completed_items.iter().position(|item| {
            matches!(
                item,
                SurfaceItem::AssistantMessage { id, text, .. }
                    if *id == message.item_id && *text == message.text
            )
        })?;
        let (plan_id, at) = self.completed_items[reply + 1..]
            .iter()
            .take_while(|item| {
                matches!(
                    item,
                    SurfaceItem::AssistantReasoning { .. } | SurfaceItem::AssistantPlan { .. }
                )
            })
            .find_map(|item| match item {
                SurfaceItem::AssistantPlan {
                    id,
                    message_offset: Some(at),
                    ..
                } => Some((id, *at)),
                _ => None,
            })?;
        let at = usize::try_from(at.get())
            .ok()
            .filter(|at| message.text.as_str().is_char_boundary(*at))?;
        let plan = streams.iter().copied().find(|stream| {
            stream.channel == AssistantChannel::Plan && stream.item_id == *plan_id
        })?;
        Some((plan, at))
    }

    /// The requests of the calls of the operation `operation_id` that have
    /// not ended, in order. A surface that attaches after a call was
    /// requested hears of it only as it ends: these give its row, with
    /// what the call does, before that.
    pub(crate) fn requests_of_unfinished_calls(
        &self,
        operation_id: &SurfaceOperationId,
    ) -> Vec<TuiEvent> {
        let (Some(turn_ids), Some(state)) = (
            self.operation_turn_ids.get(operation_id),
            self.reducer_state.as_ref(),
        ) else {
            return Vec::new();
        };
        state
            .snapshot()
            .tools
            .iter()
            .filter(|tool| {
                tool.state != deepanvil_runtime::surface::SurfaceToolViewState::Completed
                    && turn_ids.contains(&tool.request.turn_id)
            })
            .flat_map(|tool| tool_request_events(&tool.request))
            .collect()
    }

    /// How the calls of the operation `operation_id` that it left
    /// unfinished as it ended ended with it, once it has ended (see
    /// [`calls_ended_with_their_turn`]); none while it runs, or when each
    /// of its calls ended by itself.
    pub(crate) fn calls_ended_with(&self, operation_id: &SurfaceOperationId) -> Option<TuiEvent> {
        let snapshot = self.reducer_state.as_ref()?.snapshot();
        let calls = calls_ended_with_their_turn(snapshot, Some(operation_id))
            .into_iter()
            .map(|(_, call)| call)
            .collect::<Vec<_>>();
        (!calls.is_empty()).then_some(TuiEvent::CallsEndedWithTheirTurn(calls))
    }

    pub(crate) fn hydrate_after_delivery_watermark(
        &self,
        operation_id: &SurfaceOperationId,
        watermark: &TuiStreamDeliveryWatermark,
    ) -> Result<Vec<TuiEvent>, SurfaceProjectionError> {
        let streams = self
            .assistant_stream_order
            .iter()
            .filter_map(|stream_id| self.assistant_streams.get(stream_id))
            .filter(|stream| {
                &stream.fence.operation_id == operation_id
                    && stream.state != SurfaceAssistantStreamState::Discarded
            })
            .collect::<Vec<_>>();
        // Where each stream's undelivered bytes start.
        let delivered = |stream: &SurfaceAssistantStream| {
            let offset = watermark
                .get(&stream.stream_id)
                .copied()
                .unwrap_or_else(|| ByteOffset::new(0));
            usize::try_from(offset.get())
                .ok()
                .filter(|offset| stream.text.as_str().is_char_boundary(*offset))
                .ok_or_else(|| SurfaceProjectionError::InvalidDeliveryWatermark {
                    stream_id: stream.stream_id.clone(),
                    offset,
                })
        };
        let mut projected = Vec::new();
        let mut placed_plans = Vec::new();
        for stream in &streams {
            if placed_plans.contains(&&stream.stream_id) {
                continue;
            }
            let from = delivered(stream)?;
            let text = stream.text.as_str();
            // A plan cut from the middle of a reply has a stream of its own,
            // so replaying stream by stream would show it after the whole
            // message. Its completed item says where it sat: split there.
            if let Some((plan, at)) = self.plan_inside_reply(stream, &streams) {
                let replay = [
                    TuiEvent::MessageDelta(text[from.min(at)..at].to_string()),
                    TuiEvent::ProposedPlanDelta(plan.text.as_str()[delivered(plan)?..].to_string()),
                    TuiEvent::MessageDelta(text[from.max(at)..].to_string()),
                ];
                projected.extend(replay.into_iter().filter(|event| {
                    !matches!(
                        event,
                        TuiEvent::MessageDelta(text) | TuiEvent::ProposedPlanDelta(text)
                            if text.is_empty()
                    )
                }));
                placed_plans.push(&plan.stream_id);
                continue;
            }
            let suffix = &text[from..];
            if suffix.is_empty() {
                continue;
            }
            projected.push(match stream.channel {
                AssistantChannel::Message => TuiEvent::MessageDelta(suffix.to_string()),
                AssistantChannel::Reasoning => TuiEvent::ReasoningDelta(suffix.to_string()),
                AssistantChannel::Plan => TuiEvent::ProposedPlanDelta(suffix.to_string()),
            });
        }
        let Some(turn_ids) = self.operation_turn_ids.get(operation_id) else {
            return Ok(projected);
        };
        let streamed_item_ids = self
            .assistant_streams
            .values()
            .filter(|stream| &stream.fence.operation_id == operation_id)
            .map(|stream| &stream.item_id)
            .collect::<Vec<_>>();
        projected.extend(self.completed_items.iter().filter_map(|item| match item {
            SurfaceItem::AssistantMessage {
                id, turn_id, text, ..
            } if turn_ids.contains(turn_id)
                && !streamed_item_ids.iter().any(|streamed| *streamed == id)
                && !text.as_str().is_empty() =>
            {
                Some(TuiEvent::MessageDelta(text.as_str().to_string()))
            }
            SurfaceItem::AssistantReasoning {
                id,
                turn_id,
                summary,
                content,
                ..
            } if turn_ids.contains(turn_id)
                && !streamed_item_ids.iter().any(|streamed| *streamed == id) =>
            {
                let text = if content.as_str().is_empty() {
                    summary.as_str()
                } else {
                    content.as_str()
                };
                (!text.is_empty()).then(|| TuiEvent::ReasoningDelta(text.to_string()))
            }
            SurfaceItem::AssistantPlan {
                id, turn_id, text, ..
            } if turn_ids.contains(turn_id)
                && !streamed_item_ids.iter().any(|streamed| *streamed == id)
                && !text.as_str().is_empty() =>
            {
                Some(TuiEvent::ProposedPlanDelta(text.as_str().to_string()))
            }
            _ => None,
        }));
        for turn_id in turn_ids {
            let discarded_item_ids = self
                .assistant_streams
                .values()
                .filter(|stream| {
                    &stream.fence.operation_id == operation_id
                        && &stream.turn_id == turn_id
                        && stream.state == SurfaceAssistantStreamState::Discarded
                })
                .map(|stream| &stream.item_id)
                .collect::<Vec<_>>();
            if discarded_item_ids.is_empty() {
                continue;
            }
            let message = self.completed_items.iter().find_map(|item| match item {
                SurfaceItem::AssistantMessage { id, text, .. }
                    if discarded_item_ids.iter().any(|discarded| *discarded == id) =>
                {
                    Some(text.as_str().to_string())
                }
                _ => None,
            });
            let reasoning = self.completed_items.iter().find_map(|item| match item {
                SurfaceItem::AssistantReasoning {
                    id,
                    summary,
                    content,
                    ..
                } if discarded_item_ids.iter().any(|discarded| *discarded == id) => Some(
                    if content.as_str().is_empty() {
                        summary.as_str()
                    } else {
                        content.as_str()
                    }
                    .to_string(),
                ),
                _ => None,
            });
            if message.is_some() || reasoning.is_some() {
                projected.push(TuiEvent::AssistantResponseCompleted(message, reasoning));
            }
            projected.extend(self.completed_items.iter().filter_map(|item| match item {
                SurfaceItem::AssistantPlan { id, text, .. }
                    if discarded_item_ids.iter().any(|discarded| *discarded == id)
                        && !text.as_str().is_empty() =>
                {
                    Some(TuiEvent::ProposedPlanDelta(text.as_str().to_string()))
                }
                _ => None,
            }));
        }
        Ok(projected)
    }

    #[allow(dead_code)]
    pub(crate) fn project_provider_retry(
        &self,
        operation_id: &SurfaceOperationId,
        retry: Option<deepanvil_core::provider_types::ProviderRetry>,
    ) -> Option<TuiEvent> {
        (self.focused_operation.as_ref() == Some(operation_id))
            .then_some(TuiEvent::ProviderRetry(retry))
    }

    pub(crate) fn focus_operation(&mut self, operation_id: SurfaceOperationId) {
        self.focused_operation = Some(operation_id);
    }

    pub(crate) fn cursor(&self) -> &SurfaceCursor {
        &self.cursor
    }

    pub(crate) fn reduce_typed_batch(
        &mut self,
        batch: &SurfaceCommitBatch,
    ) -> Result<Vec<TuiEvent>, SurfaceProjectionError> {
        if batch.cursor_before != self.cursor {
            return Err(SurfaceProjectionError::CursorGap {
                expected: self.cursor.clone(),
                observed: batch.cursor_before.clone(),
            });
        }
        let next_reducer_state = match self.reducer_state.as_ref() {
            Some(state) => {
                match deepanvil_runtime::surface::reduce_batch(SurfaceReduceMode::Live, state, batch) {
                    SurfaceReduceResult::Applied { state } => Some(state),
                    SurfaceReduceResult::AlreadyApplied { .. } => Some(state.clone()),
                    SurfaceReduceResult::Rejected { error } => {
                        return Err(SurfaceProjectionError::ReducerRejected { code: error.code });
                    }
                }
            }
            None => None,
        };

        let mut assistant_streams = self.assistant_streams.clone();
        let mut assistant_stream_order = self.assistant_stream_order.clone();
        let mut focused_operation = self.focused_operation.clone();
        let mut goal = self.goal.clone();
        let mut projected = Vec::new();
        for envelope in batch.events.as_slice() {
            let owner = match (&envelope.scope, &envelope.event) {
                (deepanvil_runtime::surface::SurfaceScope::Background { fence }, _) => {
                    Some(&fence.operation_fence.operation_id)
                }
                (_, SurfaceEvent::Plan(plan)) => plan
                    .causative_generation
                    .as_ref()
                    .map(|fence| &fence.operation_id),
                _ => None,
            };
            if let Some(owner) = owner
                && matches!(
                    &envelope.event,
                    SurfaceEvent::Assistant(_) | SurfaceEvent::Tool(_) | SurfaceEvent::Plan(_)
                )
                && self.operation_is_presented_in_background(owner)
            {
                if let SurfaceEvent::Assistant(
                    AssistantPatch::ResponseCompleted { response }
                    | AssistantPatch::ResponseKept { response, .. },
                ) = &envelope.event
                    && focused_operation.is_some()
                    && let Some(state) = &next_reducer_state
                    && let Some(reply) = background_replies(state.snapshot(), Some(owner))
                        .into_iter()
                        .find(|reply| {
                            response
                                .message_item
                                .as_ref()
                                .is_some_and(|item| item.id == reply.id)
                                || response
                                    .reasoning_item
                                    .as_ref()
                                    .is_some_and(|item| item.id == reply.id)
                                || response
                                    .plan_item
                                    .as_ref()
                                    .is_some_and(|item| item.id == reply.id)
                        })
                {
                    projected.push(TuiEvent::BackgroundReplyLanded(Box::new(reply)));
                }
                continue;
            }
            match &envelope.event {
                SurfaceEvent::Assistant(AssistantPatch::StreamOpened { stream }) => {
                    if !assistant_streams.contains_key(&stream.stream_id) {
                        assistant_stream_order.push(stream.stream_id.clone());
                    }
                    assistant_streams
                        .entry(stream.stream_id.clone())
                        .and_modify(|current| *current = stream.clone())
                        .or_insert_with(|| stream.clone());
                }
                SurfaceEvent::Assistant(AssistantPatch::Delta {
                    stream_id,
                    offset,
                    text,
                }) => {
                    let stream = assistant_streams.get_mut(stream_id).ok_or_else(|| {
                        SurfaceProjectionError::UnknownAssistantStream {
                            stream_id: stream_id.clone(),
                        }
                    })?;
                    if stream.state != SurfaceAssistantStreamState::Open
                        || stream.next_offset != *offset
                    {
                        return Err(SurfaceProjectionError::UnknownAssistantStream {
                            stream_id: stream_id.clone(),
                        });
                    }
                    stream.text = deepanvil_runtime::surface::DisplayText::new(format!(
                        "{}{}",
                        stream.text.as_str(),
                        text.as_str()
                    ));
                    stream.next_offset = deepanvil_runtime::surface::ByteOffset::new(
                        offset.get().saturating_add(text.as_str().len() as u64),
                    );
                    projected.push(assistant_delta(stream.channel, text.as_str()));
                }
                SurfaceEvent::Assistant(AssistantPatch::StreamDiscarded { stream_id, .. }) => {
                    if let Some(stream) = assistant_streams.get_mut(stream_id) {
                        if stream.state == SurfaceAssistantStreamState::Open {
                            projected.push(TuiEvent::AssistantAttemptDiscarded);
                        }
                        stream.state = SurfaceAssistantStreamState::Discarded;
                    }
                }
                SurfaceEvent::Assistant(
                    AssistantPatch::ResponseCompleted { response }
                    | AssistantPatch::ResponseKept { response, .. },
                ) => {
                    let discarded_attempt = projected
                        .iter()
                        .any(|event| matches!(event, TuiEvent::AssistantAttemptDiscarded));
                    let response_matches_streams =
                        response_matches_streamed_items(response, assistant_streams.values());
                    for stream in assistant_streams.values_mut().filter(|stream| {
                        stream.turn_id == response.turn_id
                            && stream.state == SurfaceAssistantStreamState::Open
                    }) {
                        stream.state = SurfaceAssistantStreamState::Completed;
                    }
                    if discarded_attempt || !response_matches_streams {
                        projected.push(response_completed_event(response));
                        // The completed response replaces the streamed one,
                        // plan included.
                        if let Some(plan) = response
                            .plan_item
                            .as_ref()
                            .filter(|plan| !plan.text.as_str().is_empty())
                        {
                            projected
                                .push(TuiEvent::ProposedPlanDelta(plan.text.as_str().to_string()));
                        }
                    }
                    if let SurfaceEvent::Assistant(AssistantPatch::ResponseKept {
                        reason, ..
                    }) = &envelope.event
                    {
                        projected.push(TuiEvent::AssistantReplyKept(*reason));
                    } else if response.message_item.is_some()
                        || response.reasoning_item.is_some()
                        || response.plan_item.is_some()
                    {
                        projected.push(TuiEvent::AssistantStreamClosed);
                    }
                }
                SurfaceEvent::Tool(ToolPatch::Requested { request }) => {
                    projected.extend(tool_request_events(request));
                }
                SurfaceEvent::Tool(ToolPatch::ArgumentsProgress {
                    tool_call_id,
                    arguments_bytes,
                }) => projected.push(TuiEvent::ToolCallProgress {
                    id: tool_call_id.as_str().to_string(),
                    name: None,
                    arguments_bytes: usize::try_from(arguments_bytes.get()).unwrap_or(usize::MAX),
                }),
                SurfaceEvent::Tool(ToolPatch::OutputDelta {
                    tool_call_id,
                    offset,
                    chunk,
                }) => projected.push(TuiEvent::ToolOutputAt {
                    id: tool_call_id.as_str().to_string(),
                    offset: usize::try_from(offset.get()).unwrap_or(usize::MAX),
                    chunk: chunk.as_str().to_string(),
                }),
                SurfaceEvent::Tool(ToolPatch::Completed { result }) => {
                    // A conversation can attach after the request. Restore its memory
                    // heading from the recorded request before completing the row.
                    if matches!(result.name.as_str(), "memory_read" | "memory_write")
                        && let Some(tool) = next_reducer_state.as_ref().and_then(|state| {
                            state
                                .snapshot()
                                .tools
                                .iter()
                                .find(|tool| tool.request.tool_call_id == result.tool_call_id)
                        })
                        && let Some(heading) = deepanvil_core::memory_display::memory_row(
                            result.name.as_str(),
                            tool.request.raw_arguments.as_str(),
                            true,
                        )
                    {
                        projected.push(TuiEvent::MemoryToolRequested {
                            id: result.tool_call_id.as_str().to_owned(),
                            name: result.name.as_str().to_owned(),
                            target: tool_row_target(&tool.request),
