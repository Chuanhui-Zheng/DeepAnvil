//! Event reduction for the TUI state machine.

use std::path::Path;
use std::time::Instant;

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::conversation::ConversationTarget;
use deepanvil_core::proposed_plan::{ProposedPlanSegment, ProposedPlanStreamParser};
use deepanvil_runtime::runtime_host::RuntimeWake;
use deepanvil_runtime::schedules::delivery::PresentedDelivery;

use crate::diagnostics::{DiagnosticContext, TuiDiagnostic};
use crate::display_text::truncate_to_display_width;
use crate::protocol::{
    PendingTuiInput, PendingWorkflowNotification, TaskTranscriptRequest, TaskTranscriptResult,
    TuiEvent, TuiMcpElicitationMode, UserAction,
};
use crate::script_run::{SCRIPT_TOOL, ScriptEnd, ScriptRun};
use crate::streaming_markdown::{StreamingMarkdownAction, StreamingMarkdownAssembler};
use crate::surface_projection::{
    SurfaceGoalProjectionEffect, SurfaceOperationProjectionApply, SurfaceOperationProjectionEffect,
    SurfaceOperationProjectionState, SurfaceProjectionState, SurfaceSessionProjectionApply,
    SurfaceSessionProjectionEffect, SurfaceSessionProjectionState,
};
use crate::transcript_state::ChatMessage;
use crate::types::{
    AppState, AppStatus, ApprovalDialog, ApprovalOption, PanelMode, PlanApprovalDialog, RecapState,
    SideConversationUiState, SideParentStatus, TaskTranscriptViewState,
};
use crate::user_input_dialog::UserInputDialog;

const GOAL_NOTICE_OBJECTIVE_WIDTH: usize = 80;

fn format_goal_notice(goal: &deepanvil_core::goal_types::ThreadGoal) -> String {
    use deepanvil_core::goal_types::{
        format_goal_elapsed_seconds, format_tokens_compact, goal_status_label,
    };

    let objective = goal
        .objective
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let mut parts = vec![
        format!("Goal {}", goal_status_label(goal.status)),
        truncate_to_display_width(&objective, GOAL_NOTICE_OBJECTIVE_WIDTH),
    ];
    if goal.time_used_seconds > 0 {
        parts.push(format_goal_elapsed_seconds(goal.time_used_seconds));
    }
    if let Some(token_budget) = goal.token_budget {
        parts.push(format!(
            "{}/{} tok",
            format_tokens_compact(goal.tokens_used),
            format_tokens_compact(token_budget)
        ));
    }
    parts.join(" · ")
}

/// What the conversation shows in place of a prompt when the thread started
/// a turn on its own because background agents finished.
pub(crate) const CHILD_RESULTS_WAKE_NOTE: &str =
    "Background agents finished; continuing with their results.";
pub(crate) const ALARM_WAKE_NOTE: &str = "Alarm due";
/// What the conversation shows in place of the prompt of a finished
/// workflow's turn when nothing more of its result is known.
pub(crate) const WORKFLOW_RESULT_NOTE: &str = "Workflow finished.";
pub(crate) const ALARM_LIMIT_NOTIFICATION: &str = "Alarms are held after 20 wakes without you.";

/// The ways a workflow the terminal UI started can end, as its note names
/// them.
const WORKFLOW_RESULT_STATUSES: [&str; 4] = ["completed", "failed", "stopped", "cancelled"];

/// The note for a finished background workflow: shown when it ends, and in
/// place of the prompt of the turn it started when the conversation is read
/// back. `summary` is [`workflow_result_summary`].
pub(crate) fn workflow_result_note(status: &str, summary: &str) -> ChatMessage {
    ChatMessage::System {
        text: format!("Workflow {status}. {summary}"),
        expanded: false,
    }
}

/// What a finished workflow's note says of it: its name, then its result.
pub(crate) fn workflow_result_summary(
    notice: &deepanvil_runtime::workflow_notice::WorkflowResultNotice,
) -> String {
    if notice.name.is_empty() {
        notice.summary.clone()
    } else {
        format!("{}: {}", notice.name, notice.summary)
    }
}

/// The note shown in place of the prompt of a finished workflow's turn read
/// back from a saved conversation: the one the live run showed, from the
/// notice the turn's opening delivered, or the plain one when there is no
/// such notice.
pub(crate) fn saved_workflow_result_note(
    notice: Option<&deepanvil_runtime::workflow_notice::WorkflowResultNotice>,
) -> ChatMessage {
    match notice {
        Some(notice) if WORKFLOW_RESULT_STATUSES.contains(&notice.status.as_str()) => {
            workflow_result_note(&notice.status, &workflow_result_summary(notice))
        }
        _ => runtime_wake_message(RuntimeWake::WorkflowResult),
    }
}

/// Whether `text` is a finished workflow's note.
#[cfg(test)]
pub(crate) fn is_workflow_result_note(text: &str) -> bool {
    text == WORKFLOW_RESULT_NOTE
        || WORKFLOW_RESULT_STATUSES.iter().any(|status| {
            text.strip_prefix("Workflow ")
                .and_then(|rest| rest.strip_prefix(status))
                .is_some_and(|rest| rest.starts_with(". "))
        })
}

pub(crate) fn runtime_wake_message(wake: RuntimeWake) -> ChatMessage {
    ChatMessage::System {
        text: match wake {
            RuntimeWake::ChildResults => CHILD_RESULTS_WAKE_NOTE,
            RuntimeWake::Alarm => ALARM_WAKE_NOTE,
            RuntimeWake::WorkflowResult => WORKFLOW_RESULT_NOTE,
        }
        .to_owned(),
        expanded: false,
    }
}

/// Puts `chunk` at `offset` of `text`, in place of what was there, or at
/// its end when no offset is given.
fn put_output(text: &mut String, offset: Option<usize>, chunk: &str) {
    if let Some(offset) = offset {
        let mut end = offset.min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text.push_str(chunk);
}

impl AppState {
    pub(crate) fn accept_surface_delivery(&mut self, event: TuiEvent) -> Option<TuiEvent> {
        let TuiEvent::SurfaceDelivery(delivery) = event else {
            return Some(event);
        };
        let (cursor, event, owner) = *delivery;
        if let Some(owner) = owner {
            let accepted = event.accepts_lifecycle(
                self.lifecycle_cursor.as_ref(),
                &owner,
                &cursor,
                matches!(
                    self.status,
                    AppStatus::WaitingApproval | AppStatus::WaitingUserInput
                ),
            );
            if matches!(event, TuiEvent::OperationUsageFinalized(_)) {
                return self
                    .lifecycle_cursor
                    .as_ref()
                    .is_some_and(|delivery| {
                        delivery.live
                            && delivery.owner == owner
                            && delivery.cursor.next_seq <= cursor.next_seq
                    })
                    .then_some(event);
            }
            if let TuiEvent::Diagnostic(diagnostic) = event {
                if accepted {
                    return Some(TuiEvent::Diagnostic(diagnostic));
                }
                let current_turn_seen = self.turn_diagnostic_seen;
                self.push_message(ChatMessage::Diagnostic(diagnostic));
                self.turn_diagnostic_seen = current_turn_seen;
                return None;
            }
            if let TuiEvent::Compacted {
                before_messages,
                after_messages,
                ref reason,
                ref strategy,
                collapsed_messages,
                ref status_text,
            } = event
            {
                if accepted {
                    return Some(event);
                }
                self.push_action_receipt(&format_compaction_notice(
                    reason,
                    strategy,
                    before_messages,
                    after_messages,
                    collapsed_messages,
                    status_text,
                ));
                return None;
            }
            if !accepted
                || matches!(event, TuiEvent::TerminalRecoveryNeeded(_))
                    && self.status == AppStatus::Idle
                    && self.lifecycle_cursor.as_ref().is_some_and(|previous| {
                        !previous.live && previous.owner == owner && previous.cursor == cursor
                    })
            {
                return None;
            }
            self.lifecycle_cursor =
                Some(event.lifecycle_delivery(owner, cursor, self.lifecycle_cursor.as_ref()));
            if matches!(event, TuiEvent::OperationReleased) {
                return None;
            }
        }
        Some(event)
    }

    fn clear_terminal_interactions(&mut self) {
        self.approval_dialog = None;
        self.interaction.pending_input = None;
        self.interaction.pending_mcp_elicitation_mode = None;
        self.interaction.pending_submission = None;
        self.user_input_dialog = None;
    }

    fn tool_requested(
        &mut self,
        id: String,
        name: String,
        target: Option<String>,
        memory_heading: Option<String>,
    ) {
        // A surface that attaches while a call runs, or waits to run, says
        // again what it requested, as a completion of a memory call does:
        // the call keeps its one row.
        if self.transcript.messages.iter().rev().any(|message| {
            matches!(message, ChatMessage::ToolCall { id: row_id, name: row_name, status, .. }
            if row_id == &id && row_name == &name && status == "running")
        }) {
            return;
        }
        // A tool call ends the model call that made it; what streams
        // next comes from the following call.
        if is_panel_owned_tool_progress_name(&name) {
            self.transcript.call_start = self.transcript.messages.len();
            return;
        }
        // A request starts its run: a call id used again must not
        // show the earlier run's calls and result. The script and
        // the calls follow the request.
        if name == SCRIPT_TOOL {
            self.transcript.script_runs.remove(&id);
        }
        if let Some(index) = self.receiving_tool_call_message_index(&id) {
            self.mutate_message(index, |message| {
                let ChatMessage::ToolCall {
                    name: existing_name,
                    target: existing_target,
                    memory_heading: existing_heading,
                    status,
                    ..
                } = message
                else {
                    unreachable!();
                };
                *existing_name = name;
                *existing_target = target;
                *existing_heading = memory_heading;
                *status = "running".to_string();
            });
            return;
        }
        self.finish_assistant_stream();
        self.push_message(ChatMessage::ToolCall {
            id,
            name,
            target,
            memory_heading,
            status: "running".to_string(),
            output: None,
            diff: None,
            kind: None,
            expanded: false,
        });
    }

    /// Adds output a tool wrote to its row: to a script's calls, or to any
    /// other tool's output.
    fn take_tool_output(&mut self, id: String, offset: Option<usize>, chunk: &str) {
        let script_row_status =
            self.transcript
                .messages
                .iter()
                .rev()
                .find_map(|message| match message {
                    ChatMessage::ToolCall {
                        id: existing_id,
                        name,
                        status,
                        ..
                    } if existing_id == &id && name == SCRIPT_TOOL => Some(status.as_str()),
                    _ => None,
                });
        if let Some(status) = script_row_status {
            // A row rebuilt from the conversation's record has no run of its
            // own and already shows what the record holds.
            if offset.is_some()
                && !matches!(status, "running" | "receiving")
                && !self.transcript.script_runs.contains_key(&id)
            {
                return;
            }
            let run = self
                .transcript
                .script_runs
                .entry(id.clone())
                .or_insert_with(ScriptRun::live);
            put_output(&mut run.calls, offset, chunk);
            self.refresh_script_row(&id);
            return;
        }
        if let Some(index) = self.transcript.messages.iter().rposition(|message| {
            matches!(message, ChatMessage::ToolCall { id: existing_id, .. } if existing_id == &id)
        }) {
            self.mutate_message(index, |message| {
                let ChatMessage::ToolCall { output, .. } = message else {
                    unreachable!();
                };
                put_output(output.get_or_insert_with(String::new), offset, chunk);
            });
        } else if offset == Some(0) {
            // Kept for the result that follows it and makes the row.
            self.transcript.recorded_output_without_row = Some((id, chunk.to_string()));
        }
    }

    /// Ends the row of `call`, which ended with its turn, if the row still
    /// runs; a call with no such row gets none.
    fn end_call_with_its_turn(&mut self, call: &crate::surface_projection::CallEndedWithItsTurn) {
        let Some(index) = self.transcript.messages.iter().rposition(|message| {
            matches!(
                message,
                ChatMessage::ToolCall { id, status, .. }
                    if id == &call.id && matches!(status.as_str(), "running" | "receiving")
            )
        }) else {
            return;
        };
        let mut script = false;
        self.mutate_message(index, |message| {
            let ChatMessage::ToolCall {
                name,
                status,
                output,
                ..
            } = message
            else {
                unreachable!();
            };
            script = name == SCRIPT_TOOL;
            *status = call.status.to_string();
            *output = Some(call.output.to_string());
        });
        if script {
            self.transcript
                .script_runs
                .entry(call.id.clone())
                .or_insert_with(ScriptRun::live)
                .end = Some(ScriptEnd::from_status(call.status, call.output.to_string()));
            self.refresh_script_row(&call.id);
        }
    }

    /// Rewrites a `run_script` row from its run's parts.
    fn refresh_script_row(&mut self, id: &str) {
        let Some(run) = self.transcript.script_runs.get(id) else {
            return;
        };
        let body = run.body();
        let summary = run.summary().map(str::to_string);
        if let Some(index) = self.transcript.messages.iter().rposition(|message| {
            matches!(message, ChatMessage::ToolCall { id: existing_id, .. } if existing_id == id)
        }) {
            self.mutate_message(index, |message| {
                let ChatMessage::ToolCall { target, output, .. } = message else {
                    unreachable!();
                };
                *output = (!body.is_empty()).then_some(body);
                *target = summary;
            });
        }
    }

    pub fn update(&mut self, event: TuiEvent) {
        self.reconcile_message_tracking();
        match event {
            TuiEvent::ThreadsCatalogLoaded(completion) => {
                crate::console::catalog_loading::apply(self, *completion);
            }
            TuiEvent::SavedCatalogLoaded(completion) => {
                crate::surfaces::sessions::apply_catalog(self, *completion);
            }
            TuiEvent::ConversationPreviewLoaded {
                session_id,
                token,
                result,
            } => {
                crate::console::preview::apply_loaded(self, &session_id, token, result);
            }
            TuiEvent::TerminalRead { request, result } => {
                crate::console::terminal::apply_read(self, request, result);
            }
            TuiEvent::TerminalStopped { task_id, result } => {
                crate::console::terminal::apply_stopped(self, &task_id, result);
            }
            TuiEvent::ReviewLoaded { token, result } => {
                crate::console::review::apply_snapshot(self, token, result);
            }
            TuiEvent::ReviewDiffLoaded {
                token,
                path,
                result,
            } => {
                crate::console::review::apply_diff(self, token, &path, result);
            }
            TuiEvent::ReviewPrepared { token, result } => {
                crate::console::review::apply_preparation(self, token, result);
            }
            TuiEvent::ReviewWriteFinished { token, result } => {
                crate::console::review::apply_write(self, token, result);
            }
            TuiEvent::WorktreesLoaded {
                token,
                result,
                root_trusted,
            } => {
                crate::surfaces::work_location::apply_worktrees_loaded(
                    self,
                    token,
                    result,
                    root_trusted,
                );
            }
            TuiEvent::WorktreeCreated { token, result } => {
                crate::surfaces::work_location::apply_worktree_created(self, token, result);
            }
            TuiEvent::WorktreeRemoved {
                token,
                name,
                result,
            } => {
                crate::surfaces::work_location::apply_worktree_removed(self, token, &name, result);
            }
            TuiEvent::BranchesLoaded { token, result } => {
                crate::surfaces::work_location::apply_branches_loaded(self, token, result);
            }
            TuiEvent::BranchSwitched {
                token,
                folder,
                result,
            } => {
                crate::surfaces::work_location::apply_branch_switched(self, token, &folder, result);
            }
            TuiEvent::ToolImagesLoaded { call_id, result } => {
                if self.pending_tool_image_call_id.as_deref() != Some(call_id.as_str()) {
                    return;
                }
                self.pending_tool_image_call_id = None;
                match result {
                    Ok(images) => match images.into_iter().next() {
                        Some(image) => match crate::image_preview::open_tool_image(image) {
                            Ok(viewer) => self.image_viewer = Some(viewer),
                            Err(error) => self.push_message(ChatMessage::Error(error)),
                        },
                        None => self.push_message(ChatMessage::Error(
                            "That screenshot is no longer available.".to_string(),
                        )),
                    },
                    Err(error) => self.push_message(ChatMessage::Error(error)),
                }
            }
            event @ TuiEvent::SurfaceDelivery(_) => {
                if let Some(event) = self.accept_surface_delivery(event) {
                    self.update(event);
                }
            }
            TuiEvent::TerminalRecoveryNeeded(message) => {
                self.clear_command_surface();
                self.clear_terminal_interactions();
                self.update(TuiEvent::Error(message));
                self.set_status(AppStatus::Idle);
            }
            TuiEvent::Attached(_) => {
                eprintln!("deepanvil: ignored an attached TUI event that bypassed attachment fencing");
            }
            TuiEvent::SessionAttachmentActivated
            | TuiEvent::SurfaceRequestSettled(_)
            | TuiEvent::OperationReleased => {}
            TuiEvent::WorkspaceFolder { path } => {
                let current = Path::new(&self.workspace_path);
                let same_folder = current == path
                    || current
                        .canonicalize()
                        .ok()
                        .zip(path.canonicalize().ok())
                        .is_some_and(|(current, next)| current == next);
                if !same_folder {
                    self.workspace_path = path.display().to_string();
                    self.cwd = crate::workspace_status::display_cwd(&path);
                    self.workspace_git = None;
                    crate::console::review::workspace_changed(self);
                    if let Some(events) = self.console_event_tx.clone() {
                        crate::workspace_status::read_on_worker(path, events);
                    }
                }
            }
            TuiEvent::WorkspaceStatusRead { path, status } => {
                if Path::new(&self.workspace_path) == path {
                    self.cwd = status.cwd;
                    self.workspace_git = status.git;
                }
            }
            TuiEvent::SideConversationChanged {
                active,
                available,
                parent_thread_id,
                parent_title,
                parent_status,
            } => {
                if active != self.side_conversation_visible {
                    crate::console::review::conversation_changed(self);
                    self.invalidate_recap();
                }
                if available {
                    self.side_conversation = Some(SideConversationUiState {
                        parent_thread_id,
                        parent_title,
                        parent_status,
                    });
                } else {
                    self.side_conversation = None;
                }
                if active {
                    self.surface_metrics.discard_turn();
                    self.alarms = None;
                    self.schedules = None;
                    self.refresh_agent_display_tasks();
                }
                self.side_conversation_visible = active;
            }
            TuiEvent::SideParentStatusChanged(status) => {
                if let Some(side) = self.side_conversation.as_mut() {
                    side.parent_status = status;
                }
                if self.conversation_target.task_id().is_some() {
                    self.main_behind_child = Some(status);
                }
            }
            TuiEvent::ChildFocusChanged { task_id } => {
                if task_id.is_none() {
                    self.main_behind_child = None;
                    // The parent projection can already be on screen when this
                    // arrives. Keep any panel the user opened in that frame.
                    if self.conversation_target.task_id().is_none() {
                        return;
                    }
                }
                self.pending_tool_image_call_id = None;
                self.invalidate_recap();
                // Only snapshot the current workflow task list when transitioning
                // from Main into a child. For sibling switches (Child -> Child)
                // reuse the existing background_workflow_tasks so the parent dock
                // state is never overwritten with a previous child's projection.
                if task_id.is_some() && self.conversation_target.task_id().is_none() {
                    self.background_workflow_tasks = self.workflow_panel.task_list();
                    self.main_session_behind_child
                        .clone_from(&self.surface_session);
                }
                self.focused_workflow_tasks.clear();
                self.agent_dock_selected_task_id.clone_from(&task_id);
                self.set_conversation_target(match task_id {
                    Some(task_id) => ConversationTarget::subagent(task_id),
                    None => ConversationTarget::Main,
                });
                if self.selected_agent_dock_task().is_none() {
                    self.agent_dock_selected_task_id = None;
                }
                self.task_transcript = None;
                self.panel_mode = PanelMode::Conversation;
                self.scroll_to_bottom();
            }
            TuiEvent::SurfaceProjectionSynced(projection) => {
                if self.apply_surface_projection_state(*projection) {
                    self.announce_visible_agent_lines();
                }
            }
            TuiEvent::BackgroundReplySnapshot(cursor) => {
                self.transcript.background_reply_snapshot = Some(cursor);
            }
            TuiEvent::BackgroundReplyLanded(reply) => {
                self.apply_background_reply(*reply);
            }
            TuiEvent::BackgroundReplyDiscarded(operation) => {
                self.remove_handed_off_reply(&operation);
            }
            TuiEvent::BackgroundTurnDiagnostic(ending) => {
                let ending = *ending;
                if !self.background_reply_precedes_snapshot(ending.position) {
                    self.present_background_rows(
                        &ending.operation,
                        ending.reply_position.unwrap_or(ending.position),
                        ending.label,
                        vec![ChatMessage::Diagnostic(ending.diagnostic)],
                        ending.reply_position.is_some(),
                    );
                }
            }
            TuiEvent::BackgroundReplyHandoff(operation) => {
                if self
                    .lifecycle_cursor
                    .as_ref()
                    .is_some_and(|delivery| delivery.owner != operation && delivery.live)
                {
                    return;
                }
                self.set_status(AppStatus::Idle);
                let start = self.current_call_boundary().map_or(0, |row| row + 1);
                self.flush_proposed_plan_parser();
                self.finish_assistant_stream();
                if let Some(revisions) = self.transcript.message_revisions.get(start..)
                    && !revisions.is_empty()
                {
                    self.transcript
                        .handed_off_reply_revisions
                        .insert(operation, revisions.iter().copied().collect());
                }
            }
            TuiEvent::NewSessionStarted => {
                crate::console::terminal::conversation_changed(self);
                self.clear_command_surface();
                self.mention_bindings.clear();
                self.atomic_skill_tokens.clear();
                self.pending_pastes.clear();
                self.composer_images.reset_for_new_session();
                self.returned_queue_entries.clear();
                self.returned_queue_notices.clear();
                self.main_behind_child = None;
                self.pending_tool_image_call_id = None;
                self.invalidate_recap();
                self.task_transcript = None;
                self.agent_dock_selected_task_id = None;
                self.command_ends.clear();
                self.set_conversation_target(ConversationTarget::Main);
                self.turn_diagnostic_seen = false;
                self.announced_subagent_batches.clear();
                self.announced_subagent_terminals.clear();
                self.transcript.awaiting_conversation = false;
                self.welcome_art.restart();
                crate::console::catalog_loading::refresh(self);
            }
            TuiEvent::SessionProjectionReset(projection) => {
                let seed = projection.foreground_operation_id.clone().map(|owner| {
                    crate::protocol::LifecycleDelivery {
                        owner,
                        cursor: projection.cursor.clone(),
                        delivered: None,
                        live: true,
                    }
                });
                self.reset_main_projection(*projection, seed, true);
                crate::console::catalog_loading::refresh(self);
            }
            TuiEvent::ReturnedMainProjection(projection, seed) => {
                self.reset_main_projection(*projection, seed, false);
            }
            TuiEvent::ChildProjectionReset {
                task_id,
                main_status,
                projection,
                input_context,
            } => {
                if !SurfaceSessionProjectionState::accepts_reset(&projection)
                    || !SurfaceOperationProjectionState::accepts_reset(&projection)
                {
                    return;
                }
                // A gap rebuild keeps the attachment and its queue revision
                // fence, including an edit that still awaits its receipt.
                let (context, queue) = if input_context.is_none()
                    && self.conversation_target().task_id() == Some(&task_id)
                {
                    (
                        self.child_input.take(),
                        std::mem::take(&mut self.child_queue),
                    )
                } else {
                    (input_context, Default::default())
                };
                self.reset_child_view(task_id, main_status, false);
                self.child_input = context;
                self.child_queue = queue;
                self.apply_surface_projection_state(*projection);
            }
            TuiEvent::FinishedChildProjection {
                task_id,
                main_status,
                projection,
                closed_queue,
            } => {
                self.reset_child_view(task_id, Some(main_status), true);
                if let Some(snapshot) = closed_queue {
                    self.child_queue.replace_runtime_projection(snapshot, None);
                }
                if let Some(projection) = projection {
                    self.apply_surface_projection_state(*projection);
                } else {
                    self.update_workflow_panel(self.background_workflow_tasks.clone());
                }
            }
            TuiEvent::SavedSessionsUpdated {
                sessions,
