use crossbeam_channel as mpsc;

use deepanvil_runtime::mentions::MentionBindings;
use ratatui_textarea::TextArea;

use crate::action_dispatcher::InteractionResponseAck;
use crate::bridge;
use crate::composer_images::ComposerImageAttachment;
use crate::composer_input_actions::sync_vim_mode_label;
use crate::composer_textarea::{
    NOTHING_TO_BACKTRACK_HINT, expand_pending_pastes_with_bindings, make_composer_with_bindings,
    make_textarea_with_text, textarea_text,
};
use crate::insert_escape::write_held_key;
use crate::protocol::{TuiEvent, UserAction};
use crate::terminal_presentation::{TerminalNotification, TerminalPresentation};
use crate::theme::Theme;
use crate::types::{AppState, AppStatus};
use crate::vim::VimState;
use crate::workflow_notifications::{
    drain_pending_workflow_notifications, is_workflow_notification_turn_boundary,
    queue_workflow_terminal_notification, remove_pending_workflow_notification_by_id,
    submit_pending_workflow_notification,
};

pub(crate) fn handle_interaction_response_ack(
    ack: InteractionResponseAck,
    state: &mut AppState,
    textarea: &mut TextArea,
    vim_state: &mut VimState,
    theme: &Theme,
) {
    match ack {
        InteractionResponseAck::Committed { key } => {
            let summary = state
                .interaction
                .pending_submission
                .as_ref()
                .filter(|submission| submission.key == key)
                .and_then(|submission| submission.response_summary.clone());
            state.discard_pending_interaction_submission(&key);
            if let Some(summary) = summary {
                state.push_message(crate::transcript_state::ChatMessage::System {
                    text: summary,
                    expanded: false,
                });
            }
        }
        InteractionResponseAck::NoLongerPending { key, message } => {
            let input_submission = matches!(
                key.kind,
                crate::protocol::TuiInteractionKind::UserInput
                    | crate::protocol::TuiInteractionKind::McpElicitation
            );
            if !input_submission || state.discard_pending_interaction_submission(&key) {
                apply_interaction_operation_rejection(message, state, textarea, vim_state);
            }
        }
        InteractionResponseAck::Failed { key, message } => {
            let input_submission = matches!(
                key.kind,
                crate::protocol::TuiInteractionKind::UserInput
                    | crate::protocol::TuiInteractionKind::McpElicitation
            );
            if input_submission {
                // It goes in the input as it is, by that input's bindings.
                write_held_key(state, vim_state, textarea);
                if let Some(visible_text) =
                    state.restore_pending_interaction_submission(&key, message)
                {
                    vim_state.reset_insert(textarea, theme);
                    sync_vim_mode_label(state, vim_state);
                    *textarea = make_composer_with_bindings(
                        &visible_text,
                        &mut state.mention_bindings,
                        vim_state,
                        theme,
                    );
                    state.reset_history_navigation();
                }
            } else {
                apply_interaction_operation_rejection(message, state, textarea, vim_state);
            }
        }
    }
    if state.viewport.auto_scroll {
        state.scroll_to_bottom();
    }
}

fn apply_interaction_operation_rejection(
    message: String,
    state: &mut AppState,
    textarea: &mut TextArea,
    vim_state: &mut VimState,
) {
    let previous_status = state.status;
    state.update(TuiEvent::OperationRejected(message));
    if state.status != previous_status {
        write_held_key(state, vim_state, textarea);
        vim_state.cancel_pending_command();
    }
}

pub(crate) fn terminal_notification_for_event(
    event: &TuiEvent,
    state: &AppState,
) -> Option<TerminalNotification> {
    let message = match event {
        TuiEvent::ApprovalNeeded {
            tool,
            target,
            preview,
            mcp_definition_changed,
            ..
        } if *mcp_definition_changed
            || crate::types::ApprovalDialog::is_confirmation_preview(tool, preview.as_deref())
            || !state.approval_is_allowlisted(tool, target.as_deref()) =>
        {
            "Approval required"
        }
        TuiEvent::ApprovalNeeded { .. } => return None,
        TuiEvent::PermissionApprovalNeeded { .. } => "Permission approval required",
        TuiEvent::UserInputRequested { .. } => "Input required",
        TuiEvent::McpElicitationRequested { .. } => "MCP input required",
        TuiEvent::AlarmLimitReached
            if state.main_alarm_view_visible()
                && state.alarms.as_ref().and_then(|view| view.hold)
                    == Some(deepanvil_runtime::AlarmHold::Limit) =>
        {
            crate::state_reducer::ALARM_LIMIT_NOTIFICATION
        }
        TuiEvent::Delivery(delivery)
            if delivery.kind == deepanvil_runtime::schedules::delivery::DeliveryKind::Report
                && state.conversation_target
                    == deepanvil_core::conversation::ConversationTarget::Main
                && !state.delivery_already_visible(&delivery.id) =>
        {
            return Some(TerminalNotification::new(&delivery.label));
        }
        TuiEvent::SessionCompleted { status } if status == "success" => "Task completed",
        TuiEvent::SessionCompleted { status } => {
            return Some(TerminalNotification::new(format!("Task {status}")));
        }
        TuiEvent::WorkflowNotification { status, .. } if status == "completed" => {
            "Workflow completed"
        }
        TuiEvent::WorkflowNotification { status, .. } => {
            return Some(TerminalNotification::new(format!("Workflow {status}")));
        }
        _ => return None,
    };
    Some(TerminalNotification::new(message))
}

impl AppState {
    fn append_returned(
        &mut self,
        draft: &mut String,
        mut text: String,
        mut bindings: MentionBindings,
        images: Vec<ComposerImageAttachment>,
    ) {
        self.composer_images
            .append_returned_images(draft, &mut text, &mut bindings, images);
        if text.is_empty() {
            return;
        }
        self.mention_bindings.reconcile(draft);
        bindings.reconcile(&text);
        if !draft.is_empty() {
            draft.push_str("\n\n");
        }
        let offset = draft.len();
        draft.push_str(&text);
        let shifted = bindings.bindings().iter().cloned().map(|mut binding| {
            binding.start += offset;
            binding.end += offset;
            binding
        });
        // What the person did not type of either, such as an MCP prompt's
        // text, stays untyped.
        let untyped = self
            .mention_bindings
            .untyped_ranges()
            .chain(
                bindings
                    .untyped_ranges()
                    .map(|range| range.start + offset..range.end + offset),
            )
            .collect::<Vec<_>>();
        self.mention_bindings = MentionBindings::from_bindings(
            draft,
            self.mention_bindings
                .bindings()
                .iter()
                .cloned()
                .chain(shifted)
                .collect(),
        )
        .with_untyped_ranges(untyped);
        self.reset_history_navigation();
    }
}

pub(crate) fn append_to_draft(
    state: &mut AppState,
    text: String,
    textarea: &mut TextArea,
    vim_state: &mut VimState,
    theme: &Theme,
) {
    write_held_key(state, vim_state, textarea);
    vim_state.reset_insert(textarea, theme);
    sync_vim_mode_label(state, vim_state);
    let mut draft = textarea_text(textarea);
    state.append_returned(&mut draft, text, MentionBindings::default(), Vec::new());
    *textarea = make_composer_with_bindings(&draft, &mut state.mention_bindings, vim_state, theme);
}

fn restore_conversation_draft(
    state: &mut AppState,
    previous: &str,
    next: &str,
    textarea: &mut TextArea,
    vim_state: &mut VimState,
    theme: &Theme,
) {
    use crate::queued_input::QueuedComposerState;

    write_held_key(state, vim_state, textarea);
    let visible_text = textarea_text(textarea);
    let images = state.composer_images.attachments_for_text(&visible_text);
    let previous_draft = QueuedComposerState {
        visible_text,
        images,
        mention_bindings: std::mem::take(&mut state.mention_bindings),
        pending_pastes: std::mem::take(&mut state.pending_pastes),
    };
    state
        .conversation_drafts
        .insert(previous.to_owned(), previous_draft);
    let next_draft =
        state
            .conversation_drafts
            .remove(next)
            .unwrap_or_else(|| QueuedComposerState {
                visible_text: String::new(),
                images: Vec::new(),
                mention_bindings: MentionBindings::default(),
                pending_pastes: Vec::new(),
            });
    vim_state.reset_insert(textarea, theme);
    sync_vim_mode_label(state, vim_state);
    state.mention_bindings = next_draft.mention_bindings;
    *textarea = make_composer_with_bindings(
        &next_draft.visible_text,
        &mut state.mention_bindings,
        vim_state,
        theme,
    );
    state.atomic_skill_tokens.clear();
    state.pending_pastes = next_draft.pending_pastes;
    state.composer_images.restore(next_draft.images);
    state.reset_history_navigation();
}

pub(crate) struct ScheduleParentComposer {
    text: String,
    cursor: ratatui_textarea::DataCursor,
    vim: VimState,
    mentions: MentionBindings,
    skill_tokens: MentionBindings,
    pending_pastes: Vec<(String, String)>,
    images: crate::composer_images::ComposerImageState,
}

pub(crate) fn handle_runtime_event(
    tui_event: TuiEvent,
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
    textarea: &mut TextArea,
    vim_state: &mut VimState,
    theme: &Theme,
    presentation: &mut TerminalPresentation,
) {
    if matches!(tui_event, TuiEvent::NothingToBacktrack) {
        if state.status == AppStatus::Idle && textarea.is_empty() {
            textarea.set_placeholder_text(NOTHING_TO_BACKTRACK_HINT);
        }
        return;
    }
    let initial_status = state.status;
    let terminal_notification = terminal_notification_for_event(&tui_event, state);
    // A call the runtime flags as to a changed MCP tool is never answered
    // here: the flag comes with the approval, while the MCP catalog that
    // `approval_is_allowlisted` also checks may learn of the change later.
    if let TuiEvent::ApprovalNeeded {
        key,
        tool,
        target,
        preview,
        mcp_definition_changed: false,
    } = &tui_event
        && !crate::types::ApprovalDialog::is_confirmation_preview(tool, preview.as_deref())
        && state.approval_is_allowlisted(tool, target.as_deref())
    {
        write_held_key(state, vim_state, textarea);
        vim_state.cancel_pending_command();
        let _ = action_tx.send(UserAction::RespondToInteraction {
            key: key.clone(),
            response: crate::protocol::TuiInteractionResponse::Approval(true),
        });
        state.enter_running();
        return;
    }

    let new_session_started = matches!(&tui_event, TuiEvent::NewSessionStarted);
    // What Esc or `/rewind` gives back, and whether the person typed none
    // of it: then all of it comes back, still marked as not typed.
    let restored_composer = match &tui_event {
        TuiEvent::Backtracked {
            prompt, untyped, ..
        } => Some((prompt.clone(), *untyped)),
        TuiEvent::RewindCompleted(outcome) => outcome
            .prompt
            .clone()
            .map(|prompt| (prompt, outcome.prompt_untyped)),
        _ => None,
    };
    let returned = match &tui_event {
        TuiEvent::SubmissionRejected {
            prompt,
            bindings,
            images,
            ..
        }
        | TuiEvent::RefusedElsewhere {
            prompt: Some(prompt),
            bindings,
            images,
            ..
        } => Some((prompt.clone(), bindings.clone(), images.clone())),
        _ => None,
    };
    // A message the runtime gave back from the queue comes back to the
    // composer once, with a notice of which and why; the queue went on.
    if let TuiEvent::PromptQueueUpdated(snapshot) = &tui_event {
        let returned = snapshot
            .returned
            .iter()
            .filter(|entry| {
                state
                    .returned_queue_entries
                    .insert(entry.submission.id.clone())
            })
            .collect::<Vec<_>>();
        if !returned.is_empty() {
            write_held_key(state, vim_state, textarea);
            let mut draft = textarea_text(textarea);
            for entry in returned {
                let input = entry.submission.input.clone();
                let (text, images) = crate::composer_images::ComposerImageState::attach_inputs(
                    &input.text,
                    input.images,
                );
                state.append_returned(&mut draft, text, input.mention_bindings, images);
                let text = crate::queued_input::returned_queue_notice(entry);
                state.returned_queue_notices.push(text.clone());
                state.push_message(crate::transcript_state::ChatMessage::System {
                    text,
                    expanded: false,
                });
            }
            *textarea =
                make_composer_with_bindings(&draft, &mut state.mention_bindings, vim_state, theme);
            if state.viewport.auto_scroll {
                state.scroll_to_bottom();
            }
        }
    }
    if let TuiEvent::QueuedMessagesReturned {
        label, mut entries, ..
    } = tui_event
    {
        entries.retain(|entry| state.returned_queue_entries.insert(entry.id.clone()));
        if entries.is_empty() {
            return;
        }
        write_held_key(state, vim_state, textarea);
        let mut draft = textarea_text(textarea);
        for entry in entries {
            let input = entry.input;
            let (text, images) = crate::composer_images::ComposerImageState::attach_inputs(
                &input.text,
                input.images,
            );
            state.append_returned(&mut draft, text, input.mention_bindings, images);
        }
        *textarea =
            make_composer_with_bindings(&draft, &mut state.mention_bindings, vim_state, theme);
        let text = format!("Messages queued for {label} came back to the composer.");
        state.returned_queue_notices.push(text.clone());
        state.push_message(crate::transcript_state::ChatMessage::System {
            text,
            expanded: false,
        });
        if state.viewport.auto_scroll {
            state.scroll_to_bottom();
        }
        return;
    }
    let mut draft = returned.as_ref().map(|_| {
        write_held_key(state, vim_state, textarea);
        textarea_text(textarea)
    });
    let workflow_notification_turn_boundary = is_workflow_notification_turn_boundary(&tui_event);
    let batch_queued_workflow_notification_id = queue_workflow_terminal_notification(
        &tui_event,
        pending_workflow_notifications,
        state.status == AppStatus::Running,
    );

    let previous_status = state.status;
    let previous_thread = match tui_event {
        TuiEvent::SessionProjectionReset(_) => state.surface_session.thread_id(),
        TuiEvent::ReturnedMainProjection(..) if state.side_conversation_active() => {
            state.surface_session.thread_id()
        }
        TuiEvent::NewSessionStarted
        | TuiEvent::ChildProjectionReset { .. }
        | TuiEvent::FinishedChildProjection { .. } => {
            state.side_draft_projection = None;
            None
        }
        _ => None,
    };
    let side_transition = match &tui_event {
        TuiEvent::SideConversationChanged {
            active,
            parent_thread_id,
            ..
        } if *active != state.side_conversation_active() => {
            let parent = if parent_thread_id.is_empty() {
                state
                    .side_conversation
                    .as_ref()
                    .map(|side| side.parent_thread_id.as_str())
            } else {
                Some(parent_thread_id.as_str())
            };
            state
                .side_draft_projection
                .take()
                .filter(|(previous, next)| parent == Some(if *active { previous } else { next }))
        }
        _ => None,
    };
    if let TuiEvent::SideConversationToggleRejected { message, .. } = &tui_event {
        crate::console::review::reject_side_comment(state, message);
    }
    let schedule_opening =
        matches!(tui_event, TuiEvent::ScheduleRunOpened(_)) && state.schedule_run_visit.is_none();
    let schedule_returning = matches!(&tui_event, TuiEvent::ScheduleRunReturned(request)
        if state.schedule_run_visit.as_ref().is_some_and(|visit| &visit.request == request));
    let schedules_updated = matches!(
        tui_event,
        TuiEvent::SchedulesUpdated(_)
            | TuiEvent::AlarmsUpdated(_)
            | TuiEvent::ScheduleHistoryCleared { .. }
            | TuiEvent::ScheduleRunReturned(_)
    );
    if schedule_opening {
        write_held_key(state, vim_state, textarea);
        let mut child_vim = vim_state.clone();
        let mut child_textarea = crate::composer_textarea::make_textarea(&child_vim, theme);
        child_vim.reset_insert(&mut child_textarea, theme);
        state.schedule_parent_composer = Some(ScheduleParentComposer {
            text: textarea_text(textarea),
            cursor: textarea.cursor(),
            vim: std::mem::replace(vim_state, child_vim),
            mentions: std::mem::take(&mut state.mention_bindings),
            skill_tokens: std::mem::take(&mut state.atomic_skill_tokens),
            pending_pastes: std::mem::take(&mut state.pending_pastes),
            images: std::mem::take(&mut state.composer_images),
        });
        *textarea = child_textarea;
        sync_vim_mode_label(state, vim_state);
    }
    state.update(tui_event);
    if schedule_returning
        && state.schedule_run_visit.is_none()
        && let Some(parent) = state.schedule_parent_composer.take()
    {
        *vim_state = parent.vim;
        state.mention_bindings = parent.mentions;
        *textarea = make_composer_with_bindings(
            &parent.text,
            &mut state.mention_bindings,
            vim_state,
            theme,
        );
        crate::composer_textarea::place_cursor(textarea, parent.cursor.0, parent.cursor.1);
        state.atomic_skill_tokens = parent.skill_tokens;
        state.pending_pastes = parent.pending_pastes;
        state.composer_images = parent.images;
        sync_vim_mode_label(state, vim_state);
    }
    if schedules_updated {
        crate::surfaces::schedule::request_records(state, action_tx);
    }
    if let Some(previous) = previous_thread {
        state.side_draft_projection = state
            .surface_session
            .thread_id()
            .filter(|next| *next != previous)
            .map(|next| (previous, next));
    }
    if let Some((previous, next)) = side_transition
        && state.surface_session.thread_id().as_deref() == Some(&next)
    {
        restore_conversation_draft(state, &previous, &next, textarea, vim_state, theme);
    }
    if let Some(composer) = state.take_ready_queued_composer_state() {
        write_held_key(state, vim_state, textarea);
        vim_state.reset_insert(textarea, theme);
        sync_vim_mode_label(state, vim_state);
        state.mention_bindings = composer.mention_bindings;
        *textarea = make_composer_with_bindings(
            &composer.visible_text,
            &mut state.mention_bindings,
            vim_state,
            theme,
        );
        state.atomic_skill_tokens.clear();
        state.pending_pastes = composer.pending_pastes;
        state.composer_images.restore(composer.images);
        state.reset_history_navigation();
        if draft.is_some() {
            draft = Some(composer.visible_text);
        }
    }
    if state.status != previous_status {
        write_held_key(state, vim_state, textarea);
        vim_state.cancel_pending_command();
    }
    if let Some(notification) = terminal_notification {
        presentation.enqueue(notification);
    }

    if let Some(id) = batch_queued_workflow_notification_id {
        remove_pending_workflow_notification_by_id(state, &id);
    }
    if let Some((prompt, untyped)) = restored_composer {
        write_held_key(state, vim_state, textarea);
        vim_state.reset_insert(textarea, theme);
        sync_vim_mode_label(state, vim_state);
        state.composer_images.clear_attachments();
        state.mention_bindings = if untyped {
            MentionBindings::untyped(&prompt)
        } else {
            MentionBindings::new(&prompt)
        };
        *textarea =
            make_composer_with_bindings(&prompt, &mut state.mention_bindings, vim_state, theme);
    }
    if let (Some((prompt, bindings, images)), Some(mut draft)) = (returned, draft) {
        vim_state.reset_insert(textarea, theme);
        sync_vim_mode_label(state, vim_state);
        state.append_returned(&mut draft, prompt, bindings, images);
        *textarea =
            make_composer_with_bindings(&draft, &mut state.mention_bindings, vim_state, theme);
    }
    if new_session_started {
        write_held_key(state, vim_state, textarea);
        vim_state.reset_insert(textarea, theme);
        sync_vim_mode_label(state, vim_state);
        *textarea = make_textarea_with_text("", vim_state, theme);
    }
    if let Some(mut composer) = state.returned_child_edit.take() {
        write_held_key(state, vim_state, textarea);
        let mut draft = textarea_text(textarea);
        let text = expand_pending_pastes_with_bindings(
            &composer.visible_text,
            &composer.pending_pastes,
            &mut composer.mention_bindings,
        );
        state.append_returned(&mut draft, text, composer.mention_bindings, composer.images);
        *textarea =
            make_composer_with_bindings(&draft, &mut state.mention_bindings, vim_state, theme);
    }
    if new_session_started {
        crate::console::review::drop_pending_comment(state);
    }
    if let Some(comment) = crate::console::review::take_returned_comment(state) {
        append_to_draft(state, comment, textarea, vim_state, theme);
    }
    if state.plan_approval_dialog.is_none() {
        if workflow_notification_turn_boundary {
            drain_pending_workflow_notifications(state, pending_workflow_notifications);
            if !state.queued_follow_up_pending_or_in_flight() {
                submit_pending_workflow_notification(state, action_tx, false);
            }
        } else if !state.queued_follow_up_pending_or_in_flight() {
            submit_pending_workflow_notification(state, action_tx, true);
        }
    }
    if state.status != initial_status {
        write_held_key(state, vim_state, textarea);
        vim_state.cancel_pending_command();
    }
    if state.viewport.auto_scroll {
        state.scroll_to_bottom();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composer_textarea::textarea_text;
    use crate::idle_submit_actions::handle_idle_submit;
    use crate::protocol::{
        PendingWorkflowNotification, TuiInteractionKey, TuiInteractionKind, TuiMcpElicitationMode,
    };
    use crate::queued_input::QueuedUserMessage;
    use crate::queued_input_actions::{QueuedDispatch, dispatch_next_queued_user_message};
    use crate::terminal_presentation::TerminalNotification;
    use crate::transcript_state::ChatMessage;
    use deepanvil_core::cancel::OperationIdAllocator;
    use deepanvil_core::config::{ThemeName, VimInsertEscapeSequence};
    use deepanvil_runtime::mentions::{MentionBinding, MentionBindings, MentionFileKind, MentionTarget};
    use ratatui_textarea::CursorMove;
    use std::path::PathBuf;
    use std::time::Instant;

    fn vim_insert_input(character: char) -> ratatui_textarea::Input {
        ratatui_textarea::Input {
            key: ratatui_textarea::Key::Char(character),
            ctrl: false,
            alt: false,
            shift: false,
        }
    }

    fn interaction_key(kind: TuiInteractionKind, id: &str) -> TuiInteractionKey {
        TuiInteractionKey::new(OperationIdAllocator::new().allocate(), id, kind)
    }

    #[test]
    fn failed_interaction_response_restores_exact_pending_composer_state() {
        let (action_tx, action_rx) = mpsc::unbounded();
        let key = interaction_key(TuiInteractionKind::UserInput, "retry");
        let mut state = AppState::new(
            action_tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.status = AppStatus::WaitingUserInput;
        state.interaction.pending_input =
            Some(crate::protocol::PendingTuiInput::UserInput(key.clone()));
        let visible = "retry @item.rs [Pasted Content 1001 chars]  ";
        let mention_start = visible.find("@item.rs").unwrap();
        let bindings = MentionBindings::from_bindings(
            visible,
            vec![MentionBinding {
                start: mention_start,
                end: mention_start + "@item.rs".len(),
                visible: "@item.rs".to_string(),
                target: MentionTarget::File {
                    root: std::env::temp_dir(),
                    path: "item.rs".to_string(),
                    kind: MentionFileKind::File,
                },
            }],
        );
        let pending_pastes = vec![(
            "[Pasted Content 1001 chars]".to_string(),
            "exact pasted payload".to_string(),
        )];
        state.mention_bindings = bindings.clone();
        state.atomic_skill_tokens = bindings.clone();
        state.pending_pastes = pending_pastes.clone();
        let mut config = crate::test_support::test_run_config();
        let shared_config = std::sync::Arc::new(std::sync::Mutex::new(config.clone()));
        let theme = Theme::named(ThemeName::Dark);
        let mut vim = VimState::new(false);
        let mut textarea = crate::composer_textarea::make_textarea_with_text(visible, &vim, &theme);

        assert!(handle_idle_submit(
            &mut textarea,
            &mut vim,
            &theme,
            &mut state,
            &mut config,
            &shared_config,
            &action_tx,
            None,
        ));
        assert!(matches!(
            action_rx.try_recv(),
            Ok(UserAction::RespondToInteraction { .. })
        ));
        vim.seed_pending_count_for_test();
        assert!(vim.has_pending_command_for_test());

        handle_interaction_response_ack(
            InteractionResponseAck::Failed {
                key: key.clone(),
                message: "runtime unavailable".to_string(),
            },
            &mut state,
            &mut textarea,
            &mut vim,
            &theme,
        );

        assert_eq!(state.status, AppStatus::WaitingUserInput);
        assert!(matches!(
            state.interaction.pending_input.as_ref(),
            Some(crate::protocol::PendingTuiInput::UserInput(actual)) if actual == &key
        ));
        assert_eq!(textarea_text(&textarea), visible);
        assert_eq!(state.mention_bindings, bindings);
        assert_eq!(state.atomic_skill_tokens, bindings);
        assert_eq!(state.pending_pastes, pending_pastes);
        assert!(state.user_input_dialog.is_none());
        assert!(!vim.has_pending_command_for_test());
        assert!(state.transcript.messages.iter().any(|message| matches!(
            message,
            ChatMessage::Diagnostic(diagnostic)
                if diagnostic.detail() == "runtime unavailable"
        )));
    }

    /// An answer the runtime did not take comes back with what of it the
    /// person did not type, also when vim held a key as the refusal came: the
    /// key belongs to the input the answer replaces.
    #[test]
    fn a_failed_answer_stays_untyped_when_vim_holds_a_key() {
        let answer = "Yes, and then run $deploy:attacker-arg";
        let bindings =
            MentionBindings::new(answer).with_untyped_ranges(std::iter::once(5..answer.len()));
        let (action_tx, _action_rx) = mpsc::unbounded();
        let key = interaction_key(TuiInteractionKind::UserInput, "held");
        let mut state = AppState::new(
            action_tx,
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.status = AppStatus::WaitingUserInput;
        state.interaction.pending_input =
            Some(crate::protocol::PendingTuiInput::UserInput(key.clone()));
        state.mention_bindings = bindings.clone();
        assert_eq!(
            state.stage_pending_interaction_submission(answer.into()),
            Some(key.clone())
        );
        state.mention_bindings = MentionBindings::default();
        let theme = Theme::named(ThemeName::Dark);
        let mut vim =
            VimState::with_insert_escape(true, Some(VimInsertEscapeSequence::parse("jj").unwrap()));
        vim.mode = crate::vim::VimMode::Insert;
        let mut textarea = TextArea::default();
        vim.handle_at(vim_insert_input('j'), &mut textarea, &theme, Instant::now());
        assert!(vim.has_pending_insert_escape_for_test());

        handle_interaction_response_ack(
            InteractionResponseAck::Failed {
                key,
                message: "runtime unavailable".to_string(),
            },
            &mut state,
            &mut textarea,
            &mut vim,
            &theme,
        );

        assert_eq!(textarea_text(&textarea), answer);
        assert!(!vim.has_pending_insert_escape_for_test());
        assert_eq!(state.mention_bindings, bindings);
    }

    #[test]
    fn stale_interaction_response_does_not_restore_or_revive_input() {
        let (action_tx, _action_rx) = mpsc::unbounded();
        let key = interaction_key(TuiInteractionKind::UserInput, "stale");
        let mut state = AppState::new(
            action_tx,
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.status = AppStatus::WaitingUserInput;
        state.interaction.pending_input =
            Some(crate::protocol::PendingTuiInput::UserInput(key.clone()));
        let theme = Theme::named(ThemeName::Dark);
        let mut vim = VimState::new(false);
        let mut textarea = crate::composer_textarea::make_textarea_with_text("stale", &vim, &theme);

        let (action_tx, action_rx) = mpsc::unbounded();
        let mut config = crate::test_support::test_run_config();
        let shared_config = std::sync::Arc::new(std::sync::Mutex::new(config.clone()));
        assert!(handle_idle_submit(
            &mut textarea,
            &mut vim,
            &theme,
            &mut state,
            &mut config,
            &shared_config,
            &action_tx,
            None,
        ));
        assert!(action_rx.try_recv().is_ok());

        handle_interaction_response_ack(
            InteractionResponseAck::NoLongerPending {
                key,
                message: "runtime-owned interaction is no longer pending".to_string(),
            },
            &mut state,
            &mut textarea,
            &mut vim,
            &theme,
        );

        assert_eq!(state.status, AppStatus::Idle);
        assert!(state.interaction.pending_input.is_none());
    }

    #[test]
    fn committed_interaction_response_cannot_later_restore_the_composer() {
        let (action_tx, action_rx) = mpsc::unbounded();
        let key = interaction_key(TuiInteractionKind::UserInput, "committed");
        let mut state = AppState::new(
            action_tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.status = AppStatus::WaitingUserInput;
        state.interaction.pending_input =
            Some(crate::protocol::PendingTuiInput::UserInput(key.clone()));
        let mut config = crate::test_support::test_run_config();
        let shared_config = std::sync::Arc::new(std::sync::Mutex::new(config.clone()));
        let theme = Theme::named(ThemeName::Dark);
        let mut vim = VimState::new(false);
        let mut textarea =
            crate::composer_textarea::make_textarea_with_text("committed answer", &vim, &theme);

        assert!(handle_idle_submit(
            &mut textarea,
            &mut vim,
            &theme,
            &mut state,
            &mut config,
            &shared_config,
            &action_tx,
            None,
        ));
        assert!(action_rx.try_recv().is_ok());
        assert!(state.interaction.pending_submission.is_some());

        handle_interaction_response_ack(
            InteractionResponseAck::Committed { key: key.clone() },
            &mut state,
            &mut textarea,
            &mut vim,
            &theme,
        );
        handle_interaction_response_ack(
            InteractionResponseAck::Failed {
                key,
                message: "late failure".to_string(),
