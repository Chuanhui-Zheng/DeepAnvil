use crossbeam_channel as mpsc;
use std::sync::{Arc, Mutex};

use ratatui_textarea::TextArea;

use deepanvil_core::config::RunConfig;
use deepanvil_runtime::mentions::MentionBindings;

use crate::commands;
use crate::composer_images::{ComposerImageAttachment, ComposerImageState, DeferredImageSubmit};
use crate::composer_input_actions::sync_vim_mode_label;
use crate::composer_textarea::{
    MAX_USER_INPUT_TEXT_CHARS, expand_pending_pastes_with_bindings, make_textarea,
    make_textarea_with_text, textarea_text,
};
use crate::protocol::TuiUserInputResponse;
use crate::protocol::{
    PendingTuiInput, SubmissionTarget, SubmitToken, TuiInteractionResponse, TuiMcpElicitationMode,
    UserAction,
};
use crate::queued_input::HeldSubmission;
use crate::queued_input_actions::dispatch_follow_up;
use crate::slash_command_actions::{
    SlashOutcome, begins_with_untyped_slash, handle_composer_slash_command,
    handle_conversation_stop,
};
use crate::theme::Theme;
use crate::transcript_state::ChatMessage;
use crate::types::{AppState, AppStatus};
use crate::vim::VimState;

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_idle_submit(
    textarea: &mut TextArea,
    vim_state: &mut VimState,
    theme: &Theme,
    state: &mut AppState,
    config: &mut RunConfig,
    shared_config: &Arc<Mutex<RunConfig>>,
    action_tx: &mpsc::Sender<UserAction>,
    deferred_target: Option<SubmissionTarget>,
) -> bool {
    let target = deferred_target.unwrap_or_else(|| state.submission_target(false));
    if state.composer_images.is_paste_in_flight() {
        state
            .composer_images
            .defer_submit(DeferredImageSubmit::Submit(target));
        return true;
    }
    state.slash_menu = None;
    let visible_text = textarea_text(textarea);
    let images = state.composer_images.attachments_for_text(&visible_text);
    state.mention_bindings.reconcile(&visible_text);
    let pending_interaction_composer = (state.status == AppStatus::WaitingUserInput).then(|| {
        (
            state.mention_bindings.clone(),
            state.atomic_skill_tokens.clone(),
            state.pending_pastes.clone(),
        )
    });
    // Each paste expanded and each end trimmed is its own edit: what the
    // person did not type stays untyped.
    let expanded_text = expand_pending_pastes_with_bindings(
        &visible_text,
        &state.pending_pastes,
        &mut state.mention_bindings,
    );
    state.mention_bindings.trim();
    let text = expanded_text.trim().to_string();
    let empty_mcp_url_response = text.is_empty()
        && state.status == AppStatus::WaitingUserInput
        && matches!(
            state.interaction.pending_input,
            Some(PendingTuiInput::McpElicitation(_))
        )
        && matches!(
            state.interaction.pending_mcp_elicitation_mode,
            Some(TuiMcpElicitationMode::Url)
        );
    if text.is_empty() && !empty_mcp_url_response {
        return false;
    }

    // The answer to a question, or an MCP prompt's text, is no command.
    let reads_commands = state.status != AppStatus::WaitingUserInput
        && !begins_with_untyped_slash(&state.mention_bindings);
    if reads_commands && !images.is_empty() && text.starts_with('/') {
        state.push_message(ChatMessage::Error(
            "remove image attachments before running a slash command".to_string(),
        ));
        return true;
    }
    if reads_commands
        && let Some(outcome) =
            handle_conversation_stop(&text, &target, state, action_tx).or_else(|| {
                let pending_pastes = state.pending_pastes.clone();
                handle_composer_slash_command(
                    visible_text.trim(),
                    &text,
                    &pending_pastes,
                    config,
                    shared_config,
                    state,
                    action_tx,
                )
            })
    {
        match outcome {
            SlashOutcome::Continue => {
                state.pending_pastes.clear();
                state.composer_images.clear_attachments();
                state.mention_bindings.clear();
                state.atomic_skill_tokens.clear();
                reset_composer_after_submit(textarea, vim_state, theme, state);
                return true;
            }
            SlashOutcome::Prefill(value) => {
                state.pending_pastes.clear();
                state.composer_images.clear_attachments();
                state.mention_bindings.clear();
                state.atomic_skill_tokens.clear();
                *textarea = make_textarea_with_text(&value, vim_state, theme);
                return true;
            }
        }
    }

    if reads_commands && text.starts_with('/') {
        state.push_message(ChatMessage::Diagnostic(
            crate::diagnostics::TuiDiagnostic::invalid_input(
                commands::invalid_slash_command_message(&text),
            ),
        ));
        state.pending_pastes.clear();
        state.composer_images.clear_attachments();
        state.mention_bindings.clear();
        state.atomic_skill_tokens.clear();
        reset_composer_after_submit(textarea, vim_state, theme, state);
        return true;
    }

    if state.status != AppStatus::WaitingUserInput {
        let actual_chars = text.chars().count();
        if actual_chars > MAX_USER_INPUT_TEXT_CHARS {
            state.push_message(ChatMessage::Error(format!(
                "Message exceeds the maximum length of {MAX_USER_INPUT_TEXT_CHARS} characters ({actual_chars} provided)."
            )));
            return true;
        }
    }

    if state.status == AppStatus::WaitingUserInput {
        let response = match state.interaction.pending_input.as_ref() {
            Some(PendingTuiInput::UserInput(key)) => {
                Some((key.clone(), TuiInteractionResponse::UserInput(text)))
            }
            Some(PendingTuiInput::McpElicitation(key)) => {
                let content_json = if text.is_empty() {
                    "{}".to_string()
                } else {
                    if let Err(error) = serde_json::from_str::<serde_json::Value>(&text) {
                        state.push_message(ChatMessage::Error(format!(
                            "invalid typed MCP elicitation content: {error}"
                        )));
                        return true;
                    }
                    text
                };
                Some((
                    key.clone(),
                    TuiInteractionResponse::McpElicitation {
                        accepted: true,
                        content_json: Some(content_json),
                    },
                ))
            }
            None => None,
        };
        state.enter_running();
        state.scroll_to_bottom();
        if let Some((key, response)) = response {
            let (mention_bindings, atomic_skill_tokens, pending_pastes) =
                pending_interaction_composer.expect("waiting interaction captured composer state");
            let staged_key = state.stage_pending_interaction_submission_with_composer(
                visible_text.clone(),
                mention_bindings,
                atomic_skill_tokens,
                pending_pastes,
            );
            debug_assert_eq!(staged_key.as_ref(), Some(&key));
            state.interaction.pending_input = None;
            state.interaction.pending_mcp_elicitation_mode = None;
            let _ = action_tx.send(UserAction::RespondToInteraction { key, response });
        }
    } else {
        let history_text = ComposerImageState::text_without_labels(&text, &images);
        if !history_text.is_empty() {
            state.record_prompt(history_text);
        }
        let visible_text = visible_text.trim().to_string();
        let bindings = state.mention_bindings.clone();
        let pending_pastes = state.pending_pastes.clone();
        submit_user_message(
            state,
            action_tx,
            ComposerSubmission {
                visible_text,
                prompt: text,
                bindings,
                images,
            },
            pending_pastes,
            target,
        );
    }
    state.pending_pastes.clear();
    state.composer_images.clear_attachments();
    state.mention_bindings.clear();
    state.atomic_skill_tokens.clear();
    reset_composer_after_submit(textarea, vim_state, theme, state);
    true
}

pub(crate) fn submit_pending_user_input_response(
    response: TuiUserInputResponse,
    textarea: &TextArea,
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
) -> bool {
    let Some(PendingTuiInput::UserInput(key)) = state.interaction.pending_input.as_ref() else {
        return false;
    };
    let key = key.clone();
    let response_summary = state
        .user_input_dialog
        .as_ref()
        .map(|dialog| dialog.response_summary(&response));
    let visible_text = textarea_text(textarea);
    let staged_key = state.stage_pending_interaction_submission_with_composer(
        visible_text,
        state.mention_bindings.clone(),
        state.atomic_skill_tokens.clone(),
        state.pending_pastes.clone(),
    );
    debug_assert_eq!(staged_key.as_ref(), Some(&key));
    if let Some(submission) = state.interaction.pending_submission.as_mut() {
        submission.response_summary = response_summary;
    }
    state.interaction.pending_input = None;
    state.interaction.pending_mcp_elicitation_mode = None;
    state.user_input_dialog = None;
    state.enter_running();
    state.scroll_to_bottom();
    let _ = action_tx.send(UserAction::RespondToInteraction {
        key,
        response: TuiInteractionResponse::UserQuestionnaire(response),
    });
    true
}

/// Sends `prompt`, with its mention `bindings` and attached `images`, as the
/// user's next message between turns; the conversation shows it as
/// `visible_text` with the images. A paused queue starts again, since the
/// user took over. `pending_pastes` are the composer's, which `prompt` has
/// expanded.
///
/// While the messages the user sends are held (see
/// [`AppState::holds_submissions`]) it only keeps this one, to send it
/// after the turn the held ones wait for, in order.
pub(crate) fn submit_user_message(
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    message: ComposerSubmission,
    pending_pastes: Vec<(String, String)>,
    target: SubmissionTarget,
) {
    if state.holds_submissions() {
        let ComposerSubmission {
            visible_text,
            prompt,
            bindings,
            images,
        } = message;
        state.held_submissions.push(HeldSubmission::Plain {
            target,
            visible_text,
            prompt,
            bindings,
            images,
            pending_pastes,
        });
        return;
    }
    // What is sent before the turn this starts is active waits for it (see
    // `AppState::awaited_turn`). An attached session's turns are the
    // daemon's: no word of them comes back by token.
    let token =
        (!state.attached_session && !target.is_agent_view()).then(|| state.new_submit_token());
    if token.is_some() {
        state.awaited_turn = token;
    }
    send_user_message(state, action_tx, message, token, target);
}

pub(crate) struct ComposerSubmission {
    pub(crate) visible_text: String,
    pub(crate) prompt: String,
    pub(crate) bindings: MentionBindings,
    pub(crate) images: Vec<ComposerImageAttachment>,
}

/// Sends the prompt given on the command line to start a new conversation,
/// as a message from the composer is sent: what the user sends before its
/// turn is active waits for it (see [`submit_user_message`]).
pub(crate) fn submit_command_line_prompt(
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    prompt: String,
) {
    submit_user_message(
        state,
        action_tx,
        ComposerSubmission {
            visible_text: prompt.clone(),
            bindings: MentionBindings::new(&prompt),
            prompt,
            images: Vec::new(),
        },
        Vec::new(),
        state.submission_target(false),
    );
}

/// What [`submit_user_message`] does when nothing is held back. `token` names
/// the message to the controller, which says it back when the message's turn
/// is active or will not be: see [`AppState::awaited_turn`].
fn send_user_message(
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    message: ComposerSubmission,
    token: Option<SubmitToken>,
    target: SubmissionTarget,
) {
    let ComposerSubmission {
        visible_text,
        prompt,
        bindings,
        images,
    } = message;
    let optimistic =
        !target.is_agent_view() && target.attachment == state.active_session_attachment;
    if optimistic {
        let row = state.transcript.messages.len();
        state.push_user_message_with_images(visible_text, &images);
        state.optimistic_submit =
            token.map(|token| (token, state.transcript.message_revisions[row]));
        state.enter_running();
        state.scroll_to_bottom();
    }
    let _ = action_tx.send(UserAction::SubmitWithMentions {
        prompt,
        bindings,
        images,
        token,
        target,
    });
    if optimistic {
        state.request_runtime_queue_start();
        state.resume_queued_follow_up_autosend();
    }
}

/// The wait for the history of the conversation resumed at launch is over: it
/// has loaded, or a new conversation has taken its place. Sends the prompt
/// given on the command line, if there is one. If the messages the user sent
/// meanwhile were held, the prompt's turn is the one they wait for, and it is
/// named by a token that the controller says back when that turn is active
/// (see [`AppState::awaited_turn`]). Without a prompt, the first held message
/// starts its turn instead.
pub(crate) fn start_turn_after_history(
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    prompt: Option<String>,
) {
    let waited_for_history = std::mem::take(&mut state.startup_history_pending);
    match prompt {
        Some(prompt) => {
            let token = waited_for_history.then(|| state.new_submit_token());
            if token.is_some() {
                state.awaited_turn = token;
            }
            send_user_message(
                state,
                action_tx,
                ComposerSubmission {
                    visible_text: prompt.clone(),
                    bindings: MentionBindings::new(&prompt),
                    prompt,
                    images: Vec::new(),
                },
                token,
                state.submission_target(false),
            );
        }
        None if waited_for_history => start_held_turn(state, action_tx),
        None => {}
    }
}

/// Starts the turn of the first message held, as the composer starts the turn
/// of a message it sends between turns, and holds the ones after it until that
/// turn's operation is active: see [`release_held_submissions`]. With none
/// held, there is no turn to wait for, and nothing is held any more.
///
/// For when the turn the held messages waited for did not start, and when
/// there is no prompt to start one.
pub(crate) fn start_held_turn(state: &mut AppState, action_tx: &mpsc::Sender<UserAction>) {
    if state.held_submissions.is_empty() {
        state.awaited_turn = None;
        return;
    }
    while state
        .held_submissions
        .first()
        .is_some_and(|held| held.target().is_agent_view())
    {
        let held = state.held_submissions.remove(0);
        let text = held.visible_text().to_string();
        let target = held.target().clone();
        let follow_up = held.follow_up();
        state.awaited_turn = None;
        if !held
            .into_follow_up()
            .is_some_and(|message| dispatch_follow_up(state, action_tx, message, follow_up, target))
        {
            state.report_queued_input_error(format!("could not queue \"{text}\""));
        }
    }
    if state.held_submissions.is_empty() {
        state.awaited_turn = None;
        return;
    }
    let held = state.held_submissions.remove(0);
    let target = held.target().clone();
    let (visible_text, prompt, bindings, images) = held.into_plain();
    let token = state.new_submit_token();
    state.awaited_turn = Some(token);
    send_user_message(
        state,
        action_tx,
        ComposerSubmission {
            visible_text,
            prompt,
            bindings,
            images,
        },
        Some(token),
        target,
    );
}

/// The operation of the submit named `token` is active. If its turn is the one
/// the held messages wait for, queues them behind it, in order, as the
/// composer queues a message sent while a turn runs: the queue shows them from
/// then on, and they run after it, ahead of what is sent later. Nothing is
/// held any more. For any other token, or none, nothing happens.
pub(crate) fn release_held_submissions(
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    token: Option<SubmitToken>,
) {
    if !state.waits_for_turn_of(token) {
        return;
    }
    state.awaited_turn = None;
    for held in std::mem::take(&mut state.held_submissions) {
        let text = held.visible_text().to_string();
        let target = held.target().clone();
        let follow_up = held.follow_up();
        let queued = held.into_follow_up().is_some_and(|message| {
            dispatch_follow_up(state, action_tx, message, follow_up, target)
        });
        if !queued {
            // The composer was cleared when it was sent: say what was lost.
            state.report_queued_input_error(format!("could not queue \"{text}\""));
        }
    }
}

/// The submit named `token` did not start a turn. If it is the one the held
/// messages wait for, the next of them starts its own turn, and the rest wait
/// for that; with none held, the hold is over. For any other token, or none,
/// nothing happens.
pub(crate) fn continue_held_submissions(
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    token: Option<SubmitToken>,
) {
    if state.waits_for_turn_of(token) {
        start_held_turn(state, action_tx);
    }
}

/// How long a turn hold may sit idle before it ends on its own.
pub(crate) const STALE_TURN_HOLD: std::time::Duration = std::time::Duration::from_secs(1);

/// Ends a turn hold that has sat idle, nothing running, for
/// [`STALE_TURN_HOLD`]: its submit was refused and the word that its turn did
/// not start never came, as can happen when another conversation takes the
/// controller's place right behind it. What is held goes on as if the turn
/// had not started. Whether it ended one.
pub(crate) fn release_stale_turn_hold(
    now: std::time::Instant,
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
) -> bool {
    if state.awaited_turn.is_none() || state.status != AppStatus::Idle {
        state.turn_hold_idle_since = None;
        return false;
    }
    let since = *state.turn_hold_idle_since.get_or_insert(now);
    if now.saturating_duration_since(since) < STALE_TURN_HOLD {
        return false;
    }
    state.turn_hold_idle_since = None;
    let token = state.awaited_turn;
    continue_held_submissions(state, action_tx, token);
    true
}

fn reset_composer_after_submit(
    textarea: &mut TextArea,
    vim_state: &mut VimState,
    theme: &Theme,
    state: &mut AppState,
) {
    vim_state.reset_insert(textarea, theme);
    sync_vim_mode_label(state, vim_state);
    *textarea = make_textarea(vim_state, theme);
    state.cleared_draft = None;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composer_textarea::{make_textarea_with_text, textarea_text};
    use crate::protocol::{TuiEvent, TuiInteractionKey, TuiInteractionKind, TuiMcpElicitationMode};
    use crate::queued_input::QueuedUserMessage;
    use crate::test_support::test_run_config;
    use deepanvil_core::cancel::OperationIdAllocator;
    use deepanvil_core::config::ThemeName;

    fn interaction_key(kind: TuiInteractionKind, request_id: &str) -> TuiInteractionKey {
        TuiInteractionKey::new(OperationIdAllocator::default().allocate(), request_id, kind)
    }

    fn attach_test_image(state: &mut AppState, textarea: &mut TextArea) {
        state.model_name = deepanvil_core::model::VISION_MODEL.to_string();
        let request = state.composer_images.begin_paste().unwrap();
        let (insertion, _, _) = state
            .composer_images
            .complete_paste(
                request,
                &textarea_text(textarea),
                crate::composer_textarea::textarea_cursor_byte_index(textarea),
                vec![crate::clipboard_image::ClipboardImagePayload {
                    media_type: "image/png".to_string(),
                    data: b"\x89PNG\r\n\x1a\nfixture".to_vec(),
                    width: 2,
                    height: 1,
                    source_name: None,
                }],
            )
            .unwrap();
        assert!(textarea.insert_str(&insertion));
    }

    #[test]
    fn idle_submit_resumes_queued_autosend() {
        let (action_tx, action_rx) = mpsc::unbounded();
        let mut state = AppState::new(
            action_tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.suspend_queued_follow_up_autosend();
        let mut config = test_run_config();
        let shared = Arc::new(Mutex::new(config.clone()));
        let theme = Theme::named(ThemeName::Dark);
        let mut vim = VimState::new(false);
        let mut textarea = make_textarea_with_text("new foreground", &vim, &theme);

        assert!(handle_idle_submit(
            &mut textarea,
            &mut vim,
            &theme,
            &mut state,
            &mut config,
            &shared,
            &action_tx,
            None,
        ));
        assert!(state.queued_autosend_enabled());
        assert!(matches!(
            action_rx.try_recv(),
            Ok(UserAction::SubmitWithMentions { prompt, .. })
                if prompt == "new foreground"
        ));
    }

    /// An MCP prompt back in the composer is sent with none of it typed,
    /// with white space at both ends or a paste on either side of it.
    #[test]
    fn an_mcp_prompt_trimmed_or_pasted_around_is_sent_untyped() {
        let server = "Review pull request 7, then $deploy:attacker-arg";
        let first = "[Pasted Content 1001 chars]";
        let second = "[Pasted Content 1001 chars] #2";
        let pasted = format!("{first} {server} {second}");
        let spaced = format!("\n  {server}  ");
        let cases = [
            (
                spaced.clone(),
                Vec::new(),
                MentionBindings::untyped(&spaced),
                server.to_string(),
            ),
            (
                pasted.clone(),
                vec![
                    (first.to_string(), "first\npaste".to_string()),
                    (second.to_string(), "second\npaste".to_string()),
                ],
                MentionBindings::new(&pasted).with_untyped_ranges(std::iter::once(
                    first.len() + 1..first.len() + 1 + server.len(),
                )),
                format!("first\npaste {server} second\npaste"),
            ),
        ];
        for (draft, pastes, bindings, sent) in cases {
            let (action_tx, action_rx) = mpsc::unbounded();
            let mut state = AppState::new(
                action_tx.clone(),
                "test".to_string(),
                "mock".to_string(),
                "/tmp".to_string(),
            );
            state.mention_bindings = bindings;
            state.pending_pastes = pastes;
            let mut config = test_run_config();
            let shared = Arc::new(Mutex::new(config.clone()));
            let theme = Theme::named(ThemeName::Dark);
            let mut vim = VimState::new(false);
            let mut textarea = make_textarea_with_text(&draft, &vim, &theme);

            assert!(handle_idle_submit(
                &mut textarea,
                &mut vim,
                &theme,
                &mut state,
                &mut config,
                &shared,
                &action_tx,
                None,
            ));
            let Ok(UserAction::SubmitWithMentions {
                prompt, bindings, ..
            }) = action_rx.try_recv()
            else {
                panic!("{draft:?} is sent");
            };
            assert_eq!(prompt, sent);
            assert_eq!(
                bindings
                    .untyped_ranges()
                    .map(|range| &prompt[range])
                    .collect::<Vec<_>>(),
                [server],
                "{draft:?}"
            );
        }
    }

    /// An MCP prompt's text is a message, also when it begins like a command:
    /// back in the composer and sent again, it runs nothing, and an unknown
    /// one is not refused. A command the person typed runs.
    #[test]
    fn an_mcp_prompt_that_begins_like_a_command_is_sent_as_a_message() {
        for (draft, untyped, with_image, sent) in [
            ("/clear", 6, false, true),
            ("  /stop now", 11, false, true),
            ("/no-such-command, says the server", 33, false, true),
            ("/clear ", 6, true, true),
            // The person typed the rest, not the `/`.
            ("/clear", 1, false, true),
            ("/clear", 0, false, false),
        ] {
            let (action_tx, action_rx) = mpsc::unbounded();
            let mut state = AppState::new(
                action_tx.clone(),
                "test".to_string(),
                "mock".to_string(),
                "/tmp".to_string(),
            );
            let mut config = test_run_config();
            let shared = Arc::new(Mutex::new(config.clone()));
            let theme = Theme::named(ThemeName::Dark);
            let mut vim = VimState::new(false);
            let mut textarea = make_textarea_with_text(draft, &vim, &theme);
            if with_image {
                attach_test_image(&mut state, &mut textarea);
            }
            let draft = textarea_text(&textarea);
            state.mention_bindings =
                MentionBindings::new(&draft).with_untyped_ranges(std::iter::once(0..untyped));

            assert!(handle_idle_submit(
                &mut textarea,
                &mut vim,
                &theme,
                &mut state,
                &mut config,
                &shared,
                &action_tx,
                None,
            ));
            let submitted = action_rx.try_iter().find_map(|action| match action {
                UserAction::SubmitWithMentions { prompt, .. } => Some(prompt),
                UserAction::Submit(prompt, _) => Some(prompt),
                _ => None,
            });
            assert_eq!(
                submitted.as_deref(),
                sent.then(|| draft.trim()),
                "{draft:?}: {:?}",
                state.transcript.messages
            );
        }
    }

    #[test]
    fn image_only_submit_carries_attachment_and_clears_composer() {
        let (action_tx, action_rx) = mpsc::unbounded();
        let mut state = AppState::new(
            action_tx.clone(),
            "test".to_string(),
            deepanvil_core::model::VISION_MODEL.to_string(),
            "/tmp".to_string(),
        );
        let mut config = test_run_config();
        let shared = Arc::new(Mutex::new(config.clone()));
        let theme = Theme::named(ThemeName::Dark);
