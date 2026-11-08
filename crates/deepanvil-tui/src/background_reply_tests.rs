//! A turn in the background whose model replies with several tool calls,
//! end to end through the runtime and the terminal UI: the reply parks on
//! its first call, and once that call is answered every other call of the
//! reply meets the usual approval gate.

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::task_types::{TaskStatus, TaskType};

use crate::protocol::{TuiEvent, UserAction};
use crate::test_support::DeepAnvilHomeGuard;
use crate::test_support::hosted_tui::{HeldModel, HeldRequest, Tui, config};
use crate::types::{AppState, ApprovalDialog, ApprovalOption};

/// `deepanvil` in `mode` with a model that answers when the test says. The
/// first message of the new conversation moves to the background before
/// the model answers. Returns the home, the model, its request, held,
/// and the TUI last.
fn a_first_turn_in_the_background(
    mode: ApprovalMode,
) -> (DeepAnvilHomeGuard, HeldModel, HeldRequest, Tui) {
    a_first_turn_in_the_background_with(mode, |_| {})
}

/// [`a_first_turn_in_the_background`], with the config `configure` sets.
fn a_first_turn_in_the_background_with(
    mode: ApprovalMode,
    configure: impl FnOnce(&mut deepanvil_core::config::RunConfig),
) -> (DeepAnvilHomeGuard, HeldModel, HeldRequest, Tui) {
    let home = crate::test_support::isolate_deepanvil_home();
    let mut config = config(home.path(), Vec::new());
    config.approval_mode = mode;
    configure(&mut config);
    let model = HeldModel::serve(&mut config);
    let mut tui = Tui::start(config);
    tui.send("Look at the files.");
    let request = model.next();
    move_the_turn_to_the_background(&mut tui);
    (home, model, request, tui)
}

/// Moves the turn `tui` is running to the background, as Ctrl+B does.
fn move_the_turn_to_the_background(tui: &mut Tui) {
    let action_tx = tui.state.event_tx.clone();
    crate::running_actions::handle_running_shortcut(
        crate::shortcuts::RunningShortcut::BackgroundCurrentTurn,
        &mut tui.state,
        &action_tx,
    );
    tui.until("the turn to move to the background", |state| {
        state
            .workflow_tasks()
            .iter()
            .any(|task| task.task_type == TaskType::MainSession && task.is_backgrounded)
    });
}

/// Whether a call of the conversation's turn waits in the dock.
fn parked(state: &AppState) -> bool {
    state
        .workflow_tasks()
        .iter()
        .any(crate::workflow_panel::is_pending_background_approval)
}

/// Whether the conversation's turn has ended `status`.
fn the_turn_is(state: &AppState, status: TaskStatus) -> bool {
    state
        .workflow_tasks()
        .iter()
        .any(|task| task.task_type == TaskType::MainSession && task.status == status)
}

/// The card of a call that asks in the conversation, if one is open.
fn a_card_in_the_conversation(state: &AppState) -> Option<&ApprovalDialog> {
    state
        .approval_dialog
        .as_ref()
        .filter(|card| card.interaction.is_some() && card.background_task_id.is_none())
}

/// Answers the card `tui` has open with `option`.
fn answer(tui: &mut Tui, option: ApprovalOption) {
    let action_tx = tui.state.event_tx.clone();
    crate::approval_actions::resolve_approval_option(&mut tui.state, &action_tx, option);
}

/// Opens the card of the call waiting in the dock and checks it names
/// `tool`.
fn open_the_parked_card(tui: &mut Tui, tool: &str) {
    tui.until("the dock to count the call", parked);
    assert!(tui.state.open_pending_background_approval_dialog());
    assert_eq!(
        tui.state
            .approval_dialog
            .as_ref()
            .map(|card| card.tool.as_str()),
        Some(tool)
    );
}

/// The ids of the tool calls the request `body` holds, in order, and the
/// ids its tool results answer, in order.
fn calls_and_results(body: &serde_json::Value) -> (Vec<String>, Vec<String>) {
    let mut calls = Vec::new();
    let mut results = Vec::new();
    for message in body["messages"].as_array().into_iter().flatten() {
        for call in message["tool_calls"].as_array().into_iter().flatten() {
            calls.push(call["id"].as_str().unwrap_or_default().to_string());
        }
        if message["role"] == "tool" {
            results.push(
                message["tool_call_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            );
        }
    }
    (calls, results)
}

/// Checks the request `body` holds the calls `ids` and exactly one result
/// for each, as a provider requires.
fn each_call_has_one_result(body: &serde_json::Value, ids: &[&str]) {
    let (calls, results) = calls_and_results(body);
    assert_eq!(calls, ids, "the calls the model hears of: {body}");
    assert_eq!(results, ids, "the results the model hears: {body}");
}

/// Checks the request `body` holds no call of a reply without its
/// result, as a provider requires.
fn no_call_lacks_its_result(body: &serde_json::Value) {
    let (calls, results) = calls_and_results(body);
    assert_eq!(calls, results, "each call has its one result: {body}");
}

/// The rows of the call `id` in the conversation, as (target, status).
fn rows_of(state: &AppState, id: &str) -> Vec<(Option<String>, String)> {
    state
        .transcript
        .messages
        .iter()
        .filter_map(|message| match message {
            crate::transcript_state::ChatMessage::ToolCall {
                id: row,
                target,
                status,
                ..
            } if row == id => Some((target.clone(), status.clone())),
            _ => None,
        })
        .collect()
}

/// Whether the call `id` has one row, which names `command` and says
/// `status`.
fn one_row(state: &AppState, id: &str, command: &str, status: &str) -> bool {
    rows_of(state, id) == [(Some(command.to_string()), status.to_string())]
}

/// Checks each call of `calls`, as (id, command, status), has exactly one
/// row, which names its command and says `status`.
fn one_row_per_call(state: &AppState, calls: &[(&str, &str, &str)]) {
    for (id, command, status) in calls {
        assert!(
            one_row(state, id, command, status),
            "{id}: {:?}",
            rows_of(state, id)
        );
    }
}

/// Two calls the mode runs without asking: the reply parks on the first,
/// the TUI lets it go on, and both run without a card.
#[test]
fn a_reply_with_two_calls_the_mode_runs_runs_both() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);

    request.calls(
        &[
            ("read_file", serde_json::json!({"path": "one.txt"})),
            ("read_file", serde_json::json!({"path": "two.txt"})),
        ],
        120,
    );

    tui.until("the TUI to let the reply go on", |state| {
        !state.continued_background_approvals.is_empty()
    });
    let request = model.next();
    each_call_has_one_result(&request.body, &["call-1", "call-2"]);
    assert!(tui.state.approval_dialog.is_none());
    request.say("Both read.", 150);
    tui.until("the turn to end", |state| {
        the_turn_is(state, TaskStatus::Completed)
    });
    tui.quit();
}

#[test]
fn the_next_request_includes_the_background_reply_after_its_prompt() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    request.say("**Background answer.**", 120);
    tui.until("the background turn to end", |state| {
        the_turn_is(state, TaskStatus::Completed)
    });
    tui.send("Next question.");
    let request = model.next();
    let messages = request.body["messages"].as_array().unwrap();
    let conversation: Vec<_> = messages
        .iter()
        .filter(|message| message["role"] != "system")
        .filter_map(|message| message["content"].as_str())
        .collect();
    assert_eq!(
        conversation,
        [
            "Look at the files.",
            "**Background answer.**",
            "Next question."
        ]
    );
    assert!(!messages.iter().any(|message| {
        message["content"]
            .as_str()
            .is_some_and(|content| content.starts_with("[The next message is your reply"))
    }));
    request.say("Next answer.", 150);
}

#[test]
fn a_tool_round_of_the_same_turn_does_not_separate_a_background_reply() {
    let home = crate::test_support::isolate_deepanvil_home();
    let mut run = config(home.path(), Vec::new());
    run.approval_mode = ApprovalMode::FullAuto;
    let model = HeldModel::serve(&mut run);
    let mut tui = Tui::start(run);
    tui.send("First question.");
    model
        .next()
        .call("read_file", serde_json::json!({"path": "one.txt"}), 120);
    let reply = model.next();
    each_call_has_one_result(&reply.body, &["call-1"]);
    move_the_turn_to_the_background(&mut tui);
    reply.say(BACKGROUND_ANSWER, 150);
    tui.until("the background reply", background_answer_is_visible);
    tui.send("Next question.");
    let next = model.next();
    let messages = next.body["messages"].as_array().unwrap();
    let note = messages
        .iter()
        .filter_map(|message| message["content"].as_str())
        .find(|text| text.starts_with("[The next message is your reply"));
    assert_eq!(
        note, None,
        "the turn's own tool result must not add a background reply note"
    );
    each_call_has_one_result(&next.body, &["call-1"]);
    next.say("Next answer.", 150);
    let live_rules = |rows: &[crate::transcript_state::ChatMessage]| {
        reply_rows(rows)
            .into_iter()
            .filter(|line| line.starts_with("── Reply "))
            .count()
    };
    assert_eq!(live_rules(&tui.state.transcript.messages), 0);
    assert_eq!(
        live_rules(&crate::rewound_rows_tests::read_back_rows(&tui)),
        0
    );
}

#[test]
fn the_background_reply_appears_once_after_its_prompt() {
    let (_home, _model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    request.say("**Background answer.**", 120);
    tui.until("the background reply to appear", |state| {
        crate::rewind_background_tests::rows(state)
            .iter()
            .any(|row| row == "assistant: **Background answer.**")
    });
    assert_eq!(
        crate::rewind_background_tests::rows(&tui.state),
        [
            "user: Look at the files.",
            "assistant: **Background answer.**"
        ]
    );
}

const BACKGROUND_ANSWER: &str = "Background answer.";
const LATER_ANSWER: &str = "Later answer.";
const REPLY_RULE: &str = "── Reply to “Look at the files.” ──";
const REPLY_CONTEXT: &str = "[The next message is your reply to an earlier message of the user: \"Look at the files.\". That turn ran in the background while the conversation went on.]";

#[test]
fn a_foreground_task_wait_observes_the_background_terminal() {
    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    let thread = tui.control().runtime_thread().unwrap();
    let task = tui
        .state
        .workflow_tasks()
        .iter()
        .find(|task| task.task_type == TaskType::MainSession && task.is_backgrounded)
        .unwrap()
        .id
        .clone();
    tui.send("Wait for the earlier task.");
    model.next().call(
        "task_wait",
        serde_json::json!({"task_ids": [task], "wait_ms": 5000}),
        120,
    );
    background.say(BACKGROUND_ANSWER, 150);
    let next = model.next();
    let result = next.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool")
        .unwrap();
    let result: serde_json::Value =
        serde_json::from_str(result["content"].as_str().unwrap()).unwrap();
    assert_eq!(result["return_reason"], "target_reached_terminal");
    assert_eq!(result["tasks"][0]["status"], "completed");
    assert_eq!(
        thread
            .task_registry()
            .get(&task)
            .unwrap()
            .usage
            .unwrap()
            .input_tokens,
        150
    );
    let transcript = deepanvil_runtime::thread_store::load_session(thread.thread_id()).unwrap();
    assert!(transcript.usage.unwrap().input_tokens >= 150);
    assert!(
        !transcript
            .messages
            .iter()
            .any(|message| { message.content_str() == Some(BACKGROUND_ANSWER) })
    );
    tui.command("/fork");
    assert!(tui.state.transcript.messages.iter().any(|row| matches!(
        row, crate::transcript_state::ChatMessage::Error(text)
            if text == "finish or cancel the current work before forking this conversation"
    )));
    thread.shutdown().unwrap();
    let reopened = deepanvil_runtime::thread_store::load_session(thread.thread_id()).unwrap();
    assert_eq!(
        reopened
            .messages
            .iter()
            .filter(|message| { message.content_str() == Some(BACKGROUND_ANSWER) })
            .count(),
        1,
        "closing the thread must save the deferred reply after cancelling the foreground turn"
    );
}

fn reply_rows(messages: &[crate::transcript_state::ChatMessage]) -> Vec<String> {
    use crate::transcript_state::ChatMessage;
    messages
        .iter()
        .filter_map(|row| match row {
            ChatMessage::User(text)
            | ChatMessage::Assistant(text)
            | ChatMessage::AssistantChunk { text, .. } => Some(text.trim().to_owned()),
            ChatMessage::System { text, .. } if text == REPLY_RULE => Some(text.clone()),
            _ => None,
        })
        .collect()
}

fn background_answer_is_visible(state: &AppState) -> bool {
    reply_rows(&state.transcript.messages)
        .iter()
        .any(|row| row == BACKGROUND_ANSWER)
}

fn complete_background_operation(
    thread: &deepanvil_runtime::runtime_host::RuntimeThreadHandle,
    request: HeldRequest,
) {
    use deepanvil_runtime::surface::{
        AttachResult, FreshAttachRequest, SurfaceAttachmentRole, SurfaceCapability,
        SurfaceRequestId, WaitOperationTerminalResult,
    };

    let surface = thread.surface();
    let AttachResult::FreshAttached { attachment } = surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: [SurfaceCapability::ReadSnapshot].into(),
        interaction_capabilities: Default::default(),
    }) else {
        panic!("expected a surface attachment for the background operation");
    };
    let operation = attachment.baseline.snapshot.background_operations[0]
        .operation_id
        .clone();
    request.say(BACKGROUND_ANSWER, 150);
    assert!(matches!(
        attachment
            .client
            .wait_operation_terminal(SurfaceRequestId::new(), operation)
            .unwrap(),
        WaitOperationTerminalResult::Terminal { .. }
    ));
}

#[derive(Clone, Copy)]
enum ReplyRewind {
    Esc,
    EarlierPrompt,
    LaterPrompt,
}

fn cut_background_reply(how: ReplyRewind, later: Option<bool>) {
    use crate::rewind_background_tests::{esc, rewind_to};
    let (home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    let foreground = later.map(|_| {
        tui.send("Later question.");
        model.next()
    });
    let end_later = |tui: &mut Tui, request: HeldRequest| {
        request.say(LATER_ANSWER, 150);
        tui.until_event("the later turn to end", |event| {
            matches!(event, TuiEvent::SessionCompleted { .. })
        });
    };
    let mut foreground = foreground;
    if later == Some(false) {
        end_later(&mut tui, foreground.take().unwrap());
    }
    background.say(BACKGROUND_ANSWER, 150);
    tui.until("the background answer", background_answer_is_visible);
    if let Some(request) = foreground {
        end_later(&mut tui, request);
    }
    let event = match how {
        ReplyRewind::Esc => esc(&mut tui),
        ReplyRewind::EarlierPrompt => rewind_to(&mut tui, "Look at the files."),
        ReplyRewind::LaterPrompt => rewind_to(&mut tui, "Later question."),
    };
    assert!(
        matches!(
            event,
            TuiEvent::Backtracked { .. } | TuiEvent::RewindCompleted(_)
        ),
        "{event:?}"
    );
    let earlier_kept = later.is_some() && !matches!(how, ReplyRewind::EarlierPrompt);
    let expected = if earlier_kept {
        vec!["Look at the files."]
    } else {
        Vec::new()
    };
    assert_eq!(reply_rows(&tui.state.transcript.messages), expected);
    assert_eq!(
        reply_rows(&crate::rewound_rows_tests::read_back_rows(&tui)),
        expected
    );
    let session = session_of(&tui);
    tui.quit();
    drop(model);
    let (model, mut tui) = crate::rewind_background_tests::start_in(home.path(), |config| {
        config.history_mode = deepanvil_core::config::HistoryMode::Resume(session);
    });
    tui.until_event("the rewound conversation on reopen", |event| {
        matches!(event, TuiEvent::HistoryLoaded { .. })
    });
    assert_eq!(reply_rows(&tui.state.transcript.messages), expected);
    tui.send("Next question.");
    let next = model.next();
    let messages = next.body["messages"].as_array().unwrap();
    assert_eq!(
        messages
            .iter()
            .any(|m| m["content"] == "Look at the files."),
        earlier_kept
    );
    for removed in [
        BACKGROUND_ANSWER,
        REPLY_CONTEXT,
        "Later question.",
        LATER_ANSWER,
    ] {
        assert!(
            !messages.iter().any(|m| m["content"] == removed),
            "{removed}"
        );
    }
    next.say("Next answer.", 150);
}

#[test]
fn esc_takes_back_the_background_reply_with_its_prompt() {
    cut_background_reply(ReplyRewind::Esc, None);
}

#[test]
fn a_rewound_snapshot_supersedes_a_late_background_reply_event() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Question to remove.");
    finish_later_turn(&mut tui, model.next(), "Answer to remove.");
    let control = tui.control();
    let thread = control.runtime_thread().unwrap();
    assert!(thread.backtrack_last_user().unwrap().is_some());
    request.say(BACKGROUND_ANSWER, 150);
    // Hold back its presentation event while the rewind reads the new snapshot.
    let actions = crate::surface_actions::TuiSurfaceActions::new(thread.typed_surface());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let (snapshot, reply) = loop {
        let snapshot = actions.read_snapshot().unwrap();
        if let Some(reply) = crate::surface_projection::background_replies(&snapshot, None).pop() {
            break (snapshot, reply);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "background reply must reach the surface"
        );
        std::thread::yield_now();
    };
    let (_, conversation) = crate::hosted_session::hosted_projection_batch_from_snapshot(
        &thread,
        &snapshot,
        crate::hosted_session::HistoryTarget::Conversation,
    );
    tui.state
        .update(conversation.into_rewound_event(snapshot.cursor));
    let count = |state: &AppState| {
        reply_rows(&state.transcript.messages)
            .iter()
            .filter(|text| text.as_str() == BACKGROUND_ANSWER)
            .count()
    };
    assert_eq!(
        count(&tui.state),
        1,
        "the rewind already rendered the background reply"
    );
    tui.state
        .update(TuiEvent::BackgroundReplyLanded(Box::new(reply)));
    assert_eq!(
        count(&tui.state),
        1,
        "the delayed event must not render the reply twice"
    );
}

#[test]
fn esc_takes_back_the_background_reply_that_landed_during_the_later_turn() {
    cut_background_reply(ReplyRewind::Esc, Some(true));
}

#[test]
fn esc_takes_back_the_background_reply_that_landed_after_the_later_turn() {
    cut_background_reply(ReplyRewind::Esc, Some(false));
}

#[test]
fn rewinding_to_the_background_prompt_takes_back_its_delayed_reply() {
    cut_background_reply(ReplyRewind::EarlierPrompt, Some(true));
}

#[test]
fn rewinding_to_the_later_prompt_takes_back_the_background_reply_that_landed_during_it() {
    cut_background_reply(ReplyRewind::LaterPrompt, Some(true));
}

#[test]
fn rewinding_to_the_later_prompt_takes_back_the_background_reply_that_landed_after_it() {
    cut_background_reply(ReplyRewind::LaterPrompt, Some(false));
}

fn finish_later_turn(tui: &mut Tui, request: HeldRequest, text: &str) {
    request.say(text, 150);
    tui.until_event("the foreground turn to end", |event| {
        matches!(event, TuiEvent::SessionCompleted { .. })
    });
}

fn summarize_with_background_reply(mode: deepanvil_core::rewind::RewindMode, keeps_reply: bool) {
    let (home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Later question.");
    finish_later_turn(&mut tui, model.next(), LATER_ANSWER);
    background.say(BACKGROUND_ANSWER, 150);
    tui.until("the background reply and terminal task", |state| {
        background_answer_is_visible(state) && the_turn_is(state, TaskStatus::Completed)
    });
    let shown = reply_rows(&tui.state.transcript.messages);
    crate::rewound_rows_tests::summarize(&mut tui, &model, "Later question.", mode);
    assert_eq!(reply_rows(&tui.state.transcript.messages), shown);
    assert_eq!(
        reply_rows(&crate::rewound_rows_tests::read_back_rows(&tui)),
        shown
    );
    let session = session_of(&tui);
    tui.quit();
    drop(model);
    let (model, mut tui) = crate::rewind_background_tests::start_in(home.path(), |config| {
        config.history_mode = deepanvil_core::config::HistoryMode::Resume(session);
    });
    tui.until_event("the original rows on reopen", |event| {
        matches!(event, TuiEvent::HistoryLoaded { .. })
    });
    assert_eq!(reply_rows(&tui.state.transcript.messages), shown);
    tui.send("Next question.");
    let next = model.next();
    let messages = next.body["messages"].as_array().unwrap();
    assert!(messages.iter().any(|m| {
        m["content"]
            .as_str()
            .is_some_and(|text| text.contains("What was said so far."))
    }));
    for text in [BACKGROUND_ANSWER, REPLY_CONTEXT, LATER_ANSWER] {
        assert_eq!(
            messages.iter().any(|m| m["content"] == text),
            keeps_reply,
            "{text}"
        );
    }
    finish_later_turn(&mut tui, next, "Next answer.");
}

#[test]
fn summarizing_from_the_later_prompt_summarizes_the_background_reply() {
    summarize_with_background_reply(deepanvil_core::rewind::RewindMode::SummarizeFrom, false);
}

#[test]
fn summarizing_up_to_the_later_prompt_keeps_the_background_reply_and_context() {
    summarize_with_background_reply(deepanvil_core::rewind::RewindMode::SummarizeUpTo, true);
}

#[test]
fn a_fork_keeps_the_background_reply_once_and_uses_its_context() {
    let (home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Later question.");
    finish_later_turn(&mut tui, model.next(), LATER_ANSWER);
    let thread = tui.control().runtime_thread().unwrap();
    complete_background_operation(&thread, background);
    tui.until("the background reply", background_answer_is_visible);
    let shown = reply_rows(&tui.state.transcript.messages);
    let parent = session_of(&tui);
    tui.command("/fork");
    tui.until_event("the fork", |event| {
        matches!(event, TuiEvent::MentionRuntimeReady(_))
    });
    tui.until_event("the fork's settings", |event| {
        matches!(event, TuiEvent::SettingsUpdated { .. })
    });
    let fork = session_of(&tui);
    assert_ne!(parent, fork);
    assert_eq!(reply_rows(&tui.state.transcript.messages), shown);
    assert_eq!(
        reply_rows(&crate::rewound_rows_tests::read_back_rows(&tui)),
        shown
    );
    tui.send("Next question.");
    let next = model.next();
    let messages = next.body["messages"].as_array().unwrap();
    let replies: Vec<_> = messages
        .iter()
        .enumerate()
        .filter(|(_, m)| m["content"] == BACKGROUND_ANSWER)
        .collect();
    assert_eq!(replies.len(), 1);
    assert_eq!(messages[replies[0].0 - 1]["content"], REPLY_CONTEXT);
    finish_later_turn(&mut tui, next, "Next answer.");
    let shown = reply_rows(&tui.state.transcript.messages);
    tui.quit();
    drop(model);
    assert_eq!(
        reply_rows(&crate::rewound_rows_tests::reopened_rows(home.path(), fork)),
        shown
    );
}

#[test]
fn compact_keeps_the_rows_and_sends_the_compacted_background_reply() {
    let (home, model, background, mut tui) =
        a_first_turn_in_the_background_with(ApprovalMode::Suggest, |config| {
            config.model_runtime.soft_compact_token_limit = Some(20_000)
        });
    tui.send("Later question.");
    let later = model.next();
    background.say(BACKGROUND_ANSWER, 150);
    tui.until("the background reply", background_answer_is_visible);
    let long_reply = format!("{LATER_ANSWER} {}", "and more words ".repeat(6_000));
    finish_later_turn(&mut tui, later, &long_reply);
    tui.until("the background reply to be saved", |state| {
        the_turn_is(state, TaskStatus::Completed)
    });
    let shown = reply_rows(&tui.state.transcript.messages);
    tui.command("/compact");
    let summary = model.next();
    let messages = summary.body["messages"].as_array().unwrap();
    assert!(messages.iter().any(|message| {
        message["content"]
            .as_str()
            .is_some_and(|text| text.contains(LATER_ANSWER))
    }));
    let checkpoint = "## Primary request and intent\nAn earlier question was discussed.\n\
        ## Key technical concepts\n(none)\n## Files and code\n(none)\n\
        ## Errors and fixes\n(none)\n## Pending work\n(none)\n\
        ## Current work\n(none)\n## Next step\n(none)\n## Critical context\n(none)";
    // The replay route expects a structured checkpoint. The fallback
    // summarizes chunks of the same evidence with ordinary text.
    let replay = |body: &serde_json::Value| {
        body["messages"].as_array().unwrap().iter().any(|message| {
            message["content"].as_str().is_some_and(|text| {
                text.starts_with("Write a checkpoint of the conversation above")
            })
        })
    };
    let answer_summary = |request: HeldRequest| {
        let answer = if replay(&request.body) {
            checkpoint
        } else {
            "An earlier question was discussed."
        };
        request.say(answer, 150);
    };
    answer_summary(summary);
    let summaries = std::cell::RefCell::new(Vec::new());
    tui.until_event_serving_model(
        "the manual compaction to end",
        &model,
        answer_summary,
        |event| {
            if let TuiEvent::Compacted {
                status_text,
                strategy,
                ..
            } = event
            {
