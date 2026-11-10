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
                summaries
                    .borrow_mut()
                    .push((status_text.clone(), strategy.clone()));
            }
            matches!(event, TuiEvent::SessionCompleted { .. })
        },
    );
    let summaries = summaries.into_inner();
    assert!(
        summaries.iter().any(|(status, strategy)| {
            status == "compacted context manually" && strategy == "remote_summary"
        }),
        "{summaries:?}"
    );
    assert_eq!(reply_rows(&tui.state.transcript.messages), shown);
    assert_eq!(
        reply_rows(&crate::rewound_rows_tests::read_back_rows(&tui)),
        shown
    );
    tui.send("Next question.");
    let next = model.next();
    assert_compacted_messages(&next.body, &long_reply);
    finish_later_turn(&mut tui, next, "Next answer.");
    let session = session_of(&tui);
    let shown = reply_rows(&tui.state.transcript.messages);
    tui.quit();
    drop(model);
    let (model, mut tui) = crate::rewind_background_tests::start_in(home.path(), |config| {
        config.history_mode = deepanvil_core::config::HistoryMode::Resume(session);
    });
    tui.until_event("the compacted conversation on reopen", |event| {
        matches!(event, TuiEvent::HistoryLoaded { .. })
    });
    assert_eq!(reply_rows(&tui.state.transcript.messages), shown);
    tui.send("Question after reopen.");
    let next = model.next();
    assert_compacted_messages(&next.body, &long_reply);
    finish_later_turn(&mut tui, next, "Reopened answer.");
}

fn assert_compacted_messages(body: &serde_json::Value, long_reply: &str) {
    let messages = body["messages"].as_array().unwrap();
    assert!(
        messages.iter().any(|message| message["content"]
            .as_str()
            .is_some_and(|content| content.contains("An earlier question was discussed."))),
        "next request did not use the summary"
    );
    assert!(
        !messages
            .iter()
            .any(|message| message["content"] == long_reply)
    );
    assert!(messages.windows(2).any(|pair| {
        pair[0]["content"] == REPLY_CONTEXT && pair[1]["content"] == BACKGROUND_ANSWER
    }));
}

#[test]
fn two_background_replies_to_the_same_first_line_each_get_their_own_context() {
    let (_home, model, first, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Look at the files.\nSecond request.");
    let second = model.next();
    move_the_turn_to_the_background(&mut tui);
    tui.until("both turns to move to the background", |state| {
        state
            .workflow_tasks()
            .iter()
            .filter(|task| task.is_backgrounded)
            .count()
            == 2
    });
    tui.send("Later question.");
    let later = model.next();
    first.say(BACKGROUND_ANSWER, 150);
    tui.until("the first background answer", background_answer_is_visible);
    second.say("Second background answer.", 150);
    tui.until("the second background answer", |state| {
        reply_rows(&state.transcript.messages)
            .iter()
            .any(|row| row == "Second background answer.")
    });
    finish_later_turn(&mut tui, later, LATER_ANSWER);
    let shown = reply_rows(&tui.state.transcript.messages);
    assert_eq!(
        shown
            .iter()
            .filter(|row| row.as_str() == REPLY_RULE)
            .count(),
        2
    );
    assert_eq!(
        reply_rows(&crate::rewound_rows_tests::read_back_rows(&tui)),
        shown
    );
    tui.send("Next question.");
    let next = model.next();
    let messages = next.body["messages"].as_array().unwrap();
    let replies: Vec<_> = messages
        .windows(2)
        .filter(|pair| pair[0]["content"] == REPLY_CONTEXT)
        .map(|pair| pair[1]["content"].as_str().unwrap())
        .collect();
    assert_eq!(replies, [BACKGROUND_ANSWER, "Second background answer."]);
    finish_later_turn(&mut tui, next, "Next answer.");
}

#[test]
fn a_background_reply_that_arrives_in_the_side_conversation_appears_once_on_return() {
    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    let main = tui
        .control()
        .runtime_thread()
        .expect("the main conversation");
    tui.command("/side");
    tui.until("the side conversation", |state| {
        state.side_conversation_active()
    });
    tui.until_event("the side runtime", |event| {
        matches!(event, TuiEvent::MentionRuntimeReady(_))
    });
    complete_background_operation(&main, background);
    assert!(!background_answer_is_visible(&tui.state));
    tui.state
        .event_tx
        .send(UserAction::ToggleSideConversation)
        .unwrap();
    tui.until("the main conversation and its background reply", |state| {
        !state.side_conversation_active() && background_answer_is_visible(state)
    });
    assert_eq!(
        reply_rows(&tui.state.transcript.messages),
        ["Look at the files.", BACKGROUND_ANSWER]
    );
    tui.send("Next question.");
    let next = model.next();
    assert_eq!(
        next.body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["content"] == BACKGROUND_ANSWER)
            .count(),
        1
    );
    finish_later_turn(&mut tui, next, "Next answer.");
}

#[test]
fn the_background_reply_lands_during_a_later_turn_and_the_next_request_keeps_tool_pairs() {
    let (home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Later question.");
    let foreground = model.next();
    foreground.call("read_file", serde_json::json!({"path": "one.txt"}), 120);
    let foreground = model.next();
    each_call_has_one_result(&foreground.body, &["call-1"]);
    background.say(BACKGROUND_ANSWER, 150);
    tui.until(
        "the background answer while the later turn is still running",
        background_answer_is_visible,
    );
    assert_eq!(
        reply_rows(&tui.state.transcript.messages),
        [
            "Look at the files.",
            "Later question.",
            REPLY_RULE,
            BACKGROUND_ANSWER
        ]
    );
    assert_eq!(tui.state.status, crate::types::AppStatus::Running);
    foreground.say(LATER_ANSWER, 150);
    tui.until_event("the later turn to end", |event| {
        matches!(event, TuiEvent::SessionCompleted { .. })
    });
    let shown = reply_rows(&tui.state.transcript.messages);
    assert_eq!(
        shown,
        [
            "Look at the files.",
            "Later question.",
            REPLY_RULE,
            BACKGROUND_ANSWER,
            LATER_ANSWER
        ]
    );
    assert_eq!(
        reply_rows(&crate::rewound_rows_tests::read_back_rows(&tui)),
        shown
    );
    tui.send("Next question.");
    let next = model.next();
    let messages = next.body["messages"].as_array().unwrap();
    let tool = messages.iter().position(|m| m["role"] == "tool").unwrap();
    assert_eq!(
        messages[tool - 1]["tool_calls"][0]["id"],
        messages[tool]["tool_call_id"]
    );
    let background = messages
        .iter()
        .position(|m| m["content"] == BACKGROUND_ANSWER)
        .unwrap();
    assert_eq!(messages[background - 2]["content"], LATER_ANSWER);
    assert_eq!(messages[background - 1]["role"], "system");
    assert_eq!(messages[background - 1]["content"], REPLY_CONTEXT);
    next.say("Next answer.", 150);
    tui.until_event("the next turn to end", |event| {
        matches!(event, TuiEvent::SessionCompleted { .. })
    });
    let session = session_of(&tui);
    let shown = reply_rows(&tui.state.transcript.messages);
    tui.quit();
    drop(model);
    assert_eq!(
        reply_rows(&crate::rewound_rows_tests::reopened_rows(
            home.path(),
            session
        )),
        shown
    );
}

#[test]
fn a_background_reply_keeps_its_place_when_a_foreground_call_is_waiting() {
    use crate::transcript_state::ChatMessage;

    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Later question.");
    model
        .next()
        .call("bash", serde_json::json!({"command": "echo later"}), 120);
    tui.until("the foreground call to ask", |state| {
        a_card_in_the_conversation(state).is_some()
    });
    background.say(BACKGROUND_ANSWER, 150);
    tui.until(
        "the background reply while the foreground call waits",
        background_answer_is_visible,
    );
    assert!(a_card_in_the_conversation(&tui.state).is_some());
    answer(&mut tui, ApprovalOption::Once);
    finish_later_turn(&mut tui, model.next(), LATER_ANSWER);

    let order = |rows: &[ChatMessage]| {
        rows.iter()
            .filter_map(|row| match row {
                ChatMessage::Assistant(text) if text == BACKGROUND_ANSWER => {
                    Some(BACKGROUND_ANSWER)
                }
                ChatMessage::ToolCall { id, .. } if id == "call-1" => Some("foreground call"),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        order(&tui.state.transcript.messages),
        order(&crate::rewound_rows_tests::read_back_rows(&tui))
    );
    assert_eq!(
        order(&tui.state.transcript.messages),
        [BACKGROUND_ANSWER, "foreground call"]
    );
}

#[test]
fn the_queued_turn_reads_the_background_reply_after_the_running_turn() {
    use deepanvil_runtime::prompt_queue::PromptQueueAction;

    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Later question.");
    let foreground = model.next();
    let thread = tui.control().runtime_thread().unwrap();
    thread
        .prompt_queue(PromptQueueAction::Add {
            input: "Queued question.".into(),
        })
        .unwrap();
    background.say(BACKGROUND_ANSWER, 150);
    tui.until(
        "the background reply while the later request is held",
        background_answer_is_visible,
    );
    finish_later_turn(&mut tui, foreground, LATER_ANSWER);
    let queued = model.next();
    let messages = queued.body["messages"].as_array().unwrap();
    assert!(messages.windows(4).any(|messages| {
        messages[0]["content"] == LATER_ANSWER
            && messages[1]["content"] == REPLY_CONTEXT
            && messages[2]["content"] == BACKGROUND_ANSWER
            && messages[3]["content"] == "Queued question."
    }));
    finish_later_turn(&mut tui, queued, "Queued answer.");
}

#[test]
fn the_alarm_wake_reads_the_background_reply_after_the_running_turn() {
    use std::sync::Arc;

    let (_home, model, background, mut tui) =
        a_first_turn_in_the_background_with(ApprovalMode::Suggest, |config| {
            config.alarms.interactive = true;
        });
    tui.send("Later question.");
    let foreground = model.next();
    let alarms = tui.control().runtime_thread().unwrap().alarms().unwrap();
    alarms.set_clock(Arc::new(|| 0));
    let alarm = alarms.set(60_000, "Check the build").unwrap();
    alarms.set_clock(Arc::new(move || alarm.due_at_ms));
    background.say(BACKGROUND_ANSWER, 150);
    tui.until(
        "the background reply while the later request is held",
        background_answer_is_visible,
    );
    finish_later_turn(&mut tui, foreground, LATER_ANSWER);

    let wake = model.next();
    let messages = wake.body["messages"].as_array().unwrap();
    assert!(messages.windows(3).any(|messages| {
        messages[0]["content"] == LATER_ANSWER
            && messages[1]["content"] == REPLY_CONTEXT
            && messages[2]["content"] == BACKGROUND_ANSWER
    }));
    assert!(messages.iter().any(|message| {
        message["content"]
            .as_str()
            .is_some_and(|text| text.contains("Check the build"))
    }));
    finish_later_turn(&mut tui, wake, "Alarm answer.");
}

#[test]
fn the_finished_child_wake_reads_the_background_reply_after_the_running_turn() {
    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Later question.");
    let foreground = model.next();
    background.say(BACKGROUND_ANSWER, 150);
    tui.until(
        "the background reply while the later request is held",
        background_answer_is_visible,
    );
    finish_later_turn(&mut tui, foreground, LATER_ANSWER);

    let thread = tui.control().runtime_thread().unwrap();
    let tasks = thread.task_registry();
    let child = tasks.create_subagent("Check the tests".to_owned(), None);
    assert!(tasks.mark_subagent_result_pending(&child.id));
    tasks
        .complete(&child.id, "The tests are green.".to_owned())
        .unwrap();
    let wake = model.next();
    let messages = wake.body["messages"].as_array().unwrap();
    assert!(messages.windows(3).any(|messages| {
        messages[0]["content"] == LATER_ANSWER
            && messages[1]["content"] == REPLY_CONTEXT
            && messages[2]["content"] == BACKGROUND_ANSWER
    }));
    assert!(messages.iter().any(|message| {
        message["content"]
            .as_str()
            .is_some_and(|text| text.contains("The tests are green."))
    }));
    finish_later_turn(&mut tui, wake, "Child result received.");
}

#[test]
fn the_goal_continuation_reads_the_background_reply_after_its_first_turn() {
    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.state
        .event_tx
        .send(UserAction::GoalSet("Check the build".to_owned().into()))
        .unwrap();
    let first_goal_turn = model.next();
    background.say(BACKGROUND_ANSWER, 150);
    tui.until(
        "the background reply during the goal turn",
        background_answer_is_visible,
    );
    first_goal_turn.say("First goal answer.", 150);
    let continuation = model.next();
    let messages = continuation.body["messages"].as_array().unwrap();
    assert!(
        messages.windows(3).any(|messages| {
            messages[0]["content"] == "First goal answer."
                && messages[1]["content"] == REPLY_CONTEXT
                && messages[2]["content"] == BACKGROUND_ANSWER
        }),
        "{messages:?}"
    );
    assert!(
        messages
            .iter()
            .rev()
            .find(|message| message["role"] == "user")
            .and_then(|message| message["content"].as_str())
            .is_some_and(|text| text.starts_with("[Goal continuation #2]"))
    );
    tui.quit();
}

#[test]
fn a_background_reply_leaves_the_foreground_stream_together() {
    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Later question.");
    let mut later = model.next();
    tui.until("the later operation to reach the renderer", |state| {
        state.foreground_operation_id().is_some()
    });
    later.start_text("Later answer begins.\n\n");
    tui.until("the open foreground reply", |state| {
        reply_rows(&state.transcript.messages)
            .iter()
            .any(|text| text == "Later answer begins.")
    });
    background.say(BACKGROUND_ANSWER, 150);
    tui.until(
        "the background reply while the foreground reply is open",
        background_answer_is_visible,
    );
    assert_eq!(
        reply_rows(&tui.state.transcript.messages),
        [
            "Look at the files.",
            "Later question.",
            REPLY_RULE,
            BACKGROUND_ANSWER,
            "Later answer begins."
        ]
    );
    finish_later_turn(&mut tui, later, "Later answer ends.");
    let shown = reply_rows(&tui.state.transcript.messages);
    let end = shown
        .iter()
        .position(|row| row == "Later answer ends.")
        .unwrap();
    assert_eq!(shown[end - 1], "Later answer begins.");
    let saved = reply_rows(&crate::rewound_rows_tests::read_back_rows(&tui));
    assert_eq!(&saved[..saved.len() - 1], &shown[..end - 1]);
    assert_eq!(
        saved.last().unwrap(),
        "Later answer begins.\n\nLater answer ends."
    );
}

#[test]
fn two_background_replies_keep_their_rules_and_rows_in_completion_order() {
    check_background_reply_order(true);
}

#[test]
fn a_background_reply_without_a_rule_keeps_its_place_before_the_next_reply() {
    check_background_reply_order(false);
}

fn check_background_reply_order(both_during_stream: bool) {
    use crate::transcript_state::ChatMessage;

    let (_home, model, first, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Second background question.");
    let second = model.next();
    move_the_turn_to_the_background(&mut tui);
    tui.until("both questions to move to the background", |state| {
        state
            .workflow_tasks()
            .iter()
            .filter(|task| task.is_backgrounded)
            .count()
            == 2
    });
    let start_foreground = |tui: &mut Tui| {
        tui.send("Foreground question.");
        let mut foreground = model.next();
        foreground.start_text("Foreground starts.\n\n");
        tui.until("the foreground answer to stream", |state| {
            reply_rows(&state.transcript.messages)
                .iter()
                .any(|row| row == "Foreground starts.")
        });
        foreground
    };
    let finish_second = |tui: &mut Tui| {
        second.say(
            "Second answer.\n<proposed_plan>\nCheck the files.\n</proposed_plan>",
            120,
        );
        tui.until("the second question's plan", |state| {
            state
                .transcript
                .messages
                .iter()
                .any(|row| matches!(row, ChatMessage::ProposedPlan(_)))
        });
    };
    let foreground = if both_during_stream {
        let foreground = start_foreground(&mut tui);
        finish_second(&mut tui);
        foreground
    } else {
        finish_second(&mut tui);
        start_foreground(&mut tui)
    };
    first.say_with_reasoning("First answer.", "First reasoning.", "length");
    tui.until("the first question's answer", |state| {
        reply_rows(&state.transcript.messages)
            .iter()
            .any(|row| row == "First answer.")
    });

    let output = |rows: &[ChatMessage]| {
        rows.iter()
            .filter_map(|row| match row {
                ChatMessage::System { text, .. } if text.starts_with("── Reply to ") => {
                    Some(text.clone())
                }
                ChatMessage::User(text)
                | ChatMessage::Assistant(text)
                | ChatMessage::AssistantChunk { text, .. }
                | ChatMessage::Reasoning { text, .. }
                | ChatMessage::ProposedPlan(text) => Some(text.trim().to_owned()),
                ChatMessage::AssistantCutShort(reason) => Some(format!("{reason:?}")),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let live = output(&tui.state.transcript.messages);
    let mut expected = vec!["Look at the files.", "Second background question."];
    if both_during_stream {
        expected.extend([
            "Foreground question.",
            "── Reply to “Second background question.” ──",
        ]);
    }
    expected.extend(["Second answer.", "Check the files."]);
    if !both_during_stream {
        expected.push("Foreground question.");
    }
    expected.extend([
        REPLY_RULE,
        "First reasoning.",
        "First answer.",
        "OutputLimit",
        "Foreground starts.",
    ]);
    assert_eq!(live, expected);
    finish_later_turn(&mut tui, foreground, "Foreground ends.");
    expected.pop();
    expected.push("Foreground starts.\n\nForeground ends.");
    assert_eq!(
        expected,
        output(&crate::rewound_rows_tests::read_back_rows(&tui))
    );
}

#[test]
fn foreground_completion_does_not_announce_a_running_background_turn_as_done() {
    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Foreground question.");
    finish_later_turn(&mut tui, model.next(), "Foreground answer.");
    assert!(the_turn_is(&tui.state, TaskStatus::Running));
    assert!(
        !notices(&tui.state)
            .iter()
            .any(|line| line.starts_with("Background session completed"))
    );
    background.say(BACKGROUND_ANSWER, 150);
    tui.until("the background answer", background_answer_is_visible);
}

#[test]
fn foreground_plan_opens_approval_while_a_background_turn_runs() {
    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Plan);
    tui.send("Foreground question.");
    finish_later_turn(
        &mut tui,
        model.next(),
        "<proposed_plan>\nCheck the files.\n</proposed_plan>",
    );
    assert!(the_turn_is(&tui.state, TaskStatus::Running));
    assert!(
        tui.state
            .plan_approval_dialog
            .as_ref()
            .is_some_and(|dialog| dialog.plan.trim() == "Check the files.")
    );
    assert!(!tui.state.queued_autosend_enabled());
    background.say(BACKGROUND_ANSWER, 150);
    tui.until("the background answer", background_answer_is_visible);
}

#[test]
fn stopping_a_background_turn_preserves_its_partial_reply_without_completing_the_foreground() {
    let home = crate::test_support::isolate_deepanvil_home();
    let mut config = config(home.path(), Vec::new());
    config.approval_mode = ApprovalMode::Plan;
    let model = HeldModel::serve(&mut config);
    let mut tui = Tui::start(config);
    tui.send("Look at the files.");
    let mut background = model.next();
    background.start_text("Background answer.\n\n");
    tui.until(
        "the background turn's prefix to stream",
        background_answer_is_visible,
    );
    move_the_turn_to_the_background(&mut tui);
    let task_id = the_turn_id(&tui.state);
    tui.send("Foreground question.");
    finish_later_turn(
        &mut tui,
        model.next(),
        "<proposed_plan>\nCheck the files.\n</proposed_plan>",
    );
    assert_eq!(
        reply_rows(&tui.state.transcript.messages)
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        [
            "Look at the files.",
            BACKGROUND_ANSWER,
            "Foreground question."
        ],
        "a new turn must not hydrate the background stream into its own reply"
    );
    let thread = tui.control().runtime_thread().unwrap().typed_surface();
    let (tx, rx) = crossbeam_channel::unbounded();
    crate::surface_client::stop_task(
        &thread,
        &task_id,
        deepanvil_runtime::surface::StopOrigin::AgentsPanel,
        &tui.control(),
        &tx,
    )
    .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let event = rx
            .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
            .expect("the stop observer reports the terminal task")
            .into_test_payload();
        assert!(!matches!(event, TuiEvent::SessionCompleted { .. }));
        tui.state.update(event);
        if the_turn_is(&tui.state, TaskStatus::Cancelled) {
            break;
        }
    }
    assert!(
        reply_rows(&tui.state.transcript.messages)
            .iter()
            .any(|row| row == REPLY_RULE)
    );
    assert!(
        tui.state
            .transcript
            .messages
            .iter()
            .all(|row| !matches!(row, crate::transcript_state::ChatMessage::Diagnostic(_)))
    );
    assert_eq!(
        reply_rows(&tui.state.transcript.messages)
            .iter()
            .filter(|row| row.as_str() == BACKGROUND_ANSWER)
            .count(),
        1,
    );
    assert!(tui.state.plan_approval_dialog.is_some());
}

fn background_reply_preserves_reading_position(streaming: bool, following: bool) {
    let (_home, model, background, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    tui.send("Foreground question.");
    let mut foreground = model.next();
    // Enough rows to scroll inside the streamed answer. The background reply
    // goes above the top visible line in this case.
    let text = (0..12)
        .map(|line| format!("Foreground line {line}.\n\n"))
        .collect::<String>();
    let mut held = None;
    if streaming {
        foreground.start_text(&text);
        tui.until("the foreground answer to stream", |state| {
            reply_rows(&state.transcript.messages)
                .iter()
                .any(|row| row == "Foreground line 10.")
        });
        held = Some(foreground);
    } else {
        finish_later_turn(&mut tui, foreground, &text);
    }

    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(70, 5)).unwrap();
    let theme = crate::theme::Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut render = |state: &mut AppState| {
        terminal
            .draw(|frame| {
                crate::ui::render_live_messages(frame, frame.area(), state, &theme);
            })
            .unwrap();
        let buffer = terminal.backend().buffer();
        (0..5)
            .map(|y| (0..70).map(|x| buffer[(x, y)].symbol()).collect::<String>())
            .collect::<Vec<_>>()
    };
    render(&mut tui.state);
    if !following {
        // Scroll to a named earlier line so the comparison checks content,
        // including when the insertion moves it down by more than one line.
        tui.state.scroll_up(6);
        let window = render(&mut tui.state);
        let line = window
            .iter()
            .position(|line| line.contains("Foreground line"))
            .expect("an earlier foreground line in view");
        tui.state.scroll_down(line);
    }
    let before = render(&mut tui.state);
    if !following {
        assert!(before[0].contains("Foreground line"), "{before:?}");
    }
    let unseen = tui.state.viewport.unseen_messages;
    let rows = tui.state.transcript.messages.len();
    background.say(BACKGROUND_ANSWER, 150);
    tui.until(
        "the background reply to arrive",
        background_answer_is_visible,
    );
    let after = render(&mut tui.state);
    assert_eq!(tui.state.viewport.auto_scroll, following);
    if following {
        assert_eq!(tui.state.viewport.unseen_messages, 0);
        assert_eq!(
            tui.state.viewport.scroll_offset,
            tui.state.viewport.total_lines - 5
        );
        if !streaming {
            assert!(
                after.iter().any(|line| line.contains(BACKGROUND_ANSWER)),
                "{after:?}"
            );
        }
    } else {
        assert_eq!(after[0], before[0]);
        assert_eq!(
            tui.state.viewport.unseen_messages - unseen,
            tui.state.transcript.messages.len() - rows
        );
    }
    if let Some(request) = held {
        finish_later_turn(&mut tui, request, "Foreground ends.");
    }
}

#[test]
fn appended_background_reply_keeps_the_readers_place() {
    background_reply_preserves_reading_position(false, false);
}

#[test]
fn inserted_background_reply_keeps_the_readers_place() {
    background_reply_preserves_reading_position(true, false);
}

#[test]
fn appended_background_reply_keeps_following_the_bottom() {
    background_reply_preserves_reading_position(false, true);
}

#[test]
fn inserted_background_reply_keeps_following_the_bottom() {
    background_reply_preserves_reading_position(true, true);
}

fn handoff_replacement_preserves_the_view(reading_partial_reply: bool) {
    let home = crate::test_support::isolate_deepanvil_home();
    let mut run = config(home.path(), Vec::new());
    run.approval_mode = ApprovalMode::Suggest;
    let model = HeldModel::serve(&mut run);
    let mut tui = Tui::start(run);
    tui.send("First question.");
    let mut first = model.next();
    let partial = (0..12)
        .map(|n| format!("First line {n}.\n\n"))
        .collect::<String>();
    first.start_text(&partial);
    tui.until("partial reply above the reader", |state| {
        reply_rows(&state.transcript.messages)
            .iter()
            .any(|row| row == "First line 10.")
    });
    move_the_turn_to_the_background(&mut tui);
    tui.send("Second question.");
    let second = (0..12)
        .map(|n| format!("Second line {n}.\n\n"))
        .collect::<String>();
    finish_later_turn(&mut tui, model.next(), &second);

    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(70, 5)).unwrap();
    let theme = crate::theme::Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut render_top = |state: &mut AppState| {
        terminal
            .draw(|frame| crate::ui::render_live_messages(frame, frame.area(), state, &theme))
            .unwrap();
        let buffer = terminal.backend().buffer();
        (0..70).map(|x| buffer[(x, 0)].symbol()).collect::<String>()
    };
    render_top(&mut tui.state);
    tui.state.scroll_to_top();
    let line = if reading_partial_reply {
        "First line 3."
    } else {
        "Second line 3."
    };
    for _ in 0..tui.state.viewport.total_lines {
        if render_top(&mut tui.state).contains(line) {
            break;
        }
        tui.state.scroll_down(1usize);
    }
    assert!(
        render_top(&mut tui.state).contains(line),
        "fixture must scroll to {line}"
    );
    let unseen = tui.state.viewport.unseen_messages;
    first.say("First reply ends.", 120);
    tui.until("the replacement reply", |state| {
        reply_rows(&state.transcript.messages)
            .iter()
            .any(|row| row.contains("First reply ends."))
    });
    let top = render_top(&mut tui.state);
    assert!(
        top.contains(line),
        "expected {line} at the top after replacing the partial reply, got {top:?}"
    );
    assert!(tui.state.viewport.unseen_messages > unseen);
}

#[test]
fn replacing_handed_off_rows_above_the_view_keeps_the_readers_place() {
    handoff_replacement_preserves_the_view(false);
}

#[test]
fn replacing_handed_off_rows_in_the_view_keeps_the_readers_place() {
    handoff_replacement_preserves_the_view(true);
}

#[test]
fn a_failed_background_turn_discards_unsaved_partial_rows() {
    use crate::transcript_state::ChatMessage;
    let home = crate::test_support::isolate_deepanvil_home();
    let mut failures = Vec::new();
    for background in [true, false] {
        let (model, mut tui) = crate::rewind_background_tests::start_in(home.path(), |_| {});
        tui.send("A turn that fails.");
        let mut request = model.next();
        request.start_text("Partial reply discarded.\n\n");
        tui.until("a visible partial reply", |state| {
            reply_rows(&state.transcript.messages)
                .iter()
                .any(|row| row == "Partial reply discarded.")
        });
        if background {
            move_the_turn_to_the_background(&mut tui);
        }
        request.fail_stream();
        if background {
            tui.until_event(
                "the failed background turn to replace its partial text",
                |event| matches!(event, TuiEvent::BackgroundTurnDiagnostic(_)),
            );
            tui.until("the failed task in the dock", |state| {
                the_turn_is(state, TaskStatus::Failed)
            });
            assert_eq!(
                reply_rows(&tui.state.transcript.messages),
                ["A turn that fails."]
            );
        } else {
            tui.until_event_serving_model(
                "the failed foreground terminal",
                &model,
                |mut retry| {
                    retry.start_text("Partial reply discarded.\n\n");
                    retry.fail_stream();
                },
                |event| matches!(event, TuiEvent::SessionCompleted { .. }),
            );
        }
        let diagnostics = tui
            .state
            .transcript
            .messages
            .iter()
            .filter_map(|row| match row {
                ChatMessage::Diagnostic(diagnostic) => Some(diagnostic.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            diagnostics.len(),
            1,
            "the failed turn must explain why it ended"
        );
        assert!(diagnostics[0].detail().contains("Scripted stream failure"));
        failures.push(diagnostics);
        let session = session_of(&tui);
        tui.quit();
        drop(model);
        let (_model, mut tui) = crate::rewind_background_tests::start_in(home.path(), |run| {
            run.history_mode = deepanvil_core::config::HistoryMode::Resume(session);
        });
        tui.until_event("the failed turn's conversation on reopen", |event| {
            matches!(event, TuiEvent::HistoryLoaded { .. })
        });
        assert!(
            tui.state
                .transcript
                .messages
                .iter()
                .all(|row| !matches!(row, ChatMessage::Diagnostic(_)))
        );
        assert_eq!(
            reply_rows(&tui.state.transcript.messages),
            ["A turn that fails."]
        );
    }
    assert_eq!(
        failures[0], failures[1],
        "a background failure must show the same diagnostic as a foreground failure"
    );
}

#[test]
fn a_separated_background_failure_keeps_the_readers_place_and_stays_off_the_next_request() {
    use crate::transcript_state::ChatMessage;
    let home = crate::test_support::isolate_deepanvil_home();
    let (model, mut tui) = crate::rewind_background_tests::start_in(home.path(), |_| {});
    tui.send("First question.\nMore details.");
    let mut background = model.next();
    background.start_text(&"Discarded paragraph.\n\n".repeat(10));
    tui.until("the background prefix to stream", |state| {
        reply_rows(&state.transcript.messages)
            .iter()
            .any(|row| row.contains("Discarded paragraph."))
    });
    move_the_turn_to_the_background(&mut tui);
    tui.send("Second question.");
    let mut foreground = model.next();
    let text = (0..12)
        .map(|n| format!("Second line {n}.\n\n"))
        .collect::<String>();
    foreground.start_text(&text);
    tui.until("the foreground prefix to stream", |state| {
        reply_rows(&state.transcript.messages)
            .iter()
            .any(|row| row.contains("Second line 8."))
    });

    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(70, 5)).unwrap();
    let theme = crate::theme::Theme::named(deepanvil_core::config::ThemeName::Dark);
    let mut render_top = |state: &mut AppState| {
        terminal
            .draw(|frame| crate::ui::render_live_messages(frame, frame.area(), state, &theme))
            .unwrap();
        let buffer = terminal.backend().buffer();
        (0..70).map(|x| buffer[(x, 0)].symbol()).collect::<String>()
    };
    render_top(&mut tui.state);
    tui.state.scroll_to_top();
    for _ in 0..tui.state.viewport.total_lines {
        if render_top(&mut tui.state).contains("Second line 3.") {
            break;
        }
        tui.state.scroll_down(1usize);
    }
    assert!(render_top(&mut tui.state).contains("Second line 3."));
    let unseen = tui.state.viewport.unseen_messages;
    background.fail_stream();
    tui.until_event("the separated background diagnostic", |event| {
        matches!(event, TuiEvent::BackgroundTurnDiagnostic(_))
    });
    assert!(render_top(&mut tui.state).contains("Second line 3."));
    assert!(tui.state.viewport.unseen_messages > unseen);
    let rows = &tui.state.transcript.messages;
    let diagnostic = rows
        .iter()
        .position(|row| matches!(row, ChatMessage::Diagnostic(_)))
        .unwrap();
    assert!(
        matches!(&rows[diagnostic - 1], ChatMessage::System { text, .. } if text == "── Reply to “First question.” ──")
    );
    assert!(
        reply_rows(&rows[diagnostic + 1..])
            .iter()
            .any(|row| row.contains("Second line 3."))
    );
    assert!(
        !reply_rows(rows)
            .iter()
            .any(|row| row.contains("Discarded paragraph."))
    );

    finish_later_turn(&mut tui, foreground, "Second reply ends.");
    tui.send("Third question.");
    let next = model.next();
    let messages = next.body["messages"].to_string();
    assert!(!messages.contains("Scripted stream failure"));
    assert!(!messages.contains("Discarded paragraph."));
    finish_later_turn(&mut tui, next, "Third reply.");
}

#[test]
fn a_background_plan_is_folded_into_the_reply_and_does_not_open_approval() {
    use crate::transcript_state::ChatMessage;
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Plan);
    let text =
        "Before the plan.\n<proposed_plan>\n1. Read the file.\n</proposed_plan>\nAfter the plan.";
    request.say_with_reasoning(text, "I should read the file.", "stop");
    tui.until("the background plan to land", |state| {
        state.transcript.messages.iter().any(|row| {
            matches!(row,
        ChatMessage::ProposedPlan(plan) if plan.contains("1. Read the file."))
        })
    });
    let rows: Vec<_> = tui
        .state
        .transcript
        .messages
        .iter()
        .filter(|row| {
            matches!(
                row,
                ChatMessage::Reasoning { .. }
                    | ChatMessage::Assistant(_)
                    | ChatMessage::ProposedPlan(_)
            )
        })
        .collect();
    assert!(
        matches!(rows.as_slice(), [
        ChatMessage::Reasoning { text, expanded: false }, ChatMessage::Assistant(before),
        ChatMessage::ProposedPlan(_), ChatMessage::Assistant(after),
    ] if text == "I should read the file." && before.trim() == "Before the plan." && after.trim() == "After the plan."),
        "{rows:?}"
    );
    assert!(tui.state.plan_approval_dialog.is_none());
    tui.send("Next question.");
    let next = model.next();
    let reply = next.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["content"] == text)
        .unwrap();
    assert_eq!(reply["role"], "assistant");
    assert!(reply["reasoning_content"].is_null());
    next.say("Next answer.", 150);
    tui.until_event("the next turn to end", |event| {
        matches!(event, TuiEvent::SessionCompleted { .. })
    });
    assert!(tui.state.plan_approval_dialog.is_none());
}

#[test]
fn a_cut_short_background_reply_reaches_the_screen_and_the_next_request() {
    use crate::transcript_state::ChatMessage;
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    request.say_with_reasoning(BACKGROUND_ANSWER, "Thinking.", "length");
    tui.until_event("the retained reply's diagnostic", |event| {
        matches!(event, TuiEvent::BackgroundTurnDiagnostic(_))
    });
    assert!(matches!(tui.state.transcript.messages.as_slice(), [..,
        ChatMessage::AssistantCutShort(deepanvil_core::conversation::CutShort::OutputLimit),
        ChatMessage::Diagnostic(diagnostic),
    ] if diagnostic.detail().contains("finish_reason=length")));
    assert!(background_answer_is_visible(&tui.state));
    tui.send("Next question.");
    let next = model.next();
    assert!(
        next.body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "assistant" && m["content"] == BACKGROUND_ANSWER)
    );
    next.say("Next answer.", 150);
}

#[test]
fn a_background_reply_keeps_its_text_when_the_provider_spend_exhausts_the_budget() {
    let (_home, model, request, mut tui) =
        a_first_turn_in_the_background_with(ApprovalMode::Suggest, |config| {
            config.budget.max_cost_usd_micros = Some(1)
        });
    request.say(BACKGROUND_ANSWER, 10_000);
    tui.until_event("the exhausted budget diagnostic", |event| {
        matches!(event, TuiEvent::BackgroundTurnDiagnostic(_))
    });
    assert!(the_turn_is(&tui.state, TaskStatus::Stopped));
    assert!(
        matches!(tui.state.transcript.messages.last(), Some(crate::transcript_state::ChatMessage::Diagnostic(diagnostic)) if diagnostic.code() == "budget.cost")
    );
    assert_eq!(
        reply_rows(&tui.state.transcript.messages),
        ["Look at the files.", BACKGROUND_ANSWER]
    );
    tui.send("Next question.");
    let next = model.next();
    assert_eq!(
        next.body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["content"] == BACKGROUND_ANSWER)
            .count(),
        1
    );
    finish_later_turn(&mut tui, next, "Next answer.");
}

#[test]
fn foregrounding_a_finished_background_task_delivers_its_kept_reply_and_diagnostic() {
    let (_home, _model, request, mut tui) =
        a_first_turn_in_the_background_with(ApprovalMode::Suggest, |config| {
            config.budget.max_cost_usd_micros = Some(1);
        });
    let task_id = the_turn_id(&tui.state);
    request.say(BACKGROUND_ANSWER, 10_000);
    tui.until_event("the stopped background terminal", |event| {
        matches!(event, TuiEvent::BackgroundTurnDiagnostic(_))
    });
    let thread = tui.control().runtime_thread().unwrap();
    let controller = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();
    let (tx, rx) = crossbeam_channel::unbounded();
    crate::surface_client::foreground_task(&thread.typed_surface(), &task_id, &controller, &tx)
        .unwrap();
    let events = rx.try_iter().collect::<Vec<_>>();
    assert!(
        matches!(events.as_slice(), [TuiEvent::BackgroundReplyLanded(reply), TuiEvent::BackgroundTurnDiagnostic(ending)]
        if ending.reply_position == Some(reply.position) && ending.diagnostic.code() == "budget.cost"),
        "expected the kept reply followed by the budget diagnostic, got {events:?}"
    );
    assert!(
        crate::surface_client::foreground_task(&thread.typed_surface(), &task_id, &controller, &tx)
            .is_err()
    );
    assert!(rx.try_recv().is_err());
}

#[test]
fn a_reply_to_a_turn_brought_back_before_it_came_appears_once() {
    let (_home, _model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    let task_id = the_turn_id(&tui.state);
    tui.state
        .event_tx
        .send(UserAction::ForegroundTask { task_id })
        .unwrap();
    tui.until("the turn to come back", |state| {
        state
            .workflow_tasks()
            .iter()
            .all(|task| !task.is_backgrounded)
    });
    request.say(BACKGROUND_ANSWER, 120);
    tui.until_event("the turn to end", |event| {
        matches!(event, TuiEvent::SessionCompleted { .. })
    });
    assert_eq!(
        reply_rows(&tui.state.transcript.messages),
        ["Look at the files.", BACKGROUND_ANSWER]
    );
}

/// The first call needs nobody, the second does: the person is still
/// asked for the second, in the conversation.
#[test]
fn a_later_call_that_needs_the_person_asks_after_the_first_goes_on() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);

    request.calls(
        &[
            ("read_file", serde_json::json!({"path": "one.txt"})),
            ("bash", serde_json::json!({"command": "echo second"})),
        ],
        120,
    );

    tui.until("the second call to ask", |state| {
        a_card_in_the_conversation(state).is_some()
    });
    let card = a_card_in_the_conversation(&tui.state).unwrap();
    assert_eq!(card.tool, "bash");
    answer(&mut tui, ApprovalOption::Once);
    let request = model.next();
    each_call_has_one_result(&request.body, &["call-1", "call-2"]);
    request.say("Done.", 150);
    tui.until("the turn to end", |state| {
        the_turn_is(state, TaskStatus::Completed)
    });
    tui.quit();
}

/// Allowing the parked first call approves that call only: the second
/// asks, in the conversation, and once allowed both have run.
#[test]
fn allowing_the_parked_call_leaves_the_next_call_to_ask() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);

    request.calls(
        &[
            ("bash", serde_json::json!({"command": "echo first"})),
            ("bash", serde_json::json!({"command": "echo second"})),
        ],
        120,
    );
    open_the_parked_card(&mut tui, "bash");
    answer(&mut tui, ApprovalOption::Once);

    tui.until("the second call to ask", |state| {
        a_card_in_the_conversation(state).is_some()
    });
    let card = a_card_in_the_conversation(&tui.state).unwrap();
    assert_eq!(card.tool, "bash");
    assert!(
        card.target
            .as_deref()
            .is_some_and(|target| target.contains("echo second")),
        "the card asks for the second call: {:?}",
        card.target
    );
    answer(&mut tui, ApprovalOption::Once);
    let request = model.next();
    each_call_has_one_result(&request.body, &["call-1", "call-2"]);
    request.say("Done.", 150);
    tui.until("the turn to end", |state| {
        the_turn_is(state, TaskStatus::Completed)
    });
    tui.quit();
}

/// Three calls, two of them reads that run as one batch: the parked
/// first call is allowed, and the reads run without asking.
#[test]
fn a_reply_with_a_batch_of_reads_after_the_parked_call_runs_them_all() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);

    request.calls(
        &[
            ("bash", serde_json::json!({"command": "echo first"})),
            ("read_file", serde_json::json!({"path": "one.txt"})),
            ("read_file", serde_json::json!({"path": "two.txt"})),
        ],
        120,
    );
    open_the_parked_card(&mut tui, "bash");
    answer(&mut tui, ApprovalOption::Once);

    let request = model.next();
    each_call_has_one_result(&request.body, &["call-1", "call-2", "call-3"]);
    assert!(a_card_in_the_conversation(&tui.state).is_none());
    request.say("Done.", 150);
    tui.until("the turn to end", |state| {
        the_turn_is(state, TaskStatus::Completed)
    });
    tui.quit();
}

/// Denying the parked first call ends the turn without running any call
/// of the reply, and the conversation the model hears next is valid: no
/// call lacks its result.
#[test]
fn denying_the_parked_call_ends_the_turn_and_runs_no_call() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);

    request.calls(
        &[
            ("bash", serde_json::json!({"command": "echo first"})),
            ("bash", serde_json::json!({"command": "echo second"})),
        ],
        120,
    );
    open_the_parked_card(&mut tui, "bash");
    answer(&mut tui, ApprovalOption::Deny);
    tui.until("the turn to end", |state| {
        the_turn_is(state, TaskStatus::Cancelled) && !parked(state)
    });
    assert!(a_card_in_the_conversation(&tui.state).is_none());

    tui.send("What now?");
    let request = model.next();
    no_call_lacks_its_result(&request.body);
    request.say("Nothing.", 150);
    tui.until_event("the next turn to end", |event| {
        matches!(event, TuiEvent::SessionCompleted { .. })
    });
    tui.quit();
}

/// Stopping a turn parked on the first of two calls ends it, and the
/// conversation the model hears next is whole.
#[test]
fn stopping_a_turn_parked_on_one_of_two_calls_ends_it() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);

    request.calls(
        &[
            ("bash", serde_json::json!({"command": "echo first"})),
            ("bash", serde_json::json!({"command": "echo second"})),
        ],
        120,
    );
    tui.until("the dock to count the call", parked);
    let task_id = tui
        .state
        .workflow_tasks()
        .iter()
        .find(|task| task.task_type == TaskType::MainSession)
        .map(|task| task.id.clone())
        .expect("the turn in the background");
    tui.state
        .event_tx
        .send(UserAction::StopTask {
            task_id,
            origin: deepanvil_runtime::surface::StopOrigin::AgentsPanel,
            target: None,
        })
        .unwrap();
    tui.until("the turn to end", |state| {
        the_turn_is(state, TaskStatus::Cancelled) && !parked(state)
    });

    tui.send("What now?");
    let request = model.next();
    no_call_lacks_its_result(&request.body);
    request.say("Nothing.", 150);
    tui.until_event("the next turn to end", |event| {
        matches!(event, TuiEvent::SessionCompleted { .. })
    });
    tui.quit();
}

/// A turn parked on the first of two calls survives a quit: after the
/// conversation is resumed, the card opens, and allowing it leaves the
/// second call to ask.
#[test]
fn a_reply_with_two_calls_parked_before_a_quit_goes_on_after_a_resume() {
    let (home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    request.calls(
        &[
            ("bash", serde_json::json!({"command": "echo first"})),
            ("bash", serde_json::json!({"command": "echo second"})),
        ],
        120,
    );
    tui.until("the dock to count the call", parked);
    let session = tui
        .control()
        .runtime_thread()
        .and_then(|thread| thread.session_id().map(str::to_string))
        .expect("the conversation is saved");
    let mut config = tui.run_config().clone();
    tui.quit();

    config.history_mode = deepanvil_core::config::HistoryMode::Resume(session);
    let mut tui = Tui::start(config);
    open_the_parked_card(&mut tui, "bash");
    answer(&mut tui, ApprovalOption::Once);
    tui.until("the second call to ask", |state| {
        a_card_in_the_conversation(state).is_some()
    });
    answer(&mut tui, ApprovalOption::Once);
    let request = model.next();
    each_call_has_one_result(&request.body, &["call-1", "call-2"]);
    request.say("Done.", 150);
    tui.until("the turn to end", |state| {
        the_turn_is(state, TaskStatus::Completed)
    });
    tui.quit();
    drop(home);
}

/// The id of the conversation's turn in the dock.
fn the_turn_id(state: &AppState) -> String {
    state
        .workflow_tasks()
        .iter()
        .find(|task| task.task_type == TaskType::MainSession)
        .map(|task| task.id.clone())
        .expect("the conversation's turn")
}

/// A turn brought back to the foreground before the model answers goes on
/// as a foreground turn: its call asks in the conversation, and runs once
/// allowed.
#[test]
fn a_reply_to_a_turn_brought_back_before_it_came_asks_in_the_conversation() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    let task_id = the_turn_id(&tui.state);
    tui.state
        .event_tx
        .send(UserAction::ForegroundTask { task_id })
        .unwrap();
    tui.until("the turn to come back", |state| {
        state
            .workflow_tasks()
            .iter()
            .all(|task| !(task.task_type == TaskType::MainSession && task.is_backgrounded))
    });

    request.calls(
        &[
            ("bash", serde_json::json!({"command": "echo first"})),
            ("read_file", serde_json::json!({"path": "a.txt"})),
        ],
        120,
    );
    tui.until("the call to ask", |state| {
        state
            .approval_dialog
            .as_ref()
            .is_some_and(|card| card.tool == "bash")
    });
    answer(&mut tui, ApprovalOption::Once);
    let request = model.next();
    each_call_has_one_result(&request.body, &["call-1", "call-2"]);
    request.say("Done.", 150);
    tui.until_event("the turn to end", |event| {
        matches!(event, TuiEvent::SessionCompleted { .. })
    });
    one_row_per_call(
        &tui.state,
        &[
            ("call-1", "echo first", "completed"),
            // There is no such file.
            ("call-2", "a.txt", "failed"),
        ],
    );
    tui.quit();
}

/// A turn brought back before its model answered, and parked on the
/// reply's call, ends on a stop, and the conversation goes on.
#[test]
fn stopping_a_turn_brought_back_and_parked_ends_it() {
    let (_home, model, request, mut tui) = a_first_turn_in_the_background(ApprovalMode::Suggest);
    let task_id = the_turn_id(&tui.state);
    tui.state
        .event_tx
        .send(UserAction::ForegroundTask {
            task_id: task_id.clone(),
        })
        .unwrap();
    tui.until("the turn to come back", |state| {
        state
            .workflow_tasks()
            .iter()
            .all(|task| !(task.task_type == TaskType::MainSession && task.is_backgrounded))
    });
    request.call("bash", serde_json::json!({"command": "echo first"}), 120);
    tui.until("the dock to count the call", parked);
    tui.state.approval_dialog = None;
    tui.state
        .event_tx
        .send(UserAction::StopTask {
            task_id,
            origin: deepanvil_runtime::surface::StopOrigin::AgentsPanel,
            target: None,
        })
        .unwrap();
    tui.until("the turn to end", |state| {
        the_turn_is(state, TaskStatus::Cancelled) && !parked(state)
    });

    tui.send("What now?");
    let request = model.next();
    no_call_lacks_its_result(&request.body);
    request.say("Nothing.", 150);
    tui.until_event("the next turn to end", |event| {
        matches!(event, TuiEvent::SessionCompleted { .. })
