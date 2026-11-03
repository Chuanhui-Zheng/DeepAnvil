use crossbeam_channel as mpsc;
use std::sync::{Arc, Mutex};

use crate::commands::{self, GoalSlashCommand, QueueSlashCommand, SlashCommand, TrustSlashCommand};
use crate::display_text::path_for_display;
use crate::full_access_confirmation_actions::{SettingsReceipt, request_settings_receipt};
use crate::protocol::TuiMemoryScope;
use crate::protocol::{GoalDraft, MessageTarget, SubmissionTarget, UserAction};
use crate::surface_actions::TuiHostActions;
use crate::transcript_state::ChatMessage;
use crate::types::{AppState, AppStatus, RecapState};
use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::config::RunConfig;

pub(crate) enum SlashOutcome {
    Continue,
    Prefill(String),
}

/// `/recap`: the recap on screen opens in full; otherwise one is requested
/// for the conversation on screen. Recaps are only made between turns, and
/// nothing about them goes into the transcript.
fn request_recap(state: &mut AppState, action_tx: &mpsc::Sender<UserAction>) {
    if state.status != AppStatus::Idle {
        state.recap = RecapState::Notice("available once the current turn finishes".to_string());
        return;
    }
    match state.visible_recap() {
        RecapState::Ready { .. } => state.show_recap_in_transcript(),
        RecapState::Requested => {}
        // One is already on its way (maybe an automatic one): let it open in
        // full when it lands instead of asking again.
        RecapState::Pending { .. } => {
            if let RecapState::Pending { trigger, .. } = &mut state.recap {
                *trigger = deepanvil_runtime::recap::RecapTrigger::Manual;
            }
        }
        RecapState::Hidden | RecapState::Failed { .. } | RecapState::Notice(_) => {
            state.recap = RecapState::Requested;
            let _ = action_tx.send(UserAction::RequestRecap);
        }
    }
}

/// `/mcp__{server}__{prompt} args…`: the MCP server expands its catalog
/// prompt with the arguments `args` gives it, off the UI thread;
/// `McpPromptExpanded` brings the expansion back to be sent as the user's
/// message in this conversation, which starts its thread when it is the
/// first. Until it comes, `Esc` cancels the run. Arguments that do not fit
/// the prompt show its usage instead. A run is kept in the input history,
/// as a skill's is.
fn run_mcp_prompt(
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    server: String,
    prompt: String,
    args: &str,
) {
    let command = commands::mcp_prompt_command(&server, &prompt);
    let view = state
        .composer_mcp_catalog()
        .prompts
        .iter()
        .find(|view| view.server == server && view.name == prompt);
    // The command was just parsed from this same catalog.
    debug_assert!(view.is_some(), "{command} names no catalog prompt");
    let Some(view) = view else {
        state.push_message(ChatMessage::Error(format!(
            "MCP prompt {command} was not run: the MCP catalog no longer lists it"
        )));
        return;
    };
    match commands::map_prompt_arguments(view, args) {
        Ok(arguments) => {
            state.record_prompt(if args.is_empty() {
                command.clone()
            } else {
                format!("{command} {args}")
            });
            state.push_message(ChatMessage::System {
                text: format!("running MCP prompt {command}…"),
                expanded: false,
            });
            let token = state.start_mcp_prompt(command);
            let _ = action_tx.send(UserAction::RunMcpPrompt {
                server,
                prompt,
                arguments,
                attachment: state.active_session_attachment,
                token,
                target: state.submission_target(false),
            });
        }
        Err(usage) => state.push_message(ChatMessage::Error(usage)),
    }
}

/// `/mcp__{server}__…` names no prompt the catalog has. While `server` is
/// still connecting and has listed none yet, its prompts may be coming,
/// which is said here. Otherwise, and in an attached daemon session, whose
/// servers this TUI does not run, it is an unknown command, for the caller
/// to report.
fn mcp_prompt_server_connecting(
    text: &str,
    config: &RunConfig,
    state: &mut AppState,
) -> Option<SlashOutcome> {
    if state.attached_session {
        return None;
    }
    let command = text.split_whitespace().next()?.strip_prefix("/mcp__")?;
    let catalog = state.composer_mcp_catalog();
    let server = catalog.servers.iter().find(|server| {
        server.status == crate::surface_projection::McpServerStatusView::Starting
            && command
                .strip_prefix(server.name.as_str())
                .is_some_and(|rest| rest.starts_with("__"))
            && catalog.server_prompts(&server.name).next().is_none()
    })?;
    let text = format!(
        "MCP server {} is still connecting; try again in a moment.",
        crate::types::mcp_config_name(&config.mcp_servers, &server.name)
    );
    state.push_message(ChatMessage::System {
        text,
        expanded: false,
    });
    state.scroll_to_bottom();
    Some(SlashOutcome::Continue)
}

/// Whether the `/` the text of `bindings` begins with is one the person did
/// not type. An MCP prompt's text is a message, also when it begins like a
/// command: it runs none.
pub(crate) fn begins_with_untyped_slash(
    bindings: &deepanvil_runtime::mentions::MentionBindings,
) -> bool {
    let text = bindings.text();
    let at = text.len() - text.trim_start().len();
    text[at..].starts_with('/') && bindings.untyped_ranges().any(|range| range.contains(&at))
}

pub(crate) fn handle_conversation_stop(
    text: &str,
    target: &SubmissionTarget,
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
) -> Option<SlashOutcome> {
    let mut words = text.split_whitespace();
    if words.next() != Some(commands::STOP_COMMAND.0) {
        return None;
    }
    let error = match &target.destination {
        MessageTarget::Agent { .. } if words.next().is_some() => {
            "/stop takes no arguments.".to_owned()
        }
        MessageTarget::Agent { task_id, .. } => {
            if action_tx
                .send(UserAction::StopTask {
                    task_id: task_id.clone(),
                    origin: deepanvil_runtime::surface::StopOrigin::AgentConversation,
                    target: Some(target.clone()),
                })
                .is_err()
            {
                state.push_message(ChatMessage::Error(
                    "stop action channel is closed".to_owned(),
                ));
            }
            return Some(SlashOutcome::Continue);
        }
        MessageTarget::ReadOnly => {
            state.push_message(ChatMessage::System {
                text: if state.schedule_run_visit.is_some() {
                    crate::hosted_child::RUN_READ_ONLY
                } else {
                    crate::hosted_child::READ_ONLY
                }
                .to_owned(),
                expanded: false,
            });
            return Some(SlashOutcome::Continue);
        }
        MessageTarget::Main | MessageTarget::Side { .. } => {
            commands::invalid_slash_command_message(text)
        }
    };
    state.push_message(ChatMessage::Diagnostic(
        crate::diagnostics::TuiDiagnostic::invalid_input(error),
    ));
    Some(SlashOutcome::Continue)
}

pub(crate) fn handle_slash_command(
    text: &str,
    config: &mut RunConfig,
    shared_config: &Arc<Mutex<RunConfig>>,
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
) -> Option<SlashOutcome> {
    let cwd = config
        .cwd
        .as_deref()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
    let Some(command) = commands::parse_with_cwd(text, &cwd, &state.composer_mcp_catalog().prompts)
    else {
        return mcp_prompt_server_connecting(text, config, state);
    };
    dispatch_slash_command(command, None, config, shared_config, state, action_tx)
}

pub(crate) fn handle_composer_slash_command(
    visible_text: &str,
    expanded_text: &str,
    pending_pastes: &[(String, String)],
    config: &mut RunConfig,
    shared_config: &Arc<Mutex<RunConfig>>,
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
) -> Option<SlashOutcome> {
    let cwd = config
        .cwd
        .as_deref()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
    match commands::parse_with_cwd(visible_text, &cwd, &state.composer_mcp_catalog().prompts) {
        Some(SlashCommand::Goal(GoalSlashCommand::Set(objective))) => {
            let draft = GoalDraft {
                objective: objective.clone(),
                pending_pastes: pending_pastes.to_vec(),
            };
            dispatch_slash_command(
                SlashCommand::Goal(GoalSlashCommand::Set(objective)),
                Some(draft),
                config,
                shared_config,
                state,
                action_tx,
            )
        }
        Some(SlashCommand::Goal(GoalSlashCommand::Edit(objective))) => {
            let draft = GoalDraft {
                objective: objective.clone(),
                pending_pastes: pending_pastes.to_vec(),
            };
            dispatch_slash_command(
                SlashCommand::Goal(GoalSlashCommand::Edit(objective)),
                Some(draft),
                config,
                shared_config,
                state,
                action_tx,
            )
        }
        _ => {
            let Some(command) = commands::parse_with_cwd(
                expanded_text,
                &cwd,
                &state.composer_mcp_catalog().prompts,
            ) else {
                return mcp_prompt_server_connecting(expanded_text, config, state);
            };
            dispatch_slash_command(command, None, config, shared_config, state, action_tx)
        }
    }
}

fn dispatch_slash_command(
    command: SlashCommand,
    goal_draft: Option<GoalDraft>,
    config: &mut RunConfig,
    shared_config: &Arc<Mutex<RunConfig>>,
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
) -> Option<SlashOutcome> {
    let cwd = config
        .cwd
        .as_deref()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
    let mut pending_settings_action = None;
    match command {
        SlashCommand::Console => {
            state.request_console_toggle();
            return Some(SlashOutcome::Continue);
        }
        SlashCommand::New => {
            if state.status == AppStatus::Idle {
                state.enter_running_for_command(&UserAction::NewSession);
                let _ = action_tx.send(UserAction::NewSession);
            } else {
                state.push_message(ChatMessage::Error(
                    "finish or cancel the current work before starting a new conversation"
                        .to_string(),
                ));
            }
        }
        SlashCommand::Model(Some(model)) => match commands::validate_model(&model) {
            Ok(()) => {
                request_settings_receipt(
                    state,
                    action_tx,
                    SettingsReceipt::Model(deepanvil_core::model::canonical_model_name(&model).into()),
                );
            }
            Err(error) => state.push_message(ChatMessage::Error(error)),
        },
        SlashCommand::Model(None) | SlashCommand::Config => {
            crate::surfaces::model_mode::open(state, 0)
        }
        SlashCommand::BaseUrl(argument) => match argument.as_deref() {
            None => state.push_action_receipt(&format!(
                "Current base URL: {}",
                crate::diagnostics::base_url_summary(config.base_url.as_deref())
            )),
            Some("reset") => {
                set_session_base_url(config, shared_config, None);
                state.push_action_receipt(&format!(
                    "Base URL reset to the default: {}",
                    crate::diagnostics::DEFAULT_BASE_URL
                ));
            }
            Some(value) => match normalize_base_url_argument(value) {
                Ok(url) => {
                    set_session_base_url(config, shared_config, Some(url.clone()));
                    state.push_action_receipt(&format!("Base URL set to {url} for this session."));
                }
                Err(error) => state.push_message(ChatMessage::Error(error)),
            },
        },
        SlashCommand::Cost if state.console_layout() != crate::console::ConsoleLayout::Off => {
            crate::console::actions::focus_usage(state);
        }
        SlashCommand::Cost => crate::surfaces::usage_status::open(state, config, 0),
        SlashCommand::Mcp => {
            if !state.attached_session
                && state.mcp_servers_before_start()
                && state.mcp_server_configs.is_empty()
            {
                state.mcp_server_configs = shared_config.lock().unwrap().mcp_servers.clone();
            }
            #[cfg(not(test))]
            let dir = deepanvil_core::config::file::config_dir();
            #[cfg(test)]
            let dir = None;
            crate::surfaces::mcp::open(state, dir, state.mcp_server_configs.clone());
        }
        SlashCommand::McpPrompt {
            server,
            prompt,
            args,
        } => run_mcp_prompt(state, action_tx, server, prompt, &args),
        SlashCommand::Mode(Some(mode)) => match parse_approval_mode(&mode) {
            Some(approval_mode) => {
                request_settings_receipt(state, action_tx, SettingsReceipt::Mode(approval_mode));
            }
            None => state.push_message(ChatMessage::Error(
                "unsupported mode. Use suggest, auto-edit, full-auto, or plan.".to_string(),
            )),
        },
        SlashCommand::Mode(None) => crate::surfaces::model_mode::open(state, 2),
        SlashCommand::Plan(arg) => match arg.as_deref() {
            Some("off") => {
                pending_settings_action = Some(UserAction::SetModel(encode_settings_intent(
                    None,
                    None,
                    Some(ApprovalMode::default()),
                )));
            }
            None => {
                pending_settings_action = Some(UserAction::SetModel(encode_settings_intent(
                    None,
                    None,
                    Some(ApprovalMode::Plan),
                )));
            }
            Some(_) => state.push_message(ChatMessage::Error(
                "unsupported plan command. Use /plan or /plan off.".to_string(),
            )),
        },
        SlashCommand::Goal(GoalSlashCommand::Show) => {
            use crate::surfaces::goals_workflows::{GOAL, open};
            open(state, config, &cwd, GOAL);
        }
        SlashCommand::Goal(goal_command) => {
            let action = match goal_command {
                GoalSlashCommand::Show => unreachable!("bare /goal opens the surface"),
                GoalSlashCommand::Set(objective) => {
                    UserAction::GoalSet(goal_draft.unwrap_or_else(|| GoalDraft {
                        objective,
                        pending_pastes: Vec::new(),
                    }))
                }
                GoalSlashCommand::Edit(objective) => {
                    UserAction::GoalEdit(goal_draft.unwrap_or_else(|| GoalDraft {
                        objective,
                        pending_pastes: Vec::new(),
                    }))
                }
                GoalSlashCommand::Clear => UserAction::GoalClear,
                GoalSlashCommand::Pause => UserAction::GoalPause,
                GoalSlashCommand::Resume => UserAction::GoalResume,
            };
            state.enter_running_for_command(&action);
            let _ = action_tx.send(action);
        }
        SlashCommand::Queue(queue_command) => {
            let revision = state.runtime_queue_revision();
            let action = match queue_command {
                QueueSlashCommand::List => deepanvil_runtime::prompt_queue::PromptQueueAction::List,
                QueueSlashCommand::Pause => deepanvil_runtime::prompt_queue::PromptQueueAction::Pause {
                    expected_revision: revision,
                },
                QueueSlashCommand::Start => deepanvil_runtime::prompt_queue::PromptQueueAction::Start {
                    expected_revision: revision,
                },
            };
            let _ = action_tx.send(UserAction::PromptQueueControl(
                action,
                state.submission_target(false),
            ));
        }
        SlashCommand::SkillRun { id, args } => {
            let prompt = match args {
                Some(a) => format!("${id}:{a}"),
                None => format!("${id}"),
            };
            state.record_prompt(prompt.clone());
            // Sent as a message from the composer is: held while the
            // conversation resumed at launch still loads.
            let bindings = deepanvil_runtime::mentions::MentionBindings::new(&prompt);
            crate::idle_submit_actions::submit_user_message(
                state,
                action_tx,
                crate::idle_submit_actions::ComposerSubmission {
                    visible_text: prompt.clone(),
                    prompt,
                    bindings,
                    images: Vec::new(),
                },
                Vec::new(),
                state.submission_target(false),
            );
        }
        SlashCommand::WorkflowList => {
            use crate::surfaces::goals_workflows::{WORKFLOWS, open};
            open(state, config, &cwd, WORKFLOWS);
        }
        SlashCommand::SkillList => crate::surfaces::skills::open(state, config),
        SlashCommand::Memory => crate::surfaces::memory::open(state, &cwd, config.agent_memory),
        SlashCommand::Schedule => {
            crate::surfaces::schedule::open(state);
            crate::surfaces::schedule::request_records(state, action_tx);
        }
        SlashCommand::Worktree => crate::surfaces::work_location::open(state),
        SlashCommand::Branch => crate::surfaces::work_location::open_branches(state),
        SlashCommand::WorkflowRun { name, args } => {
            let action = UserAction::RunWorkflow { name, args };
            state.enter_running_for_command(&action);
            let _ = action_tx.send(action);
        }
        SlashCommand::AgentDashboard => {
            state.show_agents();
        }
        SlashCommand::TaskWorkspace => {
            if state.conversation_includes_dock() {
                state.toggle_tasks_dock();
            } else {
                crate::console::actions::focus_tasks(state);
            }
        }
        SlashCommand::TaskFollowUp { task_id, prompt } => {
            let _ = action_tx.send(UserAction::FollowUpTask { task_id, prompt });
        }
        SlashCommand::Remember(note) => {
            let (scope, note) = if let Some(project_note) = note.strip_prefix("project:") {
                (TuiMemoryScope::Project, project_note.trim().to_string())
            } else {
                (TuiMemoryScope::User, note)
            };
            let _ = action_tx.send(UserAction::Remember { scope, note });
        }
        SlashCommand::Compact => {
            state.enter_running_for_command(&UserAction::Compact);
            let _ = action_tx.send(UserAction::Compact);
        }
        SlashCommand::Recap => request_recap(state, action_tx),
        SlashCommand::Rewind => {
            // A rewind restores the workspace as the target turn began, so it
            // needs the turn to be over: mid-turn files are still changing.
            if state.status != AppStatus::Idle {
                use crate::surfaces::rewind::{CheckpointList, open};
                open(state, CheckpointList::WaitingForTurn);
            } else {
                // The runtime supplies the checkpoints for the surface.
                let _ = action_tx.send(UserAction::ListRewindCheckpoints);
            }
        }
        SlashCommand::Resume(query)
            if state.console_layout() != crate::console::ConsoleLayout::Off =>
        {
            state.console.as_mut().unwrap().focus = crate::console::ConsoleFocus::Threads;
            crate::console::actions::start_resume_search(
                state,
                crate::command_surface::single_line(&query),
            );
        }
        SlashCommand::Resume(query) => crate::surfaces::sessions::open(state, &query),
        SlashCommand::Fork(title) => {
            if state.status == AppStatus::Idle {
                let action = UserAction::ForkCurrentSession { title };
                state.enter_running_for_command(&action);
                let _ = action_tx.send(action);
            } else {
                state.push_message(ChatMessage::Error(
                    "finish or cancel the current work before forking this conversation"
                        .to_string(),
                ));
            }
        }
        SlashCommand::Side(prompt) => {
            if state.side_conversation_available() && !state.side_conversation_active() {
                let _ = action_tx.send(UserAction::ToggleSideConversation);
            } else if state.side_conversation_active() {
                state.push_message(ChatMessage::Error(
                    "already in a side conversation; use Ctrl+C to close it".to_string(),
                ));
            } else if matches!(state.status, AppStatus::Setup) {
                state.push_message(ChatMessage::Error(
                    "start the main conversation before opening a side conversation".to_string(),
                ));
            } else {
                if prompt.is_some() {
                    state.enter_running();
                }
                let _ = action_tx.send(UserAction::StartSideConversation { prompt });
            }
        }
        SlashCommand::Rename(None) => return Some(SlashOutcome::Prefill("/rename ".to_string())),
        SlashCommand::Rename(Some(title)) => {
            let action = UserAction::RenameCurrentSession { title };
            state.enter_running_for_command(&action);
            let _ = action_tx.send(action);
        }
        SlashCommand::Status => crate::surfaces::usage_status::open(state, config, 1),
        SlashCommand::Scripts => {
            use crate::surfaces::goals_workflows::{SCRIPTS, open};
            open(state, config, &cwd, SCRIPTS);
        }
        SlashCommand::Copy(argument) => {
            let position = match argument.as_deref() {
                None => Some(1),
                Some(value) => value.parse::<usize>().ok().filter(|value| *value > 0),
            };
            match position.and_then(|position| {
                state
                    .nth_final_assistant_response(position)
                    .map(str::to_string)
            }) {
                Some(text) => {
                    state.viewport.response_copies.pending.push_back((position.unwrap_or(1), text));
                }
                None => state.push_message(ChatMessage::Error(
                    "usage: /copy [N], where N selects a completed assistant response from newest to oldest"
                        .to_string(),
                )),
            }
        }
        SlashCommand::CancelOperation => {
            if let Some(operation_id) = state.recoverable_operation_id().cloned() {
                state.enter_running();
                let _ = action_tx.send(UserAction::CancelOperation { operation_id });
            } else {
                state.push_message(ChatMessage::Error(
                    "no recoverable operation is available".to_string(),
                ));
            }
        }
        SlashCommand::Trust(trust_command) => match trust_command {
            TrustSlashCommand::Show => {
                let path = path_for_display(&cwd);
                let text = if TuiHostActions::folder_is_trusted(&cwd) {
                    format!("{path} is trusted and uses the configured write and network policy.")
                } else {
                    format!(
                        "{path} is untrusted. Commands run read-only with no network. Use /trust add to trust it."
                    )
                };
                state.push_action_receipt(&text);
            }
            TrustSlashCommand::Add => match TuiHostActions::set_folder_trust(&cwd, true) {
                Ok(()) => state.push_action_receipt(&format!(
                    "Trusted {}. Restart DeepAnvil to load project config.",
                    path_for_display(&cwd)
                )),
                Err(error) => state.push_message(ChatMessage::Error(format!(
                    "failed to trust folder: {error}"
                ))),
            },
            TrustSlashCommand::Remove => match TuiHostActions::set_folder_trust(&cwd, false) {
                Ok(()) => state.push_action_receipt(&format!(
                    "Removed trust for {}. Commands run read-only with no network.",
                    path_for_display(&cwd)
                )),
                Err(error) => state.push_message(ChatMessage::Error(format!(
                    "failed to update trust: {error}"
                ))),
            },
        },
    }
    if let Some(action) = pending_settings_action {
        let _ = action_tx.send(action);
    }
    state.scroll_to_bottom();
    Some(SlashOutcome::Continue)
}

fn set_session_base_url(
    config: &mut RunConfig,
    shared_config: &Arc<Mutex<RunConfig>>,
    base_url: Option<String>,
) {
    config.base_url = base_url.clone();
    if let Ok(mut shared) = shared_config.lock() {
        shared.base_url = base_url;
    }
}

/// A user-typed endpoint without a trailing slash. `/base-url reset` is the
/// way to go back to the default, so an empty value is refused here.
fn normalize_base_url_argument(value: &str) -> Result<String, String> {
    let value = value.trim().trim_end_matches('/');
    if value.is_empty() {
        return Err(
            "usage: /base-url <url>, or /base-url reset to restore the default".to_string(),
        );
    }
    if !(value.starts_with("http://") || value.starts_with("https://")) {
        return Err("base URL must start with http:// or https://".to_string());
    }
    Ok(value.to_string())
}

pub(crate) fn parse_approval_mode(mode: &str) -> Option<ApprovalMode> {
    match mode {
        "suggest" => Some(ApprovalMode::Suggest),
        "auto-edit" => Some(ApprovalMode::AutoEdit),
        "full-auto" => Some(ApprovalMode::FullAuto),
        "plan" => Some(ApprovalMode::Plan),
        _ => None,
    }
}

const SETTINGS_INTENT_PREFIX: &str = "__deepanvil_runtime_settings__:";

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SettingsIntent {
    pub model: Option<String>,
    pub reasoning_effort: Option<deepanvil_core::config::ReasoningEffort>,
    pub approval_mode: Option<ApprovalMode>,
    pub full_access_confirmed: bool,
    pub reply_id: Option<u64>,
}

pub(crate) fn encode_settings_intent(
    model: Option<&str>,
    reasoning_effort: Option<deepanvil_core::config::ReasoningEffort>,
    approval_mode: Option<ApprovalMode>,
) -> String {
    encode_settings_intent_inner(model, reasoning_effort, approval_mode, false)
}

pub(crate) fn encode_confirmed_full_access_intent(
    model: Option<&str>,
    reasoning_effort: Option<deepanvil_core::config::ReasoningEffort>,
) -> String {
    encode_settings_intent_inner(model, reasoning_effort, Some(ApprovalMode::FullAuto), true)
}

fn encode_settings_intent_inner(
    model: Option<&str>,
    reasoning_effort: Option<deepanvil_core::config::ReasoningEffort>,
    approval_mode: Option<ApprovalMode>,
    full_access_confirmed: bool,
) -> String {
    if !full_access_confirmed {
        return format!(
            "{SETTINGS_INTENT_PREFIX}{}|{}|{}",
            model.unwrap_or("-"),
            reasoning_effort.map_or("-", deepanvil_core::config::ReasoningEffort::as_str),
            approval_mode.map_or("-", ApprovalMode::as_str),
        );
    }
    format!(
        "{SETTINGS_INTENT_PREFIX}{}|{}|{}|{}",
        model.unwrap_or("-"),
        reasoning_effort.map_or("-", deepanvil_core::config::ReasoningEffort::as_str),
        approval_mode.map_or("-", ApprovalMode::as_str),
        if full_access_confirmed {
            "full-access-confirmed"
        } else {
            "-"
        },
    )
}

pub(crate) fn decode_settings_intent(value: &str) -> Option<SettingsIntent> {
    let fields = value
        .strip_prefix(SETTINGS_INTENT_PREFIX)?
        .split('|')
        .collect::<Vec<_>>();
    if !matches!(fields.len(), 3..=5) {
        return None;
    }
    let model = match fields[0] {
        "-" => None,
        model if deepanvil_core::model::validate_model(model).is_ok() => {
            Some(deepanvil_core::model::canonical_model_name(model).to_string())
        }
        _ => return None,
    };
    let reasoning_effort = match fields[1] {
        "-" => None,
        "low" => Some(deepanvil_core::config::ReasoningEffort::Low),
        "high" => Some(deepanvil_core::config::ReasoningEffort::High),
        "max" => Some(deepanvil_core::config::ReasoningEffort::Max),
        _ => return None,
    };
    let approval_mode = match fields[2] {
        "-" => None,
        "suggest" => Some(ApprovalMode::Suggest),
        "auto-edit" => Some(ApprovalMode::AutoEdit),
        "full-auto" => Some(ApprovalMode::FullAuto),
        "plan" => Some(ApprovalMode::Plan),
        _ => return None,
    };
