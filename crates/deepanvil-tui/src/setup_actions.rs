use crossbeam_channel as mpsc;
use std::io;
use std::sync::{Arc, Mutex};

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui_textarea::{Input, TextArea};

use deepanvil_core::config::{ProviderConnection, RunConfig, default_provider_id};
use deepanvil_core::config::folder_trust::{self, TrustLevel};
use deepanvil_runtime::onboarding::acknowledge_first_run_in;

use crate::composer_textarea::{make_setup_field_textarea, make_textarea};
use crate::protocol::UserAction;
use crate::surface_actions::TuiHostActions;
use crate::theme::Theme;
use crate::transcript_state::ChatMessage;
use crate::types::{AppState, AppStatus, SetupModelChoice};
use crate::vim::VimState;

pub(crate) enum SetupFlow {
    Continue,
    Exit(i32),
}

/// Selectable actions on the first-run welcome step, in navigation order.
pub(crate) const SETUP_TRUST_SELECTION: u8 = 0;
pub(crate) const SETUP_UNTRUSTED_SELECTION: u8 = 1;
pub(crate) const SETUP_EXIT_SELECTION: u8 = 2;

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_setup_key(
    ev: &Event,
    key: &KeyEvent,
    state: &mut AppState,
    config: &mut RunConfig,
    shared_config: &Arc<Mutex<RunConfig>>,
    action_tx: &mpsc::Sender<UserAction>,
    textarea: &mut TextArea,
    vim_state: &VimState,
    theme: &Theme,
    initial_prompt: Option<String>,
) -> io::Result<SetupFlow> {
    match state.setup_step {
        0 => match key.code {
            KeyCode::Left | KeyCode::Up => {
                state.setup_selection = state.setup_selection.saturating_sub(1);
            }
            KeyCode::Right | KeyCode::Down => {
                state.setup_selection = (state.setup_selection + 1).min(SETUP_EXIT_SELECTION);
            }
            KeyCode::Char('t') | KeyCode::Char('T') => {
                state.setup_selection = SETUP_TRUST_SELECTION;
                return Ok(apply_welcome_selection(
                    state,
                    config,
                    action_tx,
                    textarea,
                    vim_state,
                    theme,
                    initial_prompt,
                ));
            }
            KeyCode::Char('u') | KeyCode::Char('U') => {
                state.setup_selection = SETUP_UNTRUSTED_SELECTION;
                return Ok(apply_welcome_selection(
                    state,
                    config,
                    action_tx,
                    textarea,
                    vim_state,
                    theme,
                    initial_prompt,
                ));
            }
            KeyCode::Char('e') | KeyCode::Char('E') => {
                state.setup_selection = SETUP_EXIT_SELECTION;
                return Ok(SetupFlow::Exit(0));
            }
            KeyCode::Enter => {
                return Ok(apply_welcome_selection(
                    state,
                    config,
                    action_tx,
                    textarea,
                    vim_state,
                    theme,
                    initial_prompt,
                ));
            }
            KeyCode::Esc => {
                return Ok(SetupFlow::Exit(0));
            }
            _ => {}
        },
        1 => match key.code {
            KeyCode::Enter => {
                sync_setup_field_from_textarea(state, textarea);
                match save_setup_credentials(state, config, shared_config) {
                    Ok(()) => {
                        state.setup_step = 2;
                        state.setup_status = if state.setup_models.is_empty() {
                            Some(format!(
                                "Press R or Ctrl+R to fetch models from {}.",
                                setup_url_label(state)
                            ))
                        } else {
                            None
                        };
                    }
                    Err(error) => state.setup_status = Some(error),
                }
            }
            KeyCode::Esc => {
                return Ok(SetupFlow::Exit(0));
            }
            KeyCode::Tab | KeyCode::BackTab => {
                sync_setup_field_from_textarea(state, textarea);
                state.setup_focus = if state.setup_focus == 0 { 1 } else { 0 };
                let value = if state.setup_focus == 0 {
                    state.setup_api_key.clone()
                } else {
                    state.setup_base_url.clone()
                };
                *textarea = make_setup_field_textarea(theme, state.setup_focus, &value);
            }
            KeyCode::F(5) => {
                fetch_setup_models(state, config, shared_config, textarea);
            }
            KeyCode::Char('r') | KeyCode::Char('R')
                if key.modifiers.contains(KeyModifiers::CONTROL) =>
            {
                fetch_setup_models(state, config, shared_config, textarea);
            }
            _ => {
                textarea.input(Input::from(ev.clone()));
            }
        },
        2 => match key.code {
            KeyCode::Enter => {
                if !state.setup_models.is_empty() {
                    let selected: Vec<String> = state
                        .setup_models
                        .iter()
                        .filter(|choice| {
                            choice.enabled
                                && deepanvil_provider::profile::is_deepseek_model(&choice.id)
                        })
                        .map(|choice| choice.id.clone())
                        .collect();
                    if selected.is_empty() {
                        state.setup_status =
                            Some("Enable at least one DeepSeek model.".into());
                        return Ok(SetupFlow::Continue);
                    }
                    if let Err(error) = deepanvil_core::config::file::persist_user_provider_settings(
                        None,
                        None,
                        Some(&selected),
                    ) {
                        state.setup_status = Some(format!("failed to save models: {error}"));
                        return Ok(SetupFlow::Continue);
                    }
                    let connection_id = default_provider_id(config.provider).to_string();
                    if let Some(connection) = state
                        .provider_connections
                        .iter_mut()
                        .find(|connection| connection.id == connection_id)
                    {
                        connection.enabled_models = selected.clone();
                        connection.kind = config.provider;
                        connection.base_url = config.base_url.clone();
                        connection.api_key = config.api_key.clone();
                    } else {
                        state.provider_connections.push(ProviderConnection {
                            id: connection_id,
                            kind: config.provider,
                            base_url: config.base_url.clone(),
                            enabled_models: selected.clone(),
                            enabled: true,
                            api_key: config.api_key.clone(),
                        });
                    }
                    if let Err(error) = deepanvil_core::config::file::persist_provider_connections(
                        &state.provider_connections,
                    ) {
                        state.setup_status = Some(format!("failed to save models: {error}"));
                        return Ok(SetupFlow::Continue);
                    }
                    config.enabled_models = Some(selected.clone());
                    config.providers = state.provider_connections.clone();
                    if let Ok(mut cfg) = shared_config.lock() {
                        cfg.enabled_models = Some(selected.clone());
                        cfg.providers = state.provider_connections.clone();
                    }
                    state.enabled_models = Some(selected);
                }
                state.setup_step = 3;
                state.setup_status = None;
            }
            KeyCode::Esc => {
                return Ok(SetupFlow::Exit(0));
            }
            KeyCode::Up => {
                state.setup_model_cursor = state.setup_model_cursor.saturating_sub(1);
            }
            KeyCode::Down => {
                if !state.setup_models.is_empty() {
                    state.setup_model_cursor =
                        (state.setup_model_cursor + 1).min(state.setup_models.len() - 1);
                }
            }
            KeyCode::Char(' ') | KeyCode::Char('x') | KeyCode::Char('X') => {
                if let Some(choice) = state.setup_models.get_mut(state.setup_model_cursor) {
                    choice.enabled = !choice.enabled;
                }
            }
            KeyCode::Char('a') | KeyCode::Char('A') => {
                let all_enabled = state.setup_models.iter().all(|choice| choice.enabled);
                for choice in &mut state.setup_models {
                    choice.enabled = !all_enabled;
                }
            }
            KeyCode::Char('r') | KeyCode::Char('R') | KeyCode::F(5) => {
                fetch_setup_models(state, config, shared_config, textarea);
            }
            _ => {}
        },
        3 => match key.code {
            KeyCode::Enter => {
                finish_setup(state, action_tx, textarea, vim_state, theme, initial_prompt);
            }
            KeyCode::Esc => {
                return Ok(SetupFlow::Exit(0));
            }
            _ => {}
        },
        _ => {}
    }
    Ok(SetupFlow::Continue)
}

/// Commits the welcome step's selected option. Trust and untrusted persist the
/// folder's level, record the security disclosure and move on; Enter and the
/// `T` / `U` labels share this path so the accelerator letters do what their
/// labels promise instead of only moving the highlight. Exit is handled by the
/// caller that returns `SetupFlow::Exit`.
fn apply_welcome_selection(
    state: &mut AppState,
    config: &mut RunConfig,
    action_tx: &mpsc::Sender<UserAction>,
    textarea: &mut TextArea,
    vim_state: &VimState,
    theme: &Theme,
    initial_prompt: Option<String>,
) -> SetupFlow {
    if state.setup_selection == SETUP_EXIT_SELECTION {
        return SetupFlow::Exit(0);
    }
    let trusted = state.setup_selection == SETUP_TRUST_SELECTION;
    let Some(first_run) = state.first_run.as_mut() else {
        state.push_message(ChatMessage::Error(
            state
                .first_run_error
                .clone()
                .unwrap_or_else(|| "cannot inspect first-run security state".into()),
        ));
        return SetupFlow::Continue;
    };
    if let Err(error) = folder_trust::set_trust_with_config_dir(
        &first_run.workspace,
        &first_run.config_dir,
        if trusted {
            TrustLevel::Trusted
        } else {
            TrustLevel::Untrusted
        },
    ) {
        state.push_message(ChatMessage::Error(format!(
            "failed to persist workspace trust: {error}"
        )));
        return SetupFlow::Continue;
    }
    first_run.workspace_trusted = trusted;
    if !first_run.acknowledged {
        if let Err(error) = acknowledge_first_run_in(first_run) {
            state.push_message(ChatMessage::Error(format!(
                "failed to record security disclosure: {error}"
            )));
            return SetupFlow::Continue;
        }
        first_run.acknowledged = true;
    }
    if config.api_key.is_none() {
        state.setup_step = 1;
        state.setup_focus = 0;
        state.setup_status = None;
        state.setup_api_key = config.api_key.clone().unwrap_or_default();
        if state.setup_base_url.trim().is_empty() {
            state.setup_base_url = deepanvil_provider::profile::effective_base_url(
                config.provider,
                config.base_url.as_deref(),
            )
            .unwrap_or_default();
        }
        *textarea = make_setup_field_textarea(theme, 0, &state.setup_api_key);
    } else {
        // A key is already configured, so there is nothing to save.
        // Skip the "API key saved" confirmation and enter the main UI.
        finish_setup(state, action_tx, textarea, vim_state, theme, initial_prompt);
    }
    SetupFlow::Continue
}

fn current_setup_field(textarea: &TextArea) -> String {
    textarea.lines().join("")
}

fn sync_setup_field_from_textarea(state: &mut AppState, textarea: &TextArea) {
    let value = current_setup_field(textarea);
    if state.setup_focus == 0 {
        state.setup_api_key = value;
    } else {
        state.setup_base_url = value;
    }
}

fn setup_url_label(state: &AppState) -> String {
    let configured = state.provider_base_url.as_deref();
    deepanvil_provider::profile::effective_base_url(state.provider, configured)
        .unwrap_or_else(|| "<API URL>".to_string())
}

fn save_setup_credentials(
    state: &mut AppState,
    config: &mut RunConfig,
    shared_config: &Arc<Mutex<RunConfig>>,
) -> Result<(), String> {
    let provider = config.provider;
    let key = state.setup_api_key.trim().to_string();
    if key.is_empty() && provider != deepanvil_core::config::ProviderKind::OpenAiCompatible {
        return Err("API key is required.".to_string());
    }
    let raw_url = state
        .setup_base_url
        .trim()
        .trim_end_matches('/')
        .to_string();
    let url = if raw_url.is_empty() {
        if provider == deepanvil_core::config::ProviderKind::OpenAiCompatible {
            return Err("API URL is required for openai-compatible.".to_string());
        }
        deepanvil_provider::profile::default_base_url(provider)
            .unwrap_or("")
            .to_string()
    } else {
        if !(raw_url.starts_with("http://") || raw_url.starts_with("https://")) {
            return Err("API URL must start with http:// or https://.".to_string());
        }
        raw_url
    };
    if !key.is_empty() {
        TuiHostActions::save_api_key(&key)
            .map_err(|error| format!("failed to save API key: {error}"))?;
    }
    deepanvil_core::config::file::persist_user_provider_settings(Some(provider), Some(&url), None)
        .map_err(|error| format!("failed to save API URL: {error}"))?;
    config.api_key = (!key.is_empty()).then_some(key);
    config.base_url = Some(url.clone());
    if let Ok(mut cfg) = shared_config.lock() {
        cfg.api_key = config.api_key.clone();
        cfg.base_url = Some(url.clone());
    }
    let connection_id = default_provider_id(provider).to_string();
    let connection = ProviderConnection {
        id: connection_id.clone(),
        kind: provider,
        base_url: Some(url.clone()),
        enabled_models: state
            .provider_connections
            .iter()
            .find(|connection| connection.id == connection_id)
            .map(|connection| connection.enabled_models.clone())
            .unwrap_or_default(),
        enabled: true,
        api_key: config.api_key.clone(),
    };
    if let Some(existing) = state
        .provider_connections
        .iter_mut()
        .find(|existing| existing.id == connection_id)
    {
        existing.kind = provider;
        existing.base_url = Some(url.clone());
        existing.api_key = config.api_key.clone();
    } else {
        state.provider_connections.push(connection);
    }
    deepanvil_core::config::file::persist_provider_connections(&state.provider_connections)
        .map_err(|error| format!("failed to save provider configuration: {error}"))?;
    config.providers = state.provider_connections.clone();
    if let Ok(mut cfg) = shared_config.lock() {
        cfg.providers = state.provider_connections.clone();
    }
    state.provider_api_key = config.api_key.clone();
    state.provider_base_url = Some(url.clone());
    state.setup_base_url = url;
    state.setup_status = None;
    Ok(())
}

fn fetch_setup_models(
    state: &mut AppState,
    config: &mut RunConfig,
    shared_config: &Arc<Mutex<RunConfig>>,
    textarea: &mut TextArea,
) {
    if state.setup_step == 1 {
        sync_setup_field_from_textarea(state, textarea);
        if let Err(error) = save_setup_credentials(state, config, shared_config) {
            state.setup_status = Some(error);
            return;
        }
    }
    let provider = config.provider;
    let base_url = state
        .provider_base_url
        .clone()
        .or_else(|| config.base_url.clone());
    let key = state.provider_api_key.clone().unwrap_or_default();
    match deepanvil_provider::key_check::fetch_models_for(
        provider,
        base_url.as_deref(),
        &key,
        std::time::Duration::from_secs(15),
    ) {
        Ok(models) => {
            let models = deepanvil_provider::profile::filter_deepseek_models(models);
            if models.is_empty() {
                state.setup_status = Some(format!(
                    "No DeepSeek models found from {}.",
                    setup_url_label(state)
                ));
                return;
            }
            let saved: Vec<String> = state
                .enabled_models
                .clone()
                .unwrap_or_default()
                .into_iter()
                .filter(|id| deepanvil_provider::profile::is_deepseek_model(id))
                .collect();
            let has_saved = !saved.is_empty();
            let choices: Vec<SetupModelChoice> = models
                .into_iter()
                .map(|id| {
                    let enabled = if has_saved {
                        saved.iter().any(|saved_id| *saved_id == id)
                    } else {
                        true
                    };
                    SetupModelChoice { id, enabled }
                })
                .collect();
            let mut choices = choices;
            if !choices.iter().any(|choice| choice.enabled) {
                for choice in &mut choices {
                    choice.enabled = true;
                }
            }
            let count = choices.len();
            state.fetched_models = Some(choices.iter().map(|choice| choice.id.clone()).collect());
            state.setup_models = choices;
            state.setup_model_cursor = 0;
            state.setup_step = 2;
            state.setup_status = Some(format!(
                "Fetched {count} DeepSeek models from {}.",
                setup_url_label(state)
            ));
        }
        Err(error) => {
            state.setup_status = Some(error);
        }
    }
}

/// Leave the first-run flow and enter the main interactive UI. Shared by the
/// "API key saved" confirmation step and the welcome step when a key is already
/// configured, so both paths reset state identically and honor `initial_prompt`.
/// The MCP servers held back until setup was done start then, ahead of the
/// initial prompt, whose conversation takes them over.
fn finish_setup(
    state: &mut AppState,
    action_tx: &mpsc::Sender<UserAction>,
    textarea: &mut TextArea,
    vim_state: &VimState,
    theme: &Theme,
    initial_prompt: Option<String>,
) {
    state.set_status(AppStatus::Idle);
    state.setup_step = 0;
    state.setup_status = None;
    state.setup_models.clear();
    state.setup_model_cursor = 0;
    *textarea = make_textarea(vim_state, theme);
    let _ = action_tx.send(UserAction::SetupFinished);

    if let Some(prompt) = initial_prompt {
        crate::idle_submit_actions::submit_command_line_prompt(state, action_tx, prompt);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyEventKind, KeyModifiers};

    fn press(code: KeyCode) -> (Event, KeyEvent) {
        let key = KeyEvent {
            code,
            modifiers: KeyModifiers::NONE,
            kind: KeyEventKind::Press,
            state: crossterm::event::KeyEventState::NONE,
        };
        (Event::Key(key), key)
    }

    /// Drive one welcome-step key press against a state with no first-run
    /// context. Trust/Untrusted arms fail closed to `Continue`, so this isolates
    /// the navigation and Exit-dispatch logic under test.
    fn dispatch(state: &mut AppState, code: KeyCode) -> SetupFlow {
        let mut config = crate::test_support::test_run_config();
        let shared = Arc::new(Mutex::new(crate::test_support::test_run_config()));
        let (action_tx, _action_rx) = mpsc::unbounded();
        let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
        let vim_state = VimState::new(false);
        let mut textarea = make_textarea(&vim_state, &theme);
        let (event, key) = press(code);
        handle_setup_key(
            &event,
            &key,
            state,
            &mut config,
            &shared,
            &action_tx,
            &mut textarea,
            &vim_state,
            &theme,
            None,
        )
        .expect("handle setup key")
    }

    fn welcome_state() -> AppState {
        let (event_tx, _rx) = mpsc::unbounded();
        let mut state = AppState::new(
            event_tx,
            "0.0.0-test".to_string(),
            "auto".to_string(),
            "/tmp".to_string(),
        );
        state.setup_step = 0;
        state
    }

    #[test]
    fn arrow_navigation_visits_all_three_options_and_clamps() {
        let mut state = welcome_state();
        assert_eq!(state.setup_selection, SETUP_TRUST_SELECTION);

        dispatch(&mut state, KeyCode::Down);
        assert_eq!(state.setup_selection, SETUP_UNTRUSTED_SELECTION);
        dispatch(&mut state, KeyCode::Down);
        assert_eq!(state.setup_selection, SETUP_EXIT_SELECTION);
        // Clamp at the last option instead of wrapping.
        dispatch(&mut state, KeyCode::Down);
        assert_eq!(state.setup_selection, SETUP_EXIT_SELECTION);

        dispatch(&mut state, KeyCode::Up);
        assert_eq!(state.setup_selection, SETUP_UNTRUSTED_SELECTION);
        dispatch(&mut state, KeyCode::Up);
        assert_eq!(state.setup_selection, SETUP_TRUST_SELECTION);
        dispatch(&mut state, KeyCode::Up);
        assert_eq!(state.setup_selection, SETUP_TRUST_SELECTION);
    }

    #[test]
    fn quick_keys_move_selection_to_matching_option() {
        let mut state = welcome_state();
        // With no first-run context to persist against, the two security
        // letters fail closed, but they still land on their own option.
        assert!(matches!(
            dispatch(&mut state, KeyCode::Char('t')),
            SetupFlow::Continue
        ));
        assert_eq!(state.setup_selection, SETUP_TRUST_SELECTION);
        assert!(matches!(
            dispatch(&mut state, KeyCode::Char('U')),
            SetupFlow::Continue
        ));
        assert_eq!(state.setup_selection, SETUP_UNTRUSTED_SELECTION);
        dispatch(&mut state, KeyCode::Char('e'));
        assert_eq!(state.setup_selection, SETUP_EXIT_SELECTION);
    }

    /// The `T` / `U` badges are real accelerators: each commits its option the
    /// way Enter does (persist trust, record the disclosure, advance) instead
    /// of only highlighting the row.
    #[test]
    fn trust_letters_commit_their_choice_like_enter() {
        for (code, level) in [
            (KeyCode::Char('T'), TrustLevel::Trusted),
            (KeyCode::Char('u'), TrustLevel::Untrusted),
        ] {
            let home = tempfile::tempdir().unwrap();
            let workspace = tempfile::tempdir().unwrap();
            let mut config = crate::test_support::test_run_config();
            config.cwd = Some(workspace.path().to_path_buf());
            // Start from the opposite level so the assertion proves the key
            // wrote the value rather than leaving the store untouched.
            let opposite = if level == TrustLevel::Trusted {
                TrustLevel::Untrusted
            } else {
                TrustLevel::Trusted
            };
            folder_trust::set_trust_with_config_dir(workspace.path(), home.path(), opposite)
                .unwrap();
            let mut state = welcome_state();
            state.first_run = Some(
                deepanvil_runtime::onboarding::inspect_first_run_in(&config, home.path()).unwrap(),
            );

            assert!(matches!(dispatch(&mut state, code), SetupFlow::Continue));
            assert_eq!(
                folder_trust::trust_level_with_config_dir(workspace.path(), home.path()),
                Some(level),
                "{code:?} must persist its trust level"
            );
            let first_run = state.first_run.as_ref().unwrap();
            assert!(
                first_run.acknowledged,
                "{code:?} must record the disclosure"
            );
            assert_eq!(first_run.workspace_trusted, level == TrustLevel::Trusted);
            // It also advances the same way Enter does.
            assert_eq!(state.setup_step, 1, "{code:?} must leave the welcome step");
        }
    }

    #[test]
    fn enter_persists_untrusted_selection() {
        let home = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_run_config();
        config.cwd = Some(workspace.path().to_path_buf());
        folder_trust::set_trust_with_config_dir(workspace.path(), home.path(), TrustLevel::Trusted)
            .unwrap();
        let mut state = welcome_state();
        state.first_run = Some(
            deepanvil_runtime::onboarding::inspect_first_run_in(&config, home.path()).unwrap(),
        );
        state.setup_selection = SETUP_UNTRUSTED_SELECTION;
        dispatch(&mut state, KeyCode::Enter);
        assert!(!state.first_run.as_ref().unwrap().workspace_trusted);
        assert_eq!(
            folder_trust::trust_level_with_config_dir(workspace.path(), home.path()),
            Some(TrustLevel::Untrusted),
        );
    }

    #[test]
    fn enter_on_exit_option_requests_exit() {
        let mut state = welcome_state();
        state.setup_selection = SETUP_EXIT_SELECTION;
        assert!(matches!(
            dispatch(&mut state, KeyCode::Enter),
            SetupFlow::Exit(0)
        ));
    }

    #[test]
    fn e_key_requests_exit() {
        let mut state = welcome_state();
        assert!(matches!(
            dispatch(&mut state, KeyCode::Char('E')),
            SetupFlow::Exit(0)
        ));
        assert_eq!(state.setup_selection, SETUP_EXIT_SELECTION);
    }

    #[test]
    fn finish_setup_enters_main_ui_without_confirmation_step() {
        let mut state = welcome_state();
        state.setup_step = 2;
        state.set_status(AppStatus::Setup);
        let (action_tx, action_rx) = mpsc::unbounded();
        let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
        let vim_state = VimState::new(false);
        let mut textarea = make_textarea(&vim_state, &theme);

        finish_setup(
            &mut state,
            &action_tx,
            &mut textarea,
            &vim_state,
            &theme,
            None,
        );

        // Lands directly in the idle main UI; the setup flow is fully reset so
        // the "API key saved" confirmation is never shown for an already
        // configured key.
        assert_eq!(state.status, AppStatus::Idle);
        assert_eq!(state.setup_step, 0);
        // The MCP servers held back for setup start now.
        assert!(matches!(
            action_rx.try_recv(),
            Ok(UserAction::SetupFinished)
        ));
        assert!(action_rx.try_recv().is_err());
    }

    #[test]
    fn exit_from_setup_sends_nothing() {
        let mut state = welcome_state();
        let mut config = crate::test_support::test_run_config();
        let shared = Arc::new(Mutex::new(crate::test_support::test_run_config()));
        let (action_tx, action_rx) = mpsc::unbounded();
        let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
        let vim_state = VimState::new(false);
        let mut textarea = make_textarea(&vim_state, &theme);
        for code in [KeyCode::Char('e'), KeyCode::Esc] {
            let (event, key) = press(code);
            let flow = handle_setup_key(
                &event,
                &key,
                &mut state,
                &mut config,
                &shared,
                &action_tx,
                &mut textarea,
                &vim_state,
                &theme,
                Some("hello".to_string()),
            )
            .expect("handle setup key");

            assert!(matches!(flow, SetupFlow::Exit(0)), "{code:?}");
        }
        // Nothing runs: no MCP server starts, and no prompt is sent.
        assert!(action_rx.try_recv().is_err());
    }

    #[test]
    fn finish_setup_submits_initial_prompt_when_present() {
        let mut state = welcome_state();
        let (action_tx, action_rx) = mpsc::unbounded();
        let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
        let vim_state = VimState::new(false);
        let mut textarea = make_textarea(&vim_state, &theme);

        finish_setup(
            &mut state,
            &action_tx,
            &mut textarea,
            &vim_state,
            &theme,
            Some("hello".to_string()),
        );

        // The MCP servers start first, so that the prompt's conversation
        // takes them over.
        assert!(matches!(
            action_rx.try_recv(),
            Ok(UserAction::SetupFinished)
        ));
        // The prompt starts its turn as a message sent from the composer
        // does: what the user sends before that turn is active waits for it
        // instead of going down the controller's line behind the whole turn.
        assert!(matches!(
            action_rx.try_recv(),
            Ok(UserAction::SubmitWithMentions { prompt, token: Some(_), .. }) if prompt == "hello"
        ));
        assert!(state.holds_submissions());
    }

    /// Reproduces the reported leak: a key typed into the composer while the
    /// welcome step is on screen must not survive into the main UI once setup
    /// finishes, even though `handle_setup_key` never routed that key into the
    /// textarea itself (the leak was about carrying stale textarea content
    /// across the setup -> main-UI transition, not about the key handler).
    #[test]
    fn finishing_setup_starts_with_an_empty_composer() {
        let home = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_run_config();
        config.cwd = Some(workspace.path().to_path_buf());
        folder_trust::set_trust_with_config_dir(workspace.path(), home.path(), TrustLevel::Trusted)
            .unwrap();
        let mut state = welcome_state();
        state.first_run = Some(
            deepanvil_runtime::onboarding::inspect_first_run_in(&config, home.path()).unwrap(),
        );
        state.setup_selection = SETUP_TRUST_SELECTION;
        config.api_key = Some("sk-test".into());

        let shared = Arc::new(Mutex::new(crate::test_support::test_run_config()));
        let (action_tx, _action_rx) = mpsc::unbounded();
        let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
        let vim = VimState::new(false);
        let mut textarea = make_textarea(&vim, &theme);
        textarea.insert_str("t");

        let (event, key) = press(KeyCode::Enter);
        let flow = handle_setup_key(
            &event,
            &key,
            &mut state,
            &mut config,
            &shared,
            &action_tx,
            &mut textarea,
            &vim,
            &theme,
            None,
        )
        .unwrap();

        assert!(matches!(flow, SetupFlow::Continue));
        assert_eq!(state.status, AppStatus::Idle);
        assert!(textarea.is_empty());
    }

    /// Shift+Tab switches between the API key and API URL fields without
    /// changing the key text; Tab brings the key back when returning.
    #[test]
    fn shift_tab_switches_between_key_and_url_fields() {
        let mut state = welcome_state();
        state.setup_step = 1;
        let mut config = crate::test_support::test_run_config();
        let shared = Arc::new(Mutex::new(crate::test_support::test_run_config()));
        let (action_tx, _action_rx) = mpsc::unbounded();
        let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
        let vim = VimState::new(false);
        let mut textarea = crate::composer_textarea::make_setup_textarea(&theme);
        textarea.insert_str("sk-abc");

        let key = KeyEvent::new(KeyCode::BackTab, KeyModifiers::SHIFT);
        let flow = handle_setup_key(
            &Event::Key(key),
            &key,
            &mut state,
            &mut config,
            &shared,
            &action_tx,
            &mut textarea,
            &vim,
            &theme,
            None,
        )
        .unwrap();

        assert!(matches!(flow, SetupFlow::Continue));
        assert_eq!(state.setup_step, 1);
        assert_eq!(state.setup_focus, 1);
        assert_eq!(state.setup_api_key, "sk-abc");
        assert_eq!(textarea.lines(), [""]);

        let key = KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE);
        handle_setup_key(
            &Event::Key(key),
            &key,
            &mut state,
            &mut config,
            &shared,
            &action_tx,
            &mut textarea,
            &vim,
            &theme,
            None,
        )
        .unwrap();
        assert_eq!(state.setup_focus, 0);
        assert_eq!(textarea.lines(), ["sk-abc"]);
    }

    fn press_with(code: KeyCode, modifiers: KeyModifiers) -> (Event, KeyEvent) {
        let key = KeyEvent {
            code,
            modifiers,
            kind: KeyEventKind::Press,
            state: crossterm::event::KeyEventState::NONE,
        };
        (Event::Key(key), key)
    }

    fn serve_models_once(body: &'static str) -> (String, std::thread::JoinHandle<String>) {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind models fixture");
        let base = format!("http://{}", listener.local_addr().expect("fixture address"));
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept models request");
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .expect("read timeout");
            let mut request = [0_u8; 2048];
            let read = stream.read(&mut request).unwrap_or(0);
            let reply = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(reply.as_bytes());
            String::from_utf8_lossy(&request[..read]).into_owned()
        });
        (base, handle)
    }

    #[test]
    fn setup_fetches_provider_models_and_toggles_selection() {
        let (base, server) = serve_models_once(
            r#"{"object":"list","data":[{"id":"deepseek-a"},{"id":"gemini-x"},{"id":"deepseek-b"}]}"#,
        );
        let mut state = welcome_state();
        state.setup_step = 2;
        state.provider = deepanvil_core::config::ProviderKind::OpenAiCompatible;
        state.provider_base_url = Some(format!("{base}/v1"));
        let mut config = crate::test_support::test_run_config();
        config.provider = deepanvil_core::config::ProviderKind::OpenAiCompatible;
        config.base_url = Some(format!("{base}/v1"));
        let shared = Arc::new(Mutex::new(config.clone()));
        let (action_tx, _action_rx) = mpsc::unbounded();
        let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
        let vim = VimState::new(false);
        let mut textarea = crate::composer_textarea::make_setup_textarea(&theme);

        let (event, key) = press_with(KeyCode::Char('r'), KeyModifiers::NONE);
        handle_setup_key(
            &event,
            &key,
            &mut state,
            &mut config,
            &shared,
            &action_tx,
            &mut textarea,
            &vim,
            &theme,
            None,
        )
        .unwrap();
        let request = server.join().expect("models fixture");
        assert!(
            request.starts_with("GET /v1/models HTTP/1.1\r\n"),
            "{request}"
        );
        assert_eq!(
            state
                .setup_models
                .iter()
                .map(|choice| (choice.id.as_str(), choice.enabled))
                .collect::<Vec<_>>(),
            [
                ("deepseek-a", true),
                ("deepseek-b", true)
            ]
        );

        let (event, key) = press_with(KeyCode::Down, KeyModifiers::NONE);
        handle_setup_key(
            &event,
            &key,
            &mut state,
            &mut config,
            &shared,
            &action_tx,
            &mut textarea,
            &vim,
            &theme,
            None,
        )
        .unwrap();
        let (event, key) = press_with(KeyCode::Char(' '), KeyModifiers::NONE);
        handle_setup_key(
            &event,
            &key,
            &mut state,
            &mut config,
            &shared,
            &action_tx,
            &mut textarea,
            &vim,
            &theme,
            None,
        )
        .unwrap();
        assert_eq!(
            state
                .setup_models
                .iter()
                .map(|choice| (choice.id.as_str(), choice.enabled))
                .collect::<Vec<_>>(),
            [
                ("deepseek-a", true),
                ("deepseek-b", false)
            ]
        );
    }

    #[test]
    fn setup_enter_without_models_advances_to_complete_without_writing() {
        let mut state = welcome_state();
        state.setup_step = 2;
        let mut config = crate::test_support::test_run_config();
        let shared = Arc::new(Mutex::new(config.clone()));
        let (action_tx, _action_rx) = mpsc::unbounded();
        let theme = Theme::named(deepanvil_core::config::ThemeName::Dark);
        let vim = VimState::new(false);
        let mut textarea = crate::composer_textarea::make_setup_textarea(&theme);
        let (event, key) = press(KeyCode::Enter);
        let flow = handle_setup_key(
            &event,
            &key,
            &mut state,
            &mut config,
            &shared,
            &action_tx,
            &mut textarea,
            &vim,
            &theme,
            None,
        )
        .unwrap();
        assert!(matches!(flow, SetupFlow::Continue));
        assert_eq!(state.setup_step, 3);
    }

    #[test]
    fn openai_compatible_credentials_require_an_http_api_url() {
        let mut state = welcome_state();
        state.setup_step = 1;
        let mut config = crate::test_support::test_run_config();
        config.provider = deepanvil_core::config::ProviderKind::OpenAiCompatible;
        let shared = Arc::new(Mutex::new(config.clone()));

        state.setup_base_url = String::new();
        let error = save_setup_credentials(&mut state, &mut config, &shared).unwrap_err();
        assert!(error.contains("API URL is required"), "{error}");

        state.setup_base_url = "ftp://example.test".to_string();
        let error = save_setup_credentials(&mut state, &mut config, &shared).unwrap_err();
        assert!(error.contains("http://"), "{error}");
    }
}
