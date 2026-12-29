use std::path::PathBuf;

use deepanvil_core::config::{ProviderConnection, ProviderKind, validate_provider_id};
use deepanvil_core::config::file::{
    delete_provider_api_key_in, persist_provider_connections_in,
};

use super::SurfaceCommand;
use crate::chrome::MetaField;
use crate::command_surface::{
    ChoiceLayout, CommandSurface, ConfirmAction, ConfirmRequest, FormField, FormFieldKind,
    ItemMarker, SurfaceData, SurfaceForm, SurfaceItem, SurfaceKind, SurfaceOutcome, SurfaceView,
    open_surface,
};
use crate::types::AppState;

pub(super) const SHORTCUTS: &[(char, &str)] = &[
    ('a', "add provider"),
    ('r', "fetch models"),
    ('d', "remove provider"),
    (' ', "toggle"),
];
const ADD_ID: &str = "+";
const AUTO_KIND: &str = "auto";
const KINDS: &[&str] = &[
    AUTO_KIND,
    "openai-compatible",
    "deepseek",
    "opencode-console",
    "opencode-console-go",
];

#[derive(Clone, Debug, Default)]
pub(crate) enum ProvidersPhase {
    #[default]
    List,
    Models {
        provider_id: String,
        models: Vec<(String, bool)>,
    },
}

pub(crate) struct ProvidersState {
    config_dir: Option<PathBuf>,
    providers: Vec<ProviderConnection>,
    phase: ProvidersPhase,
    form_error: Option<String>,
}

impl ProvidersState {
    fn models_mode(&self) -> bool {
        matches!(self.phase, ProvidersPhase::Models { .. })
    }

    #[cfg(test)]
    pub(crate) fn provider_count(&self) -> usize {
        self.providers.len()
    }
}

fn meta(text: impl Into<String>, priority: u8) -> MetaField {
    MetaField {
        text: text.into(),
        priority,
    }
}

fn matches(text: &str, query: &str) -> bool {
    query.is_empty() || text.to_lowercase().contains(query)
}

pub(crate) fn open(state: &mut AppState) {
    let providers = state.provider_connections.clone();
    open_surface(
        state,
        SurfaceKind::Providers,
        0,
        "",
        SurfaceData::Providers(ProvidersState {
            config_dir: deepanvil_core::config::file::config_dir(),
            providers,
            phase: ProvidersPhase::List,
            form_error: None,
        }),
    );
    let surface = state.command_surface.as_mut().unwrap();
    surface.notice = Some(
        "Enter opens a provider · Ctrl+R fetches its models · Space enables/disables".into(),
    );
}

fn rows(data: &ProvidersState, surface: &CommandSurface) -> Vec<SurfaceItem> {
    let query = surface.query.to_lowercase();
    match &data.phase {
        ProvidersPhase::List => {
            let mut rows: Vec<SurfaceItem> = data
                .providers
                .iter()
                .filter(|provider| {
                    matches(&provider.id, &query)
                        || matches(&provider.display_name(), &query)
                        || matches(provider.kind.as_str(), &query)
                })
                .map(|provider| {
                    let model_count = provider
                        .enabled_models
                        .iter()
                        .filter(|model| deepanvil_provider::profile::is_deepseek_model(model))
                        .count();
                    let models = if model_count == 1 {
                        "1 model".to_string()
                    } else {
                        format!("{model_count} models")
                    };
                    let key = if provider.key_configured()
                        || provider.kind == ProviderKind::OpenAiCompatible
                    {
                        "key set"
                    } else {
                        "key unset"
                    };
                    let marker = match (provider.enabled, key == "key set") {
                        (false, _) => ItemMarker::Off,
                        (true, true) => ItemMarker::Ok,
                        (true, false) => ItemMarker::Warning,
                    };
                    let endpoint = provider
                        .base_url
                        .clone()
                        .or_else(|| {
                            deepanvil_provider::profile::default_base_url(provider.kind)
                                .map(str::to_string)
                        })
                        .unwrap_or_else(|| "no URL".into());
                    SurfaceItem {
                        id: provider.id.clone(),
                        title: provider.id.clone(),
                        meta: vec![
                            meta(provider.display_name(), 7),
                            meta(if provider.enabled { "enabled" } else { "disabled" }, 6),
                            meta(models, 5),
                            meta(key, 4),
                            meta(endpoint, 3),
                        ],
                        marker: Some(marker),
                        group: None,
                    }
                })
                .collect();
            if matches("add provider", &query) {
                rows.push(SurfaceItem {
                    id: ADD_ID.into(),
                    title: "+ Add provider".into(),
                    meta: vec![meta("connect a new provider", 4)],
                    marker: None,
                    group: None,
                });
            }
            rows
        }
        ProvidersPhase::Models { models, .. } => models
            .iter()
            .filter(|(model, _)| matches(model, &query))
            .map(|(model, enabled)| SurfaceItem {
                id: model.clone(),
                title: model.clone(),
                meta: Vec::new(),
                marker: Some(if *enabled {
                    ItemMarker::Ok
                } else {
                    ItemMarker::Off
                }),
                group: None,
            })
            .collect(),
    }
}

pub(super) fn view(surface: &CommandSurface, data: &ProvidersState) -> SurfaceView {
    let items = if surface.form.is_none() {
        rows(data, surface)
    } else {
        Vec::new()
    };
    let (title, title_note, search_placeholder, hints) = match &data.phase {
        ProvidersPhase::List if surface.form.is_some() => (
            "Add provider".to_string(),
            None,
            String::new(),
            vec![
                "Enter/Tab next field".into(),
                "Enter on API Key saves".into(),
                "Auto detects kind from URL".into(),
                "Esc cancel".into(),
            ],
        ),
        ProvidersPhase::List => (
            "Providers".to_string(),
            Some(format!("{} connected", data.providers.len())),
            "Search providers".into(),
            vec![
                "Enter open/add".into(),
                "Space enable/disable".into(),
                "Ctrl+A add provider".into(),
                "Ctrl+R fetch models".into(),
                "Ctrl+D remove".into(),
            ],
        ),
        ProvidersPhase::Models { provider_id, .. } => (
            format!("Providers · {provider_id}"),
            Some("Select models".to_string()),
            "Search models".into(),
            vec![
                "Type to filter".into(),
                "Space toggle".into(),
                "Enter save".into(),
                "Ctrl+A all/none".into(),
                "Ctrl+R refresh".into(),
                "Esc back".into(),
            ],
        ),
    };
    SurfaceView {
        title,
        title_note,
        form_error: data.form_error.clone(),
        tabs: Vec::new(),
        search_placeholder,
        items,
        empty_text: "No matching providers or models.".into(),
        detail: Vec::new(),
        hints,
    }
}

fn text(label: &str, placeholder: &str, masked: bool) -> FormField {
    FormField {
        label: label.into(),
        kind: FormFieldKind::Text {
            value: String::new(),
            placeholder: placeholder.into(),
            masked,
        },
    }
}

fn choice(label: &str, options: &[&str], selected: usize) -> FormField {
    FormField {
        label: label.into(),
        kind: FormFieldKind::Choice {
            options: options.iter().map(|option| (*option).into()).collect(),
            selected,
            layout: ChoiceLayout::Value,
        },
    }
}

fn form_value<'a>(form: &'a SurfaceForm, label: &str) -> &'a str {
    form.fields
        .iter()
        .find(|field| field.label == label)
        .map_or("", |field| match &field.kind {
            FormFieldKind::Choice {
                options, selected, ..
            } => options.get(*selected).map_or("", String::as_str),
            FormFieldKind::Text { value, .. } => value.as_str(),
            FormFieldKind::Toggle { .. } => "",
        })
}

fn add_form() -> SurfaceForm {
    SurfaceForm {
        title: "Add a provider".into(),
        fields: vec![
            text("Name", "prefix, e.g. opencode", false),
            choice("Kind", KINDS, 0),
            text("API URL", "blank uses preset default; required for auto", false),
            text("API Key", "stored in auth.json; optional for keyless", true),
        ],
        focus: 0,
    }
}

pub(crate) fn parse_kind(value: &str) -> Option<ProviderKind> {
    match value {
        "opencode-console" => Some(ProviderKind::OpenCodeConsole),
        "opencode-console-go" => Some(ProviderKind::OpenCodeConsoleGo),
        "deepseek" => Some(ProviderKind::DeepSeek),
        "openai-compatible" => Some(ProviderKind::OpenAiCompatible),
        _ => None,
    }
}

fn normalize_url(value: &str) -> String {
    value.trim().trim_end_matches('/').to_string()
}

fn save_add(state: &mut AppState, surface: &mut CommandSurface) -> SurfaceOutcome {
    let SurfaceData::Providers(data) = &mut surface.data else {
        return SurfaceOutcome::Stay;
    };
    let Some(form) = &mut surface.form else {
        return SurfaceOutcome::Stay;
    };
    let name = form_value(form, "Name").trim().to_string();
    let kind_value = form_value(form, "Kind").trim().to_string();
    let raw_url = form_value(form, "API URL").trim().to_string();
    let key = form_value(form, "API Key").trim().to_string();
    let fail = |form: &mut SurfaceForm, data: &mut ProvidersState, field: &str, message: String| {
        form.focus = form
            .fields
            .iter()
            .position(|input| input.label == field)
            .unwrap_or(0);
        data.form_error = Some(message);
        SurfaceOutcome::Stay
    };
    if let Err(error) = validate_provider_id(&name) {
        return fail(form, data, "Name", error);
    }
    if data.providers.iter().any(|provider| provider.id == name) {
        return fail(form, data, "Name", format!("provider '{name}' already exists"));
    }
    let auto_kind = kind_value == AUTO_KIND;
    let explicit_kind = if auto_kind {
        None
    } else {
        let Some(kind) = parse_kind(&kind_value) else {
            return fail(form, data, "Kind", "choose a supported provider kind".into());
        };
        Some(kind)
    };
    let url = if raw_url.is_empty() {
        if auto_kind {
            return fail(
                form,
                data,
                "API URL",
                "an API URL is required for auto kind".into(),
            );
        }
        deepanvil_provider::profile::default_base_url(explicit_kind.unwrap())
            .unwrap_or("")
            .to_string()
    } else {
        normalize_url(&raw_url)
    };
    if !url.is_empty() && !(url.starts_with("http://") || url.starts_with("https://")) {
        return fail(form, data, "API URL", "API URL must start with http:// or https://".into());
    }
    let kind = explicit_kind.unwrap_or_else(|| {
        deepanvil_provider::profile::infer_kind_from_url(&url)
    });
    if url.is_empty() && kind == ProviderKind::OpenAiCompatible {
        return fail(form, data, "API URL", "an API URL is required for openai-compatible".into());
    }
    if key.is_empty() && kind != ProviderKind::OpenAiCompatible {
        return fail(form, data, "API Key", "an API key is required for this provider".into());
    }
    let Some(dir) = data.config_dir.clone() else {
        return fail(form, data, "Name", "user config directory is unavailable".into());
    };
    let connection = ProviderConnection {
        id: name.clone(),
        kind,
        base_url: (!url.is_empty()).then_some(url),
        enabled_models: Vec::new(),
        enabled: true,
        api_key: (!key.is_empty()).then_some(key),
    };
    let mut providers = data.providers.clone();
    providers.push(connection);
    if let Err(error) = persist_provider_connections_in(&dir, &providers) {
        return fail(form, data, "Name", error.to_string());
    }
    data.providers = providers;
    data.form_error = None;
    data.phase = ProvidersPhase::List;
    state.provider_connections = data.providers.clone();
    surface.form = None;
    surface.reset_selection();
    surface.selected = state.provider_connections.len().saturating_sub(1);
    let resolved = if auto_kind {
        format!(" as {}", kind.as_str())
    } else {
        String::new()
    };
    surface.notice = Some(format!(
        "Added provider '{name}'{resolved}. Press Ctrl+R to fetch its models."
    ));
    SurfaceOutcome::Stay
}

fn toggle_provider_enabled(
    state: &mut AppState,
    surface: &mut CommandSurface,
    id: &str,
) -> SurfaceOutcome {
    let SurfaceData::Providers(data) = &mut surface.data else {
        return SurfaceOutcome::Stay;
    };
    let Some(index) = data.providers.iter().position(|provider| provider.id == id) else {
        return SurfaceOutcome::Notice("Provider not found.".into());
    };
    let Some(dir) = data.config_dir.clone() else {
        return SurfaceOutcome::Notice("User config directory is unavailable.".into());
    };
    let mut providers = data.providers.clone();
    let enabled = !providers[index].enabled;
    providers[index].enabled = enabled;
    if let Err(error) = persist_provider_connections_in(&dir, &providers) {
        return SurfaceOutcome::Notice(format!(
            "Could not update provider '{id}': {error}"
        ));
    }
    data.providers = providers;
    state.provider_connections = data.providers.clone();
    surface.notice = Some(if enabled {
        format!("Enabled provider '{id}'. Its models are available in /model.")
    } else {
        format!("Disabled provider '{id}'. Its models are hidden from /model.")
    });
    SurfaceOutcome::Stay
}

fn fetch_models(
    connection: &ProviderConnection,
    timeout: std::time::Duration,
) -> Result<Vec<String>, String> {
    let base_url = connection
        .base_url
        .clone()
        .or_else(|| deepanvil_provider::profile::default_base_url(connection.kind).map(str::to_string));
    if connection.kind != ProviderKind::OpenAiCompatible && !connection.key_configured() {
        return Err("no API key is configured".into());
    }
    deepanvil_provider::key_check::fetch_models_for(
        connection.kind,
        base_url.as_deref(),
        connection.api_key.as_deref().unwrap_or(""),
        timeout,
    )
}

fn fetched_model_choices(
    connection: &ProviderConnection,
    fetched: Vec<String>,
) -> Vec<(String, bool)> {
    let fetched = deepanvil_provider::profile::filter_deepseek_models(fetched);
    let existing: Vec<String> = connection
        .enabled_models
        .iter()
        .filter(|model| deepanvil_provider::profile::is_deepseek_model(model))
        .cloned()
        .collect();
    let use_existing = !existing.is_empty();
    fetched
        .into_iter()
        .map(|model| {
            let enabled = if use_existing {
                existing.iter().any(|saved| *saved == model)
            } else {
                true
            };
            (model, enabled)
        })
        .collect()
}

fn enter_models(state: &mut AppState, surface: &mut CommandSurface, id: &str) -> SurfaceOutcome {
    let connection = {
        let SurfaceData::Providers(data) = &surface.data else {
            return SurfaceOutcome::Stay;
        };
        let Some(connection) = data.providers.iter().find(|provider| provider.id == id).cloned()
        else {
            return SurfaceOutcome::Notice("Provider not found.".into());
        };
        connection
    };
    match fetch_models(&connection, std::time::Duration::from_secs(15)) {
        Ok(fetched) => {
            let models = fetched_model_choices(&connection, fetched);
            if models.is_empty() {
                return SurfaceOutcome::Notice(format!(
                    "No DeepSeek models found from {}.",
                    connection.id
                ));
            }
            let count = models.len();
            {
                let SurfaceData::Providers(data) = &mut surface.data else {
                    return SurfaceOutcome::Stay;
                };
                data.phase = ProvidersPhase::Models {
                    provider_id: connection.id.clone(),
                    models,
                };
                data.form_error = None;
            }
            surface.query.clear();
            surface.query_cursor = 0;
            surface.reset_selection();
            surface.notice = Some(format!(
                "Fetched {count} DeepSeek models from {}. Type to filter, Space toggles, Enter saves.",
                connection.id
            ));
            if let SurfaceData::Providers(data) = &surface.data {
                state.provider_connections = data.providers.clone();
            }
            SurfaceOutcome::Stay
        }
        Err(error) => SurfaceOutcome::Notice(format!(
            "Could not fetch models for {}: {error}",
            connection.id
        )),
    }
}

fn save_models(state: &mut AppState, surface: &mut CommandSurface) -> SurfaceOutcome {
    let SurfaceData::Providers(data) = &mut surface.data else {
        return SurfaceOutcome::Stay;
    };
    let ProvidersPhase::Models {
        provider_id,
        models,
    } = &data.phase
    else {
        return SurfaceOutcome::Stay;
    };
    let provider_id = provider_id.clone();
    let selected = models
        .iter()
        .filter(|(model, enabled)| {
            *enabled && deepanvil_provider::profile::is_deepseek_model(model)
        })
        .map(|(model, _)| model.clone())
        .collect::<Vec<_>>();
    if selected.is_empty() {
        return SurfaceOutcome::Notice("Select at least one DeepSeek model.".into());
    }
    let Some(dir) = data.config_dir.clone() else {
        return SurfaceOutcome::Notice("User config directory is unavailable.".into());
    };
    let mut providers = data.providers.clone();
    if let Some(connection) = providers.iter_mut().find(|provider| provider.id == provider_id) {
        connection.enabled_models = selected.clone();
    } else {
        return SurfaceOutcome::Notice("Provider not found.".into());
    }
    if let Err(error) = persist_provider_connections_in(&dir, &providers) {
        return SurfaceOutcome::Notice(error.to_string());
    }
    let selected_provider = data
        .providers
        .iter()
        .position(|provider| provider.id == provider_id)
        .unwrap_or(0);
    data.providers = providers;
    data.phase = ProvidersPhase::List;
    state.provider_connections = data.providers.clone();
    surface.query.clear();
    surface.query_cursor = 0;
    surface.reset_selection();
    surface.selected = selected_provider;
    surface.notice = Some(format!(
        "Saved {} DeepSeek models for {provider_id}.",
        selected.len()
    ));
    SurfaceOutcome::Stay
}

pub(super) fn on_command(
    state: &mut AppState,
    surface: &mut CommandSurface,
    command: SurfaceCommand,
) -> SurfaceOutcome {
    if matches!(command, SurfaceCommand::SubmitForm) {
        return save_add(state, surface);
    }
    let models_mode = matches!(&surface.data, SurfaceData::Providers(data) if data.models_mode());
    if models_mode {
        let item_id = {
            let SurfaceData::Providers(data) = &surface.data else {
                return SurfaceOutcome::Stay;
            };
            rows(data, surface).into_iter().nth(surface.selected).map(|item| item.id)
        };
        let Some(item_id) = item_id else {
            return SurfaceOutcome::Stay;
        };
        let SurfaceData::Providers(data) = &mut surface.data else {
            return SurfaceOutcome::Stay;
        };
        match command {
            SurfaceCommand::Primary => return save_models(state, surface),
            SurfaceCommand::Shortcut(' ') => {
                if let ProvidersPhase::Models { models, .. } = &mut data.phase
                    && let Some((_, enabled)) = models.iter_mut().find(|(model, _)| *model == item_id)
                {
                    *enabled = !*enabled;
                }
                return SurfaceOutcome::Stay;
            }
            SurfaceCommand::Shortcut('a') => {
                if let ProvidersPhase::Models { models, .. } = &mut data.phase {
                    let all_enabled = models.iter().all(|(_, enabled)| *enabled);
                    for (_, enabled) in models {
                        *enabled = !all_enabled;
                    }
                }
                return SurfaceOutcome::Stay;
            }
            SurfaceCommand::Shortcut('r') => {
                let provider_id = match &data.phase {
                    ProvidersPhase::Models { provider_id, .. } => provider_id.clone(),
                    _ => return SurfaceOutcome::Stay,
                };
                return enter_models(state, surface, &provider_id);
            }
            _ => return SurfaceOutcome::Stay,
        }
    }
    let SurfaceData::Providers(data) = &surface.data else {
        return SurfaceOutcome::Stay;
    };
    let Some(item) = rows(data, surface).into_iter().nth(surface.selected) else {
        return SurfaceOutcome::Stay;
    };
    if matches!(command, SurfaceCommand::Shortcut(' ')) {
        if item.id == ADD_ID {
            return SurfaceOutcome::Stay;
        }
        return toggle_provider_enabled(state, surface, &item.id);
    }
    if matches!(command, SurfaceCommand::Shortcut('a'))
        || (matches!(command, SurfaceCommand::Primary) && item.id == ADD_ID)
    {
        let SurfaceData::Providers(data) = &mut surface.data else {
            return SurfaceOutcome::Stay;
        };
        data.form_error = None;
        surface.form = Some(add_form());
        return SurfaceOutcome::Stay;
    }
    if item.id == ADD_ID {
        return SurfaceOutcome::Stay;
    }
    match command {
        SurfaceCommand::Primary | SurfaceCommand::Shortcut('r') => {
            enter_models(state, surface, &item.id)
        }
        SurfaceCommand::Shortcut('d') => {
            if state
                .model_name
                .split_once('/')
                .is_some_and(|(id, _)| id == item.id)
            {
                return SurfaceOutcome::Notice(
                    "Switch to another model in /model before removing this provider.".into(),
                );
            }
            let Some(dir) = data.config_dir.clone() else {
                return SurfaceOutcome::Notice("User config directory is unavailable.".into());
            };
            SurfaceOutcome::Confirm(ConfirmRequest {
                title: "Remove provider?".into(),
                body: vec![
                    format!("{} ({})", item.id, item.meta.first().map_or("", |m| m.text.as_str())),
                    "Its saved API key is removed too.".into(),
                ],
                confirm_label: "Remove".into(),
                action: ConfirmAction::RemoveProvider {
                    dir,
                    id: item.id.clone(),
                },
            })
        }
        _ => SurfaceOutcome::Stay,
    }
}

pub(crate) fn escape(surface: &mut CommandSurface) -> bool {
    let SurfaceData::Providers(data) = &mut surface.data else {
        return false;
    };
    if !data.models_mode() {
        return false;
    }
    data.phase = ProvidersPhase::List;
    data.form_error = None;
    surface.form = None;
    surface.query.clear();
    surface.query_cursor = 0;
    surface.reset_selection();
    true
}

pub(crate) fn remove_confirmed(state: &mut AppState, dir: &std::path::Path, id: &str) {
    let Some(surface) = &mut state.command_surface else {
        return;
    };
    let SurfaceData::Providers(data) = &mut surface.data else {
        return;
    };
    let mut providers = data.providers.clone();
    providers.retain(|provider| provider.id != id);
    let notice = match persist_provider_connections_in(dir, &providers)
        .map_err(|error| error.to_string())
        .and_then(|_| delete_provider_api_key_in(dir, id).map_err(|error| error.to_string()))
    {
        Ok(()) => {
            data.providers = providers;
            state.provider_connections = data.providers.clone();
            data.phase = ProvidersPhase::List;
            surface.form = None;
            surface.reset_selection();
            format!("Removed provider '{id}'.")
        }
        Err(error) => error,
    };
    surface.notice = Some(notice);
}

#[cfg(test)]
pub(crate) fn selected_provider_ids() -> Vec<&'static str> {
    KINDS.to_vec()
}

#[cfg(test)]
pub(crate) fn default_test_provider(kind: ProviderKind) -> ProviderConnection {
    ProviderConnection {
        id: deepanvil_core::config::default_provider_id(kind).to_string(),
        kind,
        base_url: None,
        enabled_models: Vec::new(),
        enabled: true,
        api_key: None,
    }
}

#[cfg(test)]
pub(crate) fn display_lines(data: &ProvidersState, query: &str) -> Vec<String> {
    let surface = CommandSurface {
        kind: SurfaceKind::Providers,
        tab: 0,
        query: query.to_string(),
        query_cursor: 0,
        selected: 0,
        scroll: 0,
        detail_open: false,
        detail_scroll: 0,
        painted_width: 100,
        painted_page: false,
        form: None,
        notice: None,
        data: SurfaceData::Providers(ProvidersState {
            config_dir: data.config_dir.clone(),
            providers: data.providers.clone(),
            phase: data.phase.clone(),
            form_error: None,
        }),
    };
    rows(data, &surface)
        .into_iter()
        .map(|item| format!("{} · {}", item.title, item.meta.first().map_or("", |m| m.text.as_str())))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossbeam_channel as mpsc;

    fn test_state() -> AppState {
        let (tx, _rx) = mpsc::unbounded();
        AppState::new(tx, "test".into(), "auto".into(), "/tmp".into())
    }

    fn test_surface(data: ProvidersState) -> CommandSurface {
        CommandSurface {
            kind: SurfaceKind::Providers,
            tab: 0,
            query: String::new(),
            query_cursor: 0,
            selected: 0,
            scroll: 0,
            detail_open: false,
            detail_scroll: 0,
            painted_width: 100,
            painted_page: false,
            form: None,
            notice: None,
            data: SurfaceData::Providers(data),
        }
    }

    fn provider(id: &str, kind: ProviderKind, models: &[&str]) -> ProviderConnection {
        ProviderConnection {
            id: id.into(),
            kind,
            base_url: None,
            enabled_models: models.iter().map(|model| (*model).to_string()).collect(),
            enabled: true,
            api_key: Some("sk-test".into()),
        }
    }

    #[test]
    fn provider_list_shows_multiple_connected_providers() {
        let data = ProvidersState {
            config_dir: None,
            providers: vec![
                provider("opencode", ProviderKind::OpenCodeConsole, &["deepseek-v4.1-flash"]),
                provider("deepseek", ProviderKind::DeepSeek, &["deepseek-chat"]),
            ],
            phase: ProvidersPhase::List,
            form_error: None,
        };
        let lines = display_lines(&data, "");
        assert_eq!(lines.len(), 3);
        assert!(lines[0].contains("opencode"), "{lines:?}");
        assert!(lines[0].contains("OpenCode Console"), "{lines:?}");
        assert!(lines[1].contains("deepseek"), "{lines:?}");
        assert!(lines[2].contains("Add provider"), "{lines:?}");
        assert_eq!(selected_provider_ids().len(), 5);
        assert_eq!(selected_provider_ids()[0], "auto");
        assert_eq!(
            default_test_provider(ProviderKind::OpenCodeConsole).id,
            "opencode"
        );
        let fresh = provider("hajimi", ProviderKind::OpenAiCompatible, &[]);
        assert_eq!(
            fetched_model_choices(
                &fresh,
                vec![
                    "gemini-carbon".into(),
                    "deepseek-v4-pro".into(),
                    "claude-sonnet".into(),
                    "DeepSeek-V4.1-Flash".into(),
                ],
            ),
            vec![
                ("deepseek-v4-pro".to_string(), true),
                ("DeepSeek-V4.1-Flash".to_string(), true),
            ]
        );
        let saved = provider("hajimi", ProviderKind::OpenAiCompatible, &["gemini-carbon"]);
        assert_eq!(
            fetched_model_choices(
                &saved,
                vec!["deepseek-v4-pro".into(), "gemini-carbon".into()],
            ),
            vec![("deepseek-v4-pro".to_string(), true)]
        );
    }

    #[test]
    fn provider_models_mode_toggles_models_and_escape_returns_to_list() {
        let mut state = test_state();
        let connection = provider("opencode", ProviderKind::OpenCodeConsole, &["a", "b"]);
        state.provider_connections = vec![connection];
        let mut surface = test_surface(ProvidersState {
            config_dir: None,
            providers: state.provider_connections.clone(),
            phase: ProvidersPhase::Models {
                provider_id: "opencode".into(),
                models: vec![("model-a".into(), true), ("model-b".into(), false)],
            },
            form_error: None,
        });
        let outcome = on_command(
            &mut state,
            &mut surface,
            SurfaceCommand::Shortcut(' '),
        );
        assert!(matches!(outcome, SurfaceOutcome::Stay));
        let SurfaceData::Providers(data) = &surface.data else {
            panic!("providers data");
        };
        let ProvidersPhase::Models { models, .. } = &data.phase else {
            panic!("models phase");
        };
        assert_eq!(models[0], ("model-a".into(), false));
        assert!(escape(&mut surface));
        let SurfaceData::Providers(data) = &surface.data else {
            panic!("providers data");
        };
        assert!(matches!(data.phase, ProvidersPhase::List));
    }

    #[test]
    fn provider_space_toggles_enabled_and_persists() {
        let mut state = test_state();
        let dir = tempfile::tempdir().unwrap();
        let connection = provider("hajimi", ProviderKind::OpenAiCompatible, &["m"]);
        state.provider_connections = vec![connection];
        let mut surface = test_surface(ProvidersState {
            config_dir: Some(dir.path().to_path_buf()),
            providers: state.provider_connections.clone(),
            phase: ProvidersPhase::List,
            form_error: None,
        });
        let outcome = on_command(&mut state, &mut surface, SurfaceCommand::Shortcut(' '));
        assert!(matches!(outcome, SurfaceOutcome::Stay));
        assert!(!state.provider_connections[0].enabled);
        let SurfaceData::Providers(data) = &surface.data else {
            panic!("providers data");
        };
        assert!(!data.providers[0].enabled);
        assert!(surface.notice.as_deref().is_some_and(|notice| notice.contains("hidden from /model")));
        let loaded = deepanvil_core::config::file::load_provider_connections_from_dir(dir.path());
        assert!(!loaded[0].enabled);

        let outcome = on_command(&mut state, &mut surface, SurfaceCommand::Shortcut(' '));
        assert!(matches!(outcome, SurfaceOutcome::Stay));
        assert!(state.provider_connections[0].enabled);
        let loaded = deepanvil_core::config::file::load_provider_connections_from_dir(dir.path());
        assert!(loaded[0].enabled);
    }

    #[test]
    fn provider_add_form_enter_advances_through_fields() {
        let mut state = test_state();
        let mut surface = test_surface(ProvidersState {
            config_dir: None,
            providers: Vec::new(),
            phase: ProvidersPhase::List,
            form_error: None,
        });
        surface.form = Some(add_form());
        state.command_surface = Some(surface);
        let (tx, _rx) = mpsc::unbounded();
        for expected in [1, 2, 3] {
            crate::command_surface_actions::handle_command_surface_key(
                &mut state,
                crossterm::event::KeyEvent::new(
                    crossterm::event::KeyCode::Enter,
                    crossterm::event::KeyModifiers::NONE,
                ),
                &tx,
            );
            let form = state
                .command_surface
                .as_ref()
                .and_then(|surface| surface.form.as_ref())
                .expect("form remains open");
            assert_eq!(form.focus, expected);
        }
    }

    #[test]
    fn add_provider_form_auto_selects_kind_from_url() {
        for (name, url, key, expected) in [
            (
                "deepseek",
                "https://api.deepseek.com",
                "sk-test",
                ProviderKind::DeepSeek,
            ),
            (
                "opencode-go",
                "https://opencode.ai/inference/go",
                "oc_sk-test",
                ProviderKind::OpenCodeConsoleGo,
            ),
            (
                "hajimi",
                "https://api.gemai.cc/v1",
                "sk-test",
                ProviderKind::OpenAiCompatible,
            ),
        ] {
            let mut state = test_state();
            let dir = tempfile::tempdir().unwrap();
            let mut surface = test_surface(ProvidersState {
                config_dir: Some(dir.path().to_path_buf()),
                providers: Vec::new(),
                phase: ProvidersPhase::List,
                form_error: None,
            });
            let mut form = add_form();
            for field in &mut form.fields {
                match &mut field.kind {
                    FormFieldKind::Text { value, .. } if field.label == "Name" => {
                        *value = name.into();
                    }
                    FormFieldKind::Text { value, .. } if field.label == "API URL" => {
                        *value = url.into();
                    }
                    FormFieldKind::Text { value, .. } if field.label == "API Key" => {
                        *value = key.into();
                    }
                    _ => {}
                }
            }
            surface.form = Some(form);
            let outcome = on_command(&mut state, &mut surface, SurfaceCommand::SubmitForm);
            assert!(matches!(outcome, SurfaceOutcome::Stay));
            assert_eq!(state.provider_connections.len(), 1, "{name}: {:?}", surface.notice);
            assert_eq!(state.provider_connections[0].kind, expected, "{name}");
            assert!(
                surface.notice.as_deref().is_some_and(|notice| notice.contains(expected.as_str())),
                "{name}: {:?}",
                surface.notice
            );
        }
    }

    #[test]
    fn add_provider_form_saves_connection_and_key() {
        let mut state = test_state();
        let dir = tempfile::tempdir().unwrap();
        let mut surface = test_surface(ProvidersState {
            config_dir: Some(dir.path().to_path_buf()),
            providers: Vec::new(),
            phase: ProvidersPhase::List,
            form_error: None,
        });
        let mut form = add_form();
        for field in &mut form.fields {
            match &mut field.kind {
                FormFieldKind::Text { value, .. } if field.label == "Name" => {
                    *value = "opencode".into();
                }
                FormFieldKind::Text { value, .. } if field.label == "API URL" => {
                    *value = "https://opencode.ai/inference/".into();
                }
                FormFieldKind::Text { value, .. } if field.label == "API Key" => {
                    *value = "oc_sk_test_secret".into();
                }
                _ => {}
            }
        }
        surface.form = Some(form);
        let outcome = on_command(
            &mut state,
            &mut surface,
            SurfaceCommand::SubmitForm,
        );
        assert!(matches!(outcome, SurfaceOutcome::Stay));
        assert!(surface.form.is_none(), "{:?}", surface.notice);
        assert_eq!(state.provider_connections.len(), 1);
        let saved = &state.provider_connections[0];
        assert_eq!(saved.id, "opencode");
        assert_eq!(saved.kind, ProviderKind::OpenCodeConsole);
        assert_eq!(saved.base_url.as_deref(), Some("https://opencode.ai/inference"));
        assert_eq!(saved.api_key.as_deref(), Some("oc_sk_test_secret"));
        let loaded = deepanvil_core::config::file::load_provider_connections_from_dir(dir.path());
        assert_eq!(loaded, state.provider_connections);
        assert!(matches!(surface.notice.as_deref(), Some(message) if message.contains("Added provider")));
    }
}
