use chrono::{DateTime, FixedOffset, Local, Timelike, Utc};
use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::config::ReasoningEffort;
use deepanvil_runtime::pricing::rates::is_peak;

use super::SurfaceCommand;
use crate::command_surface::{
    ChoiceLayout, CommandSurface, FormField, FormFieldKind, SurfaceData, SurfaceForm, SurfaceItem,
    SurfaceKind, SurfaceOutcome, SurfaceView, open_surface,
};
use crate::full_access_confirmation_actions::{
    SettingsReceipt, next_settings_reply_id, send_settings_change,
};
use crate::types::AppState;

pub(super) const SHORTCUTS: &[(char, &str)] = &[];
const EFFORTS: [ReasoningEffort; 3] = [
    ReasoningEffort::Low,
    ReasoningEffort::High,
    ReasoningEffort::Max,
];
const MODES: [ApprovalMode; 4] = [
    ApprovalMode::Suggest,
    ApprovalMode::AutoEdit,
    ApprovalMode::FullAuto,
    ApprovalMode::Plan,
];

#[derive(Default)]
pub(crate) struct ModelModeState {
    pending: Option<u64>,
    provider_names: std::collections::HashMap<String, String>,
    #[cfg(test)]
    pub(crate) clock: Option<DateTime<Utc>>,
}

fn provider_fallback_models(
    provider: deepanvil_core::config::ProviderKind,
    current: &str,
) -> Vec<String> {
    use deepanvil_core::config::ProviderKind;
    match provider {
        ProviderKind::DeepSeek | ProviderKind::DeepSeekFixture | ProviderKind::Mock => vec![
            deepanvil_core::model::FLASH_MODEL.to_string(),
            deepanvil_core::model::PRO_MODEL.to_string(),
        ],
        ProviderKind::OpenCodeConsole | ProviderKind::OpenCodeConsoleGo => {
            vec![deepanvil_provider::profile::OPENCODE_CONSOLE_DEFAULT_MODEL.to_string()]
        }
        ProviderKind::OpenAiCompatible => {
            if current == deepanvil_core::model::AUTO_MODEL || current == "mock" {
                Vec::new()
            } else {
                vec![current.to_string()]
            }
        }
    }
}

fn fetch_connection_models(
    connection: &deepanvil_core::config::ProviderConnection,
) -> Result<Vec<String>, String> {
    use deepanvil_core::config::ProviderKind;
    let base_url = connection
        .base_url
        .clone()
        .or_else(|| deepanvil_provider::profile::default_base_url(connection.kind).map(str::to_string));
    if connection.kind != ProviderKind::OpenAiCompatible && !connection.key_configured() {
        return Err("no API key is configured".to_string());
    }
    deepanvil_provider::key_check::fetch_models_for(
        connection.kind,
        base_url.as_deref(),
        connection.api_key.as_deref().unwrap_or(""),
        std::time::Duration::from_secs(10),
    )
    .map(deepanvil_provider::profile::filter_deepseek_models)
}

fn model_choices(state: &mut AppState, notice: &mut Option<String>) -> Vec<String> {
    let mut options = vec![deepanvil_core::model::AUTO_MODEL.to_string()];
    if !state.provider_connections.is_empty() {
        let mut changed = false;
        let mut fetched_models: Vec<String> = Vec::new();
        let count = state.provider_connections.len();
        for index in 0..count {
            if !state.provider_connections[index].enabled {
                continue;
            }
            let mut connection = state.provider_connections[index].clone();
            let had_saved_models = !connection.enabled_models.is_empty();
            let saved_models = deepanvil_provider::profile::filter_deepseek_models(
                connection.enabled_models.clone(),
            );
            if saved_models.len() != connection.enabled_models.len() {
                connection.enabled_models = saved_models.clone();
                state.provider_connections[index] = connection.clone();
                changed = true;
            }
            let models = if !had_saved_models {
                match fetch_connection_models(&connection) {
                    Ok(models) => {
                        connection.enabled_models = models.clone();
                        state.provider_connections[index] = connection.clone();
                        changed = true;
                        models
                    }
                    Err(error) => {
                        if connection.kind != deepanvil_core::config::ProviderKind::Mock {
                            let message = format!(
                                "Could not fetch models for {}: {error}",
                                connection.id
                            );
                            *notice = Some(match notice.take() {
                                Some(mut prior) => {
                                    prior.push_str(" · ");
                                    prior.push_str(&message);
                                    prior
                                }
                                None => message,
                            });
                        }
                        deepanvil_provider::profile::filter_deepseek_models(
                            provider_fallback_models(connection.kind, &state.model_name),
                        )
                    }
                }
            } else {
                saved_models
            };
            fetched_models.extend(models);
            for model in fetched_models.drain(..) {
                let option = format!("{}/{}", connection.id, model);
                if !options.contains(&option) {
                    options.push(option);
                }
            }
        }
        if changed {
            let _ = deepanvil_core::config::file::persist_provider_connections(
                &state.provider_connections,
            );
        }
        let current_hidden = state.model_name.split_once('/').is_some_and(|(id, _)| {
            state
                .provider_connections
                .iter()
                .any(|provider| provider.id == id && !provider.enabled)
        });
        let current_not_deepseek = state.model_name != deepanvil_core::model::AUTO_MODEL
            && !deepanvil_provider::profile::is_deepseek_model(&state.model_name);
        if !options.contains(&state.model_name) && !current_hidden && !current_not_deepseek {
            options.push(state.model_name.clone());
        }
        return options;
    }
    // Legacy/test fallback when no provider connection list is present.
    let mut models = if let Some(enabled) =
        state.enabled_models.clone().filter(|models| !models.is_empty())
    {
        enabled
    } else if let Some(cached) = state.fetched_models.clone().filter(|models| !models.is_empty()) {
        cached
    } else {
        let provider = state.provider;
        let base_url = state
            .provider_base_url
            .clone()
            .or_else(|| deepanvil_provider::profile::default_base_url(provider).map(str::to_string));
        let key = state.provider_api_key.clone().unwrap_or_default();
        if matches!(
            provider,
            deepanvil_core::config::ProviderKind::DeepSeek
                | deepanvil_core::config::ProviderKind::OpenCodeConsole
                | deepanvil_core::config::ProviderKind::OpenCodeConsoleGo
                | deepanvil_core::config::ProviderKind::OpenAiCompatible
        ) {
            match deepanvil_provider::key_check::fetch_models_for(
                provider,
                base_url.as_deref(),
                &key,
                std::time::Duration::from_secs(10),
            ) {
                Ok(fetched) => {
                    let fetched =
                        deepanvil_provider::profile::filter_deepseek_models(fetched);
                    state.fetched_models = Some(fetched.clone());
                    fetched
                }
                Err(error) => {
                    *notice = Some(format!(
                        "Could not fetch models from the provider: {error}. Showing fallback models."
                    ));
                    deepanvil_provider::profile::filter_deepseek_models(
                        provider_fallback_models(provider, &state.model_name),
                    )
                }
            }
        } else {
            deepanvil_provider::profile::filter_deepseek_models(provider_fallback_models(
                provider,
                &state.model_name,
            ))
        }
    };
    for model in models.drain(..) {
        if model != deepanvil_core::model::AUTO_MODEL
            && deepanvil_provider::profile::is_deepseek_model(&model)
            && !options.contains(&model)
        {
            options.push(model);
        }
    }
    let current_not_deepseek = state.model_name != deepanvil_core::model::AUTO_MODEL
        && !deepanvil_provider::profile::is_deepseek_model(&state.model_name);
    if !options.contains(&state.model_name) && !current_not_deepseek {
        options.push(state.model_name.clone());
    }
    options
}

pub(crate) fn open(state: &mut AppState, focus: usize) {
    let mut notice = None;
    let models = model_choices(state, &mut notice);
    open_surface(
        state,
        SurfaceKind::ModelMode,
        0,
        "",
        SurfaceData::ModelMode(ModelModeState::default()),
    );
    let provider_names = state
        .provider_connections
        .iter()
        .map(|provider| (provider.id.clone(), provider.display_name()))
        .collect();
    let surface = state.command_surface.as_mut().unwrap();
    surface.notice = notice;
    if let SurfaceData::ModelMode(data) = &mut surface.data {
        data.provider_names = provider_names;
    }
    surface.form = Some(SurfaceForm {
        title: "".into(),
        fields: vec![
            choice("Model", models, &state.model_name, false),
            choice(
                "effort",
                EFFORTS
                    .iter()
                    .map(|effort| effort.as_str().into())
                    .collect(),
                state.reasoning_effort.as_str(),
                true,
            ),
            choice(
                "mode",
                MODES.iter().map(|mode| mode.as_str().into()).collect(),
                state.approval_mode.as_str(),
                true,
            ),
        ],
        focus,
    });
}

fn choice(label: &str, options: Vec<String>, current: &str, inline: bool) -> FormField {
    let selected = options
        .iter()
        .position(|option| option == current)
        .unwrap_or_default();
    FormField {
        label: label.into(),
        kind: FormFieldKind::Choice {
            options,
            selected,
            layout: if inline {
                ChoiceLayout::Inline
            } else {
                ChoiceLayout::Items
            },
        },
    }
}

pub(crate) fn next_pricing_boundary(now: DateTime<Utc>) -> DateTime<Utc> {
    let peak = is_peak(now);
    let next_hour = now
        .with_minute(0)
        .unwrap()
        .with_second(0)
        .unwrap()
        .with_nanosecond(0)
        .unwrap()
        + chrono::TimeDelta::hours(1);
    std::iter::successors(Some(next_hour), |hour| {
        hour.checked_add_signed(chrono::TimeDelta::hours(1))
    })
    .find(|hour| is_peak(*hour) != peak)
    .expect("pricing changes on a working day")
}

pub(crate) fn peak_label(now: DateTime<Utc>, local: Option<FixedOffset>) -> String {
    let boundary = next_pricing_boundary(now);
    fn boundary_time<Tz: chrono::TimeZone>(now: DateTime<Tz>, boundary: DateTime<Tz>) -> String
    where
        Tz::Offset: std::fmt::Display,
    {
        let format = if now.date_naive() == boundary.date_naive() {
            "%H:%M"
        } else {
            "%a %H:%M"
        };
        boundary.format(format).to_string()
    }
    let time = local.map_or_else(
        || boundary_time(now.with_timezone(&Local), boundary.with_timezone(&Local)),
        |offset| boundary_time(now.with_timezone(&offset), boundary.with_timezone(&offset)),
    );
    let label = if is_peak(now) {
        "Peak · prices are doubled"
    } else {
        "Off-peak · half price"
    };
    format!("{label} until {time}")
}

pub(super) fn view(surface: &CommandSurface, data: &ModelModeState) -> SurfaceView {
    let models = surface
        .form
        .as_ref()
        .and_then(|form| form.fields.first())
        .and_then(|field| match &field.kind {
            FormFieldKind::Choice { options, .. } => Some(options.as_slice()),
            _ => None,
        })
        .unwrap_or_default();
    let items = models
        .iter()
        .map(|model| {
            let meta = model
                .split_once('/')
                .and_then(|(id, _)| data.provider_names.get(id).cloned())
                .map(|name| {
                    vec![crate::chrome::MetaField {
                        text: name,
                        priority: 1,
                    }]
                })
                .unwrap_or_default();
            SurfaceItem {
                id: model.clone(),
                title: model.clone(),
                meta,
                marker: None,
                group: None,
            }
        })
        .collect();
    let focus = surface.form.as_ref().map_or(0, |form| form.focus);
    let arrow_hint = match focus {
        0 => "↑↓←→ to choose model",
        1 => "←→ to change effort",
        2 => "←→ to change mode",
        _ => "↑↓←→ to choose",
    };
    SurfaceView {
        title: SurfaceKind::ModelMode.title().into(),
        title_note: None,
        form_error: None,
        tabs: vec![],
        search_placeholder: String::new(),
        items,
        empty_text: String::new(),
        detail: vec![],
        hints: vec![
            arrow_hint.into(),
            "Tab to move between fields".into(),
            "Enter to apply".into(),
        ],
    }
}

pub(super) fn on_command(
    state: &mut AppState,
    surface: &mut CommandSurface,
    command: SurfaceCommand,
) -> SurfaceOutcome {
    if !matches!(command, SurfaceCommand::SubmitForm) {
        return SurfaceOutcome::Stay;
    }
    let SurfaceData::ModelMode(data) = &mut surface.data else {
        return SurfaceOutcome::Stay;
    };
    if data.pending.is_some() {
        return SurfaceOutcome::Stay;
    }
    let Some(form) = &surface.form else {
        return SurfaceOutcome::Stay;
    };
    let [model, effort, mode] = form.fields.as_slice() else {
        return SurfaceOutcome::Stay;
    };
    let FormFieldKind::Choice {
        options, selected, ..
    } = &model.kind
    else {
        return SurfaceOutcome::Stay;
    };
    let model = options[*selected].clone();
    state.apply_provider_for_model(&model);
    let FormFieldKind::Choice {
        selected: effort, ..
    } = effort.kind
    else {
        return SurfaceOutcome::Stay;
    };
    let FormFieldKind::Choice { selected: mode, .. } = mode.kind else {
        return SurfaceOutcome::Stay;
    };
    let effort = EFFORTS[effort];
    let mode = MODES[mode];
    let changed_model = (model != state.model_name).then(|| model.clone());
    let changed_effort = (effort != state.reasoning_effort).then_some(effort);
    let changed_mode = (mode != state.approval_mode).then_some(mode);
    if changed_model.is_none() && changed_effort.is_none() && changed_mode.is_none() {
        return SurfaceOutcome::Close;
    }
    let id = next_settings_reply_id();
    state.settings_receipts.insert(
        id,
        SettingsReceipt::Form {
            model,
            effort,
            mode,
        },
    );
    data.pending = Some(id);
    surface.notice = None;
    let sent = send_settings_change(
        state,
        &state.event_tx.clone(),
        changed_model,
        changed_effort,
        changed_mode,
        Some(id),
    );
    if sent {
        SurfaceOutcome::Stay
    } else {
        SurfaceOutcome::Close
    }
}

pub(crate) fn settle_form(state: &mut AppState, id: u64, error: Option<&str>) -> bool {
    if let Some(surface) = &mut state.command_surface
        && let SurfaceData::ModelMode(data) = &mut surface.data
        && data.pending == Some(id)
    {
        data.pending = None;
        surface.notice = error.map(str::to_owned);
        true
    } else {
        false
    }
}
