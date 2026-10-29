//! Hosted session start, replacement, Goal recovery, preflight, and reaping ownership.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crossbeam_channel as mpsc;
use deepanvil_core::config::{HistoryMode, RunConfig};
use deepanvil_runtime::history;
use deepanvil_runtime::runtime_host::{
    HostedOperationKind, RuntimeHostHandle, RuntimeThreadHandle, RuntimeThreadStartRequest,
    ScheduleControl,
};
use deepanvil_runtime::surface::RuntimeSurfaceHostHandle;

use crate::attachment_routing::{AttachmentRouting, rotate_attached_event_sender};
use crate::background_tasks::notify_recovered_background_approvals_for_tui;
use crate::bridge;
use crate::exit_policy::{leaving_alarm_pause_notice, pending_alarm_count};
use crate::hosted_goal::{goal_continuation_prompt, send_goal_history_error};
use crate::hosted_runtime::emit_hosted_operation_error;
use crate::hosted_session::{announce_runtime_ready, emit_typed_history_snapshot};
use crate::operation_controller::TuiSurfaceTaskControl;
use crate::prestart_mcp::offer_prestarted_mcp;
use crate::protocol::SessionAttachmentId;
use crate::protocol::TuiEvent;
use crate::surface_actions::{TuiHostActions, TuiSurfaceActions};
use crate::surface_projection::{SessionProjectionPresentation, SurfaceProjectionState};

fn report_workspace_folder(config: &Mutex<RunConfig>, event_tx: &mpsc::Sender<TuiEvent>) {
    let path = crate::workspace_config::syntax_workspace_root(&config.lock().unwrap());
    let _ = event_tx.send(TuiEvent::WorkspaceFolder { path });
}

fn missing_conversation_folder(path: &Path) -> String {
    format!(
        "This conversation's folder no longer exists: {}",
        crate::display_text::path_for_display(path)
    )
}

fn config_for_saved_folder(
    config: &RunConfig,
    cwd: &str,
    control: &TuiSurfaceTaskControl,
) -> Result<RunConfig, String> {
    let folder = Path::new(cwd);
    let launch_project = control.launch_project();
    let launch_folder = control.launch_folder();
    let saved_folder = match folder.canonicalize() {
        Ok(path) => (crate::worktrees::project_folder_of(&path) == launch_project).then_some(path),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            let candidate_project = crate::worktrees::project_folder_of(folder);
            let candidate_project = candidate_project
                .canonicalize()
                .unwrap_or(candidate_project);
            if candidate_project == launch_project {
                return Err(missing_conversation_folder(folder));
            }
            None
        }
        Err(error) => {
            return Err(format!(
                "Could not open this conversation's folder: {} ({error})",
                crate::display_text::path_for_display(folder)
            ));
        }
    };
    let target = saved_folder.as_deref().unwrap_or(launch_folder);
    let caller = crate::workspace_config::syntax_workspace_root(config);
    if caller.canonicalize().ok().as_deref() == Some(target) {
        return Ok(config.clone());
    }
    if saved_folder.is_none() {
        return Ok(deepanvil_runtime::config_for_folder(config, launch_folder)
            .unwrap_or_else(|_| config.clone()));
    }
    deepanvil_runtime::config_for_folder(config, folder).map_err(|error| match error.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory => {
            missing_conversation_folder(folder)
        }
        _ => format!(
            "Could not open this conversation's folder: {} ({error})",
            crate::display_text::path_for_display(folder)
        ),
    })
}

fn saved_session_title(mode: &HistoryMode, saved_title: &str, caller_title: &str) -> String {
    match mode {
        HistoryMode::Resume(_) | HistoryMode::ResumeAt { .. } => saved_title.to_string(),
        HistoryMode::Fork(_) | HistoryMode::Record | HistoryMode::Disabled => {
            caller_title.to_string()
        }
    }
}

pub(crate) fn config_for_attachment(
    config: &Mutex<RunConfig>,
    control: &TuiSurfaceTaskControl,
) -> RunConfig {
    let mut next = config.lock().unwrap().clone();
    if let Some(dir) = control.user_config_dir() {
        let mut last_valid = control.last_valid_mcp.lock().unwrap();
        if let Ok(saved) = deepanvil_core::config::user_edit::list_user_mcp_servers_in(dir)
            && saved.invalid.is_empty()
        {
            next.mcp_servers = saved.servers;
            *last_valid = Some(crate::protocol::McpAttachmentConfigs(
                next.mcp_servers.clone(),
            ));
        } else if let Some(saved) = last_valid.as_ref() {
            next.mcp_servers.clone_from(&saved.0);
        }
    }
    next
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn ensure_hosted_thread(
    thread: &mut Option<RuntimeThreadHandle>,
    host: &RuntimeHostHandle,
    config: &Arc<Mutex<RunConfig>>,
    _preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    title: &str,
    event_tx: &mpsc::Sender<TuiEvent>,
    control: &TuiSurfaceTaskControl,
) -> Result<(), String> {
    if thread.is_none() {
        let mut next_config = config_for_attachment(config, control);
        #[cfg(test)]
        let preloaded = _preloaded.lock().unwrap().clone();
        #[cfg(not(test))]
        let preloaded = None;
        let (title, preloaded) = match &next_config.history_mode {
            HistoryMode::Resume(selector)
            | HistoryMode::ResumeAt { selector, .. }
            | HistoryMode::Fork(selector) => {
                let transcript =
                    match preloaded {
                        Some(transcript) => transcript,
                        None => RuntimeSurfaceHostHandle::load_saved_session(selector).map_err(
                            |error| format!("failed to initialize conversation history: {error}"),
                        )?,
                    };
                next_config = config_for_saved_folder(&next_config, &transcript.meta.cwd, control)?;
                (
                    saved_session_title(&next_config.history_mode, &transcript.meta.title, title),
                    Some(transcript),
                )
            }
            _ => (title.to_owned(), preloaded),
        };
        let mut request = RuntimeThreadStartRequest::new(next_config.clone(), title);
        if let Some(transcript) = preloaded {
            request = request.with_preloaded(transcript);
        }
        let request = offer_prestarted_mcp(request, control, &next_config.mcp_servers);
        let started = host
            .start_thread_with_request(request)
            .map_err(|error| format!("failed to initialize conversation history: {error}"))?;
        // Read the runtime without holding the config or installation locks.
        // Legacy unrecorded threads do not expose a typed settings snapshot.
        if started.session_id().is_some() {
            let snapshot = match TuiSurfaceActions::new(started.typed_surface()).read_snapshot() {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    reap_hosted_thread(started);
                    return Err(format!("failed to read initial runtime settings: {error}"));
                }
            };
            if let Err(error) = deepanvil_runtime::runtime_host::hydrate_run_config_from_surface_settings(
                &mut next_config,
                &snapshot.settings.effective,
            ) {
                reap_hosted_thread(started);
                return Err(format!(
                    "failed to apply initial runtime settings: {error:?}"
                ));
            }
        }
        next_config.startup_approval_mode = None;
        notify_recovered_background_approvals_for_tui(
            &TuiSurfaceActions::new(started.typed_surface()),
            event_tx,
        );
        // It has the MCP servers that started with the TUI, lent, until it
        // is announced as the conversation's (`announce_runtime_ready`).
        control.with_hosted_session_install(&started.clone(), || {
            *config.lock().unwrap() = next_config;
            #[cfg(test)]
            {
                *_preloaded.lock().unwrap() = None;
            }
            *thread = Some(started);
        });
        report_workspace_folder(config, event_tx);
    }
    Ok(())
}

/// What `/new` names a conversation until its first prompt names it.
pub(crate) const NEW_CONVERSATION_TITLE: &str = "New conversation";

pub(crate) fn start_new_hosted_session(
    thread: &mut Option<RuntimeThreadHandle>,
    host: &RuntimeHostHandle,
    config: &Arc<Mutex<RunConfig>>,
    preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
    control: &TuiSurfaceTaskControl,
) -> Result<(SurfaceProjectionState, usize), String> {
    ensure_current_session_switchable(thread.as_ref())?;
    let next_config = config_for_attachment(config, control);
    start_new_hosted_session_with_config(
        thread,
        host,
        config,
        next_config,
        preloaded,
        pending_workflow_notifications,
        control,
    )
}

pub(crate) fn start_new_hosted_session_in(
    thread: &mut Option<RuntimeThreadHandle>,
    host: &RuntimeHostHandle,
    config: &Arc<Mutex<RunConfig>>,
    preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
    control: &TuiSurfaceTaskControl,
    cwd: &Path,
) -> Result<(SurfaceProjectionState, usize), String> {
    ensure_current_session_switchable(thread.as_ref())?;
    let next_config = deepanvil_runtime::config_for_folder(&config_for_attachment(config, control), cwd)
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory => {
                missing_conversation_folder(cwd)
            }
            _ => format!(
                "Could not open this conversation's folder: {} ({error})",
                crate::display_text::path_for_display(cwd)
            ),
        })?;
    start_new_hosted_session_with_config(
        thread,
        host,
        config,
        next_config,
        preloaded,
        pending_workflow_notifications,
        control,
    )
}

fn start_new_hosted_session_with_config(
    thread: &mut Option<RuntimeThreadHandle>,
    host: &RuntimeHostHandle,
    config: &Arc<Mutex<RunConfig>>,
    mut next_config: RunConfig,
    preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
    control: &TuiSurfaceTaskControl,
) -> Result<(SurfaceProjectionState, usize), String> {
    next_config.history_mode = HistoryMode::Record;
    next_config.prompt.clear();
    next_config.show_session_picker = false;
    let request = offer_prestarted_mcp(
        RuntimeThreadStartRequest::new(next_config.clone(), NEW_CONVERSATION_TITLE),
        control,
        &next_config.mcp_servers,
    );
    let started = host
        .start_thread_with_request(request)
        .map_err(|error| format!("failed to start a new conversation: {error}"))?;
    let (started, projection) = preflight_started_session(started, "start a new conversation")?;

    let stopped_runs = install_hosted_session(
        thread,
        started,
        next_config,
        config,
        preloaded,
        pending_workflow_notifications,
        control,
    )?;
    Ok((projection, stopped_runs))
}

fn ensure_current_session_switchable(current: Option<&RuntimeThreadHandle>) -> Result<(), String> {
    let Some(current) = current else {
        return Ok(());
    };
    let snapshot = TuiSurfaceActions::new(current.typed_surface())
        .read_snapshot()
        .map_err(|error| format!("failed to inspect the current conversation: {error}"))?;
    let has_non_terminal_task = snapshot.tasks.iter().any(|task| {
        !matches!(
            task.status,
            deepanvil_runtime::surface::SurfaceTaskStatus::Stopped
                | deepanvil_runtime::surface::SurfaceTaskStatus::Completed
                | deepanvil_runtime::surface::SurfaceTaskStatus::Failed
                | deepanvil_runtime::surface::SurfaceTaskStatus::Blocked
                | deepanvil_runtime::surface::SurfaceTaskStatus::Cancelled
        )
    });
    let has_non_terminal_workflow = snapshot.workflows.iter().any(|workflow| {
        !matches!(
            workflow.status,
            deepanvil_runtime::surface::SurfaceWorkflowStatus::Stopped
                | deepanvil_runtime::surface::SurfaceWorkflowStatus::Completed
                | deepanvil_runtime::surface::SurfaceWorkflowStatus::Failed
                | deepanvil_runtime::surface::SurfaceWorkflowStatus::Cancelled
        )
    });
    let has_active_goal = snapshot
        .goal
        .as_ref()
        .is_some_and(|goal| matches!(goal.state, deepanvil_runtime::surface::SurfaceGoalState::Active));
    if snapshot.foreground_operation.is_some()
        || !snapshot.queued_operations.is_empty()
        || !snapshot.background_operations.is_empty()
        || has_non_terminal_task
        || has_non_terminal_workflow
        || has_active_goal
    {
        return Err("current conversation has active work".to_string());
    }
    Ok(())
}

pub(crate) fn reap_hosted_thread(thread: RuntimeThreadHandle) {
    let fallback = thread.clone();
    let result = std::thread::Builder::new()
        .name("deepanvil-tui-session-reaper".to_string())
        .spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut delay = Duration::from_millis(10);
            loop {
                if thread.shutdown().is_ok() {
                    return;
                }
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    eprintln!(
                        "deepanvil: runtime session reaper exhausted its 5-second shutdown budget"
                    );
                    return;
                }
                std::thread::sleep(delay.min(remaining));
                delay = delay.saturating_mul(2).min(Duration::from_millis(250));
            }
        });
    if result.is_err() {
        eprintln!("deepanvil: failed to start runtime session reaper; shutting down inline");
        let _ = fallback.shutdown();
    }
}

pub(crate) fn preflight_started_session(
    started: RuntimeThreadHandle,
    operation: &str,
) -> Result<(RuntimeThreadHandle, SurfaceProjectionState), String> {
    let projection = TuiSurfaceActions::new(started.typed_surface())
        .read_snapshot()
        .map(|snapshot| {
            SurfaceProjectionState::from_surface_snapshot(&snapshot)
                .with_local_mcp_configs(&started.mcp_registry())
        })
        .map_err(|error| format!("failed to project conversation before {operation}: {error}"));
    match projection {
        Ok(projection) if projection.session_id.as_deref() == started.session_id() => {
            Ok((started, projection))
        }
        Ok(_) => {
            reap_hosted_thread(started);
            Err(format!(
                "failed to project conversation before {operation}: snapshot identity did not match the runtime handle"
            ))
        }
        Err(error) => {
            reap_hosted_thread(started);
            Err(error)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn install_hosted_session(
    thread: &mut Option<RuntimeThreadHandle>,
    started: RuntimeThreadHandle,
    mut next_config: RunConfig,
    config: &Arc<Mutex<RunConfig>>,
    preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
    control: &TuiSurfaceTaskControl,
) -> Result<usize, String> {
    let snapshot = match TuiSurfaceActions::new(started.typed_surface()).read_snapshot() {
        Ok(snapshot) => snapshot,
        Err(error) => {
            reap_hosted_thread(started);
            return Err(format!("failed to read restored runtime settings: {error}"));
        }
    };
    if let Err(error) = deepanvil_runtime::runtime_host::hydrate_run_config_from_surface_settings(
        &mut next_config,
        &snapshot.settings.effective,
    ) {
        reap_hosted_thread(started);
        return Err(format!(
            "failed to apply restored runtime settings: {error:?}"
        ));
    }
    let stopped_runs = thread
        .as_ref()
        .and_then(|thread| thread.schedule_control(ScheduleControl::Leave).ok())
        .map_or(0, |view| view.live.len());
    let previous = control.with_hosted_session_install(&started.clone(), || {
        let previous = thread.replace(started);
        *config.lock().unwrap() = next_config;
        *preloaded.lock().unwrap() = None;
        pending_workflow_notifications.clear();
        previous
    });
    if let Some(view) = control.view()
        && let Some(runtime_thread) = thread.as_ref()
    {
        view.note_main_thread(runtime_thread);
    }
    if let Some(previous) = previous {
        reap_hosted_thread(previous);
    }
    Ok(stopped_runs)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn start_forked_hosted_session(
    thread: &mut Option<RuntimeThreadHandle>,
    host: &RuntimeHostHandle,
    config: &Arc<Mutex<RunConfig>>,
    preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
    title: Option<String>,
    control: &TuiSurfaceTaskControl,
) -> Result<(HistoryMode, SurfaceProjectionState, usize), String> {
    ensure_current_session_switchable(thread.as_ref())?;
    let source_id = thread
        .as_ref()
        .and_then(RuntimeThreadHandle::session_id)
        .ok_or_else(|| "current conversation is not resumable yet".to_string())?
        .to_string();
    let mode = HistoryMode::Fork(source_id);
    let fork_title = title.unwrap_or_else(|| "Forked conversation".to_string());
    let mut next_config = config_for_attachment(config, control);
    if let Some(cwd) = &next_config.cwd
        && !cwd.is_dir()
    {
        return Err(missing_conversation_folder(cwd));
    }
    next_config.history_mode = mode.clone();
    next_config.prompt.clear();
    next_config.show_session_picker = false;
    let request = offer_prestarted_mcp(
        RuntimeThreadStartRequest::new(next_config.clone(), fork_title.clone()),
        control,
        &next_config.mcp_servers,
    );
    let started = host
        .start_thread_with_request(request)
        .map_err(|error| format!("failed to fork conversation: {error}"))?;
    let (started, projection) = preflight_started_session(started, "fork conversation")?;

    let stopped_runs = install_hosted_session(
        thread,
        started,
        next_config,
        config,
        preloaded,
        pending_workflow_notifications,
        control,
    )?;
    Ok((mode, projection, stopped_runs))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn switch_saved_hosted_session(
    thread: &mut Option<RuntimeThreadHandle>,
    host: &RuntimeHostHandle,
    config: &Arc<Mutex<RunConfig>>,
    preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
    mode: HistoryMode,
    title: Option<String>,
    control: &TuiSurfaceTaskControl,
) -> Result<(HistoryMode, SurfaceProjectionState, usize), String> {
    ensure_current_session_switchable(thread.as_ref())?;
    let selector = match &mode {
        HistoryMode::Resume(selector)
        | HistoryMode::ResumeAt { selector, .. }
        | HistoryMode::Fork(selector) => selector,
        HistoryMode::Record | HistoryMode::Disabled => {
            return Err("saved-session switch requires resume or fork mode".to_string());
        }
    };
    let transcript = RuntimeSurfaceHostHandle::load_saved_session(selector)
        .map_err(|error| format!("failed to load saved conversation: {error}"))?;
    let switch_title = title.unwrap_or_else(|| match mode {
        HistoryMode::Resume(_) => transcript.meta.title.clone(),
        HistoryMode::ResumeAt { .. } => transcript.meta.title.clone(),
        HistoryMode::Fork(_) => format!("Fork of {}", transcript.meta.title),
        HistoryMode::Record | HistoryMode::Disabled => unreachable!(),
    });
    let mut next_config = config_for_saved_folder(
        &config_for_attachment(config, control),
        &transcript.meta.cwd,
        control,
    )?;
    next_config.history_mode = mode.clone();
    next_config.prompt.clear();
    next_config.show_session_picker = false;
    let request = offer_prestarted_mcp(
        RuntimeThreadStartRequest::new(next_config.clone(), switch_title)
            .with_preloaded(transcript),
        control,
        &next_config.mcp_servers,
    );
    let started = host
        .start_thread_with_request(request)
        .map_err(|error| format!("failed to switch saved conversation: {error}"))?;
    let (started, projection) = preflight_started_session(started, "switch conversation")?;

    let stopped_runs = install_hosted_session(
        thread,
        started,
        next_config,
        config,
        preloaded,
        pending_workflow_notifications,
        control,
    )?;
    Ok((mode, projection, stopped_runs))
}

pub(crate) fn refresh_saved_session_picker(event_tx: &mpsc::Sender<TuiEvent>, notice: String) {
    match RuntimeSurfaceHostHandle::list_saved_session_page(
        0,
        crate::session_picker_actions::SESSION_PICKER_PAGE_SIZE,
        None,
    ) {
        Ok(page) => {
            let _ = event_tx.send(TuiEvent::SavedSessionsUpdated {
                sessions: page.sessions,
                next_offset: page.next_offset,
                backfill_complete: page.backfill_complete,
                notice,
            });
        }
        Err(error) => {
            let _ = event_tx.send(TuiEvent::OperationRejected(format!(
                "saved conversation changed, but the list could not be refreshed: {error}"
            )));
        }
    }
}

pub(crate) enum HostedSessionAction {
    New,
    NewIn { cwd: std::path::PathBuf },
    ForkCurrent { title: Option<String> },
    RenameCurrent { title: String },
    ResumeSaved { session_id: String },
    ForkSaved { session_id: String },
    RenameSaved { session_id: String, title: String },
    ArchiveSaved { session_id: String },
    UnarchiveSaved { session_id: String },
    DeleteSaved { session_id: String },
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_hosted_session_action(
    action: HostedSessionAction,
    thread: &mut Option<RuntimeThreadHandle>,
    host: &RuntimeHostHandle,
    config: &Arc<Mutex<RunConfig>>,
    preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
    root_event_tx: &mpsc::Sender<TuiEvent>,
    event_tx: &mut mpsc::Sender<TuiEvent>,
    session_attachment: &mut SessionAttachmentId,
    attachment_routing: &Arc<Mutex<AttachmentRouting>>,
    control: &TuiSurfaceTaskControl,
) {
    let leaving_notice = if matches!(
        action,
        HostedSessionAction::New
            | HostedSessionAction::NewIn { .. }
            | HostedSessionAction::ForkCurrent { .. }
            | HostedSessionAction::ResumeSaved { .. }
            | HostedSessionAction::ForkSaved { .. }
    ) {
        leaving_alarm_pause_notice(pending_alarm_count(thread.as_ref()))
    } else {
        None
    };
    let announce_leaving = |event_tx: &mpsc::Sender<TuiEvent>, stopped_runs| {
        if let Some(notice) = leaving_notice {
            let _ = event_tx.send(TuiEvent::Notice(notice));
        }
        let notice = match stopped_runs {
            0 => return,
            1 => "Stopped 1 run of a recurring task.".into(),
            count => format!("Stopped {count} runs of recurring tasks."),
        };
        let _ = event_tx.send(TuiEvent::Notice(notice));
    };
    match action {
        HostedSessionAction::New | HostedSessionAction::NewIn { .. } => {
            let result = match action {
                HostedSessionAction::New => start_new_hosted_session(
                    thread,
                    host,
                    config,
                    preloaded,
                    pending_workflow_notifications,
                    control,
                ),
                HostedSessionAction::NewIn { cwd } => start_new_hosted_session_in(
                    thread,
                    host,
                    config,
                    preloaded,
                    pending_workflow_notifications,
                    control,
                    &cwd,
                ),
                _ => unreachable!(),
            };
            match result {
                Ok((projection, stopped_runs)) => {
                    rotate_attached_event_sender(
                        root_event_tx,
                        session_attachment,
                        event_tx,
                        Some(attachment_routing),
                    );
                    let _ = event_tx.send(TuiEvent::SessionProjectionReset(Box::new(projection)));
                    report_workspace_folder(config, event_tx);
                    announce_runtime_ready(
                        thread.as_ref().expect("new hosted thread"),
                        event_tx,
                        control,
                    );
                    let _ = event_tx.send(TuiEvent::NewSessionStarted);
                    announce_leaving(event_tx, stopped_runs);
                }
                Err(error) => {
                    let _ = event_tx.send(TuiEvent::OperationRejected(error));
                }
            }
        }
        HostedSessionAction::ForkCurrent { title } => match start_forked_hosted_session(
            thread,
            host,
            config,
            preloaded,
            pending_workflow_notifications,
            title,
            control,
        ) {
            Ok((mode, projection, stopped_runs)) => {
                rotate_attached_event_sender(
                    root_event_tx,
                    session_attachment,
                    event_tx,
                    Some(attachment_routing),
                );
                let _ = event_tx.send(TuiEvent::SessionProjectionReset(Box::new(projection)));
                report_workspace_folder(config, event_tx);
                if let Some(runtime_thread) = thread.as_ref() {
                    if let Err(error) = emit_typed_history_snapshot(
                        runtime_thread,
                        &mode,
                        Some(SessionProjectionPresentation::Forked),
                        event_tx,
                    ) {
                        let _ = event_tx.send(TuiEvent::OperationRejected(format!(
                            "failed to project forked conversation: {error}"
                        )));
                    } else {
                        announce_leaving(event_tx, stopped_runs);
                    }
                    announce_runtime_ready(runtime_thread, event_tx, control);
                }
            }
            Err(error) => {
                let _ = event_tx.send(TuiEvent::OperationRejected(error));
            }
        },
        HostedSessionAction::RenameCurrent { title } => {
            let Some(session_id) = thread
                .as_ref()
                .and_then(RuntimeThreadHandle::session_id)
                .map(str::to_string)
            else {
                let _ = event_tx.send(TuiEvent::OperationRejected(
                    "current conversation is not resumable yet".to_string(),
                ));
                return;
            };
            let rename_result = thread
                .as_ref()
                .map(|runtime_thread| {
                    TuiSurfaceActions::new(runtime_thread.typed_surface())
                        .rename_current_session(&session_id, &title)
                })
                .unwrap_or_else(|| {
                    Err(std::io::Error::other(
                        "current conversation surface is unavailable",
                    ))
                });
            match rename_result {
                Ok(projection) => {
                    let _ = event_tx.send(TuiEvent::SurfaceProjectionSynced(Box::new(projection)));
                }
                Err(error) => {
                    let _ = event_tx.send(TuiEvent::OperationRejected(format!(
                        "failed to rename conversation: {error}"
                    )));
                }
            }
        }
        HostedSessionAction::ResumeSaved { session_id } => {
            match switch_saved_hosted_session(
                thread,
                host,
                config,
                preloaded,
                pending_workflow_notifications,
                HistoryMode::Resume(session_id),
                None,
                control,
            ) {
                Ok((mode, projection, stopped_runs)) => {
                    rotate_attached_event_sender(
                        root_event_tx,
                        session_attachment,
                        event_tx,
                        Some(attachment_routing),
                    );
                    if let Some(runtime_thread) = thread.as_ref() {
                        let _ =
                            event_tx.send(TuiEvent::SessionProjectionReset(Box::new(projection)));
                        report_workspace_folder(config, event_tx);
                        if let Err(error) =
                            emit_typed_history_snapshot(runtime_thread, &mode, None, event_tx)
                        {
                            let _ = event_tx.send(TuiEvent::OperationRejected(format!(
                                "failed to project resumed conversation: {error}"
                            )));
                        } else {
                            announce_leaving(event_tx, stopped_runs);
                        }
                        // Binding the observer can start an overdue alarm's wake.
                        announce_runtime_ready(runtime_thread, event_tx, control);
                    }
                }
                Err(error) => {
                    let _ = event_tx.send(TuiEvent::OperationRejected(error));
                }
            }
        }
        HostedSessionAction::ForkSaved { session_id } => {
            match switch_saved_hosted_session(
                thread,
                host,
                config,
                preloaded,
                pending_workflow_notifications,
                HistoryMode::Fork(session_id),
                None,
                control,
            ) {
                Ok((mode, projection, stopped_runs)) => {
                    rotate_attached_event_sender(
                        root_event_tx,
                        session_attachment,
                        event_tx,
                        Some(attachment_routing),
                    );
                    if let Some(runtime_thread) = thread.as_ref() {
                        let _ =
                            event_tx.send(TuiEvent::SessionProjectionReset(Box::new(projection)));
                        report_workspace_folder(config, event_tx);
                        if let Err(error) = emit_typed_history_snapshot(
                            runtime_thread,
                            &mode,
                            Some(SessionProjectionPresentation::Forked),
                            event_tx,
                        ) {
                            let _ = event_tx.send(TuiEvent::OperationRejected(format!(
                                "failed to project forked conversation: {error}"
                            )));
                        } else {
                            announce_leaving(event_tx, stopped_runs);
                        }
                        announce_runtime_ready(runtime_thread, event_tx, control);
                    }
                }
                Err(error) => {
                    let _ = event_tx.send(TuiEvent::OperationRejected(error));
                }
            }
        }
        HostedSessionAction::RenameSaved { session_id, title } => {
            match TuiHostActions::rename_saved_session(&session_id, &title) {
                Ok(()) => refresh_saved_session_picker(
                    root_event_tx,
                    format!("Renamed conversation to {title}."),
                ),
                Err(error) => {
                    let _ = root_event_tx.send(TuiEvent::SavedSessionActionFailed(format!(
                        "failed to rename conversation: {error}"
                    )));
                }
            }
        }
        HostedSessionAction::ArchiveSaved { session_id } => {
            if thread
                .as_ref()
                .and_then(RuntimeThreadHandle::session_id)
                .is_some_and(|current| current == session_id)
