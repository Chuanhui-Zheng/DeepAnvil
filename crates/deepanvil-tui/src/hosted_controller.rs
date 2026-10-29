//! Hosted TUI action-receive and lifecycle controller ownership.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crossbeam_channel as mpsc;
use deepanvil_core::config::{HistoryMode, RunConfig};
use deepanvil_runtime::history;
use deepanvil_runtime::runtime_host::{RuntimeHostHandle, RuntimeThreadHandle};

use crate::attachment_routing::{AttachmentRouting, spawn_attached_event_sender_with_routing};
use crate::background_tasks::{HostedTaskAction, handle_hosted_task_action};
use crate::bridge;
use crate::hosted_child::{HostedChildAction, shutdown_attached_child_on_controller_exit};
use crate::hosted_context::{HostedContextAction, handle_hosted_context_action};
use crate::hosted_goal::{HostedGoalAction, handle_hosted_goal_action};
use crate::hosted_operation::{HostedOperationAction, handle_hosted_operation_action};
use crate::hosted_plan::{HostedPlanAction, handle_hosted_plan_action};
use crate::hosted_session::{
    announce_runtime_ready, emit_empty_history_snapshot, emit_typed_history_snapshot,
    typed_history_startup_eligible,
};
use crate::hosted_session_lifecycle::{
    HostedSessionAction, ensure_hosted_thread, handle_hosted_session_action,
};
use crate::hosted_settings::settings_intent_patches;
use crate::hosted_side::{
    HostedSideAction, HostedSideParent, handle_hosted_side_action, hosted_config_for_active,
    shutdown_attached_side_on_controller_exit,
};
use crate::hosted_submission::{handle_hosted_queued_prompt, handle_hosted_submitted_turn};
use crate::hosted_view::HostedView;
use crate::hosted_workflow::{HostedWorkflowAction, handle_hosted_workflow_action};
use crate::operation_controller::TuiSurfaceTaskControl;
use crate::prestart_mcp::start_prestart_mcp;
use crate::protocol::{
    SessionAttachmentId, SubmitToken, TaskTranscriptResult, TuiEvent, UserAction,
};
use crate::slash_command_actions::decode_settings_intent;
use crate::submitted_turn::SubmittedTurn;

const IDLE_SURFACE_PROJECTION_POLL_INTERVAL: Duration = Duration::from_millis(100);

fn poll_idle_surface_projection(
    thread: Option<&RuntimeThreadHandle>,
    event_tx: &mpsc::Sender<TuiEvent>,
    last_cursor: &mut Option<deepanvil_runtime::surface::SurfaceCursor>,
) {
    let Some(thread) = thread else {
        *last_cursor = None;
        return;
    };
    let Ok(Some(projection)) =
        crate::surface_client::changed_projection(&thread.typed_surface(), last_cursor.as_ref())
    else {
        return;
    };
    *last_cursor = Some(projection.cursor.clone());
    let _ = event_tx.send(TuiEvent::SurfaceProjectionSynced(Box::new(projection)));
}

/// Bridge a runtime-owned recap worker to the renderer as typed, attachment-
/// fenced events. The controller never exposes provider responses or a surface
/// snapshot to the TUI.
pub(crate) fn spawn_recap_request(
    thread: RuntimeThreadHandle,
    request: deepanvil_runtime::recap::RecapRequest,
    attachment: SessionAttachmentId,
    event_tx: mpsc::Sender<TuiEvent>,
    completion_tx: mpsc::Sender<deepanvil_runtime::recap::RecapRequestId>,
    auto_successes: Option<Arc<Mutex<HashSet<String>>>>,
) {
    let request_id = request.request_id;
    let trigger = request.trigger;
    let success_key = format!("{attachment:?}:{:?}", request.source.marker);
    std::thread::spawn(move || {
        let fallback_source = request.source.clone();
        let result = crate::surface_actions::TuiSurfaceActions::new(thread.typed_surface())
            .request_recap(request);
        let event = match result {
            Ok(deepanvil_runtime::recap::RecapResult::Ready {
                request_id,
                source,
                text,
                usage,
            }) => TuiEvent::RecapReady {
                request_id,
                attachment,
                source,
                text,
                usage,
            },
            Ok(deepanvil_runtime::recap::RecapResult::Failed {
                request_id,
                source,
                error,
            }) => TuiEvent::RecapFailed {
                request_id,
                attachment,
                source,
                message: error.as_str().to_string(),
            },
            Ok(deepanvil_runtime::recap::RecapResult::Skipped { request_id, reason }) => {
                TuiEvent::RecapSkipped {
                    request_id,
                    attachment,
                    reason,
                }
            }
            Err(message) => TuiEvent::RecapFailed {
                request_id,
                attachment,
                source: fallback_source,
                message,
            },
        };
        if trigger == deepanvil_runtime::recap::RecapTrigger::Automatic
            && matches!(&event, TuiEvent::RecapReady { .. })
            && let Some(auto_successes) = auto_successes
            && let Ok(mut successes) = auto_successes.lock()
        {
            successes.insert(success_key);
        }
        let _ = event_tx.send(event);
        let _ = completion_tx.send(request_id);
    });
}

/// Actions after which a recap still being written would describe what is no
/// longer on screen: a new turn, another session, rewritten context, or a
/// switch of conversation. The renderer would drop its result anyway;
/// withdrawing it also stops the provider call.
fn supersedes_recap(action: &UserAction) -> bool {
    matches!(
        action,
        UserAction::Submit(..)
            | UserAction::SubmitWithMentions { .. }
            | UserAction::SubmitNow { .. }
            | UserAction::SubmitQueued { .. }
            | UserAction::ImplementApprovedPlan { .. }
            | UserAction::SubmitWorkflowNotification(_)
            | UserAction::RunWorkflow { .. }
            | UserAction::NewSession
            | UserAction::NewSessionIn { .. }
            | UserAction::ForkCurrentSession { .. }
            | UserAction::ResumeSavedSession { .. }
            | UserAction::ForkSavedSession { .. }
            | UserAction::Compact
            | UserAction::Backtrack
            | UserAction::RewindToCheckpoint { .. }
            | UserAction::FocusChildThread { .. }
            | UserAction::ReturnToParentThread
            | UserAction::StartSideConversation { .. }
            | UserAction::ToggleSideConversation
            | UserAction::CloseSideConversation
            | UserAction::CancelRecap
    )
}

fn clear_completed_recap_request(
    active_request_id: &mut Option<deepanvil_runtime::recap::RecapRequestId>,
    completed_request_id: deepanvil_runtime::recap::RecapRequestId,
) -> bool {
    if *active_request_id == Some(completed_request_id) {
        *active_request_id = None;
        true
    } else {
        false
    }
}

/// Starts connecting the MCP servers of `config` for the conversation not
/// started yet, while no `thread` has: see [`start_prestart_mcp`].
fn prestart_mcp_servers(
    thread: Option<&RuntimeThreadHandle>,
    config: &Arc<Mutex<RunConfig>>,
    control: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) {
    if thread.is_some() {
        return;
    }
    let (mcp_servers, mcp_credentials_path, external_tools) = {
        let cfg = config.lock().unwrap();
        (
            cfg.mcp_servers.clone(),
            cfg.mcp_credentials_path.clone(),
            cfg.external_tools.len(),
        )
    };
    if let Some(prestarted) = start_prestart_mcp(
        &mcp_servers,
        mcp_credentials_path,
        external_tools,
        event_tx.clone(),
    ) {
        control.set_prestart_mcp(prestarted);
    }
}

/// Handles a message submitted to the controller, and says so when it ends
/// with no operation having become active for it: it was rejected, it failed,
/// or the runtime queued it behind a turn that was already running. The
/// renderer holds what the user sends until the turn it started is active, and
/// goes on with the next when that one will not be (`TuiEvent::TurnNotStarted`).
/// A turn that is active has said so (`TuiEvent::OperationActive`) before its
/// first event. `token` is the name the renderer gave the message, if it did:
/// both events carry it back, so that the renderer can tell this message's
/// turn from the commands and turns that were ahead of it in the controller's
/// line.
#[allow(clippy::too_many_arguments)]
fn handle_submitted_turn(
    token: Option<SubmitToken>,
    submitted_turn: SubmittedTurn,
    config: &Arc<Mutex<RunConfig>>,
    preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    thread: &mut Option<RuntimeThreadHandle>,
    event_tx: &mpsc::Sender<TuiEvent>,
    control: &TuiSurfaceTaskControl,
    pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
    host: &RuntimeHostHandle,
) {
    let handling = control.handle_submit(token);
    handle_hosted_submitted_turn(
        submitted_turn,
        config,
        preloaded,
        thread,
        event_tx,
        control,
        pending_workflow_notifications,
        host,
    );
    if !handling.operation_became_active() {
        let _ = event_tx.send(TuiEvent::TurnNotStarted { token });
    }
}

/// Opens the conversation `--resume` or `--continue` named, whose history
/// the renderer shows (and then sends a prompt given with it, and what the
/// user sent meanwhile), and announces its thread. The history comes
/// whatever happens: when the conversation cannot be opened, it is empty, and
/// what the renderer holds for it still goes to a new conversation.
fn resume_startup_conversation(
    thread: &mut Option<RuntimeThreadHandle>,
    host: &RuntimeHostHandle,
    config: &Arc<Mutex<RunConfig>>,
    preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
    event_tx: &mpsc::Sender<TuiEvent>,
    control: &TuiSurfaceTaskControl,
) {
    let cfg = config.lock().unwrap().clone();
    let thread_was_missing = thread.is_none();
    let result = ensure_hosted_thread(
        thread,
        host,
        config,
        preloaded,
        "Resumed conversation",
        event_tx,
        control,
    )
    .and_then(|_| {
        emit_typed_history_snapshot(
            thread.as_ref().expect("startup hosted thread"),
            &cfg.history_mode,
            None,
            event_tx,
        )
    });
    if let Err(error) = result {
        // What the user sends next starts a new conversation, instead of
        // trying the one that could not be opened again.
        if thread.is_none() {
            config.lock().unwrap().history_mode = HistoryMode::Record;
        }
        // The renderer holds the prompt given with the conversation, and what
        // the user sent meanwhile, until its history comes. It comes empty,
        // prompt or not, so that they go on to a new conversation.
        emit_empty_history_snapshot(event_tx, "Unable to restore saved conversation.");
        if error.starts_with("This conversation's folder no longer exists:") {
            let _ = event_tx.send(TuiEvent::Error(error));
        } else if !error.contains("typed TUI snapshot attachment unavailable") {
            let _ = event_tx.send(TuiEvent::Error(format!(
                "failed to restore typed conversation snapshot: {error}"
            )));
        }
    }
    if thread_was_missing && thread.is_some() {
        let runtime_thread = thread.as_ref().expect("startup hosted thread");
        announce_runtime_ready(runtime_thread, event_tx, control);
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn hosted_tui_controller_loop(
    config: Arc<Mutex<RunConfig>>,
    preloaded: Arc<Mutex<Option<history::SessionTranscript>>>,
    event_tx: mpsc::Sender<TuiEvent>,
    action_rx: mpsc::Receiver<UserAction>,
    control: TuiSurfaceTaskControl,
    pending_workflow_notifications: bridge::PendingWorkflowNotifications,
    host: RuntimeHostHandle,
) {
    let root_event_tx = event_tx;
    let mut session_attachment = SessionAttachmentId::new(1);
    let attachment_routing = Arc::new(Mutex::new(AttachmentRouting::new(session_attachment)));
    let mut event_tx = spawn_attached_event_sender_with_routing(
        root_event_tx.clone(),
        session_attachment,
        Some(attachment_routing.clone()),
    );
    AttachmentRouting::switch_attachment(
        &attachment_routing,
        &root_event_tx,
        session_attachment,
        None,
        false,
    );
    let mut thread: Option<RuntimeThreadHandle> = None;
    let mut side_parent: Option<HostedSideParent> = None;
    let view = HostedView::new(
        host.clone(),
        root_event_tx.clone(),
        attachment_routing.clone(),
        event_tx.clone(),
        session_attachment,
    );
    control.bind_view(view.clone());
    control.bind_hosted_settings_config(config.clone());
    let mut last_idle_projection_cursor = None;
    let mut next_recap_request_id = 1_u64;
    let mut active_recap_request_id = None;
    let mut recap_owner: Option<(RuntimeThreadHandle, SessionAttachmentId)> = None;
    let (recap_completion_tx, recap_completion_rx) = mpsc::unbounded();
    let mut last_auto_recap: Option<(
        SessionAttachmentId,
        deepanvil_runtime::recap::RecapContentMarker,
        u64,
    )> = None;
    let auto_recap_successes = Arc::new(Mutex::new(HashSet::<String>::new()));

    // Where `/mcp` saves and deletes logins. It is set before a thread
    // resumed at startup is announced below: `/mcp` can act from then on.
    control.set_mcp_credentials_path(config.lock().unwrap().mcp_credentials_path.clone());
    // The conversation `--resume` or `--continue` names opens now, or, on a
    // first run, once setup is done: like the MCP servers below, it waits
    // for the user to accept the workspace.
    let resume_at_launch =
        typed_history_startup_eligible(&config.lock().unwrap().history_mode, &preloaded);
    let mut resume_after_setup = resume_at_launch && control.mcp_prestart_held();
    if resume_at_launch && !resume_after_setup {
        resume_startup_conversation(&mut thread, &host, &config, &preloaded, &event_tx, &control);
    }
    // A new conversation's thread starts with its first message, but its MCP
    // servers connect now: `/mcp` and the MCP prompt commands use them
    // meanwhile, and the first thread to start takes them. On a first run
    // they wait for setup to be done: the user has not accepted the
    // workspace yet.
    if !control.mcp_prestart_held() {
        prestart_mcp_servers(thread.as_ref(), &config, &control, &event_tx);
    }

    loop {
        view.record_controller_binding(
            thread.as_ref(),
            &event_tx,
            session_attachment,
            side_parent.is_some(),
        );
        control.restrict_hosted_settings(side_parent.is_some() || view.has_focus());
        let action = if control.is_shutdown() {
            Some(Ok(UserAction::Cancel))
        } else {
            match action_rx.recv_timeout(IDLE_SURFACE_PROJECTION_POLL_INTERVAL) {
                Ok(action) => Some(Ok(action)),
                Err(mpsc::RecvTimeoutError::Timeout) => None,
                Err(mpsc::RecvTimeoutError::Disconnected) => Some(Err(())),
            }
        };
        view.record_controller_binding(
            thread.as_ref(),
            &event_tx,
            session_attachment,
            side_parent.is_some(),
        );
        let visible_attachment = view.visible_binding(None, &event_tx, session_attachment).2;
        if recap_owner
            .as_ref()
            .is_some_and(|(_, attachment)| *attachment != visible_attachment)
            && let Some((owner, _)) = recap_owner.take()
            && let Some(request_id) = active_recap_request_id.take()
        {
            let _ = crate::surface_actions::TuiSurfaceActions::new(owner.typed_surface())
                .cancel_recap(request_id);
        }
        while let Ok(completed_request_id) = recap_completion_rx.try_recv() {
            if clear_completed_recap_request(&mut active_recap_request_id, completed_request_id) {
                recap_owner = None;
            }
        }
        let Some(action) = action else {
            poll_idle_surface_projection(
                thread.as_ref(),
                &event_tx,
                &mut last_idle_projection_cursor,
            );
            continue;
        };
        if let Ok(action) = &action
            && let Some(reason) =
                restricted_command(action, side_parent.is_some(), view.has_focus())
        {
            let _ = view
                .focused_sender()
                .as_ref()
                .unwrap_or(&event_tx)
                .send(action.command_refused(reason.to_string()));
            control.cancel_surface_activation_if_idle();
            continue;
        }
        let action = match action {
            Ok(action)
                if action.submission_target().is_some_and(|target| {
                    !HostedView::controller_accepts(
                        target,
                        thread.as_ref(),
                        Some(session_attachment),
                        side_parent.as_ref().is_some_and(|side| {
                            thread.as_ref().is_some_and(|current| {
                                current.thread_id() == side.side_thread.thread_id()
                            })
                        }),
                    )
                }) =>
            {
                crate::action_dispatcher::refuse_controller_submission(&root_event_tx, action);
                control.cancel_surface_activation_if_idle();
                continue;
            }
            action => action,
        };
        // These handlers can start a turn before returning to this loop.
        // Keep direct settings unavailable throughout the attachment change.
        if matches!(
            &action,
            Ok(UserAction::StartSideConversation { .. } | UserAction::FocusChildThread { .. })
        ) {
            control.restrict_hosted_settings(true);
        }
        // Said before the check below, so that a child focused from another
        // thread either is already on screen here or is refused there.
        if matches!(
            &action,
            Ok(UserAction::StartSideConversation { .. } | UserAction::ToggleSideConversation)
        ) {
            view.set_side_active(true);
        }
        if (view.has_focus())
            && matches!(
                &action,
                Ok(UserAction::StartSideConversation { .. }
                    | UserAction::ToggleSideConversation
                    | UserAction::CloseSideConversation)
            )
        {
            let message = "side conversations are unavailable while a child is focused; return to parent first"
                .to_string();
            let refusal = if matches!(&action, Ok(UserAction::ToggleSideConversation)) {
                TuiEvent::SideConversationToggleRejected {
                    message,
                    ends_operation: true,
                }
            } else {
                TuiEvent::OperationRejected(message)
            };
            let _ = view
                .focused_sender()
                .as_ref()
                .unwrap_or(&event_tx)
                .send(refusal);
            continue;
        }
        if action.as_ref().is_ok_and(supersedes_recap)
            && let Some(request_id) = active_recap_request_id.take()
            && let Some((runtime_thread, _)) = recap_owner.take()
        {
            let _ = crate::surface_actions::TuiSurfaceActions::new(runtime_thread.typed_surface())
                .cancel_recap(request_id);
        }
        match action {
            // The dispatcher shows a child without coming here; these only
            // arrive when it found no view bound yet. The loop follows the
            // view at its next pass.
            Ok(UserAction::FocusChildThread {
                task_id,
                expected_revision,
            }) => {
                view.handle(
                    HostedChildAction::Focus {
                        task_id,
                        expected_revision,
                    },
                    &control,
                );
            }
            Ok(UserAction::ReturnToParentThread) => {
                view.handle(HostedChildAction::Return, &control);
            }
            Ok(UserAction::FocusScheduleRun(request)) => {
                view.handle(HostedChildAction::ScheduleRun(request), &control);
            }
            Ok(UserAction::StartSideConversation { prompt }) => {
                handle_hosted_side_action(
                    HostedSideAction::Start { prompt },
                    &mut thread,
                    &mut side_parent,
                    &host,
                    &config,
                    &preloaded,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                    &pending_workflow_notifications,
                );
            }
            Ok(UserAction::ToggleSideConversation) => {
                handle_hosted_side_action(
                    HostedSideAction::Toggle,
                    &mut thread,
                    &mut side_parent,
                    &host,
                    &config,
                    &preloaded,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                    &pending_workflow_notifications,
                );
            }
            Ok(UserAction::CloseSideConversation) => {
                handle_hosted_side_action(
                    HostedSideAction::Close,
                    &mut thread,
                    &mut side_parent,
                    &host,
                    &config,
                    &preloaded,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                    &pending_workflow_notifications,
                );
            }
            Ok(UserAction::NewSession) => {
                handle_hosted_session_action(
                    HostedSessionAction::New,
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &pending_workflow_notifications,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                );
            }
            Ok(UserAction::NewSessionIn { cwd }) => {
                handle_hosted_session_action(
                    HostedSessionAction::NewIn { cwd },
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &pending_workflow_notifications,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                );
            }
            Ok(UserAction::ForkCurrentSession { title }) => {
                handle_hosted_session_action(
                    HostedSessionAction::ForkCurrent { title },
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &pending_workflow_notifications,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                );
            }
            Ok(UserAction::RenameCurrentSession { title }) => {
                handle_hosted_session_action(
                    HostedSessionAction::RenameCurrent { title },
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &pending_workflow_notifications,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                );
            }
            Ok(UserAction::ResumeSavedSession { session_id }) => {
                handle_hosted_session_action(
                    HostedSessionAction::ResumeSaved { session_id },
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &pending_workflow_notifications,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                );
            }
            Ok(UserAction::ForkSavedSession { session_id }) => {
                handle_hosted_session_action(
                    HostedSessionAction::ForkSaved { session_id },
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &pending_workflow_notifications,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                );
            }
            Ok(UserAction::RenameSavedSession { session_id, title }) => {
                handle_hosted_session_action(
                    HostedSessionAction::RenameSaved { session_id, title },
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &pending_workflow_notifications,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                );
            }
            Ok(
                action @ (UserAction::ArchiveSavedSession { .. }
                | UserAction::UnarchiveSavedSession { .. }),
            ) => {
                let action = match action {
                    UserAction::ArchiveSavedSession { session_id } => {
                        HostedSessionAction::ArchiveSaved { session_id }
                    }
                    UserAction::UnarchiveSavedSession { session_id } => {
                        HostedSessionAction::UnarchiveSaved { session_id }
                    }
                    _ => unreachable!(),
                };
                handle_hosted_session_action(
                    action,
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &pending_workflow_notifications,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                );
            }
            Ok(UserAction::DeleteSavedSession { session_id }) => {
                handle_hosted_session_action(
                    HostedSessionAction::DeleteSaved { session_id },
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &pending_workflow_notifications,
                    &root_event_tx,
                    &mut event_tx,
                    &mut session_attachment,
                    &attachment_routing,
                    &control,
                );
            }
            Ok(UserAction::ImplementApprovedPlan {
                prompt,
                approval_mode,
            }) => {
                handle_hosted_plan_action(
                    HostedPlanAction::ImplementApproved {
                        prompt,
                        approval_mode,
                    },
                    &mut thread,
                    &host,
                    &config,
                    &preloaded,
                    &event_tx,
                    &control,
                    &pending_workflow_notifications,
                );
            }
            Ok(UserAction::Submit(prompt, ..)) => handle_submitted_turn(
                None,
                SubmittedTurn::user(prompt),
                &hosted_config_for_active(side_parent.as_ref(), thread.as_ref(), &config),
                &preloaded,
                &mut thread,
                &event_tx,
                &control,
                &pending_workflow_notifications,
                &host,
            ),
            Ok(UserAction::SubmitWithMentions {
                prompt,
                bindings,
                images,
                token,
                ..
            }) => {
                handle_submitted_turn(
                    token,
                    SubmittedTurn::user_with_mentions(prompt, bindings, images),
                    &hosted_config_for_active(side_parent.as_ref(), thread.as_ref(), &config),
                    &preloaded,
                    &mut thread,
                    &event_tx,
                    &control,
                    &pending_workflow_notifications,
                    &host,
                );
            }
            // A `SubmitNow` only reaches here when no operation was active to
            // steer into, so it is simply queued.
            Ok(
                UserAction::QueuePrompt {
                    prompt,
                    bindings,
                    images,
                    ..
                }
                | UserAction::SubmitNow {
                    prompt,
                    bindings,
                    images,
                    ..
                },
            ) => {
                handle_hosted_queued_prompt(
                    prompt,
                    bindings,
                    images,
                    &hosted_config_for_active(side_parent.as_ref(), thread.as_ref(), &config),
                    &preloaded,
                    &mut thread,
                    &event_tx,
                    &control,
                    &host,
                );
            }
            Ok(UserAction::PromptQueueControl(action, _)) => {
                let deleted_id = match &action {
                    deepanvil_runtime::prompt_queue::PromptQueueAction::Delete { id, .. } => {
                        Some(id.clone())
                    }
                    _ => None,
                };
                let result = thread
                    .as_ref()
                    .ok_or_else(|| "prompt queue requires an active session".to_string())
                    .and_then(|thread| {
                        crate::queued_input::settled_queue_action(
