use std::collections::VecDeque;
use std::io;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crossbeam_channel::{Receiver, Sender, TrySendError};

use crate::channels::{TUI_EVENT_CAPACITY, USER_ACTION_CAPACITY};
use crate::operation_controller::TuiSurfaceTaskControl;
use crate::protocol::{TuiEvent, TuiInteractionKey, UserAction};

// One runtime-event batch, one already-full action mailbox, and one direct
// interaction response can be produced before the frame loop drains acks.
const INTERACTION_ACK_CAPACITY: usize = TUI_EVENT_CAPACITY + USER_ACTION_CAPACITY + 1;
const INTERACTION_ACK_OVERFLOW: &str =
    "TUI interaction acknowledgement queue is full; response result discarded";
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InteractionResponseAck {
    Committed {
        key: TuiInteractionKey,
    },
    NoLongerPending {
        key: TuiInteractionKey,
        message: String,
    },
    Failed {
        key: TuiInteractionKey,
        message: String,
    },
}

pub(crate) struct TuiActionDispatcher {
    shutdown_tx: Sender<()>,
    handle: Option<JoinHandle<()>>,
    interaction_ack_rx: Receiver<InteractionResponseAck>,
    pub(crate) finished_tx: Sender<crate::hosted_child::FinishedTask>,
}

struct DispatcherPending {
    commands: VecDeque<UserAction>,
    event: Option<DispatcherOutcome>,
}

struct DispatcherOutcome {
    event: TuiEvent,
    acknowledgement: Option<TuiEvent>,
}

impl From<TuiEvent> for DispatcherOutcome {
    fn from(event: TuiEvent) -> Self {
        Self {
            event,
            acknowledgement: None,
        }
    }
}

impl DispatcherPending {
    fn flush_event(&mut self, event_tx: &Sender<TuiEvent>) -> Result<(), TrySendError<()>> {
        while let Some(DispatcherOutcome {
            event,
            acknowledgement,
        }) = self.event.take()
        {
            match event_tx.try_send(event) {
                Ok(()) => self.event = acknowledgement.map(DispatcherOutcome::from),
                Err(TrySendError::Full(event)) => {
                    self.event = Some(DispatcherOutcome {
                        event,
                        acknowledgement,
                    });
                    return Err(TrySendError::Full(()));
                }
                Err(TrySendError::Disconnected(_)) => return Err(TrySendError::Disconnected(())),
            }
        }
        Ok(())
    }
}

impl TuiActionDispatcher {
    pub(crate) fn spawn(
        action_rx: Receiver<UserAction>,
        event_tx: Sender<TuiEvent>,
        controller: TuiSurfaceTaskControl,
        command_capacity: usize,
        backlog_capacity: usize,
    ) -> io::Result<(Self, Receiver<UserAction>)> {
        if command_capacity == 0 || backlog_capacity == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TUI dispatcher capacities must be greater than zero",
            ));
        }
        let (command_tx, command_rx) = crossbeam_channel::bounded(command_capacity);
        let (shutdown_tx, shutdown_rx) = crossbeam_channel::bounded(1);
        let (finished_tx, finished_rx) = crossbeam_channel::unbounded();
        let (interaction_ack_tx, interaction_ack_rx) =
            crossbeam_channel::bounded(INTERACTION_ACK_CAPACITY);
        let handle = thread::Builder::new()
            .name("deepanvil-tui-action-dispatcher".to_string())
            .spawn(move || {
                run_dispatcher(
                    action_rx,
                    event_tx,
                    command_tx,
                    interaction_ack_tx,
                    (shutdown_rx, finished_rx),
                    controller,
                    backlog_capacity,
                )
            })?;
        Ok((
            Self {
                shutdown_tx,
                handle: Some(handle),
                interaction_ack_rx,
                finished_tx,
            },
            command_rx,
        ))
    }

    pub(crate) fn shutdown(&mut self) -> io::Result<()> {
        let Some(handle) = self.handle.take() else {
            return Ok(());
        };
        let _ = self.shutdown_tx.try_send(());
        handle
            .join()
            .map_err(|_| io::Error::other("TUI action dispatcher panicked during shutdown"))
    }

    pub(crate) fn interaction_ack_receiver(&self) -> Receiver<InteractionResponseAck> {
        self.interaction_ack_rx.clone()
    }
}

impl Drop for TuiActionDispatcher {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

fn run_dispatcher(
    action_rx: Receiver<UserAction>,
    event_tx: Sender<TuiEvent>,
    command_tx: Sender<UserAction>,
    interaction_ack_tx: Sender<InteractionResponseAck>,
    notifications: (Receiver<()>, Receiver<crate::hosted_child::FinishedTask>),
    surface_control: TuiSurfaceTaskControl,
    backlog_capacity: usize,
) {
    // Keep the frozen mutation inventory's historical receiver name while the
    // concrete value is the runtime-surface-only control.
    let controller = surface_control;
    let (shutdown_rx, finished_rx) = notifications;
    let finish = |notice: crate::hosted_child::FinishedTask| {
        if let Some(view) = controller.view() {
            view.handle(
                crate::hosted_child::HostedChildAction::Finished(notice),
                &controller,
            );
        }
    };
    let mut pending = DispatcherPending {
        commands: VecDeque::with_capacity(backlog_capacity),
        event: None,
    };
    let terminal_reads = TerminalReads::start(&controller, &event_tx);
    'dispatch: loop {
        match pending.flush_event(&event_tx) {
            Ok(()) => {}
            Err(TrySendError::Full(())) => {
                crossbeam_channel::select! {
                    recv(shutdown_rx) -> _ => break,
                    default(Duration::from_millis(2)) => {}
                }
                continue;
            }
            Err(TrySendError::Disconnected(())) => break,
        }

        while let Some(action) = pending.commands.pop_front() {
            match command_tx.try_send(action) {
                Ok(()) => {}
                Err(TrySendError::Full(action)) => {
                    pending.commands.push_front(action);
                    break;
                }
                Err(TrySendError::Disconnected(_)) => break 'dispatch,
            }
        }

        if pending.commands.is_empty() {
            crossbeam_channel::select! {
                recv(finished_rx) -> notice => { if let Ok(notice) = notice { finish(notice); } },
                recv(shutdown_rx) -> _ => break,
                recv(action_rx) -> action => {
                    let Ok(action) = action else { break };
                    if !route_action(
                        action,
                        &command_tx,
                        &event_tx,
                        &interaction_ack_tx,
                        &controller,
                        &mut pending,
                        backlog_capacity,
                        &terminal_reads,
                    ) {
                        break;
                    }
                }
            }
        } else {
            crossbeam_channel::select! {
                recv(finished_rx) -> notice => { if let Ok(notice) = notice { finish(notice); } },
                recv(shutdown_rx) -> _ => break,
                recv(action_rx) -> action => {
                    let Ok(action) = action else { break };
                    if !route_action(
                        action,
                        &command_tx,
                        &event_tx,
                        &interaction_ack_tx,
                        &controller,
                        &mut pending,
                        backlog_capacity,
                        &terminal_reads,
                    ) {
                        break;
                    }
                }
                default(Duration::from_millis(2)) => {}
            }
        }
    }
    controller.shutdown();
}

fn route_action(
    action: UserAction,
    command_tx: &Sender<UserAction>,
    event_tx: &Sender<TuiEvent>,
    interaction_ack_tx: &Sender<InteractionResponseAck>,
    surface_control: &TuiSurfaceTaskControl,
    pending: &mut DispatcherPending,
    backlog_capacity: usize,
    terminal_reads: &TerminalReads,
) -> bool {
    // See `run_dispatcher`: this alias is typed surface presentation state, not
    // the legacy operation controller.
    let controller = surface_control;
    if let Some(target) = action.submission_target().cloned() {
        if target.is_agent_view() {
            let result = if let Some(view) = controller.view() {
                view.send_to_agent(&target, action)
            } else {
                Err(crate::hosted_view::MessageRefused {
                    action: Box::new(action),
                    message: crate::hosted_view::FINISHED_AGENT.to_owned(),
                    invalid_input: false,
                })
            };
            return match result {
                Ok(()) => true,
                Err(refused) => deliver_dispatcher_outcome(
                    event_tx,
                    pending,
                    if refused.invalid_input {
                        reject_action(*refused.action, false, refused.message)
                    } else {
                        reject_stamped_action(*refused.action, refused.message)
                    },
                ),
            };
        }
        if controller
            .view()
            .is_some_and(|view| !view.accepts_dispatch(&target, controller))
        {
            return deliver_dispatcher_outcome(
                event_tx,
                pending,
                reject_stamped_action(action, "the conversation is unavailable".to_owned()),
            );
        }
    }
    if matches!(
        action,
        UserAction::SetModel(_)
            | UserAction::GoalPause
            | UserAction::AlarmControl(_)
            | UserAction::ScheduleCommand(_)
            | UserAction::StopTask {
                origin: deepanvil_runtime::surface::StopOrigin::AgentsPanel,
                ..
            }
            | UserAction::ForegroundTask { .. }
    ) && let Some(reason) = controller
        .view()
        .and_then(|view| view.command_refusal(&action))
    {
        return deliver_dispatcher_outcome(
            event_tx,
            pending,
            if let UserAction::SetModel(encoded) = &action
                && let Some(id) = crate::hosted_settings::QueuedSettings::reply_id(encoded)
            {
                TuiEvent::SettingsReply {
                    id,
                    result: Err(reason.to_string()),
                }
            } else {
                action.command_refused(reason.to_string())
            },
        );
    }
    match action {
        UserAction::SetModel(encoded) => {
            let encoded = controller.stamp_settings_action(encoded);
            if !controller.try_apply_active_settings(&encoded) {
                match enqueue_action(
                    UserAction::SetModel(encoded),
                    command_tx,
                    &mut pending.commands,
                    backlog_capacity,
                ) {
                    EnqueueResult::Queued => {}
                    EnqueueResult::Disconnected => return false,
                    EnqueueResult::Overflow(action) => {
                        return reject_overflowed_action(event_tx, pending, action);
                    }
                }
            }
        }
        UserAction::RespondToInteraction { key, response } => {
            // The frozen mutation inventory retains the historical `broker`
            // family name. This alias is the typed surface control itself; it
            // owns no waiter or response state.
            let broker = surface_control;
            let result = broker.respond(&key, &response);
            let ack = interaction_response_ack(key, result);
            match interaction_ack_tx.try_send(ack) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    let _ =
                        event_tx.try_send(TuiEvent::Error(INTERACTION_ACK_OVERFLOW.to_string()));
                }
                Err(TrySendError::Disconnected(_)) => return false,
            }
        }
        UserAction::Interrupt => match controller.interrupt_current() {
            Ok(_) => {}
            Err(error) => {
                if !deliver_dispatcher_outcome(
                    event_tx,
                    pending,
                    TuiEvent::OperationRejected(error.to_string()),
                ) {
                    return false;
                }
            }
        },
        UserAction::BackgroundCurrentTurn => {
            controller.request_background_current();
        }
        UserAction::PasteImages {
            request_id,
            request,
        } => {
            dispatch_image_paste(request_id, request, event_tx);
        }
        UserAction::QueuePrompt {
            target,
            prompt,
            bindings,
            images,
        } => {
            match controller.queue_prompt(
                prompt.clone(),
                bindings.clone(),
                crate::composer_images::ComposerImageState::image_inputs(&images),
            ) {
                Ok(Some(snapshot)) => {
                    let _ = event_tx.try_send(at_submission_attachment(
                        &target,
                        TuiEvent::PromptQueueUpdated(snapshot),
                    ));
                }
                Ok(None) => match enqueue_action(
                    UserAction::QueuePrompt {
                        target,
                        prompt,
                        bindings,
                        images,
                    },
                    command_tx,
                    &mut pending.commands,
                    backlog_capacity,
                ) {
                    EnqueueResult::Queued => {}
                    EnqueueResult::Disconnected => return false,
                    EnqueueResult::Overflow(action) => {
                        return reject_overflowed_action(event_tx, pending, action);
                    }
                },
                Err(error) => {
                    return deliver_dispatcher_outcome(
                        event_tx,
                        pending,
                        TuiEvent::SubmissionRejected {
                            routing_refusal: queue_routing_refusal(&error),
                            token: None,
                            reset_turn: false,
                            queued_id: None,
                            prompt,
                            bindings,
                            images,
                            message: format!("runtime prompt queue failed: {error:?}"),
                        },
                    );
                }
            }
        }
        UserAction::SubmitNow {
            target,
            prompt,
            bindings,
            images,
        } => match controller.submit_now(
            prompt.clone(),
            bindings.clone(),
            crate::composer_images::ComposerImageState::image_inputs(&images),
        ) {
            Ok(crate::operation_controller::SubmitNowOutcome::Steered) => {
                if !deliver_dispatcher_outcome(
                    event_tx,
                    pending,
                    at_submission_attachment(&target, TuiEvent::PromptSteered { prompt }),
                ) {
                    return false;
                }
            }
            Ok(crate::operation_controller::SubmitNowOutcome::Queued(snapshot)) => {
                let _ = event_tx.try_send(at_submission_attachment(
                    &target,
                    TuiEvent::PromptQueueUpdated(snapshot),
                ));
            }
            Ok(crate::operation_controller::SubmitNowOutcome::NoActiveOperation) => {
                match enqueue_action(
                    UserAction::SubmitNow {
                        target,
                        prompt,
                        bindings,
                        images,
                    },
                    command_tx,
                    &mut pending.commands,
                    backlog_capacity,
                ) {
                    EnqueueResult::Queued => {}
                    EnqueueResult::Disconnected => return false,
                    EnqueueResult::Overflow(action) => {
                        return reject_overflowed_action(event_tx, pending, action);
                    }
                }
            }
            Err(error) => {
                return deliver_dispatcher_outcome(
                    event_tx,
                    pending,
                    TuiEvent::SubmissionRejected {
                        routing_refusal: queue_routing_refusal(&error),
                        token: None,
                        reset_turn: false,
                        queued_id: None,
                        prompt,
                        bindings,
                        images,
                        message: format!("runtime prompt queue failed: {error:?}"),
                    },
                );
            }
        },
        UserAction::PromptQueueControl(action, target) => {
            let deleted_id = match &action {
                deepanvil_runtime::prompt_queue::PromptQueueAction::Delete { id, .. } => {
                    Some(id.clone())
                }
                _ => None,
            };
            match controller.prompt_queue_action(action.clone()) {
                Ok(Some(snapshot)) => {
                    let _ = event_tx.try_send(at_submission_attachment(
                        &target,
                        TuiEvent::PromptQueueControlUpdated {
                            deleted_id,
                            snapshot,
                        },
                    ));
                }
                Ok(None) => match enqueue_action(
                    UserAction::PromptQueueControl(action, target),
                    command_tx,
                    &mut pending.commands,
                    backlog_capacity,
                ) {
                    EnqueueResult::Queued => {}
                    EnqueueResult::Disconnected => {
                        let _ = event_tx.try_send(TuiEvent::OperationRejected(
                            "TUI command queue is disconnected; queue control rejected".to_string(),
                        ));
                        return false;
                    }
                    EnqueueResult::Overflow(action) => {
                        return reject_overflowed_action(event_tx, pending, action);
                    }
                },
                Err(error) => {
                    let _ = event_tx.try_send(TuiEvent::OperationRejected(error.to_string()));
                }
            }
        }
        UserAction::AlarmControl(action) => {
            if let Some(thread) = controller.runtime_thread() {
                if let Err(error) = thread.alarm_control(action) {
                    return deliver_dispatcher_outcome(
                        event_tx,
                        pending,
                        TuiEvent::AlarmControlRejected(error.to_string()),
                    );
                }
            } else {
                match enqueue_action(
                    UserAction::AlarmControl(action),
                    command_tx,
                    &mut pending.commands,
                    backlog_capacity,
                ) {
                    EnqueueResult::Queued => {}
                    EnqueueResult::Disconnected => {
                        let _ = event_tx.try_send(TuiEvent::AlarmControlRejected(
                            deepanvil_runtime::AlarmError::RuntimeUnavailable.to_string(),
                        ));
                        return false;
                    }
                    EnqueueResult::Overflow(action) => {
                        return reject_overflowed_action(event_tx, pending, action);
                    }
                }
            }
        }
        UserAction::ReadSchedule(request) => {
            let thread = controller.main_runtime();
            return deliver_dispatcher_outcome(
                event_tx,
                pending,
                read_schedule(thread.as_ref(), request),
            );
        }
        UserAction::ScheduleCommand(command) => {
            if let Some(thread) = controller.runtime_thread() {
                return deliver_dispatcher_outcome(
                    event_tx,
                    pending,
                    apply_schedule_command(Some(&thread), command),
                );
            }
            match enqueue_action(
                UserAction::ScheduleCommand(command),
                command_tx,
                &mut pending.commands,
                backlog_capacity,
            ) {
                EnqueueResult::Queued => {}
                EnqueueResult::Disconnected => {
                    let _ = event_tx.try_send(TuiEvent::ScheduleCommandRejected(
                        deepanvil_runtime::schedules::ScheduleError::NotAttached.to_string(),
                    ));
                    return false;
                }
                EnqueueResult::Overflow(action) => {
                    return reject_overflowed_action(event_tx, pending, action);
                }
            }
        }
        UserAction::GoalPause => match controller.pause_current_goal() {
            Ok(true) => {
                if !deliver_dispatcher_outcome(
                    event_tx,
                    pending,
                    TuiEvent::CommandAccepted(crate::protocol::OptimisticCommand::GoalPause),
                ) {
                    return false;
                }
            }
            Ok(false) => {
                match enqueue_action(
                    UserAction::GoalPause,
                    command_tx,
                    &mut pending.commands,
                    backlog_capacity,
                ) {
                    EnqueueResult::Queued => {}
                    EnqueueResult::Disconnected => return false,
                    EnqueueResult::Overflow(action) => {
                        return reject_overflowed_action(event_tx, pending, action);
                    }
                }
            }
            Err(error) => {
                let _ = event_tx.try_send(TuiEvent::OperationRejected(error.to_string()));
            }
        },
        UserAction::StopTask {
            task_id,
            origin,
            target,
        } => {
            if deepanvil_runtime::tasks::TaskRecord::is_scheduled_run_id(&task_id) {
                let runtime = match origin {
                    deepanvil_runtime::surface::StopOrigin::AgentsPanel => Ok(controller.main_runtime()),
                    deepanvil_runtime::surface::StopOrigin::AgentConversation => controller
                        .view()
                        .zip(target.as_ref())
                        .ok_or_else(|| "the conversation is unavailable".to_owned())
                        .and_then(|(view, target)| view.conversation_stop_parent(target, &task_id))
                        .map(Some),
                };
                let result = match runtime {
                    Ok(Some(thread)) => {
                        stop_scheduled_run(&thread, &task_id, origin, target.as_ref())
                    }
                    Ok(None) => {
                        TuiEvent::OperationRejected("the conversation is unavailable".to_owned())
                    }
                    Err(text) => TuiEvent::CommandRefused { text, action: None },
                };
                return deliver_dispatcher_outcome(event_tx, pending, result);
            }
            let main_sender = controller.view().map(|view| view.main_sender());
            let projection_tx = main_sender.as_ref().unwrap_or(event_tx);
            match controller.stop_background_task(&task_id, origin, target.as_ref(), projection_tx)
            {
                Ok(Some((projection, disposition))) => {
                    let label = crate::background_tasks::task_notice_label(
                        &projection.workflow_tasks,
                        &task_id,
                    );
                    let _ = projection_tx
                        .try_send(TuiEvent::SurfaceProjectionSynced(Box::new(projection)));
                    if !deliver_dispatcher_outcome(
                        event_tx,
                        pending,
                        if origin == deepanvil_runtime::surface::StopOrigin::AgentConversation
                            && disposition
                                == crate::surface_client::TaskStopDisposition::AlreadyEnded
                        {
                            TuiEvent::CommandRefused {
                                text: crate::hosted_view::FINISHED_AGENT.to_owned(),
                                action: None,
                            }
                        } else {
                            TuiEvent::Notice(disposition.notice(&label))
                        },
                    ) {
                        return false;
                    }
                }
                Ok(None) => match enqueue_action(
                    UserAction::StopTask {
                        task_id,
                        origin,
                        target,
                    },
                    command_tx,
                    &mut pending.commands,
                    backlog_capacity,
                ) {
                    EnqueueResult::Queued => {}
                    EnqueueResult::Disconnected => return false,
                    EnqueueResult::Overflow(action) => {
                        return reject_overflowed_action(event_tx, pending, action);
                    }
                },
                Err(error) => {
                    if !deliver_dispatcher_outcome(event_tx, pending, error.into_event()) {
                        return false;
                    }
                }
            }
        }
        // Background command reads and stops never wait for the controller,
        // which a running turn keeps busy, and never hold up the actions
        // behind them: reads go to their own worker, and each stop, which
        // waits for the process to end, to its own thread.
        UserAction::ReadTerminal(request) => {
            let request = match terminal_reads.send(request) {
                Ok(()) => return true,
                Err(request) => request,
            };
            let result = read_terminal(controller, &request);
            if !deliver_dispatcher_outcome(
                event_tx,
                pending,
                TuiEvent::TerminalRead { request, result },
            ) {
                return false;
            }
        }
        UserAction::StopTerminalTask { task_id } => {
            let stopper = controller.clone();
            let events = event_tx.clone();
            let id = task_id.clone();
            let spawned = thread::Builder::new()
                .name("deepanvil-tui-terminal-stop".to_string())
                .spawn(move || {
                    let result = stop_terminal(&stopper, &id);
                    let _ = events.send(TuiEvent::TerminalStopped {
                        task_id: id,
                        result,
                    });
                });
            if spawned.is_err() {
                let result = stop_terminal(controller, &task_id);
                if !deliver_dispatcher_outcome(
                    event_tx,
                    pending,
                    TuiEvent::TerminalStopped { task_id, result },
                ) {
                    return false;
                }
            }
        }
        UserAction::ReadTaskTranscript(request) => {
            match controller.read_task_transcript(&request) {
                Some(result) => {
                    if !deliver_dispatcher_outcome(
                        event_tx,
                        pending,
                        TuiEvent::TaskTranscriptResult { request, result },
                    ) {
                        return false;
                    }
                }
                None => match enqueue_action(
                    UserAction::ReadTaskTranscript(request),
                    command_tx,
                    &mut pending.commands,
                    backlog_capacity,
                ) {
                    EnqueueResult::Queued => {}
                    EnqueueResult::Disconnected => return false,
                    EnqueueResult::Overflow(action) => {
                        return reject_overflowed_action(event_tx, pending, action);
                    }
                },
            }
        }
        // Showing a child's conversation, or the main one again, changes
        // only what is on screen, so it does not wait for the controller,
        // which a running turn keeps until the turn ends.
        UserAction::FocusChildThread {
            task_id,
            expected_revision,
        } => match controller.view() {
