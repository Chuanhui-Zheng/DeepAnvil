//! Stateless hosted session snapshot and history event shaping.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crossbeam_channel as mpsc;
use deepanvil_core::approval_types::{ApprovalDecision, ApprovalResolution};
use deepanvil_core::config::HistoryMode;
use deepanvil_core::conversation::{ImageInput, Message, is_internal_image_analysis};
use deepanvil_core::event_schema::{EventEnvelope, EventType};
use deepanvil_core::plan_types::{PlanItem, PlanStatus};
use deepanvil_core::proposed_plan::{ProposedPlanSegment, ProposedPlanStreamParser};
use deepanvil_mcp::{
    McpElicitationHandler, McpElicitationMode, McpElicitationRequest, McpElicitationResponse,
};
use deepanvil_runtime::history;
use deepanvil_runtime::lifecycle::{
    NeedsPerson, RuntimeApprovalHandler, RuntimePermissionRequestHandler, RuntimeUserInputHandler,
    RuntimeUserInputRequest,
};
use deepanvil_runtime::protocol::{PermissionGrantScope, PermissionResponseDecision};
use deepanvil_runtime::runtime_host::{
    PromptQueueInteractionHandlers, RuntimeThreadHandle, RuntimeWake, runtime_wake_for_prompt,
};
use deepanvil_runtime::runtime_permission::{RuntimePermissionRequest, RuntimePermissionResponse};
use deepanvil_runtime::schedules::delivery::PresentedDelivery;
use deepanvil_runtime::surface::RuntimeSurfaceHostHandle;
use deepanvil_runtime::{AlarmHold, AlarmsView};
use std::io;

use crate::attachment_routing::send_attached_event;
use crate::composer_images::ComposerImageState;
use crate::hosted_settings::settings_updated_from_surface;
use crate::operation_controller::TuiSurfaceTaskControl;
use crate::protocol::SessionAttachmentId;
use crate::protocol::{
    TuiEvent, TuiInteractionKind, TuiInteractionResponse, TuiMcpElicitationMode,
    TuiPermissionDecision,
};
use crate::state_reducer::{ALARM_LIMIT_NOTIFICATION, runtime_wake_message};
use crate::surface_actions::TuiSurfaceActions;
use crate::surface_projection::{SessionProjectionPresentation, SurfaceProjectionState};
use crate::transcript_state::ChatMessage;

struct QueueInteractionRoute {
    control: TuiSurfaceTaskControl,
    thread_id: String,
    sender: mpsc::Sender<TuiEvent>,
}

impl QueueInteractionRoute {
    fn await_interaction(
        &self,
        request_id: String,
        kind: TuiInteractionKind,
        event: impl FnOnce(crate::protocol::TuiInteractionKey) -> TuiEvent,
    ) -> io::Result<TuiInteractionResponse> {
        self.control
            .await_queue_interaction(&self.thread_id, &self.sender, request_id, kind, event)
    }

    fn ask_for_approval(
        &self,
        approval: &deepanvil_core::approval_types::ApprovalRequest,
        request: &deepanvil_core::tool_types::ToolRequest,
        mcp_definition_changed: bool,
    ) -> io::Result<ApprovalResolution> {
        let tool = approval
            .tool
            .as_deref()
            .unwrap_or_else(|| request.name.as_str())
            .to_string();
        let response =
            self.await_interaction(approval.id.clone(), TuiInteractionKind::Approval, |key| {
                TuiEvent::ApprovalNeeded {
                    key,
                    tool,
                    target: approval.target.clone().or_else(|| request.target.clone()),
                    preview: approval
                        .preview
                        .clone()
                        .or_else(|| Some(approval.description.clone())),
                    mcp_definition_changed,
                }
            })?;
        match response {
            TuiInteractionResponse::Approval(approved) => Ok(ApprovalResolution {
                id: approval.id.clone(),
                decision: if approved {
                    ApprovalDecision::Allow
                } else {
                    ApprovalDecision::Deny
                },
                reason: if approved {
                    "approved in TUI".to_string()
                } else {
                    "denied in TUI".to_string()
                },
            }),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "queued approval response kind did not match the request",
            )),
        }
    }
}

impl RuntimeApprovalHandler for QueueInteractionRoute {
    fn resolve_interactive(
        &self,
        approval: &deepanvil_core::approval_types::ApprovalRequest,
        request: &deepanvil_core::tool_types::ToolRequest,
    ) -> io::Result<ApprovalResolution> {
        self.ask_for_approval(approval, request, false)
    }

    fn resolve_interactive_if_answerable(
        &self,
        approval: &deepanvil_core::approval_types::ApprovalRequest,
        request: &deepanvil_core::tool_types::ToolRequest,
        why: NeedsPerson,
    ) -> io::Result<ApprovalResolution> {
        self.ask_for_approval(approval, request, why.mcp_definition_changed())
    }
}

impl RuntimePermissionRequestHandler for QueueInteractionRoute {
    fn request_permissions(
        &self,
        request: &RuntimePermissionRequest,
    ) -> io::Result<RuntimePermissionResponse> {
        let response =
            self.await_interaction(request.id.clone(), TuiInteractionKind::Permission, |key| {
                TuiEvent::PermissionApprovalNeeded {
                    key,
                    tool: request.id.clone(),
                    target: None,
                    preview: request.reason.clone(),
                    permission_kind: permission_kind(request),
                }
            })?;
        let decision = match response {
            TuiInteractionResponse::Permission(decision) => decision,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "queued permission response kind did not match the request",
                ));
            }
        };
        let (decision, scope) = match decision {
            TuiPermissionDecision::AllowOnce => (
                PermissionResponseDecision::Allow,
                PermissionGrantScope::Turn,
            ),
            TuiPermissionDecision::AllowSession => (
                PermissionResponseDecision::Allow,
                PermissionGrantScope::Session,
            ),
            TuiPermissionDecision::Deny => {
                (PermissionResponseDecision::Deny, PermissionGrantScope::Turn)
            }
        };
        Ok(RuntimePermissionResponse {
            decision,
            scope,
            permissions: request.permissions.clone(),
            strict_auto_review: false,
        })
    }
}

impl RuntimeUserInputHandler for QueueInteractionRoute {
    fn request_user_input(
        &self,
        request: &RuntimeUserInputRequest,
    ) -> io::Result<Option<deepanvil_runtime::lifecycle::RuntimeUserInputResponse>> {
        let response =
            self.await_interaction(request.id.clone(), TuiInteractionKind::UserInput, |key| {
                TuiEvent::UserInputRequested {
                    key,
                    questionnaire: crate::protocol::TuiUserInputQuestionnaire {
                        questions: request
                            .questions
                            .iter()
                            .map(|question| crate::protocol::TuiUserInputQuestion {
                                id: question.id.clone(),
                                header: question.header.clone(),
                                question: question.question.clone(),
                                options: question
                                    .options
                                    .iter()
                                    .map(|option| crate::protocol::TuiUserInputOption {
                                        label: option.label.clone(),
                                        description: option.description.clone(),
                                        preview: option.preview.clone(),
                                    })
                                    .collect(),
                                multi_select: question.multi_select,
                            })
                            .collect(),
                    },
                }
            })?;
        match response {
            TuiInteractionResponse::UserQuestionnaire(
                crate::protocol::TuiUserInputResponse::Submitted { answers },
            ) => Ok(Some(
                deepanvil_runtime::lifecycle::RuntimeUserInputResponse::Submitted {
                    answers: answers
                        .into_iter()
                        .map(|answer| deepanvil_runtime::lifecycle::RuntimeUserInputAnswer {
                            question_id: answer.question_id,
                            answers: answer.answers,
                        })
                        .collect(),
                },
            )),
            TuiInteractionResponse::UserQuestionnaire(
                crate::protocol::TuiUserInputResponse::Chat { message },
            ) => Ok(Some(
                deepanvil_runtime::lifecycle::RuntimeUserInputResponse::Chat { message },
            )),
            TuiInteractionResponse::UserQuestionnaire(
                crate::protocol::TuiUserInputResponse::Cancelled,
            ) => Ok(None),
            TuiInteractionResponse::UserInput(message) => Ok(Some(
                deepanvil_runtime::lifecycle::RuntimeUserInputResponse::Chat { message },
            )),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "queued user-input response kind did not match the request",
            )),
        }
    }
}

impl McpElicitationHandler for QueueInteractionRoute {
    fn handle_elicitation(
        &self,
        request: McpElicitationRequest,
    ) -> Result<McpElicitationResponse, String> {
        let mode = match request.mode {
            McpElicitationMode::Form => TuiMcpElicitationMode::Form,
            McpElicitationMode::Url => TuiMcpElicitationMode::Url,
        };
        let response = self
            .await_interaction(
                request.id.clone(),
                TuiInteractionKind::McpElicitation,
                |key| TuiEvent::McpElicitationRequested {
                    key,
                    server_name: request.server_name.clone(),
                    mode,
                    message: request.message.clone(),
                    url: request.url.clone(),
                    requested_schema_json: request.requested_schema.as_ref().map(|value| {
                        serde_json::to_string(value).expect("MCP schema is serializable")
                    }),
                },
            )
            .map_err(|error| error.to_string())?;
        match response {
            TuiInteractionResponse::McpElicitation {
                accepted: true,
                content_json,
            } => {
                let content = serde_json::from_str(content_json.as_deref().unwrap_or("{}"))
                    .map_err(|error| format!("invalid queued MCP elicitation content: {error}"))?;
                Ok(McpElicitationResponse::accept(content))
            }
            TuiInteractionResponse::McpElicitation {
                accepted: false, ..
            } => Ok(McpElicitationResponse::decline()),
            _ => Err("queued MCP elicitation response kind did not match the request".to_string()),
        }
    }
}

fn permission_kind(
    request: &RuntimePermissionRequest,
) -> deepanvil_runtime::runtime_permission::RuntimePermissionRequestKind {
    if request
        .permissions
        .network
        .as_ref()
        .is_some_and(|network| network.enabled == Some(true) || !network.domains.is_empty())
    {
        return deepanvil_runtime::runtime_permission::RuntimePermissionRequestKind::NetworkBlock;
    }
    deepanvil_runtime::runtime_permission::RuntimePermissionRequestKind::CapabilityBoundary
}

/// The script of a `run_script` request, to follow the request's own event.
fn runtime_event_script(event: &EventEnvelope) -> Option<TuiEvent> {
    if event.event_type != EventType::ToolCallRequested {
        return None;
    }
    let string = |key: &str| event.payload.get(key).and_then(|value| value.as_str());
    if string("name")? != crate::script_run::SCRIPT_TOOL {
        return None;
    }
    Some(TuiEvent::ToolScript {
        id: string("id")?.to_string(),
        script: crate::script_run::script_from_arguments(string("raw_arguments")?)?,
    })
}

fn runtime_event_to_tui(event: &EventEnvelope) -> Option<TuiEvent> {
    let string = |key: &str| event.payload.get(key).and_then(|value| value.as_str());
    match event.event_type {
        EventType::TurnStarted => Some(match string("turn_id") {
            Some(turn_id) => TuiEvent::RuntimeTurnStarted {
                turn_id: turn_id.to_string(),
                wake: string("prompt").and_then(runtime_wake_for_prompt),
            },
            None => TuiEvent::TurnStarted {
                started_at_ms: None,
                turn: event
                    .payload
                    .get("turn")
                    .and_then(|value| value.as_u64())
                    .unwrap_or_default() as u32,
                task: None,
            },
        }),
        EventType::AssistantReasoningDelta => {
            Some(TuiEvent::ReasoningDelta(string("text")?.to_string()))
        }
        EventType::AssistantMessageDelta => {
            Some(TuiEvent::MessageDelta(string("text")?.to_string()))
        }
        EventType::ContextCompactionStarted => Some(TuiEvent::CompactionStarted),
        EventType::ContextCompacted => Some(TuiEvent::Compacted {
            before_messages: event
                .payload
                .get("before_messages")
                .and_then(|value| value.as_u64())
                .unwrap_or_default() as usize,
            after_messages: event
                .payload
                .get("after_messages")
                .and_then(|value| value.as_u64())
                .unwrap_or_default() as usize,
            reason: string("reason").unwrap_or_default().to_string(),
            strategy: string("strategy").unwrap_or_default().to_string(),
            collapsed_messages: event
                .payload
                .get("collapsed_messages")
                .and_then(|value| value.as_u64())
                .unwrap_or_default() as usize,
            status_text: string("status_text").unwrap_or_default().to_string(),
        }),
        EventType::ModelResponseCompleted => serde_json::from_value::<
            deepanvil_core::thread_item_projection::CompletedModelResponse,
        >(event.payload.clone())
        .ok()
        .map(|response| {
            TuiEvent::AssistantResponseCompleted(
                response.assistant_content,
                response.assistant_reasoning,
            )
        }),
        EventType::ToolCallProgress => Some(TuiEvent::ToolCallProgress {
            id: string("id")?.to_string(),
            name: string("name").map(str::to_string),
            arguments_bytes: event
                .payload
                .get("arguments_bytes")
                .and_then(|value| value.as_u64())
                .unwrap_or_default() as usize,
        }),
        EventType::ToolOutputDelta => Some(TuiEvent::ToolOutputDelta {
            id: string("id")?.to_string(),
            chunk: string("chunk")?.to_string(),
        }),
        EventType::ToolCallRequested => {
            let name = string("name")?;
            let target = string("raw_arguments")
                .and_then(|arguments| alarm_or_schedule_row_target(name, arguments))
                .or_else(|| string("target").map(str::to_string));
            Some(TuiEvent::tool_requested(
                string("id")?.to_string(),
                name.to_string(),
                target,
                string("raw_arguments"),
            ))
        }
        EventType::ToolCallCompleted => Some(TuiEvent::ToolCompleted {
            id: string("id")?.to_string(),
            name: string("name")?.to_string(),
            status: string("status").unwrap_or("completed").to_string(),
            output: string("output")
                .or_else(|| string("error"))
                .unwrap_or_default()
                .to_string(),
            diff: string("diff").map(str::to_string),
            kind: string("kind").map(str::to_string),
        }),
        // Subagent presentation is reduced once through the runtime surface and
        // reaches the TUI as SurfaceProjectionSynced. Mapping these raw events
        // would create a second ordering domain for the same dock state.
        EventType::SubagentStarted | EventType::SubagentProgress | EventType::SubagentCompleted => {
            None
        }
        EventType::WorkflowTasksUpdated | EventType::TaskStatusUpdated => None,
        EventType::PlanUpdated => serde_json::from_value(event.payload.clone()).ok().map(
            |plan: deepanvil_core::plan_types::UpdatePlanArgs| TuiEvent::PlanUpdated {
                explanation: plan.explanation,
                plan: plan.plan,
            },
        ),
        EventType::SessionCompleted => Some(TuiEvent::SessionCompleted {
            status: string("status").unwrap_or("failed").to_string(),
        }),
        EventType::Error => Some(TuiEvent::Error(
            string("message")
                .unwrap_or("runtime operation failed")
                .to_string(),
        )),
        _ => None,
    }
}

const WATCH_POLL_INTERVAL: Duration = Duration::from_millis(20);

fn start_prompt_queue_watcher(
    mut queue_updates: tokio::sync::watch::Receiver<
        deepanvil_runtime::prompt_queue::PromptQueueSnapshot,
    >,
    event_sink: Arc<Mutex<Option<mpsc::Sender<TuiEvent>>>>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    spawn: impl FnOnce(Box<dyn FnOnce() + Send>) -> std::io::Result<()>,
) {
    let watcher_event_sink = event_sink.clone();
    let watcher_stop = stop.clone();
    let watcher = Box::new(move || {
        while !watcher_stop.load(std::sync::atomic::Ordering::Acquire) {
            match queue_updates.has_changed() {
                Ok(true) => {
                    let snapshot = queue_updates.borrow_and_update().clone();
                    let queue_events = watcher_event_sink
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .clone();
                    if let Some(queue_events) = queue_events
                        && queue_events
                            .send(TuiEvent::PromptQueueUpdated(snapshot))
                            .is_err()
                    {
                        watcher_stop.store(true, std::sync::atomic::Ordering::Release);
                        break;
                    }
                }
                Ok(false) => std::thread::sleep(WATCH_POLL_INTERVAL),
                Err(_) => break,
            }
        }
    });
    if let Err(error) = spawn(watcher) {
        stop.store(true, std::sync::atomic::Ordering::Release);
        if let Some(event_tx) = event_sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
        {
            let _ = event_tx.send(TuiEvent::Error(format!(
                "failed to start prompt queue watcher: {error}"
            )));
        }
    }
}

fn start_alarms_watcher(
    mut updates: tokio::sync::watch::Receiver<AlarmsView>,
    event_sink: Arc<Mutex<Option<mpsc::Sender<TuiEvent>>>>,
    stop: Arc<AtomicBool>,
    notify: impl Fn(&str, &str) + Send + 'static,
    spawn: impl FnOnce(Box<dyn FnOnce() + Send>) -> io::Result<()>,
) {
    let first = updates.borrow_and_update().clone();
    let mut previous_hold = first.hold;
    let attached_sender = |sink: &Mutex<Option<mpsc::Sender<TuiEvent>>>, stop: &AtomicBool| {
        let sender = sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // The stop token is set before the shared sink is rebound.
        if stop.load(Ordering::Acquire) {
            None
        } else {
            sender.clone()
        }
    };
    if let Some(sender) = attached_sender(&event_sink, &stop)
        && sender.send(TuiEvent::AlarmsUpdated(Some(first))).is_err()
    {
        stop.store(true, Ordering::Release);
        return;
    }
    let watcher_sink = event_sink.clone();
    let watcher_stop = stop.clone();
    let watcher = Box::new(move || {
        while !watcher_stop.load(Ordering::Acquire) {
            match updates.has_changed() {
                Ok(true) => {
                    let view = updates.borrow_and_update().clone();
                    let limit_reached =
                        view.hold == Some(AlarmHold::Limit) && previous_hold != view.hold;
                    previous_hold = view.hold;
                    if let Some(sender) = attached_sender(&watcher_sink, &watcher_stop) {
                        let projection = sender.send(TuiEvent::AlarmsUpdated(Some(view)));
                        if projection.is_err()
                            || (limit_reached && sender.send(TuiEvent::AlarmLimitReached).is_err())
                        {
                            watcher_stop.store(true, Ordering::Release);
                            break;
                        }
                    }
                    if limit_reached && !watcher_stop.load(Ordering::Acquire) {
                        notify("DeepAnvil", ALARM_LIMIT_NOTIFICATION);
                    }
                }
                Ok(false) => {}
                Err(_) => break,
            }
            std::thread::sleep(WATCH_POLL_INTERVAL);
        }
    });
    if let Err(error) = spawn(watcher)
        && let Some(sender) = attached_sender(&event_sink, &stop)
    {
        stop.store(true, Ordering::Release);
        let _ = sender.send(TuiEvent::Error(format!(
            "failed to start alarms watcher: {error}"
        )));
    }
}

#[cfg(test)]
#[test]
fn recurring_schedule_watcher_projects_initial_and_changed_views() {
    let store = deepanvil_runtime::schedules::ScheduleStore::restore(None, None);
    let (sender, events) = mpsc::unbounded();
    let stop = Arc::new(AtomicBool::new(false));
    let mut worker = None;
    start_schedules_watcher(
        store.subscribe(),
        Arc::new(Mutex::new(Some(sender))),
        stop.clone(),
        |watcher| {
            worker = Some(std::thread::spawn(watcher));
            Ok(())
        },
    );
    let expect = |view| {
        assert!(
            matches!(events.recv_timeout(Duration::from_secs(2)).unwrap(), TuiEvent::SchedulesUpdated(Some(actual)) if actual == view)
        )
    };
    expect(store.view());
    crate::surfaces::schedule::tests::create_task(&store, "Daily digest", 10);
    expect(store.view());
    stop.store(true, Ordering::Release);
    worker.unwrap().join().unwrap();
}

fn start_schedules_watcher(
    mut updates: tokio::sync::watch::Receiver<deepanvil_runtime::schedules::SchedulesView>,
    event_sink: Arc<Mutex<Option<mpsc::Sender<TuiEvent>>>>,
    stop: Arc<AtomicBool>,
    spawn: impl FnOnce(Box<dyn FnOnce() + Send>) -> io::Result<()>,
) {
    let send = |sink: &Mutex<Option<mpsc::Sender<TuiEvent>>>, stop: &AtomicBool, event| {
        let sender = sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if !stop.load(Ordering::Acquire)
            && let Some(sender) = sender.as_ref()
            && sender.send(event).is_err()
        {
            stop.store(true, Ordering::Release);
        }
    };
    let initial = updates.borrow_and_update().clone();
    send(
        &event_sink,
        &stop,
        TuiEvent::SchedulesUpdated(Some(initial)),
    );
    if stop.load(Ordering::Acquire) {
        return;
    }
    let watcher_sink = event_sink.clone();
    let watcher_stop = stop.clone();
    if let Err(error) = spawn(Box::new(move || {
        while !watcher_stop.load(Ordering::Acquire) {
            match updates.has_changed() {
                Ok(true) => send(
                    &watcher_sink,
                    &watcher_stop,
                    TuiEvent::SchedulesUpdated(Some(updates.borrow_and_update().clone())),
                ),
                Ok(false) => {}
                Err(_) => break,
            }
            std::thread::sleep(WATCH_POLL_INTERVAL);
        }
    })) {
        send(
            &event_sink,
            &stop,
            TuiEvent::Error(format!("failed to start schedules watcher: {error}")),
        );
    }
}

fn start_deliveries_watcher(
    mut updates: tokio::sync::watch::Receiver<Arc<[PresentedDelivery]>>,
    control: TuiSurfaceTaskControl,
    stop: Arc<AtomicBool>,
) -> io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("deepanvil-tui-deliveries".into())
        .spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let deliveries = updates.borrow_and_update().clone();
                if !control.hand_off_deliveries(&stop, &deliveries) {
                    return;
                }
                loop {
                    match updates.has_changed() {
                        Ok(true) => break,
                        Ok(false) if !stop.load(Ordering::Acquire) => {
                            std::thread::sleep(WATCH_POLL_INTERVAL);
                        }
                        _ => return,
                    }
                }
            }
        })
}

pub(crate) fn announce_runtime_ready(
    thread: &RuntimeThreadHandle,
    event_tx: &mpsc::Sender<TuiEvent>,
    control: &TuiSurfaceTaskControl,
) {
    let watcher_stop = control.bind_prompt_queue_runtime(thread.clone(), event_tx);
    // `/mcp` acts on the thread's servers from now on, so the MCP servers
    // that started with the TUI, should the thread have taken them, are its
    // own: no moment comes between when neither has them.
    control.hand_over_prestart_mcp(thread);
    let route = Arc::new(QueueInteractionRoute {
        control: control.clone(),
        thread_id: thread.thread_id().to_owned(),
        sender: event_tx.clone(),
    });
    thread.set_prompt_queue_interaction_handlers(PromptQueueInteractionHandlers {
        approval: Some(route.clone()),
        permission: Some(route.clone()),
        user_input: Some(route.clone()),
        mcp_elicitation: Some(route),
    });
    observe_prompt_queue(thread, event_tx, control);
    let _ = event_tx.send(TuiEvent::MentionRuntimeReady(thread.typed_surface()));
    if let Ok(snapshot) = thread.prompt_queue(deepanvil_runtime::prompt_queue::PromptQueueAction::List) {
        let _ = event_tx.send(TuiEvent::PromptQueueUpdated(snapshot));
    }
    if let (Some(stop), Some(updates)) = (&watcher_stop, thread.subscribe_deliveries())
        && let Err(error) = start_deliveries_watcher(updates, control.clone(), stop.clone())
    {
        let _ = event_tx.send(TuiEvent::Error(format!(
            "failed to start deliveries watcher: {error}"
        )));
    }
    if let (Some(stop), Some(updates)) = (&watcher_stop, thread.subscribe_alarms()) {
        let notification_control = control.clone();
        start_alarms_watcher(
            updates,
            control.prompt_queue_event_sender(),
            stop.clone(),
            move |title, message| {
                if notification_control.desktop_notifications_enabled() {
                    let _ = deepanvil_runtime::notify::notify(title, message);
                }
            },
            |watcher| {
                std::thread::Builder::new()
                    .name("deepanvil-tui-alarms".to_string())
                    .spawn(watcher)
                    .map(|_| ())
            },
        );
    } else {
        let _ = event_tx.send(TuiEvent::AlarmsUpdated(
            thread.alarms().map(|store| store.view()),
        ));
    }
    if let (Some(stop), Some(updates)) = (&watcher_stop, thread.subscribe_schedules()) {
        start_schedules_watcher(
            updates,
            control.prompt_queue_event_sender(),
            stop.clone(),
            |watcher| {
                std::thread::Builder::new()
                    .name("deepanvil-tui-schedules".into())
                    .spawn(watcher)
                    .map(|_| ())
            },
        );
    } else {
        let _ = event_tx.send(TuiEvent::SchedulesUpdated(
            thread.schedules().map(|store| store.view()),
        ));
    }
    if let Some(watcher_stop) = watcher_stop {
        start_prompt_queue_watcher(
            thread.subscribe_prompt_queue(),
            control.prompt_queue_event_sender(),
            watcher_stop,
            |watcher| {
                std::thread::Builder::new()
                    .name("deepanvil-tui-prompt-queue".to_string())
                    .spawn(watcher)
                    .map(|_| ())
            },
        );
    }
    let actions = TuiSurfaceActions::new(thread.typed_surface());
    match actions.read_snapshot() {
        Ok(snapshot) => {
            match settings_updated_from_surface(&snapshot.settings.effective) {
                Ok(event) => {
                    let _ = event_tx.send(event);
                }
                Err(error) => {
                    let _ = event_tx.send(TuiEvent::OperationRejected(error));
                }
            }
            let _ = event_tx.send(TuiEvent::SurfaceProjectionSynced(Box::new(
                SurfaceProjectionState::from_surface_snapshot(&snapshot)
                    .with_local_mcp_configs(&thread.mcp_registry()),
            )));
            for warning in thread.startup_warnings() {
                let _ = event_tx.send(TuiEvent::StartupWarning(warning.clone()));
            }
            // The MCP servers' warnings come once none is still connecting:
            // those their startup left, however often the thread is shown
            // again.
            let mcp_warnings_tx = event_tx.clone();
            thread.on_mcp_warnings(move |warnings| {
                for warning in warnings {
                    let _ = mcp_warnings_tx.send(TuiEvent::StartupWarning(warning));
                }
            });
        }
        Err(error) => {
            let _ = event_tx.send(TuiEvent::Error(format!(
                "failed to project the active conversation: {error}"
            )));
        }
    }
}

fn observe_prompt_queue(
    thread: &RuntimeThreadHandle,
    event_tx: &mpsc::Sender<TuiEvent>,
    control: &TuiSurfaceTaskControl,
) {
    let runtime_events = event_tx.clone();
    let raw: Arc<dyn deepanvil_core::event_sink::EventObserver> =
        Arc::new(move |event: &EventEnvelope| {
            if let Some(projected) = runtime_event_to_tui(event) {
                let _ = runtime_events.send(projected);
                if event.event_type == EventType::ModelResponseCompleted
                    && let Some(reason) = event.payload.get("cut_short")
                    && let Ok(reason) = serde_json::from_value(reason.clone())
                {
                    let _ = runtime_events.send(TuiEvent::AssistantReplyKept(reason));
                }
                if let Some(script) = runtime_event_script(event) {
                    let _ = runtime_events.send(script);
                }
            }
            Ok(())
        });
    let (send, follows) = std::sync::mpsc::channel();
    let relay = event_tx.clone();
    let control = control.clone();
    let owner = thread.clone();
    match std::thread::Builder::new()
        .name("deepanvil-tui-queue-presentation".into())
        .spawn(move || {
            let errors = relay.clone();
            dispatch_queue_follows(
                follows,
                move |follow| {
                    if let Err(error) = crate::surface_client::follow_queue_operation(
                        follow, &owner, &control, &relay,
                    ) {
                        let _ = relay.send(TuiEvent::Error(error.to_string()));
                    }
                },
                &errors,
            );
        }) {
        Ok(_) => thread.set_prompt_queue_surface_observer(raw, send),
        Err(error) => {
            let _ = event_tx.send(TuiEvent::Error(format!(
                "cannot follow queued operations: {error}"
            )));
        }
    }
}

pub(crate) fn dispatch_queue_follows(
    follows: std::sync::mpsc::Receiver<deepanvil_runtime::runtime_host::QueueSurfaceFollow>,
    run: impl Fn(deepanvil_runtime::runtime_host::QueueSurfaceFollow) + Clone + Send + 'static,
    errors: &mpsc::Sender<TuiEvent>,
) {
    for follow in follows {
        let run = run.clone();
        if let Err(error) = std::thread::Builder::new()
            .name("deepanvil-tui-follow-operation".into())
            .spawn(move || run(follow))
        {
            let _ = errors.send(TuiEvent::Error(error.to_string()));
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum HistoryTarget {
    Conversation,
    Side,
}

pub(crate) fn read_hosted_projection_batch(
    thread: &RuntimeThreadHandle,
    target: HistoryTarget,
) -> Result<(SurfaceProjectionState, HostedConversation), String> {
    TuiSurfaceActions::new(thread.typed_surface())
        .read_snapshot()
        .map(|snapshot| hosted_projection_batch_from_snapshot(thread, &snapshot, target))
        .map_err(|error| error.to_string())
}

pub(crate) fn hosted_projection_batch_from_snapshot(
    thread: &RuntimeThreadHandle,
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
    target: HistoryTarget,
) -> (SurfaceProjectionState, HostedConversation) {
    let projection = SurfaceProjectionState::from_surface_snapshot(snapshot)
        .with_local_mcp_configs(&thread.mcp_registry());
    let mut conversation = HostedConversation::from_snapshot(snapshot, target, &projection);
    if let Some(session_id) = thread.session_id()
        && let Ok(transcript) = load_saved_history_fallback(session_id)
    {
        conversation.messages = match target {
            HistoryTarget::Conversation => saved_and_projected_rows(snapshot, &transcript),
            HistoryTarget::Side => messages_of(with_saved_details(
                crate::surface_projection::positioned_history_from_surface_items(snapshot),
                SavedTurns::read(&transcript),
            )),
        };
    } else if matches!(target, HistoryTarget::Conversation)
        && thread.session_id().is_none()
        && let Some(feed) = thread.subscribe_deliveries()
    {
        let deliveries = feed.borrow();
        if !deliveries.is_empty() {
            conversation.messages = place_deliveries(
                crate::surface_projection::positioned_history_from_surface_snapshot(snapshot),
                deliveries.iter().map(|delivery| (delivery, None, 0)),
            );
        }
    }
    if let Some(message) =
        crate::surface_projection::latest_terminal_message(snapshot, &conversation.messages)
    {
        conversation.messages.push(message);
    }
    (projection, conversation)
}

pub(crate) struct HostedConversation {
    pub(crate) agent_lines: crate::subagent_lines::AnnouncedAgentLines,
    pub(crate) messages: Vec<ChatMessage>,
    pub(crate) plan: Option<(Option<String>, Vec<PlanItem>)>,
}

impl HostedConversation {
    pub(crate) fn from_snapshot(
        snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
        target: HistoryTarget,
        projection: &SurfaceProjectionState,
    ) -> Self {
        let (messages, agent_lines) = match target {
            HistoryTarget::Conversation => (
                crate::surface_projection::history_messages_from_surface_snapshot(snapshot),
                crate::subagent_lines::AnnouncedAgentLines::from_tasks(&projection.workflow_tasks),
            ),
            HistoryTarget::Side => (
                crate::surface_projection::history_messages_from_surface_items(
                    &snapshot.items,
                    &snapshot.tools,
                ),
                Default::default(),
            ),
        };
        Self {
            messages,
            plan: snapshot_plan(snapshot),
            agent_lines,
        }
    }

    pub(crate) fn into_rewound_event(
        self,
        cursor: deepanvil_runtime::surface::SurfaceCursor,
    ) -> TuiEvent {
        TuiEvent::ConversationRewound {
            cursor,
            agent_lines: self.agent_lines,
            messages: self.messages,
            plan: self.plan,
        }
    }

    pub(crate) fn into_event(self, label: Option<&str>) -> TuiEvent {
        let Self {
            messages,
            plan,
            agent_lines,
        } = self;
        match label {
            Some(label) => TuiEvent::HistoryLoaded {
                agent_lines,
                messages,
                plan: None,
                label: label.to_owned(),
            },
            None => TuiEvent::ConversationReprojected {
                agent_lines,
                messages,
                plan,
            },
        }
    }
}

pub(crate) fn project_hosted_thread_attached(
    projection: SurfaceProjectionState,
    conversation: HostedConversation,
    label: Option<&str>,
    attachment: SessionAttachmentId,
    root_event_tx: &mpsc::Sender<TuiEvent>,
) -> Result<(), String> {
    let cursor = projection.cursor.clone();
    send_attached_event(
        root_event_tx,
        attachment,
        TuiEvent::SessionProjectionReset(Box::new(projection)),
    )
    .map_err(|error| error.to_string())?;
    send_attached_event(root_event_tx, attachment, conversation.into_event(label))
        .map_err(|error| error.to_string())?;
    send_attached_event(
        root_event_tx,
        attachment,
        TuiEvent::BackgroundReplySnapshot(cursor),
    )
    .map_err(|error| error.to_string())
}

fn snapshot_plan(
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
) -> Option<(Option<String>, Vec<PlanItem>)> {
    if snapshot.plan.items.is_empty() && snapshot.plan.explanation.is_none() {
        None
    } else {
        Some((
            snapshot
                .plan
                .explanation
                .as_ref()
                .map(|text| text.as_str().to_string()),
            snapshot
                .plan
                .items
                .iter()
                .map(|item| PlanItem {
                    step: item.step.as_str().to_string(),
                    status: match item.status {
                        deepanvil_runtime::surface::SurfacePlanStatus::Pending => PlanStatus::Pending,
                        deepanvil_runtime::surface::SurfacePlanStatus::InProgress => {
                            PlanStatus::InProgress
                        }
                        deepanvil_runtime::surface::SurfacePlanStatus::Completed => {
                            PlanStatus::Completed
                        }
                    },
                })
                .collect(),
        ))
    }
}

pub(crate) fn emit_typed_history_snapshot(
    thread: &RuntimeThreadHandle,
    mode: &HistoryMode,
    session_presentation: Option<SessionProjectionPresentation>,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> Result<(), String> {
    let actions = TuiSurfaceActions::new(thread.typed_surface());
    let snapshot = actions.read_snapshot().map_err(|error| error.to_string())?;
    emit_history_from_snapshot(&snapshot, mode, session_presentation, event_tx)
}

fn emit_history_from_snapshot(
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
    mode: &HistoryMode,
    session_presentation: Option<SessionProjectionPresentation>,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> Result<(), String> {
    let mut messages = crate::surface_projection::history_messages_from_surface_snapshot(snapshot);
    let mut plan = snapshot_plan(snapshot);
    if snapshot.items.is_empty()
        && let HistoryMode::Resume(selector) | HistoryMode::Fork(selector) = mode
    {
        let transcript = load_saved_history_fallback(selector)?;
        messages = saved_and_projected_rows(snapshot, &transcript);
        if plan.is_none() {
            plan = transcript.plan;
        }
    } else if let HistoryMode::Resume(selector) | HistoryMode::Fork(selector) = mode
        && let Ok(transcript) = load_saved_history_fallback(selector)
    {
        messages = saved_and_projected_rows(snapshot, &transcript);
    }
    let label = if matches!(mode, HistoryMode::Fork(_)) {
        "Forked saved conversation."
    } else {
        "Resumed saved conversation."
    };
    let projection = SurfaceProjectionState::from_surface_snapshot(snapshot);
    event_tx
        .send(TuiEvent::HistoryLoaded {
            agent_lines: crate::subagent_lines::AnnouncedAgentLines::from_tasks(
                &projection.workflow_tasks,
            ),
            messages,
            plan,
            label: label.to_string(),
        })
        .map_err(|error| error.to_string())?;
    event_tx
        .send(TuiEvent::BackgroundReplySnapshot(snapshot.cursor.clone()))
        .map_err(|error| error.to_string())?;
    event_tx
        .send(TuiEvent::SurfaceProjectionSynced(Box::new(
            match session_presentation {
                Some(presentation) => projection.with_session_presentation(presentation),
                None => projection,
            },
        )))
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// The rows of the conversation read back from its saved file and its
/// surface: first the saved messages no item of the surface stands for,
/// such as the turns a fork took over or those of a conversation saved
/// before turns were committed to the surface, then the rows of the
/// surface, with what only the saved conversation holds. Which saved
/// messages come first is found by turn and message id, so each saved
/// message and delivery shows once, in the order it was saved. Of those
/// saved messages, only what the live conversation showed a row for gets
/// one: context DeepAnvil pinned, such as a remembered note or an agent's
/// context, gets none (see `deepanvil_runtime::saved_view::is_drawn`).
fn saved_and_projected_rows(
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
    transcript: &history::SessionTranscript,
) -> Vec<ChatMessage> {
    let shown: HashSet<_> = snapshot
        .items
        .iter()
        .filter_map(crate::surface_projection::item_turn_id)
        .collect();
    // The saved messages before the first one in a turn on the surface.
    // When none is in such a turn, the file does not say where the surface's
    // rows begin, and they stay as the surface shows them.
    let mut earlier =
        deepanvil_runtime::saved_view::read_conversation_before_turns(transcript, |turn| {
            shown.contains(turn)
        })
        .ok()
        .flatten();
    if earlier.is_none() && shown.is_empty() {
        // No turn is on the surface: no item stands for a message the view
        // draws.
        earlier = (snapshot.items.is_empty()
            || transcript
                .messages
                .iter()
                .any(deepanvil_runtime::saved_view::is_drawn))
        .then(|| transcript.clone());
    }
    let Some(earlier) = earlier else {
        return project_saved_deliveries(snapshot, transcript, &HashSet::new());
    };
    let shown_earlier: HashSet<String> = earlier
        .deliveries
        .iter()
        .map(|entry| entry.delivery.id.clone())
        .collect();
    let mut rows = HistoryReplay::default().drawn_only().convert_transcript(
        earlier.messages,
        earlier
            .deliveries
            .into_iter()
            .map(|entry| (entry.message, entry.delivery)),
    );
    rows.extend(project_saved_deliveries(
        snapshot,
        transcript,
        &shown_earlier,
    ));
    rows
}

/// The rows of the surface, with the saved deliveries other than those in
/// `shown_earlier` among them.
fn project_saved_deliveries(
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
    transcript: &history::SessionTranscript,
    shown_earlier: &HashSet<String>,
) -> Vec<ChatMessage> {
    // A file it cannot read cuts no turn: the rows stay as the surface has
    // them.
    let cut_inside = deepanvil_runtime::thread_store::turns_cut_inside_by_rewinds(&transcript.path)
        .unwrap_or_default();
    let rows = with_saved_details(
        crate::surface_projection::positioned_history_after_rewinds(snapshot, &cut_inside),
        SavedTurns::read(transcript),
    );
    if transcript
        .deliveries
        .iter()
        .all(|entry| shown_earlier.contains(&entry.delivery.id))
    {
        return messages_of(rows);
    }
    let mut raw_positions = None;
    let deliveries = transcript
        .deliveries
        .iter()
        .filter(|entry| !shown_earlier.contains(&entry.delivery.id))
        .map(|entry| {
            let saved_text = transcript.messages[entry.message].content_str();
            let raw_position = if entry.delivery.surface_seq.is_none() {
                // Older records carry a raw message index. Count the drawn raw
                // rows before it so invisible messages do not move the slot.
                let positions = raw_positions.get_or_insert_with(|| {
                    let mut count = 0;
                    let mut rows = HistoryReplay::default().drawn_only().convert_transcript(
                        transcript.messages.clone(),
                        transcript
                            .deliveries
                            .iter()
                            .map(|entry| (entry.message, entry.delivery.clone())),
                    );
                    remove_delivered_alarm_wake_notes(&mut rows);
                    rows.into_iter()
                        .filter_map(|row| match row {
                            ChatMessage::Delivery(delivery) => Some((delivery.id, count)),
                            _ => {
                                count += 1;
                                None
                            }
                        })
                        .collect::<HashMap<_, _>>()
                });
                positions
                    .get(&entry.delivery.id)
                    .copied()
                    .unwrap_or_default()
            } else {
                0
            };
            (&entry.delivery, saved_text, raw_position)
        });
    place_deliveries(rows, deliveries)
}

fn messages_of(rows: Vec<crate::surface_projection::PositionedHistoryRow<'_>>) -> Vec<ChatMessage> {
    rows.into_iter().map(|row| row.message).collect()
}

fn place_deliveries<'a>(
    rows: Vec<crate::surface_projection::PositionedHistoryRow<'_>>,
    deliveries: impl IntoIterator<Item = (&'a PresentedDelivery, Option<&'a str>, usize)>,
) -> Vec<ChatMessage> {
    let mut insertions = vec![Vec::new(); rows.len() + 1];
    let mut replaced = vec![false; rows.len()];
    let mut seen = HashSet::new();
    for (delivery, saved_text, raw_position) in deliveries {
        if !seen.insert(&delivery.id) {
            continue;
        }
        let index = if let Some(index) = rows.iter().enumerate().position(|(index, row)| {
            !replaced[index] && row.system_text.is_some() && row.system_text == saved_text
        }) {
            replaced[index] = true;
            index
        } else if let Some(seq) = delivery.surface_seq {
            rows.iter()
                .rposition(|row| row.position.is_some_and(|position| position <= seq))
                .map_or(0, |index| index + 1)
        } else {
            raw_position.min(rows.len())
        };
        insertions[index].push(ChatMessage::Delivery(delivery.clone()));
    }
    let mut result = Vec::with_capacity(rows.len() + seen.len());
    for (index, row) in rows.into_iter().enumerate() {
        result.append(&mut insertions[index]);
        if !replaced[index] {
            result.push(row.message);
        }
    }
    result.append(insertions.last_mut().expect("trailing insertion slot"));
    result
}

/// Leaves out each alarm's note next to the alarm it announces, as the view
/// does. History is read back with the note in place, since it marks where
/// the alarm's turn began; only what shows rows without counting messages,
/// such as a preview, leaves it out here.
pub(crate) fn remove_delivered_alarm_wake_notes(rows: &mut Vec<ChatMessage>) {
    *rows = crate::transcript_state::shown_history(std::mem::take(rows));
}

/// The rows read back from the surface, with what only the saved
/// conversation holds: the images sent with each prompt, and the result
/// each finished workflow's turn read. A row takes them from the messages
/// saved in its own turn.
fn with_saved_details<'a>(
    rows: Vec<crate::surface_projection::PositionedHistoryRow<'a>>,
    mut saved: SavedTurns,
) -> Vec<crate::surface_projection::PositionedHistoryRow<'a>> {
    let mut enriched = Vec::with_capacity(rows.len());
    for mut row in rows {
        let Some(turn_id) = row.turn_id else {
            enriched.push(row);
            continue;
        };
        if matches!(&row.message, ChatMessage::System { text, .. }
                if text == crate::state_reducer::WORKFLOW_RESULT_NOTE)
            && let Some(note) = saved.workflow_notes.get(turn_id)
        {
            row.message = note.clone();
        }
        let images = match &row.message {
            ChatMessage::User(text) => saved
                .images
                .get_mut(turn_id)
                .and_then(std::collections::VecDeque::pop_front)
                .filter(|images| !images.is_empty())
                .map(|images| ComposerImageState::restore_from_inputs(text, images).1),
            _ => None,
        };
        let position = row.position;
        enriched.push(row);
        enriched.extend(images.into_iter().flatten().map(|attachment| {
            crate::surface_projection::PositionedHistoryRow {
                message: ChatMessage::Image(attachment.preview()),
                position,
                system_text: None,
                turn_id: Some(turn_id),
            }
        }));
    }
    enriched
}

/// What the saved conversation holds for the rows of each turn.
#[derive(Default)]
struct SavedTurns {
    /// The images sent with each of the person's messages, in the order
    /// they were saved.
    images:
        HashMap<deepanvil_core::thread_identity::TurnId, std::collections::VecDeque<Vec<ImageInput>>>,
    /// The note the live run showed for a finished workflow's turn.
    workflow_notes: HashMap<deepanvil_core::thread_identity::TurnId, ChatMessage>,
}

impl SavedTurns {
    /// Reads them from the file; a file it cannot read gives none, and the
    /// rows stay as the surface has them.
    fn read(transcript: &history::SessionTranscript) -> Self {
        deepanvil_runtime::saved_view::read_saved_messages(&transcript.path)
            .map(Self::from_messages)
            .unwrap_or_default()
    }

    fn from_messages(messages: Vec<deepanvil_runtime::saved_view::SavedMessage>) -> Self {
        let mut saved = Self::default();
        let mut results = SavedWorkflowResults::default();
        for deepanvil_runtime::saved_view::SavedMessage {
            turn_id, message, ..
        } in messages
        {
            let note = results.note_for(&message);
            let Some(turn_id) = turn_id else {
                continue;
            };
            match (note, message) {
                (Some(note), _) => {
                    saved.workflow_notes.insert(turn_id, note);
                }
                // The prompt of a turn the thread woke for is shown as a
                // note, not as the person's message.
                (None, Message::User { content, .. })
                    if runtime_wake_for_prompt(&content).is_some() => {}
                (None, Message::User { images, .. }) => {
                    saved.images.entry(turn_id).or_default().push_back(images);
                }
                (None, _) => {}
            }
        }
        saved
    }
}

pub(crate) fn load_saved_history_fallback(
    selector: &str,
) -> Result<history::SessionTranscript, String> {
    RuntimeSurfaceHostHandle::load_saved_session(selector)
        .map_err(|error| format!("failed to load saved conversation {selector}: {error}"))
}

pub(crate) fn typed_history_startup_eligible(
    mode: &HistoryMode,
    _preloaded: &Arc<Mutex<Option<history::SessionTranscript>>>,
) -> bool {
    let HistoryMode::Resume(selector) = mode else {
        return false;
    };
    selector == "latest" || looks_like_uuid_session_id(selector)
}

pub(crate) fn looks_like_uuid_session_id(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
}

pub(crate) fn emit_empty_history_snapshot(event_tx: &mpsc::Sender<TuiEvent>, label: &str) {
    let _ = event_tx.send(TuiEvent::HistoryLoaded {
        agent_lines: Default::default(),
        messages: Vec::new(),
        plan: None,
        label: label.to_string(),
    });
}

#[cfg(test)]
pub(crate) fn chat_message_from_history(message: Message) -> Option<ChatMessage> {
    chat_messages_from_history(message, |_| false)
        .into_iter()
        .next()
}

fn chat_messages_from_history(
    message: Message,
    has_later_result: impl Fn(&str) -> bool,
) -> Vec<ChatMessage> {
    match message {
        Message::System { .. } => Vec::new(),
        Message::User {
            content, images, ..
        } => {
            if let Some(wake) = runtime_wake_for_prompt(&content) {
                return vec![runtime_wake_message(wake)];
            }
            // A persisted image-analysis record is runtime context, not a
            // turn the user took: the runtime's rewindable-user predicate
            // skips it too, so skipping it here keeps their ordinals equal.
            if images.is_empty() && is_internal_image_analysis(&content) {
                return Vec::new();
            }
            let content = deepanvil_core::external_content::unmark(&content);
            let (visible, attachments) = ComposerImageState::restore_from_inputs(&content, images);
            let mut messages = vec![ChatMessage::User(visible)];
            messages.extend(
                attachments
                    .iter()
                    .map(|attachment| ChatMessage::Image(attachment.preview())),
            );
            messages
        }
        Message::Assistant {
            content,
            reasoning_content,
            tool_calls,
            cut_short,
            ..
        } => {
            if let Some(content) = content.filter(|text| !text.trim().is_empty()) {
                let mut messages = Vec::new();
                if cut_short.is_some()
                    && let Some(text) = reasoning_content.filter(|text| !text.trim().is_empty())
                {
                    messages.push(ChatMessage::Reasoning {
                        text,
                        expanded: false,
                    });
                }
                messages.push(ChatMessage::Assistant(content));
                if let Some(reason) = cut_short {
                    messages.push(ChatMessage::AssistantCutShort(reason));
                }
                messages
            } else if let Some(reasoning) = reasoning_content.filter(|text| !text.trim().is_empty())
            {
                vec![ChatMessage::Reasoning {
                    text: reasoning,
                    expanded: false,
                }]
            } else {
                let names = tool_calls
                    .iter()
                    .filter(|tool| !has_later_result(&tool.id))
                    .map(|tool| tool.function_name.as_str())
                    .collect::<Vec<_>>();
                if names.is_empty() {
                    return Vec::new();
                }
                let names = names.join(", ");
                vec![ChatMessage::System {
                    text: format!("Previous assistant requested tools: {names}"),
                    expanded: false,
                }]
            }
        }
        Message::Tool {
            tool_call_id,
            content,
            terminal,
            ..
        } => {
            let status = terminal
                .as_ref()
                .map(|terminal| terminal.status.as_str())
                .unwrap_or("completed")
                .to_string();
            let kind = terminal
                .as_ref()
                .and_then(|terminal| serde_json::to_value(terminal.kind).ok())
                .and_then(|value| value.as_str().map(str::to_string));
            // The model read external text marked as data; people see it as
            // it came.
            let mut output = deepanvil_core::external_content::unmark(&content).into_owned();
            if output.is_empty()
                && let Some(error) = terminal
                    .as_ref()
                    .and_then(|terminal| terminal.error.as_ref())
            {
                output = error.clone();
            }
            if status == "indeterminate" && !output.contains("Inspect external state") {
                if !output.is_empty() {
                    output.push('\n');
                }
                output.push_str("State is unknown. Inspect external state before retrying.");
            }
            vec![ChatMessage::ToolCall {
                id: tool_call_id.clone(),
                name: format!("tool:{tool_call_id}"),
                target: None,
                status,
                output: (!output.is_empty()).then_some(output),
                diff: None,
                kind,
                memory_heading: None,
                expanded: false,
            }]
        }
    }
}

/// Stateful history → transcript conversion. Assistant messages announce tool
/// calls (id, name, arguments); the matching tool result only carries the id,
/// so the name and target have to be remembered across messages.
#[derive(Default)]
pub(crate) struct HistoryReplay {
    tool_names: HashMap<String, HistoryToolCall>,
    saved_diffs: HashMap<String, history::SavedToolDiff>,
    /// The script of each `run_script` call not yet answered, if its
    /// arguments held one.
    scripts: HashMap<String, Option<String>>,
    workflow_results: SavedWorkflowResults,
    /// Whether a message the live conversation showed no row for gets none
    /// (see [`HistoryReplay::drawn_only`]).
    drawn_only: bool,
    background_reply_label: Option<String>,
}

/// Reads a saved conversation in order for the finished workflows its
/// turns answered: the notice a turn's opening delivers comes before the
/// prompt DeepAnvil wrote for the turn.
#[derive(Default)]
struct SavedWorkflowResults {
    held: Option<deepanvil_runtime::workflow_notice::WorkflowResultNotice>,
}

impl SavedWorkflowResults {
    /// The note shown for `message` when it is the prompt of a finished
    /// workflow's turn: the note the live run showed, from the notice
    /// delivered since the last user message.
    fn note_for(&mut self, message: &Message) -> Option<ChatMessage> {
        match message {
            Message::System { content, .. } => {
                if let Some(notice) =
                    deepanvil_runtime::workflow_notice::WorkflowResultNotice::from_model_notice(content)
                {
                    self.held = Some(notice);
                }
                None
            }
            Message::User { content, .. }
                if runtime_wake_for_prompt(content) == Some(RuntimeWake::WorkflowResult) =>
            {
                Some(crate::state_reducer::saved_workflow_result_note(
                    self.held.take().as_ref(),
                ))
            }
            Message::User { .. } => {
                self.held = None;
                None
            }
            _ => None,
        }
    }
}

struct HistoryToolCall {
    name: String,
    target: Option<String>,
    memory_heading: Option<String>,
}

pub(crate) fn alarm_or_schedule_row_target(name: &str, arguments: &str) -> Option<String> {
    deepanvil_core::alarm_display::alarm_row_target(name, arguments)
        .or_else(|| schedule_row_target(name, arguments))
}

/// Describe a schedule call whose wire name and argument shape match the built-in.
fn schedule_row_target(name: &str, raw_arguments: &str) -> Option<String> {
    if name != "schedule" {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(raw_arguments).ok()?;
    let args = value.as_object()?;
    let action = args.get("action")?.as_str()?;
    let edits = matches!(action, "create" | "update");
    let accepts_id = matches!(action, "update" | "pause" | "resume" | "run_now" | "delete");
    if !args.iter().all(|(key, value)| {
        value.is_null()
            || match key.as_str() {
                "action" => true,
                "id" => accepts_id && value.is_string(),
                "name" | "prompt" | "mode" | "model" => edits && value.is_string(),
                "every" => {
                    edits
                        && value.as_object().is_some_and(|rule| {
                            rule.len() == 2
                                && rule.get("n").is_some_and(serde_json::Value::is_u64)
                                && rule.get("unit").is_some_and(serde_json::Value::is_string)
                        })
                }
                "at" => {
                    edits
                        && value.as_object().is_some_and(|rule| {
                            rule.get("time").is_some_and(serde_json::Value::is_string)
                                && rule.iter().all(|(key, value)| match key.as_str() {
                                    "time" => true,
                                    "days" => {
                                        value.is_null() || value.is_string() || value.is_array()
                                    }
                                    _ => false,
                                })
                        })
                }
                "run_limit_minutes" | "failure_limit" => edits && value.is_u64(),
                _ => false,
            }
    }) {
        return None;
    }
    let every = args.get("every").is_some_and(serde_json::Value::is_object);
    let at = args.get("at").is_some_and(serde_json::Value::is_object);
    match action {
        "create" if every != at => {
            args.get("prompt")?.as_str()?;
            let name = args.get("name")?.as_str()?;
            let name = name.split_whitespace().collect::<Vec<_>>().join(" ");
            Some(format!("create · {name}"))
        }
        "update" if every && at => None,
        "update" | "pause" | "resume" | "run_now" | "delete" => {
            let id = args.get("id")?.as_str().filter(|id| !id.is_empty())?;
            let label = if action == "run_now" {
                "run now"
            } else {
                action
            };
            Some(format!("{label} {id}"))
        }
        "list" => Some("list".to_owned()),
        _ => None,
    }
}

fn tool_target_from_arguments(name: &str, arguments: &str) -> Option<String> {
    if let Some(target) = alarm_or_schedule_row_target(name, arguments) {
        return Some(target);
    }
    let value: serde_json::Value = serde_json::from_str(arguments).ok()?;
    let key = match name {
        "bash" | "bash_wait" => "command",
        "grep" | "glob" => "pattern",
        "subagent" => "description",
        "ask_user_question" => return None,
        _ => "path",
    };
    value.get(key).and_then(|v| v.as_str()).map(str::to_string)
}

impl HistoryReplay {
    pub(crate) fn with_saved_diffs(saved_diffs: HashMap<String, history::SavedToolDiff>) -> Self {
        Self {
            saved_diffs,
            ..Self::default()
        }
    }

    /// No row for a saved message the live conversation showed none for:
    /// context DeepAnvil pinned or wrote outside a turn's prompt (see
    /// `deepanvil_runtime::saved_view::is_drawn`). Each message is still read in
    /// order, so the rows after it are what they were.
    pub(crate) fn drawn_only(mut self) -> Self {
        self.drawn_only = true;
        self
    }

    pub(crate) fn convert_all(self, history: Vec<Message>) -> Vec<ChatMessage> {
        self.convert_transcript(history, std::iter::empty())
    }

    pub(crate) fn convert_transcript(
        mut self,
        history: Vec<Message>,
        deliveries: impl IntoIterator<Item = (usize, PresentedDelivery)>,
    ) -> Vec<ChatMessage> {
        let mut by_message = HashMap::<_, Vec<_>>::new();
        let mut seen = HashSet::new();
        for (index, delivery) in deliveries {
            if seen.insert(delivery.id.clone()) {
                by_message
                    .entry(index)
                    .or_default()
                    .push(ChatMessage::Delivery(delivery));
            }
        }
        // Collect the last position for each result so an earlier result
        // cannot hide a later call that reused the same ID.
        let last_result_positions: HashMap<_, _> = history
            .iter()
            .enumerate()
            .filter_map(|(position, message)| match message {
                Message::Tool { tool_call_id, .. } => Some((tool_call_id.clone(), position)),
                _ => None,
            })
            .collect();

        history
            .into_iter()
            .enumerate()
            .flat_map(|(position, message)| {
                if let Some(rows) = by_message.remove(&position) {
                    return rows;
                }
                if let Some(prompt) = message.background_reply_prompt() {
                    self.background_reply_label =
                        Some(crate::surface_projection::background_reply_label(prompt));
                    return Vec::new();
                }
                if let Some(label) = self.background_reply_label.take()
                    && let Message::Assistant {
                        content: Some(content),
                        reasoning_content,
                        tool_calls,
                        cut_short,
                        ..
                    } = &message
                    && tool_calls.is_empty()
                {
                    let mut rows = vec![crate::surface_projection::background_reply_rule(label)];
                    if let Some(text) = reasoning_content.as_ref().filter(|text| !text.is_empty()) {
                        rows.push(ChatMessage::Reasoning {
                            text: text.clone(),
                            expanded: false,
                        });
                    }
                    let mut parser = ProposedPlanStreamParser::default();
