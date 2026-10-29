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
