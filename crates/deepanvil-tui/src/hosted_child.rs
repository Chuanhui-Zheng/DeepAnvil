//! Live hosted child conversation focus and attachment fencing.
//!
//! A child focus is deliberately resolved from the parent's typed surface on
//! every request.  The TUI never accepts a child thread id from an action, so
//! a stale row cannot redirect the session to an unrelated runtime thread.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use crossbeam_channel as mpsc;
use deepanvil_core::conversation::Message;
use deepanvil_runtime::agent_child::is_delegated_child_context;
use deepanvil_runtime::runtime_host::{RuntimeHostHandle, RuntimeThreadHandle};
use deepanvil_runtime::surface::{
    AttachResult, FreshAttachRequest, RuntimeSurfaceClientHandle, RuntimeSurfaceHandle,
    SurfaceCapability, SurfaceEvent, SurfaceInteractionKind, SurfaceInteractionLifecycle,
    SurfaceOperationId, SurfaceRequestId, SurfaceSnapshot, SurfaceSubagentStatus,
    SurfaceSubscriptionItem, SurfaceTaskId,
};

use crate::attachment_routing::{
    AttachmentRouting, send_attached_event, spawn_attached_event_sender_with_routing,
};
use crate::hosted_session::{
    HistoryTarget, HostedConversation, hosted_projection_batch_from_snapshot,
};
use crate::operation_controller::TuiSurfaceTaskControl;
use crate::protocol::{ScheduleRunRequest, SessionAttachmentId, TuiEvent};
use crate::surface_projection::{SurfaceProjectionState, TuiSurfaceProjection};
use crate::types::SideParentStatus;

pub(crate) struct FocusedAgent {
    task_id: String,
    started_at_ms: Option<u64>,
}

impl FocusedAgent {
    pub(crate) fn from_parent(task_id: &str, parent: &SurfaceSnapshot) -> Self {
        let started_at_ms = parent
            .tasks
            .iter()
            .find(|row| row.task_id.as_str() == task_id)
            .and_then(|row| row.started_at)
            .and_then(|time| u64::try_from(time.get()).ok());
        Self {
            task_id: task_id.to_owned(),
            started_at_ms,
        }
    }

    pub(crate) fn projection(&self, child: &SurfaceSnapshot) -> TuiSurfaceProjection {
        TuiSurfaceProjection::for_child(child, self.started_at_ms)
    }
}

/// A controller-owned attachment pair for an interactive child.
///
/// The child handle is borrowed from the runtime host's live-thread table. It
/// is not reconstructed from a saved-session selector and is not owned by the
/// TUI transcript. The parent remains available so its exact attachment and
/// event sender can be restored on return.
pub(crate) struct HostedChildFocus {
    pub(crate) parent_thread: RuntimeThreadHandle,
    pub(crate) parent_event_tx: mpsc::Sender<TuiEvent>,
    pub(crate) parent_attachment: SessionAttachmentId,
    pub(crate) interactive: Option<(RuntimeThreadHandle, HostedChildEventBridge)>,
    task_id: String,
    bound_thread_id: String,
    pub(crate) child_event_tx: mpsc::Sender<TuiEvent>,
    pub(crate) child_attachment: SessionAttachmentId,
    pub(crate) schedule_run: Option<ScheduleRunRequest>,
}

impl HostedChildFocus {
    pub(crate) fn accepts_stop(
        &self,
        target: &crate::protocol::SubmissionTarget,
        id: &str,
    ) -> bool {
        use crate::protocol::MessageTarget;
        target.attachment == Some(self.child_attachment)
            && matches!(&target.destination, MessageTarget::Agent { owner, task_id, thread }
                if owner == self.parent_thread.thread_id() && task_id == id
                    && task_id == &self.task_id && thread == &self.bound_thread_id)
    }
}

/// Passive typed-surface subscription for a focused child's conversation. The
/// bridge owns no operation control; it only projects committed child batches
/// into the currently attached TUI sender. It follows the child from one
/// operation to the next: the one running when the child was focused, if any,
/// then each the child starts. It ends when it is stopped, when the TUI stops
/// receiving, or when the child's thread closes.
pub(crate) struct HostedChildEventBridge {
    roots: Vec<std::path::PathBuf>,
    main_mcp_subscription: Option<deepanvil_mcp::McpChangeSubscription>,
    stop: Arc<AtomicBool>,
    started: Arc<(Mutex<bool>, Condvar)>,
    handle: Option<JoinHandle<()>>,
    surface: RuntimeSurfaceHandle,
    client: RuntimeSurfaceClientHandle,
    control: TuiSurfaceTaskControl,
}

impl HostedChildEventBridge {
    fn prepare(
        thread: &RuntimeThreadHandle,
        agent: FocusedAgent,
        child_attachment: SessionAttachmentId,
        event_tx: mpsc::Sender<TuiEvent>,
        control: &TuiSurfaceTaskControl,
    ) -> Result<
        (
            Self,
            SurfaceProjectionState,
            HostedConversation,
            Vec<TuiEvent>,
        ),
        String,
    > {
        let surface = thread.surface();
        let attachment = match surface.attach_fresh(FreshAttachRequest {
            request_id: SurfaceRequestId::new(),
            role: deepanvil_runtime::surface::SurfaceAttachmentRole::Tui,
            requested_capabilities: BTreeSet::from([
                SurfaceCapability::ReadSnapshot,
                SurfaceCapability::RespondGrantedInteraction,
            ]),
            interaction_capabilities: child_interaction_capabilities(),
        }) {
            AttachResult::FreshAttached { attachment } => attachment,
            AttachResult::Denied { reason } => {
                return Err(format!(
                    "child live transcript attachment denied: {reason:?}"
                ));
            }
            AttachResult::Unavailable { reason } => {
                return Err(format!(
                    "child live transcript attachment unavailable: {reason:?}"
                ));
            }
            AttachResult::ThreadClosed { .. } => {
                return Err("child live transcript thread is closed".to_string());
            }
            AttachResult::CursorAttached { .. }
            | AttachResult::SnapshotRequired { .. }
            | AttachResult::InvalidCursor { .. } => {
                return Err("child live transcript attachment was not fresh".to_string());
            }
        };
        let client = attachment.client.clone();
        let snapshot = attachment.baseline.snapshot.clone();
        let (initial_projection, conversation) =
            hosted_projection_batch_from_snapshot(thread, &snapshot, HistoryTarget::Conversation);
        let settings = &snapshot.settings.effective;
        let roots = if settings.workspace_roots.is_empty() {
            vec![settings.cwd.as_path().to_owned()]
        } else {
            settings
                .workspace_roots
                .iter()
                .map(|root| root.as_path().to_owned())
                .collect()
        };
        let mut projection = agent.projection(&snapshot);
        let operation_id = snapshot
            .foreground_operation
            .as_ref()
            .filter(|operation| operation.terminal.is_none())
            .map(|operation| operation.operation_id.clone());
        if let Some(operation_id) = operation_id.as_ref() {
            if let Err(error) =
                control.install_focused_child_surface(client.clone(), operation_id.clone())
            {
                detach_child_surface(&surface, &client);
                return Err(error.to_string());
            }
        }
        let initial_interactions = register_requested_interactions(&snapshot, control);
        let Some(subscription) = surface.claim_subscription(&attachment.subscription) else {
            detach_child_surface(&surface, &client);
            if let Some(operation_id) = operation_id.as_ref() {
                control.clear_focused_child_surface(operation_id);
            }
            return Err("child live transcript subscription unavailable".to_string());
        };
        let stop = Arc::new(AtomicBool::new(false));
        let started = Arc::new((Mutex::new(false), Condvar::new()));
        let stop_for_thread = Arc::clone(&stop);
        let started_for_thread = Arc::clone(&started);
        let surface_for_thread = surface.clone();
        let client_for_thread = client.clone();
        let control_for_thread = control.clone();
        let operation_id_for_thread = operation_id.clone();
        let queue = thread.subscribe_prompt_queue();
        let thread_id = thread.thread_id().to_owned();
        let handle = std::thread::Builder::new()
            .name(format!(
                "deepanvil-child-surface-{}",
                thread.thread_id().chars().take(8).collect::<String>()
            ))
            .spawn(move || {
                run_child_surface_bridge(
                    ChildSurfaceReader {
                        subscription,
                        operation_id: operation_id_for_thread,
                        surface: surface_for_thread,
                        client: client_for_thread,
                        queue,
                        thread_id,
                        attachment: child_attachment,
                    },
                    &mut projection,
                    event_tx,
                    stop_for_thread,
                    started_for_thread,
                    control_for_thread,
                    agent,
                );
            })
            .map_err(|error| {
                detach_child_surface(&surface, &client);
                format!("failed to start child live transcript bridge: {error}")
            })?;
        Ok((
            Self {
                roots,
                main_mcp_subscription: None,
                stop,
                started,
                handle: Some(handle),
                surface,
                client,
                control: control.clone(),
            },
            initial_projection,
            conversation,
            initial_interactions,
        ))
    }

    fn start(&self) {
        let (started, wake) = &*self.started;
        if let Ok(mut value) = started.lock() {
            *value = true;
            wake.notify_one();
        }
    }

    fn follow_main_catalog(
        &mut self,
        parent: &RuntimeThreadHandle,
        sender: mpsc::Sender<TuiEvent>,
    ) {
        let registry = parent.mcp_registry();
        let order = Mutex::new(());
        let report = Arc::new(move |registry: &deepanvil_mcp::McpRegistry| {
            let _order = order
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _ = sender.send(TuiEvent::MainMcpCatalogWhileVisiting(
                crate::surface_projection::McpCatalogView::from_registry(registry),
            ));
        });
        self.main_mcp_subscription = Some(registry.subscribe(report.clone()));
        report(&registry);
    }

    pub(crate) fn stop(&mut self) {
        self.main_mcp_subscription = None;
        self.stop.store(true, Ordering::Release);
        self.start();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        self.control.clear_any_focused_child_surface();
    }
}

impl Drop for HostedChildEventBridge {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.start();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        // The worker normally detaches on exit. This is idempotent and also
        // covers a panic before the worker reaches its cleanup path.
        detach_child_surface(&self.surface, &self.client);
        self.control.clear_any_focused_child_surface();
    }
}

struct ChildSurfaceReader {
    subscription: deepanvil_runtime::surface::SurfaceSubscriptionReceiver,
    operation_id: Option<SurfaceOperationId>,
    surface: RuntimeSurfaceHandle,
    client: RuntimeSurfaceClientHandle,
    queue: tokio::sync::watch::Receiver<deepanvil_runtime::prompt_queue::PromptQueueSnapshot>,
    thread_id: String,
    attachment: SessionAttachmentId,
}

fn run_child_surface_bridge(
    reader: ChildSurfaceReader,
    projection: &mut TuiSurfaceProjection,
    event_tx: mpsc::Sender<TuiEvent>,
    stop: Arc<AtomicBool>,
    started: Arc<(Mutex<bool>, Condvar)>,
    control: TuiSurfaceTaskControl,
    agent: FocusedAgent,
) {
    let ChildSurfaceReader {
        mut subscription,
        operation_id,
        surface,
        mut client,
        mut queue,
        thread_id,
        attachment,
    } = reader;
    let publish_queue = |snapshot| {
        send_event(
            &event_tx,
            TuiEvent::ChildQueueUpdated {
                thread_id: thread_id.clone(),
                attachment,
                snapshot,
                edit: None,
            },
        )
    };
    let (started_guard, wake) = &*started;
    let mut started_guard = match started_guard.lock() {
        Ok(guard) => guard,
        Err(_) => {
            detach_child_surface(&surface, &client);
            control.clear_any_focused_child_surface();
            return;
        }
    };
    while !*started_guard && !stop.load(Ordering::Acquire) {
        let result = wake.wait_timeout(started_guard, Duration::from_millis(100));
        started_guard = match result {
            Ok((guard, _)) => guard,
            Err(_) => {
                detach_child_surface(&surface, &client);
                control.clear_any_focused_child_surface();
                return;
            }
        };
    }
    drop(started_guard);
    if stop.load(Ordering::Acquire) {
        detach_child_surface(&surface, &client);
        control.clear_any_focused_child_surface();
        return;
    }

    if publish_queue(queue.borrow_and_update().clone()).is_err() {
        detach_child_surface(&surface, &client);
        control.clear_any_focused_child_surface();
        return;
    }
    for event in projection.hydrate_open_streams() {
        if event_tx.send(event).is_err() {
            detach_child_surface(&surface, &client);
            control.clear_any_focused_child_surface();
            return;
        }
    }
    // The child's operation being followed, if any. The view stays open
    // between operations: a child just created has none yet, and one that
    // finished a turn starts another when it is sent a follow-up.
    let mut followed = operation_id;
    loop {
        if stop.load(Ordering::Acquire) {
            break;
        }
        if matches!(queue.has_changed(), Ok(true))
            && publish_queue(queue.borrow_and_update().clone()).is_err()
        {
            break;
        }
        let Some(item) = subscription.recv_timeout(Duration::from_millis(50)) else {
            continue;
        };
        let end = match item {
            SurfaceSubscriptionItem::Batch { batch } => {
                // Followed before the batch is projected: the projection
                // shows a turn's start and end only for the operation it is
                // focused on, and the child's requests are registered only
                // for the operation installed for it.
                if followed.is_none()
                    && let Some(next) = operation_started_in(&batch)
                {
                    projection.focus_operation(next.clone());
                    // This fails only once the controller is shutting down;
                    // the view, and this bridge with it, goes with it.
                    let _ = control.install_focused_child_surface(client.clone(), next.clone());
                    followed = Some(next);
                }
                let mut end = false;
                for envelope in batch.events.as_slice() {
                    if let SurfaceEvent::Interaction(
                        deepanvil_runtime::surface::InteractionPatch::Requested { interaction },
                    ) = &envelope.event
                        && let Some(event) = control.register_surface_interaction(interaction)
                        && event_tx.send(event).is_err()
                    {
                        end = true;
                        break;
                    }
                }
                match projection.project_typed_batch(&batch) {
                    Ok(events) => {
                        for mut event in events {
                            if let TuiEvent::TurnStarted { started_at_ms, .. } = &mut event {
                                *started_at_ms = agent.started_at_ms;
                            }
                            if event_tx.send(event).is_err() {
                                end = true;
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        let _ = event_tx.send(TuiEvent::Error(format!(
                            "child live transcript projection failed: {error:?}"
                        )));
                        end = true;
                    }
                }
                if let Some(ended) =
                    followed.take_if(|operation_id| operation_ended_in(&batch, operation_id))
                {
                    control.clear_focused_child_surface(&ended);
                }
                end
            }
            SurfaceSubscriptionItem::ProviderRetry {
                operation_id,
                retry,
            } => projection
                .project_provider_retry(&operation_id, retry)
                .is_some_and(|event| event_tx.send(event).is_err()),
            SurfaceSubscriptionItem::Gap { required } => {
                match recover_child_surface(
                    &surface,
                    &mut client,
                    &mut subscription,
                    &mut followed,
                    &mut *projection,
                    &agent,
                    &event_tx,
                    &control,
                ) {
                    Ok(()) => publish_queue(queue.borrow_and_update().clone()).is_err(),
                    Err(error) => {
                        let _ = event_tx.send(TuiEvent::Error(format!(
                            "child live transcript recovery failed after {:?}: {error}",
                            required.reason
                        )));
                        true
                    }
                }
            }
            SurfaceSubscriptionItem::Sealed { .. } => {
                // A child whose last operation ended closes its thread when
                // it is finished: that is the end of its conversation.
                if followed.is_some() {
                    let _ = event_tx.send(TuiEvent::Error(
                        "child live transcript ended before the conversation completed".to_string(),
                    ));
                }
                true
            }
        };
        if end {
            break;
        }
    }
    detach_child_surface(&surface, &client);
    control.clear_any_focused_child_surface();
}

/// The first operation `batch` requests or admits: the one the child starts.
fn operation_started_in(
    batch: &deepanvil_runtime::surface::SurfaceCommitBatch,
) -> Option<SurfaceOperationId> {
    batch
        .events
        .as_slice()
        .iter()
        .find_map(|envelope| match &envelope.event {
            SurfaceEvent::Operation(deepanvil_runtime::surface::OperationPatch::Requested {
                operation,
            }) if operation.terminal.is_none() => Some(operation.operation_id.clone()),
            SurfaceEvent::Operation(deepanvil_runtime::surface::OperationPatch::Admitted {
                operation_id,
                ..
            }) => Some(operation_id.clone()),
            _ => None,
        })
}

fn operation_ended_in(
    batch: &deepanvil_runtime::surface::SurfaceCommitBatch,
    operation_id: &SurfaceOperationId,
) -> bool {
    batch.events.as_slice().iter().any(|envelope| {
        matches!(
            &envelope.event,
            SurfaceEvent::Operation(deepanvil_runtime::surface::OperationPatch::Terminal { record })
                if &record.operation_id == operation_id
        )
    })
}

fn child_interaction_capabilities() -> BTreeSet<SurfaceInteractionKind> {
    BTreeSet::from([
        SurfaceInteractionKind::ToolApproval,
        SurfaceInteractionKind::PermissionRequest,
        SurfaceInteractionKind::UserInput,
        SurfaceInteractionKind::McpElicitation,
    ])
}

fn register_requested_interactions(
    snapshot: &SurfaceSnapshot,
    control: &TuiSurfaceTaskControl,
) -> Vec<TuiEvent> {
    snapshot
        .interactions
        .iter()
        .filter(|interaction| {
            interaction.lifecycle == SurfaceInteractionLifecycle::Requested
                && !crate::surface_client::snapshot_operation_is_terminal(
                    snapshot,
                    &interaction.fence.operation_id,
                )
        })
        .filter_map(|interaction| control.register_surface_interaction(interaction))
        .collect()
}

fn recover_child_surface(
    surface: &RuntimeSurfaceHandle,
    client: &mut RuntimeSurfaceClientHandle,
    subscription: &mut deepanvil_runtime::surface::SurfaceSubscriptionReceiver,
    operation_id: &mut Option<SurfaceOperationId>,
    projection: &mut TuiSurfaceProjection,
    agent: &FocusedAgent,
    event_tx: &mpsc::Sender<TuiEvent>,
    control: &TuiSurfaceTaskControl,
) -> Result<(), String> {
    detach_child_surface(surface, client);
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: deepanvil_runtime::surface::SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::RespondGrantedInteraction,
        ]),
        interaction_capabilities: child_interaction_capabilities(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        AttachResult::Denied { reason } => return Err(format!("attachment denied: {reason:?}")),
        AttachResult::Unavailable { reason } => {
            return Err(format!("attachment unavailable: {reason:?}"));
        }
        AttachResult::ThreadClosed { .. } => return Err("child thread closed".to_string()),
        AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. } => {
            return Err("fresh attachment was not returned".to_string());
        }
    };
    let snapshot = attachment.baseline.snapshot;
    // The child may be between operations; the view then follows none until
    // the child starts its next one.
    let next_operation = snapshot
        .foreground_operation
        .as_ref()
        .filter(|operation| operation.terminal.is_none())
        .map(|operation| operation.operation_id.clone());
    let projection_state = SurfaceProjectionState::from_surface_snapshot(&snapshot);
    let conversation = HostedConversation::from_snapshot(
        &snapshot,
        HistoryTarget::Conversation,
        &projection_state,
    );
    if let Some(previous) = operation_id.take() {
        control.clear_focused_child_surface(&previous);
    }
    *client = attachment.client.clone();
    if let Some(next_operation) = next_operation.as_ref()
        && let Err(error) =
            control.install_focused_child_surface(attachment.client.clone(), next_operation.clone())
    {
        detach_child_surface(surface, &attachment.client);
        return Err(error.to_string());
    }
    *operation_id = next_operation;
    *projection = agent.projection(&snapshot);
    send_event(
        event_tx,
        TuiEvent::ChildProjectionReset {
            task_id: agent.task_id.clone(),
            main_status: None,
            projection: Box::new(projection_state),
            input_context: None,
        },
    )?;
    send_event(event_tx, conversation.into_event(None))?;
    for event in projection.hydrate_open_streams() {
        send_event(event_tx, event)?;
    }
    for event in register_requested_interactions(&snapshot, control) {
        send_event(event_tx, event)?;
    }
    let Some(next_subscription) = surface.claim_subscription(&attachment.subscription) else {
        detach_child_surface(surface, &attachment.client);
        return Err("recovered child subscription unavailable".to_string());
    };
    *subscription = next_subscription;
    Ok(())
}

fn send_event(event_tx: &mpsc::Sender<TuiEvent>, event: TuiEvent) -> Result<(), String> {
    event_tx
        .send(event)
        .map_err(|_| "TUI event receiver closed".to_string())
}

pub(crate) fn project_hosted_child_attached(
    task_id: String,
    parent: &SurfaceSnapshot,
    projection: SurfaceProjectionState,
    conversation: HostedConversation,
    attachment: SessionAttachmentId,
    root_event_tx: &mpsc::Sender<TuiEvent>,
    input_context: Option<crate::protocol::ChildInputContext>,
) -> Result<(), String> {
    send_attached_event(
        root_event_tx,
        attachment,
        TuiEvent::ChildProjectionReset {
            task_id,
            main_status: Some(main_status_for_child(parent)),
            projection: Box::new(projection),
            input_context,
        },
    )
    .map_err(|error| error.to_string())?;
    send_attached_event(root_event_tx, attachment, conversation.into_event(None))
        .map_err(|error| error.to_string())?;
    send_attached_event(
        root_event_tx,
        attachment,
        TuiEvent::MainMcpCatalogWhileVisiting(
            crate::surface_projection::McpCatalogView::from_surface(&parent.mcp_catalog),
        ),
    )
    .map_err(|error| error.to_string())
}

fn detach_child_surface(surface: &RuntimeSurfaceHandle, client: &RuntimeSurfaceClientHandle) {
    let _ = surface.detach(
        client,
        deepanvil_runtime::surface::DetachRequest {
            request_id: SurfaceRequestId::new(),
        },
    );
}

fn main_status_for_child(snapshot: &SurfaceSnapshot) -> SideParentStatus {
    let Some(operation) = snapshot
        .foreground_operation
        .as_ref()
        .filter(|operation| operation.terminal.is_none())
    else {
        return SideParentStatus::Idle;
    };
    let mut status = SideParentStatus::Running;
    for interaction in &snapshot.interactions {
        if interaction.fence.operation_id != operation.operation_id
            || interaction.lifecycle != SurfaceInteractionLifecycle::Requested
        {
            continue;
        }
        match interaction.kind {
            SurfaceInteractionKind::UserInput => return SideParentStatus::NeedsInput,
            SurfaceInteractionKind::ToolApproval
            | SurfaceInteractionKind::PermissionRequest
            | SurfaceInteractionKind::McpElicitation => status = SideParentStatus::NeedsApproval,
            SurfaceInteractionKind::BackgroundApproval => {}
        }
    }
    status
}

pub(crate) struct FinishedTask {
    attachment: SessionAttachmentId,
    task_id: String,
    bound_thread_id: String,
}

pub(crate) fn ended(status: deepanvil_core::task_types::TaskStatus) -> bool {
    use deepanvil_core::task_types::TaskStatus::*;
    matches!(status, Completed | Failed | Cancelled | Stopped | Blocked)
}

impl FinishedTask {
    pub(crate) fn for_view(
        state: &crate::types::AppState,
        rows: &[deepanvil_core::task_types::BackgroundTaskSummary],
    ) -> Option<Self> {
        if state.finished_child {
            return None;
        }
        let task_id = state.conversation_target().task_id()?;
        let row = rows
            .iter()
            .find(|row| row.id == task_id && ended(row.status))?;
        Some(Self {
            attachment: state.active_session_attachment?,
            task_id: row.id.clone(),
            bound_thread_id: row.subagent_child_thread_id.clone()?,
        })
    }
}

pub(crate) enum HostedChildAction {
    Finished(FinishedTask),
    Focus {
        task_id: String,
        expected_revision: u64,
    },
    ScheduleRun(ScheduleRunRequest),
    Return,
}

/// Handle a typed live-child action and update the controller's active thread
/// and attachment sender. This function is intentionally the only place where
/// the runtime-owned child thread id is resolved.
#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_hosted_child_action(
    action: HostedChildAction,
    thread: &mut Option<RuntimeThreadHandle>,
    focus: &mut Option<HostedChildFocus>,
    side_active: bool,
    host: &RuntimeHostHandle,
    root_event_tx: &mpsc::Sender<TuiEvent>,
    event_tx: &mut mpsc::Sender<TuiEvent>,
    session_attachment: &mut SessionAttachmentId,
    attachment_routing: &Arc<Mutex<AttachmentRouting>>,
    control: &TuiSurfaceTaskControl,
) {
    match action {
        HostedChildAction::Finished(FinishedTask {
            attachment,
            task_id,
            bound_thread_id,
        }) => {
            let Some(current) = focus.as_mut().filter(|current| {
                current.child_attachment == attachment
                    && current.task_id == task_id
                    && current.bound_thread_id == bound_thread_id
                    && current.interactive.is_some()
            }) else {
                return;
            };
            let Ok(parent) = read_parent_snapshot(&current.parent_thread) else {
                return;
            };
            let Ok(binding) = child_binding(&parent, &task_id, 0) else {
                return;
            };
            let Some(revision) = finished_revision(&parent, &task_id) else {
                return;
            };
            if binding.child_thread_id != bound_thread_id {
                return;
            }
            let (child, bridge) = current.interactive.take().unwrap();
            drop(bridge);
            show_finished_child(
                current,
                &parent,
                revision,
                Some(&child),
                attachment_routing,
                root_event_tx,
                control,
            );
        }
        HostedChildAction::Focus {
            task_id,
            expected_revision,
        } => focus_child(
            task_id,
            expected_revision,
            None,
            thread,
            focus,
            side_active,
            host,
            root_event_tx,
            event_tx,
            session_attachment,
            attachment_routing,
            control,
        ),
        HostedChildAction::ScheduleRun(request) => {
            let Some(parent) = thread.as_ref().cloned().filter(|parent| {
                !side_active
                    && focus.is_none()
                    && request.attachment == Some(*session_attachment)
                    && request.owner.as_deref() == Some(parent.thread_id())
            }) else {
                return;
            };
            let Some(store) = parent.schedules() else {
                return;
            };
            let live = store
                .view()
                .live
                .into_iter()
                .find(|run| run.task_id == request.task_id && run.run_id == request.run_id);
            if let Some(run) = live
                && parent
                    .task_registry()
                    .get_cached(&run.agent_task_id)
                    .is_some_and(|row| !ended(row.status))
            {
                focus_child(
                    run.agent_task_id,
                    0,
                    Some(request),
                    thread,
                    focus,
                    side_active,
                    host,
                    root_event_tx,
                    event_tx,
                    session_attachment,
                    attachment_routing,
                    control,
                );
                return;
            }
            let session = match store.run_record(&request.task_id, &request.run_id) {
                Ok(Some(record)) => record.run_session,
                Ok(None) => None,
                Err(error) => {
                    reject(event_tx, &error.to_string());
                    return;
                }
            };
            let Some(session) = session.filter(|id| uuid::Uuid::parse_str(id).is_ok()) else {
                return;
            };
            let Ok(snapshot) = read_parent_snapshot(&parent) else {
                return;
            };
            let saved = crate::hosted_session::load_saved_history_fallback(&session)
                .ok()
                .filter(|saved| {
                    saved.meta.session_id == session
                        && saved.meta.parent_id.as_deref() == Some(parent.thread_id())
                });
            let conversation = if saved.is_some() {
                let mut conversation =
                    cold_conversation(parent.thread_id(), &session, saved, Vec::new);
                finish_conversation(&mut conversation, RUN_READ_ONLY);
                conversation
            } else {
                HostedConversation {
                    messages: vec![crate::transcript_state::ChatMessage::System {
                        text: "This run's conversation was removed by deepanvil storage.".into(),
                        expanded: false,
                    }],
                    agent_lines: Default::default(),
                    plan: None,
                }
            };
            let mut finished = HostedChildFocus {
                parent_thread: parent,
                parent_event_tx: event_tx.clone(),
                parent_attachment: *session_attachment,
                interactive: None,
                task_id: request.run_id.clone(),
                bound_thread_id: session,
                child_event_tx: event_tx.clone(),
                child_attachment: *session_attachment,
                schedule_run: Some(request),
            };
            present_finished_child(
                &mut finished,
                &snapshot,
                None,
                conversation,
                None,
                attachment_routing,
                root_event_tx,
                control,
            );
            *focus = Some(finished);
        }
        HostedChildAction::Return => return_to_parent(
            thread,
            focus,
            root_event_tx,
            event_tx,
            session_attachment,
            attachment_routing,
            control,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn focus_child(
    task_id: String,
    expected_revision: u64,
    schedule_run: Option<ScheduleRunRequest>,
    thread: &mut Option<RuntimeThreadHandle>,
    focus: &mut Option<HostedChildFocus>,
    side_active: bool,
    host: &RuntimeHostHandle,
    root_event_tx: &mpsc::Sender<TuiEvent>,
    event_tx: &mut mpsc::Sender<TuiEvent>,
    session_attachment: &mut SessionAttachmentId,
    attachment_routing: &Arc<Mutex<AttachmentRouting>>,
    control: &TuiSurfaceTaskControl,
) {
    if side_active {
        reject(
            event_tx,
            "live child focus is unavailable in a side conversation",
        );
        return;
    }
    if focus.is_some() {
        reject(event_tx, "a live child conversation is already focused");
        return;
    }
    let Some(parent_thread) = thread.as_ref().cloned() else {
        reject(
            event_tx,
            "focus a main conversation before selecting a child",
        );
        return;
    };

    let parent_snapshot = match read_parent_snapshot(&parent_thread) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            reject(event_tx, &format!("failed to read parent surface: {error}"));
            return;
        }
    };
    let scheduled = deepanvil_runtime::tasks::TaskRecord::is_scheduled_run_id(&task_id);
    let (first_run, binding) = match if scheduled {
        scheduled_child_binding(&parent_thread, &task_id).map(|(run, binding)| (Some(run), binding))
    } else {
        child_binding(&parent_snapshot, &task_id, expected_revision).map(|binding| (None, binding))
    } {
        Ok(binding) => binding,
        Err(error) => {
            reject(event_tx, &error);
            return;
        }
