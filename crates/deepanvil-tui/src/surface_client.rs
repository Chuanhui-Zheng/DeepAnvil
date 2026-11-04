use crossbeam_channel as mpsc;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::io;
use std::time::{Duration, Instant};

use deepanvil_core::config::RunConfig;
use deepanvil_core::conversation::{ImageInput, ImageSource};
use deepanvil_core::task_types::{BackgroundTaskSummary, TaskStatus, TaskType};
use deepanvil_runtime::runtime_host::HostedTurnRequest;
use deepanvil_runtime::surface::{
    AttachResult, BackgroundTarget, DisplayText, ExpectedGoal, FreshAttachRequest,
    GoalMutationAction, GoalRunInput, GoalTokenBudgetUpdate, MutationCommitAck, MutationReply,
    MutationTarget, NonEmptyText, NonEmptyVec, OperationIngressCorrelation, OperationKind,
    OperationPatch, OperationRequestIntent, OperationSettingsPreparation, OperationTerminal,
    OptionalProcessLocalCancel, PinnedContextAction, PinnedContextSourceRevision,
    PinnedUserRevision, ReplayabilityRequest, RuntimeSettingsPatch, RuntimeSurfaceClientHandle,
    RuntimeSurfaceHandle, RuntimeSurfaceThreadHandle, SessionMetadataPatch,
    SessionMetadataPrecondition, SessionMetadataRevision, Sha256Digest, StaleMutationError,
    SurfaceAllowDeny, SurfaceAttachmentRole, SurfaceCapability, SurfaceCatalogEntryId,
    SurfaceClientCommandError, SurfaceClientInteractionAnswer, SurfaceCursor, SurfaceEvent,
    SurfaceFactFamily, SurfaceGoal, SurfaceGoalFence, SurfaceImageDetail, SurfaceImageSource,
    SurfaceInputRequest, SurfaceInputRequestBlock, SurfaceInteractionKind,
    SurfaceMcpPromptExpansion, SurfaceMcpServerAction, SurfaceMcpServerStatus,
    SurfaceMutationErrorCode, SurfaceOperationId, SurfacePinnedContextEntry,
    SurfacePinnedContextKind, SurfaceRequestId, SurfaceSettingsSnapshot, SurfaceSnapshot,
    SurfaceSubscriptionItem, SurfaceTaskFence, SurfaceTaskId, SurfaceUnavailableReason,
    SurfaceWorkflowRunId, TaskControlAction, TaskRevision, TransferBackgroundOutput,
    UncommittedMutation, WaitOperationTerminalResult, WorkflowCatalogRevision,
    WorkflowControlAction, WorkflowPatch,
};

use crate::hosted_runtime::TuiHostedOperationOutcome;
use crate::operation_controller::{SurfacePresentationCancellation, TuiSurfaceTaskControl};
use crate::protocol::{TaskTranscriptRequest, TaskTranscriptResult, TuiEvent};
use crate::surface_projection::{
    GoalProjectionPresentation, SurfaceProjectionState, TuiSurfaceProjection,
    operation_terminal_events,
};

#[derive(Debug)]
pub(crate) struct TerminalRecoveryRequired(&'static str);

#[cfg(test)]
pub(crate) fn terminal_recovery_error_for_test(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::Other, TerminalRecoveryRequired(message))
}

impl fmt::Display for TerminalRecoveryRequired {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl Error for TerminalRecoveryRequired {}

#[derive(Debug)]
pub(crate) enum SessionMetadataUpdateError {
    Stale { error: StaleMutationError },
    Other(io::Error),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TuiSessionMetadataCommit {
    pub(crate) metadata_revision: SessionMetadataRevision,
    pub(crate) thread_cursor: SurfaceCursor,
}

impl SessionMetadataUpdateError {
    pub(crate) fn is_stale(&self) -> bool {
        matches!(self, Self::Stale { .. })
    }
}

impl fmt::Display for SessionMetadataUpdateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stale { error } => formatter.write_str(error.error().message.as_str()),
            Self::Other(error) => error.fmt(formatter),
        }
    }
}

impl Error for SessionMetadataUpdateError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Stale { .. } => None,
            Self::Other(error) => Some(error),
        }
    }
}

impl From<io::Error> for SessionMetadataUpdateError {
    fn from(error: io::Error) -> Self {
        Self::Other(error)
    }
}

pub(crate) fn is_terminal_recovery_error(error: &io::Error) -> bool {
    error
        .get_ref()
        .and_then(|source| source.downcast_ref::<TerminalRecoveryRequired>())
        .is_some()
}

struct SurfaceRunGuard<'a> {
    surface: &'a RuntimeSurfaceHandle,
    client: RuntimeSurfaceClientHandle,
    controller: &'a TuiSurfaceTaskControl,
    operation_id: Option<SurfaceOperationId>,
    controller_installed: bool,
    cancel_on_drop: bool,
}

struct SurfaceActivationGuard<'a> {
    controller: &'a TuiSurfaceTaskControl,
    pending: bool,
}

impl<'a> SurfaceActivationGuard<'a> {
    fn begin(controller: &'a TuiSurfaceTaskControl) -> io::Result<Self> {
        controller.begin_surface_activation()?;
        Ok(Self {
            controller,
            pending: true,
        })
    }

    fn disarm(&mut self) {
        self.pending = false;
    }
}

impl Drop for SurfaceActivationGuard<'_> {
    fn drop(&mut self) {
        if self.pending {
            self.controller.cancel_surface_activation();
        }
    }
}

impl<'a> SurfaceRunGuard<'a> {
    fn new(
        surface: &'a RuntimeSurfaceHandle,
        client: RuntimeSurfaceClientHandle,
        controller: &'a TuiSurfaceTaskControl,
    ) -> Self {
        Self {
            surface,
            client,
            controller,
            operation_id: None,
            controller_installed: false,
            cancel_on_drop: true,
        }
    }

    fn bind_operation(&mut self, operation_id: SurfaceOperationId) {
        self.operation_id = Some(operation_id);
    }

    fn controller_installed(&mut self) {
        self.controller_installed = true;
    }

    fn terminal_observed(&mut self) {
        self.cancel_on_drop = false;
    }

    fn preserve_operation(&mut self) {
        self.cancel_on_drop = false;
    }

    fn operation_started(&mut self) {
        self.cancel_on_drop = true;
    }
}

impl Drop for SurfaceRunGuard<'_> {
    fn drop(&mut self) {
        if self.cancel_on_drop {
            if let Some(operation_id) = self.operation_id.as_ref() {
                let _ = self
                    .client
                    .cancel_operation(SurfaceRequestId::new(), operation_id.clone());
            }
        }
        if self.controller_installed {
            if let Some(operation_id) = self.operation_id.as_ref() {
                self.controller.complete_surface(operation_id);
            }
        }
        detach(self.surface, &self.client);
    }
}

pub(crate) fn run(
    thread: &RuntimeSurfaceThreadHandle,
    request: HostedTurnRequest,
    config: RunConfig,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<TuiHostedOperationOutcome> {
    run_typed_thread(thread, request, config, controller, event_tx)
}

pub(crate) fn resume_recovered_operation(
    thread: &RuntimeSurfaceThreadHandle,
    operation_id: &SurfaceOperationId,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<TuiHostedOperationOutcome> {
    control_recovered_operation(
        thread,
        operation_id,
        controller,
        event_tx,
        RecoveryControl::Resume,
    )
}

pub(crate) fn cancel_recovered_operation(
    thread: &RuntimeSurfaceThreadHandle,
    operation_id: &SurfaceOperationId,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<TuiHostedOperationOutcome> {
    control_recovered_operation(
        thread,
        operation_id,
        controller,
        event_tx,
        RecoveryControl::Cancel,
    )
}

pub(crate) fn manual_compact(
    thread: &RuntimeSurfaceThreadHandle,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<TuiHostedOperationOutcome> {
    let mut activation = SurfaceActivationGuard::begin(controller)?;
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::SubmitOperation,
            SurfaceCapability::ControlBoundOperation,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        AttachResult::Denied { .. } => {
            return Err(io::Error::other(
                "typed TUI manual compaction attachment denied",
            ));
        }
        AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. }
        | AttachResult::ThreadClosed { .. }
        | AttachResult::Unavailable { .. } => {
            return Err(io::Error::other(
                "typed TUI manual compaction surface unavailable",
            ));
        }
    };
    let mut guard = SurfaceRunGuard::new(&surface, attachment.client.clone(), controller);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .ok_or_else(|| io::Error::other("typed TUI surface subscription unavailable"))?;
    let mut projection = TuiSurfaceProjection::from_surface_snapshot(&attachment.baseline.snapshot);
    for event in projection.hydrate_open_streams() {
        let _ = event_tx
            .send(event.at_surface_cursor(controller.view().is_some(), projection.cursor()));
    }
    let output = match attachment
        .client
        .manual_compact(
            SurfaceRequestId::new(),
            attachment.baseline.snapshot.context.revision,
        )
        .map_err(|error| {
            io::Error::other(format!("typed TUI manual compaction failed: {error:?}"))
        })? {
        MutationReply::Committed { value, .. } => value,
        MutationReply::Deferred { mutation, .. } => {
            return Err(io::Error::other(format!(
                "typed TUI manual compaction deferred: request={:?} commit={:?}",
                mutation.request_id, mutation.commit_id
            )));
        }
        MutationReply::Uncommitted { mutation } => {
            return Err(io::Error::other(format!(
                "typed TUI manual compaction did not commit: {mutation:?}"
            )));
        }
    };
    let operation_id = output.operation_id;
    guard.bind_operation(operation_id.clone());
    projection.focus_operation(operation_id.clone());
    controller.install_surface(attachment.client.clone(), operation_id.clone())?;
    activation.disarm();
    guard.controller_installed();
    let result = drain_operation_with_boundary(
        &surface,
        &attachment.client,
        &operation_id,
        &mut subscription,
        &mut projection,
        controller,
        event_tx,
        true,
    );
    if result.is_ok() {
        guard.terminal_observed();
    }
    manual_compaction_terminal_outcome(result?)
}

fn manual_compaction_terminal_outcome(
    outcome: TuiHostedOperationOutcome,
) -> io::Result<TuiHostedOperationOutcome> {
    match outcome {
        TuiHostedOperationOutcome::Turn { status }
            if status == "success" || status == "cancelled" =>
        {
            Ok(TuiHostedOperationOutcome::ManualCompaction)
        }
        TuiHostedOperationOutcome::Turn { status } => Err(io::Error::other(format!(
            "typed TUI manual compaction terminated with status {status}"
        ))),
        TuiHostedOperationOutcome::ManualCompaction => {
            Ok(TuiHostedOperationOutcome::ManualCompaction)
        }
    }
}

pub(crate) fn update_settings(
    thread: &RuntimeSurfaceThreadHandle,
    patches: NonEmptyVec<RuntimeSettingsPatch>,
) -> io::Result<SurfaceSettingsSnapshot> {
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::ManageThreadSettings,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        _ => {
            return Err(io::Error::other(
                "typed TUI settings attachment unavailable",
            ));
        }
    };
    let expected_revision = attachment.baseline.snapshot.settings.thread_revision;
    let result =
        attachment
            .client
            .update_settings(SurfaceRequestId::new(), expected_revision, patches);
    detach(&surface, &attachment.client);
    let result = result.map_err(|error| {
        io::Error::other(format!("typed TUI settings update failed: {error:?}"))
    })?;
    match result {
        MutationReply::Committed { value, .. } => Ok(value.settings),
        MutationReply::Uncommitted { mutation } => Err(io::Error::other(format!(
            "typed TUI settings update did not commit: {mutation:?}"
        ))),
        MutationReply::Deferred { .. } => {
            Err(io::Error::other("typed TUI settings update deferred"))
        }
    }
}

pub(crate) fn changed_projection(
    thread: &RuntimeSurfaceThreadHandle,
    last: Option<&deepanvil_runtime::surface::SurfaceCursor>,
) -> io::Result<Option<SurfaceProjectionState>> {
    with_snapshot_attachment(thread, |attachment| {
        Ok((last != Some(&attachment.baseline.cursor))
            .then(|| SurfaceProjectionState::from_surface_snapshot(&attachment.baseline.snapshot)))
    })
}

pub(crate) fn read_snapshot(thread: &RuntimeSurfaceThreadHandle) -> io::Result<SurfaceSnapshot> {
    with_snapshot_attachment(thread, |attachment| {
        #[cfg(test)]
        SNAPSHOT_READS.with_borrow_mut(|reads| {
            if let Some(reads) = reads {
                reads.push(attachment.clone());
            }
        });
        Ok((*attachment.baseline.snapshot).clone())
    })
}

#[cfg(test)]
thread_local! {
    static SNAPSHOT_READS: std::cell::RefCell<Option<Vec<deepanvil_runtime::surface::FreshSurfaceAttachment>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn trace_snapshot_reads(
    read: impl FnOnce(),
) -> Vec<deepanvil_runtime::surface::FreshSurfaceAttachment> {
    SNAPSHOT_READS.replace(Some(Vec::new()));
    read();
    SNAPSHOT_READS.take().unwrap()
}

fn with_snapshot_attachment<T>(
    thread: &RuntimeSurfaceThreadHandle,
    read: impl FnOnce(&deepanvil_runtime::surface::FreshSurfaceAttachment) -> io::Result<T>,
) -> io::Result<T> {
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([SurfaceCapability::ReadSnapshot]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        AttachResult::Denied { reason } => {
            return Err(io::Error::other(format!(
                "typed TUI snapshot attachment denied: {reason:?}"
            )));
        }
        AttachResult::Unavailable { reason } => {
            return Err(io::Error::other(format!(
                "typed TUI snapshot attachment unavailable: {reason:?}"
            )));
        }
        AttachResult::ThreadClosed { .. } => {
            return Err(io::Error::other("typed TUI snapshot thread is closed"));
        }
        AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. } => {
            return Err(io::Error::other(
                "typed TUI snapshot attachment returned an invalid fresh-attach result",
            ));
        }
    };
    let result = read(&attachment);
    detach(&surface, &attachment.client);
    result
}

/// Read a child transcript through the runtime-owned typed surface.
///
/// This helper intentionally returns a protocol result instead of an
/// `io::Result`: stale task fences and unavailable checkpoints are expected
/// query outcomes, not adapter failures. The only data crossing the helper is
/// the bounded [`TaskTranscriptSnapshot`] projection.
pub(crate) fn read_task_transcript(
    thread: &RuntimeSurfaceThreadHandle,
    request: &TaskTranscriptRequest,
) -> TaskTranscriptResult {
    let task_id = match SurfaceTaskId::try_new(request.task_id.clone()) {
        Ok(task_id) => task_id,
        Err(_) => return TaskTranscriptResult::invalid("invalid task transcript task id"),
    };
    let expected_revision = match TaskRevision::try_new(request.expected_revision) {
        Ok(revision) => revision,
        Err(_) => {
            return TaskTranscriptResult::invalid("invalid task transcript publication revision");
        }
    };

    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([SurfaceCapability::ReadSnapshot]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        AttachResult::Denied { .. }
        | AttachResult::Unavailable { .. }
        | AttachResult::ThreadClosed { .. }
        | AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. } => {
            return TaskTranscriptResult::unavailable(
                "typed task transcript surface is unavailable",
            );
        }
    };

    let result =
        attachment
            .client
            .read_task_transcript(SurfaceRequestId::new(), task_id, expected_revision);
    detach(&surface, &attachment.client);

    match result {
        Ok(result) => TaskTranscriptResult::from_surface(result),
        Err(_) => TaskTranscriptResult::unavailable("typed task transcript query failed"),
    }
}

/// Reconnects the thread's MCP server `server` (its config or catalog name)
/// through the typed surface, and answers with the status the server has
/// after that. It blocks for the whole reconnect, up to the server's
/// startup timeout. The new catalog reaches the TUI with the thread's next
/// projection, not through this answer.
pub(crate) fn reconnect_mcp_server(
    thread: &RuntimeSurfaceThreadHandle,
    server: &str,
) -> Result<SurfaceMcpServerStatus, String> {
    const UNAVAILABLE: &str = "the conversation is unavailable";
    let server = NonEmptyText::try_new(server.to_string())
        .map_err(|_| "the MCP server has no name".to_string())?;
    let surface = thread.surface();
    let AttachResult::FreshAttached { attachment } = surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::ManageThreadSettings,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) else {
        return Err(UNAVAILABLE.to_string());
    };
    let result = attachment.client.mcp_server_control(
        SurfaceRequestId::new(),
        server,
        SurfaceMcpServerAction::Reconnect,
    );
    detach(&surface, &attachment.client);
    result.map_err(|error| match error {
        SurfaceClientCommandError::RuntimeUnavailable => UNAVAILABLE.to_string(),
        SurfaceClientCommandError::Unauthorized => {
            "the TUI may not manage this conversation's MCP servers".to_string()
        }
    })
}

/// Has the thread's MCP server `server` (its catalog name) expand its
/// prompt `prompt` with `arguments` (name, value), through the typed
/// surface, and answers with the expansion, or with why there is none: the
/// server's own reason when it could not expand the prompt. It blocks until
/// the server answers, up to its tool timeout. Nothing is sent or recorded.
pub(crate) fn expand_mcp_prompt(
    thread: &RuntimeSurfaceThreadHandle,
    server: &str,
    prompt: &str,
    arguments: Vec<(String, String)>,
) -> Result<SurfaceMcpPromptExpansion, String> {
    const UNAVAILABLE: &str = "the conversation is unavailable";
    let server = NonEmptyText::try_new(server.to_string())
        .map_err(|_| "the MCP server has no name".to_string())?;
    let prompt = NonEmptyText::try_new(prompt.to_string())
        .map_err(|_| "the MCP prompt has no name".to_string())?;
    let surface = thread.surface();
    let AttachResult::FreshAttached { attachment } = surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([SurfaceCapability::ReadSnapshot]),
        interaction_capabilities: BTreeSet::new(),
    }) else {
        return Err(UNAVAILABLE.to_string());
    };
    let result =
        attachment
            .client
            .expand_mcp_prompt(SurfaceRequestId::new(), server, prompt, arguments);
    detach(&surface, &attachment.client);
    match result {
        Ok(Ok(expansion)) => Ok(expansion),
        Ok(Err(reason)) => Err(reason.as_str().to_string()),
        Err(SurfaceClientCommandError::RuntimeUnavailable) => Err(UNAVAILABLE.to_string()),
        Err(SurfaceClientCommandError::Unauthorized) => {
            Err("the TUI may not use this conversation's MCP prompts".to_string())
        }
    }
}

pub(crate) fn rebind_background_presentations(
    thread: &RuntimeSurfaceThreadHandle,
    controller: &TuiSurfaceTaskControl,
    event_tx: mpsc::Sender<TuiEvent>,
) -> io::Result<()> {
    let snapshot = read_snapshot(thread)?;
    let surface = thread.surface();
    for background in snapshot.background_operations {
        spawn_background_presentation(
            &surface,
            background.operation_id,
            controller,
            event_tx.clone(),
        )?;
    }
    Ok(())
}

pub(crate) fn update_session_metadata(
    thread: &RuntimeSurfaceThreadHandle,
    expected_revision: SessionMetadataRevision,
    patch: SessionMetadataPatch,
) -> Result<TuiSessionMetadataCommit, SessionMetadataUpdateError> {
    let committed_revision = SessionMetadataRevision::try_new(
        expected_revision
            .get()
            .checked_add(1)
            .ok_or_else(|| io::Error::other("session metadata revision overflow"))?,
    )
    .map_err(|error| io::Error::other(format!("invalid session metadata revision: {error}")))?;
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::ManageThreadSettings,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        AttachResult::Denied { reason } => {
            return Err(io::Error::other(format!(
                "typed TUI metadata attachment denied: {reason:?}"
            ))
            .into());
        }
        AttachResult::Unavailable { reason } => {
            return Err(io::Error::other(format!(
                "typed TUI metadata attachment unavailable: {reason:?}"
            ))
            .into());
        }
        AttachResult::ThreadClosed { .. } => {
            return Err(io::Error::other("typed TUI metadata thread is closed").into());
        }
        AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. } => {
            return Err(io::Error::other(
                "typed TUI metadata attachment returned an invalid fresh-attach result",
            )
            .into());
        }
    };
    let result = attachment.client.update_session_metadata(
        SurfaceRequestId::new(),
        SessionMetadataPrecondition::Exact {
            revision: expected_revision,
        },
        patch,
    );
    detach(&surface, &attachment.client);
    let result = result.map_err(|error| {
        io::Error::other(format!("typed TUI metadata update failed: {error:?}"))
    })?;
    match result {
        MutationReply::Committed { mutation, .. } => {
            let thread_cursor = mutation
                .acknowledgements
                .as_slice()
                .iter()
                .find_map(|acknowledgement| match acknowledgement {
                    MutationCommitAck::ThreadLocalCursor { cursor, family, .. }
                        if *family == SurfaceFactFamily::Session =>
                    {
                        Some(cursor.clone())
                    }
                    _ => None,
                })
                .ok_or_else(|| {
                    io::Error::other(
                        "typed TUI metadata commit returned no session cursor acknowledgement",
                    )
                })?;
            Ok(TuiSessionMetadataCommit {
                metadata_revision: committed_revision,
                thread_cursor,
            })
        }
        MutationReply::Uncommitted {
            mutation: UncommittedMutation::Stale { error, .. },
        } => Err(SessionMetadataUpdateError::Stale { error }),
        MutationReply::Uncommitted { mutation } => Err(io::Error::other(format!(
            "typed TUI metadata update did not commit: {mutation:?}"
        ))
        .into()),
        MutationReply::Deferred { .. } => {
            Err(io::Error::other("typed TUI metadata update deferred").into())
        }
    }
}

/// Why a stop the TUI sent was not taken.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TaskStopError {
    /// Every try was refused because the agent's row had moved on since it
    /// was read. Holds the line a person is shown instead of an error.
    RowKeptChanging(String),
    ConversationRefused(String),
    /// Any other refusal or failure, worded as the runtime or the attach
    /// gave it.
    Failed(String),
}

impl From<String> for TaskStopError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl TaskStopError {
    /// What the TUI shows for it: a plain notice for a row that kept
    /// changing, the error as it is otherwise.
    pub(crate) fn into_event(self) -> TuiEvent {
        match self {
            Self::RowKeptChanging(line) => TuiEvent::Notice(line),
            Self::ConversationRefused(text) => TuiEvent::CommandRefused { text, action: None },
            Self::Failed(error) => TuiEvent::Error(error),
        }
    }
}

/// How many stops one press of `s` on an agent's row sends at most. The
/// row moves on with every step the agent takes, and a stop sent with the
/// row as it was read a moment before is refused as stale.
const SUBAGENT_STOP_TRIES: usize = 4;

/// What one try at stopping a subagent came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubagentStopTry {
    /// The runtime took the stop.
    Taken,
    /// Refused: the task had changed since it was read.
    Stale,
    /// Read again, the task has already ended: there is nothing to stop.
    AlreadyEnded,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TaskStopDisposition {
    Stopping,
    AlreadyEnded,
}

impl TaskStopDisposition {
    pub(crate) fn notice(&self, label: &str) -> String {
        match self {
            Self::Stopping => format!("Stopping {label}."),
            Self::AlreadyEnded => format!("{label} had already finished."),
        }
    }
}

pub(crate) type TaskStopResult = (SurfaceProjectionState, TaskStopDisposition);

/// Makes tries at stopping a subagent, each by `try_stop`, until one is
/// not refused as stale, at most `SUBAGENT_STOP_TRIES`. Any other refusal
/// is `try_stop`'s `Err` and ends the tries as it is. `label` names the
/// agent in the line shown when every try was refused as stale.
fn stop_subagent_until_not_stale(
    origin: deepanvil_runtime::surface::StopOrigin,
    label: impl FnOnce() -> String,
    mut try_stop: impl FnMut() -> Result<SubagentStopTry, String>,
) -> Result<TaskStopDisposition, TaskStopError> {
    for _ in 0..SUBAGENT_STOP_TRIES {
        match try_stop()? {
            SubagentStopTry::Taken => return Ok(TaskStopDisposition::Stopping),
            SubagentStopTry::AlreadyEnded => return Ok(TaskStopDisposition::AlreadyEnded),
            SubagentStopTry::Stale => {}
        }
    }
    let retry = match origin {
        deepanvil_runtime::surface::StopOrigin::AgentsPanel => "Press s again.",
        deepanvil_runtime::surface::StopOrigin::AgentConversation => "Run /stop again.",
    };
    Err(TaskStopError::RowKeptChanging(format!(
        "Could not stop {}. {retry}",
        label()
    )))
}

/// The fence a stop of `task` is sent with: the task as it was read.
fn task_stop_fence(task: &deepanvil_runtime::surface::SurfaceTask) -> SurfaceTaskFence {
    SurfaceTaskFence {
        task_id: task.task_id.clone(),
        task_revision: task.revision,
        background_owner: task.background_fence.clone(),
    }
}

/// The call a turn in the background waits on, when its card is open.
fn parked_call(
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
    task: &deepanvil_runtime::surface::SurfaceTask,
) -> Option<String> {
    if task.status != deepanvil_runtime::surface::SurfaceTaskStatus::ApprovalRequired {
        return None;
    }
    snapshot.interactions.iter().find_map(|interaction| {
        match (&interaction.lifecycle, &interaction.request) {
            (
                deepanvil_runtime::surface::SurfaceInteractionLifecycle::Requested,
                deepanvil_runtime::surface::SurfaceInteractionRequest::BackgroundApproval {
                    task: fence,
                    tool,
                    ..
                },
            ) if fence.task_id == task.task_id => Some(tool.tool_call_id.as_str().to_string()),
            _ => None,
        }
    })
}

fn attach_for_task_stop(
    surface: &RuntimeSurfaceHandle,
) -> Result<deepanvil_runtime::surface::FreshSurfaceAttachment, String> {
    match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::ManageTask,
            SurfaceCapability::ManageWorkflow,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => Ok(attachment),
        AttachResult::Denied { reason } => {
            Err(format!("typed TUI task-stop attachment denied: {reason:?}"))
        }
        AttachResult::Unavailable { reason } => Err(format!(
            "typed TUI task-stop attachment unavailable: {reason:?}"
        )),
        AttachResult::ThreadClosed { .. } => {
            Err("typed TUI task-stop thread is closed".to_string())
        }
        AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. } => Err(
            "typed TUI task-stop attachment returned an invalid fresh-attach result".to_string(),
        ),
    }
}

pub(crate) fn stop_task(
    thread: &RuntimeSurfaceThreadHandle,
    task_id: &str,
    origin: deepanvil_runtime::surface::StopOrigin,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> Result<TaskStopResult, TaskStopError> {
    let surface = thread.surface();
    let attachment = attach_for_task_stop(&surface)?;
    let Some(task) = attachment
        .baseline
        .snapshot
        .tasks
        .iter()
        .find(|task| task.task_id.as_str() == task_id)
    else {
        detach(&surface, &attachment.client);
        return Err(format!("surface task '{task_id}' not found").into());
    };
    if origin == deepanvil_runtime::surface::StopOrigin::AgentConversation
        && task.task_type != deepanvil_runtime::surface::SurfaceTaskType::Subagent
    {
        detach(&surface, &attachment.client);
        return Err(TaskStopError::ConversationRefused(
            "the conversation is unavailable".to_owned(),
        ));
    }
    if task.task_type == deepanvil_runtime::surface::SurfaceTaskType::MainSession
        && let Some(call_id) = parked_call(&attachment.baseline.snapshot, task)
    {
        // A turn that waits on a card runs nothing the stop could end: it
        // ends as when the person denies the call.
        detach(&surface, &attachment.client);
        let (answer, projection) =
            resolve_background_approval(thread, &call_id, false, None, controller, event_tx)?;
        return match answer {
            BackgroundApprovalAnswer::Answered(_) => {
                Ok((projection, TaskStopDisposition::Stopping))
            }
            BackgroundApprovalAnswer::NotUsed(_) => Err(
                "its waiting call was answered meanwhile; stop it again if it still runs"
                    .to_string()
                    .into(),
            ),
        };
    }
    if task.task_type == deepanvil_runtime::surface::SurfaceTaskType::MainSession {
        let Some(operation_id) = task.parent_operation.clone() else {
            detach(&surface, &attachment.client);
            return Err(format!("surface task '{task_id}' has no owning operation").into());
        };
        let result = attachment.client.task_control(
            SurfaceRequestId::new(),
            TaskControlAction::Stop {
                fence: task_stop_fence(task),
            },
        );
        detach(&surface, &attachment.client);
        match result.map_err(|error| format!("typed TUI task stop failed: {error:?}"))? {
            MutationReply::Committed { .. } => {}
            MutationReply::Deferred { mutation, .. } => {
                return Err(format!(
                    "typed TUI task stop deferred: request={:?} commit={:?}",
                    mutation.request_id, mutation.commit_id
                )
                .into());
            }
            MutationReply::Uncommitted { mutation } => {
                return Err(format!("typed TUI task stop did not commit: {mutation:?}").into());
            }
        }
        // A stop can keep part of the reply. Observe it through the same
        // presentation path as a completed background reply.
        spawn_background_presentation(&surface, operation_id, controller, event_tx.clone())
            .map_err(|error| error.to_string())?;
        let snapshot = read_snapshot(thread).map_err(|error| error.to_string())?;
        return Ok((
            SurfaceProjectionState::from_surface_snapshot(&snapshot),
            TaskStopDisposition::Stopping,
        ));
    }
    if task.task_type == deepanvil_runtime::surface::SurfaceTaskType::Subagent {
        if task_has_ended(task.status) {
            detach(&surface, &attachment.client);
            return Ok((
                SurfaceProjectionState::from_surface_snapshot(&attachment.baseline.snapshot),
                TaskStopDisposition::AlreadyEnded,
            ));
        }
        // An agent's row moves on with every step the agent takes, so a stop
        // sent with the row as it was read can be refused as stale: each try
        // after the first reads the task again, from a fresh attachment.
        let mut first = Some((attachment.client.clone(), task_stop_fence(task)));
        let label = || {
            let projection =
                SurfaceProjectionState::from_surface_snapshot(&attachment.baseline.snapshot);
            crate::background_tasks::task_notice_label(&projection.workflow_tasks, task_id)
        };
        let disposition = stop_subagent_until_not_stale(origin, label, || {
            let again;
            let (client, fence) = match first.take() {
                Some(first) => first,
                None => {
                    again = attach_for_task_stop(&surface)?;
                    let Some(task) = again
                        .baseline
                        .snapshot
                        .tasks
                        .iter()
                        .find(|task| task.task_id.as_str() == task_id)
                    else {
                        detach(&surface, &again.client);
                        return Err(format!("surface task '{task_id}' not found"));
                    };
                    if task_has_ended(task.status) {
                        detach(&surface, &again.client);
                        return Ok(SubagentStopTry::AlreadyEnded);
                    }
                    (again.client.clone(), task_stop_fence(task))
                }
            };
            let result = client.task_control(
                SurfaceRequestId::new(),
                TaskControlAction::StopWithOrigin { fence, origin },
            );
            detach(&surface, &client);
            match result.map_err(|error| format!("typed TUI subagent stop failed: {error:?}"))? {
                MutationReply::Committed { .. } => Ok(SubagentStopTry::Taken),
                MutationReply::Deferred { mutation, .. } => Err(format!(
                    "typed TUI subagent stop deferred: request={:?} commit={:?}",
                    mutation.request_id, mutation.commit_id
                )),
                MutationReply::Uncommitted {
                    mutation: UncommittedMutation::Stale { .. },
                } => Ok(SubagentStopTry::Stale),
                MutationReply::Uncommitted {
                    mutation: UncommittedMutation::Invalid { error, .. },
                } if origin == deepanvil_runtime::surface::StopOrigin::AgentConversation
                    && error.error().code
                        == deepanvil_runtime::surface::SurfaceMutationErrorCode::IllegalState =>
                {
                    Ok(SubagentStopTry::Stale)
                }
                MutationReply::Uncommitted { mutation } => Err(format!(
                    "typed TUI subagent stop did not commit: {mutation:?}"
                )),
            }
        })?;
        let snapshot = read_snapshot(thread).map_err(|error| error.to_string())?;
        return Ok((
            SurfaceProjectionState::from_surface_snapshot(&snapshot),
            disposition,
        ));
    }
    if task.task_type != deepanvil_runtime::surface::SurfaceTaskType::Workflow
        && task.workflow_run_id.is_none()
    {
        detach(&surface, &attachment.client);
        return Err(format!("surface task '{task_id}' has no runtime-owned control").into());
    }
    let workflow = task
        .workflow_run_id
        .as_ref()
        .and_then(|run_id| {
            attachment
                .baseline
                .snapshot
                .workflows
                .iter()
                .find(|workflow| &workflow.workflow_run_id == run_id)
        })
        .cloned();
    let result = match workflow {
        Some(workflow) => attachment.client.workflow_control(
            SurfaceRequestId::new(),
            WorkflowControlAction::stop(&workflow),
        ),
        None => {
            detach(&surface, &attachment.client);
            return Err(format!("surface task '{task_id}' has no runtime-owned workflow").into());
        }
    };
    detach(&surface, &attachment.client);
    let result = result.map_err(|error| format!("typed TUI task stop failed: {error:?}"))?;
    match result {
        MutationReply::Committed { .. } => {}
        MutationReply::Deferred { mutation, .. } => {
            return Err(format!(
                "typed TUI task stop deferred: request={:?} commit={:?}",
                mutation.request_id, mutation.commit_id
            )
            .into());
        }
        MutationReply::Uncommitted { mutation } => {
            return Err(format!("typed TUI task stop did not commit: {mutation:?}").into());
        }
    }

    let snapshot = read_snapshot(thread).map_err(|error| error.to_string())?;
    Ok((
        SurfaceProjectionState::from_surface_snapshot(&snapshot),
        TaskStopDisposition::Stopping,
    ))
}

/// Whether a task in this status is over: a stop of it has nothing left to
/// stop. The statuses the runtime answers "already terminal" for.
fn task_has_ended(status: deepanvil_runtime::surface::SurfaceTaskStatus) -> bool {
    use deepanvil_runtime::surface::SurfaceTaskStatus;
    matches!(
        status,
        SurfaceTaskStatus::Stopped
            | SurfaceTaskStatus::Completed
            | SurfaceTaskStatus::Failed
            | SurfaceTaskStatus::Blocked
            | SurfaceTaskStatus::Cancelled
    )
}

pub(crate) fn continue_subagent(
    thread: &RuntimeSurfaceThreadHandle,
    task_id: &str,
    mode: &str,
    prompt: Option<&str>,
) -> Result<SurfaceProjectionState, String> {
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::ManageTask,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        AttachResult::Denied { .. } => {
            return Err("typed child continuation attachment denied".to_string());
        }
        AttachResult::Unavailable { .. } => {
            return Err("typed child continuation runtime unavailable".to_string());
        }
        AttachResult::ThreadClosed { .. } => {
            return Err("typed child continuation thread is closed".to_string());
        }
        AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. } => {
            return Err("typed child continuation attachment was not fresh".to_string());
        }
    };
    let task = match attachment
        .baseline
        .snapshot
        .tasks
        .iter()
        .find(|task| task.task_id.as_str() == task_id)
    {
        Some(task) => task,
        None => {
            detach(&surface, &attachment.client);
            return Err(format!("surface task '{task_id}' not found"));
        }
    };
    let fence = SurfaceTaskFence {
        task_id: task.task_id.clone(),
        task_revision: task.revision,
        background_owner: task.background_fence.clone(),
    };
    let action = match (mode, prompt) {
        ("resume", _) => TaskControlAction::Resume { fence },
        ("retry", _) => TaskControlAction::Retry { fence },
        ("follow-up", Some(prompt)) => TaskControlAction::FollowUp {
            fence,
            prompt: NonEmptyText::try_new(prompt.trim().to_string())
                .map_err(|_| "child follow-up cannot be empty".to_string())?,
        },
        _ => {
            detach(&surface, &attachment.client);
            return Err("invalid child continuation control".to_string());
        }
    };
    let result = attachment
        .client
        .task_control(SurfaceRequestId::new(), action);
    detach(&surface, &attachment.client);
    match result.map_err(|error| format!("typed child continuation failed: {error:?}"))? {
        MutationReply::Committed { .. } => {}
        MutationReply::Deferred { mutation, .. } => {
            return Err(format!(
                "typed child continuation deferred: {:?}",
                mutation.request_id
            ));
        }
        MutationReply::Uncommitted { mutation } => {
            return Err(format!(
                "typed child continuation did not commit: {mutation:?}"
            ));
        }
    }
    let snapshot = read_snapshot(thread).map_err(|error| error.to_string())?;
    Ok(SurfaceProjectionState::from_surface_snapshot(&snapshot))
}

pub(crate) fn foreground_task(
    thread: &RuntimeSurfaceThreadHandle,
    task_id: &str,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> Result<SurfaceProjectionState, String> {
    let mut activation =
        SurfaceActivationGuard::begin(controller).map_err(|error| error.to_string())?;
    let surface = thread.surface();
    let deadline = Instant::now() + Duration::from_millis(500);
    // A turn that moved on between the look and the commit, as one that
    // parked, is looked at again: until the deadline, and once in any case.
    let mut looked_again = false;
    'look: loop {
        let (attachment, task) = loop {
            let attachment = match surface.attach_fresh(FreshAttachRequest {
                request_id: SurfaceRequestId::new(),
                role: SurfaceAttachmentRole::Tui,
                requested_capabilities: BTreeSet::from([
                    SurfaceCapability::ReadSnapshot,
                    SurfaceCapability::ManageTask,
                    SurfaceCapability::ControlBoundOperation,
                    SurfaceCapability::RespondGrantedInteraction,
                ]),
                interaction_capabilities: BTreeSet::from([
                    SurfaceInteractionKind::ToolApproval,
                    SurfaceInteractionKind::PermissionRequest,
                    SurfaceInteractionKind::UserInput,
                    SurfaceInteractionKind::McpElicitation,
                ]),
            }) {
                AttachResult::FreshAttached { attachment } => attachment,
                AttachResult::Denied { reason } => {
                    return Err(format!(
                        "typed TUI task-foreground attachment denied: {reason:?}"
                    ));
                }
                AttachResult::Unavailable { reason } => {
                    return Err(format!(
                        "typed TUI task-foreground attachment unavailable: {reason:?}"
                    ));
                }
                AttachResult::ThreadClosed { .. } => {
                    return Err("typed TUI task-foreground thread is closed".to_string());
                }
                AttachResult::CursorAttached { .. }
                | AttachResult::SnapshotRequired { .. }
                | AttachResult::InvalidCursor { .. } => {
                    return Err(
                    "typed TUI task-foreground attachment returned an invalid fresh-attach result"
                        .to_string(),
                );
                }
            };
            if let Some(task) = attachment
                .baseline
                .snapshot
                .tasks
                .iter()
                .find(|task| task.task_id.as_str() == task_id)
                .cloned()
            {
                break (attachment, task);
            }
            detach(&surface, &attachment.client);
            if Instant::now() >= deadline {
                return Err(format!("surface task '{task_id}' not found"));
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let operation_id = task
            .parent_operation
            .clone()
            .ok_or_else(|| format!("surface task '{task_id}' has no owning operation"))?;
        controller.retire_surface_presentation(&operation_id);
        let mut guard = SurfaceRunGuard::new(&surface, attachment.client.clone(), controller);
        guard.bind_operation(operation_id.clone());
        guard.preserve_operation();
        let mut subscription = surface
            .claim_subscription(&attachment.subscription)
            .ok_or_else(|| "typed TUI task-foreground subscription unavailable".to_string())?;
        let mut projection =
            TuiSurfaceProjection::from_surface_snapshot(&attachment.baseline.snapshot);
        projection.focus_operation(operation_id.clone());
        let delivery_watermark = controller.surface_delivery_watermark(&operation_id);
        let terminal_status = projection.terminal_status_for_operation(&operation_id);
        let terminal_diagnostic = projection.terminal_diagnostic_for_operation(&operation_id);
        if terminal_status.is_some() && controller.surface_terminal_was_delivered(&operation_id) {
            return Err(format!(
                "surface task '{task_id}' terminal output was already delivered"
            ));
        }
        if terminal_status.is_some() {
            let replies = projection.background_replies_for(&operation_id);
            if let Some(last) = replies.last() {
                let ending = projection.background_turn_diagnostic(
                    &operation_id,
                    projection.cursor().next_seq.get().saturating_sub(1),
                    Some(last.position),
                );
                for reply in replies {
                    let _ = event_tx.send(
                        TuiEvent::BackgroundReplyLanded(Box::new(reply))
                            .at_surface_cursor(controller.view().is_some(), projection.cursor()),
                    );
                }
                if let Some(ending) = ending {
                    let _ = event_tx.send(
                        TuiEvent::BackgroundTurnDiagnostic(Box::new(ending))
                            .at_surface_cursor(controller.view().is_some(), projection.cursor()),
                    );
                }
                controller.remember_surface_terminal_delivery(operation_id);
                return Ok(SurfaceProjectionState::from_surface_snapshot(
                    &attachment.baseline.snapshot,
                ));
            }
        }
        if terminal_status.is_none() && task.backgrounded {
            before_the_task_comes_back(task_id);
            let result = attachment.client.task_control(
                SurfaceRequestId::new(),
                TaskControlAction::Foreground {
                    fence: SurfaceTaskFence {
                        task_id: task.task_id,
                        task_revision: task.revision,
                        background_owner: task.background_fence,
                    },
                },
            );
            let result =
                result.map_err(|error| format!("typed TUI task foreground failed: {error:?}"))?;
            match result {
                MutationReply::Committed { .. } => {}
                MutationReply::Deferred { mutation, .. } => {
                    return Err(format!(
                        "typed TUI task foreground deferred: request={:?} commit={:?}",
                        mutation.request_id, mutation.commit_id
                    ));
                }
                MutationReply::Uncommitted {
                    mutation: UncommittedMutation::Stale { .. },
                } if Instant::now() < deadline || !looked_again => {
                    looked_again = true;
                    continue 'look;
                }
                MutationReply::Uncommitted { mutation } => {
                    return Err(format!(
                        "typed TUI task foreground did not commit: {mutation:?}"
                    ));
                }
            }
        } else if terminal_status.is_none()
            && !task.backgrounded
            && !projection.operation_is_runtime_backgrounded(&operation_id)
            && attachment
                .baseline
                .snapshot
                .foreground_operation
                .as_ref()
                .is_none_or(|operation| operation.operation_id != operation_id)
        {
            return Err(format!(
                "surface task '{task_id}' is neither backgrounded nor attached to a runtime background owner"
            ));
        }
        let _ = event_tx.send(TuiEvent::BackgroundTaskOutputAttached {
            task_id: task_id.to_string(),
        });
        // The calls requested while the turn was in the background, which
        // a turn that ended no longer has.
        let unfinished = if terminal_status.is_none() {
            projection.requests_of_unfinished_calls(&operation_id)
        } else {
            Vec::new()
        };
        for event in projection
            .hydrate_after_delivery_watermark(&operation_id, &delivery_watermark)
            .map_err(|error| format!("typed TUI foreground hydration failed: {error:?}"))?
            .into_iter()
            .chain(unfinished)
        {
            let _ = event_tx.send(event);
        }
        if let Some(status) = terminal_status {
            controller.remember_surface_delivery_watermark(
                operation_id.clone(),
                projection.delivery_watermark(&operation_id),
            );
            controller.remember_surface_terminal_delivery(operation_id);
            if let Some(diagnostic) = terminal_diagnostic {
                let _ = event_tx.send(TuiEvent::Diagnostic(diagnostic));
            }
            let _ = event_tx.send(TuiEvent::SessionCompleted {
                status: status.to_string(),
            });
            return Ok(SurfaceProjectionState::from_surface_snapshot(
                &attachment.baseline.snapshot,
            ));
        }
        // A turn that parked before this looked at it waits for the answer to
        // its call: no event comes until then, so nothing is drained. Its card
        // opens in the conversation, as for a turn that parks in the
        // foreground, and the answer, a release by the mode or a stop reaches
        // it as they do there.
        if parked_before_the_look(&attachment.baseline.snapshot, &operation_id) {
            controller.remember_surface_delivery_watermark(
                operation_id.clone(),
                projection.delivery_watermark(&operation_id),
            );
            if let Err(error) =
                spawn_background_presentation(&surface, operation_id, controller, event_tx.clone())
            {
                let _ = event_tx.send(TuiEvent::Error(format!(
                    "typed TUI could not supervise background presentation: {error}"
                )));
            }
            let snapshot = read_snapshot(thread).map_err(|error| error.to_string())?;
            return Ok(SurfaceProjectionState::from_surface_snapshot(&snapshot));
        }
        controller
            .install_surface(attachment.client.clone(), operation_id.clone())
            .map_err(|error| error.to_string())?;
        activation.disarm();
        guard.controller_installed();
        let outcome = drain_operation(
            &surface,
            &attachment.client,
            &operation_id,
            &mut subscription,
            &mut projection,
            controller,
            event_tx,
        )
        .map_err(|error| error.to_string())?;
        if !matches!(
            outcome,
            TuiHostedOperationOutcome::Turn { ref status } if status == "backgrounded"
        ) {
            guard.terminal_observed();
        }
        let snapshot = read_snapshot(thread).map_err(|error| error.to_string())?;
        return Ok(SurfaceProjectionState::from_surface_snapshot(&snapshot));
    }
}

/// Whether the operation `operation_id` waits, in `snapshot`, for the
/// answer to a call it parked on.
fn parked_before_the_look(snapshot: &SurfaceSnapshot, operation_id: &SurfaceOperationId) -> bool {
    snapshot.interactions.iter().any(|interaction| {
        &interaction.fence.operation_id == operation_id
            && matches!(
                interaction.request,
                deepanvil_runtime::surface::SurfaceInteractionRequest::BackgroundApproval { .. }
            )
            && matches!(
                interaction.lifecycle,
                deepanvil_runtime::surface::SurfaceInteractionLifecycle::Requested
            )
    })
}

/// What became of a person's answer to a parked call.
#[derive(Debug)]
pub(crate) enum BackgroundApprovalAnswer {
    /// The answer reached the call of the task with this id.
    Answered(String),
    /// The answer was not used: the call no longer waited for one.
    NotUsed(CallNoLongerWaits),
}

/// Why a parked call no longer waited for the answer a person gave it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallNoLongerWaits {
    /// It was answered before, here or in another terminal, and the runtime
    /// kept that answer. `allowed` is that answer, when known.
    AnsweredBefore { allowed: Option<bool> },
    /// Its request was cancelled, as its turn ended without an answer.
    Cancelled,
    /// Its request expired.
    Expired,
}

/// The interaction `interaction_id` of a parked call, if a fresh snapshot of
/// `thread` has it answered, cancelled or expired: why it no longer waits,
/// with the snapshot.
fn answered_since_the_look(
    thread: &RuntimeSurfaceThreadHandle,
    interaction_id: &deepanvil_runtime::surface::SurfaceInteractionId,
) -> Option<(BackgroundApprovalAnswer, SurfaceProjectionState)> {
    let snapshot = read_snapshot(thread).ok()?;
    let interaction = snapshot
        .interactions
        .iter()
        .find(|interaction| &interaction.interaction_id == interaction_id)?;
    if matches!(
        interaction.lifecycle,
        deepanvil_runtime::surface::SurfaceInteractionLifecycle::Requested
    ) {
        return None;
    }
    let why = why_the_call_no_longer_waits(&interaction.lifecycle);
    Some((
        BackgroundApprovalAnswer::NotUsed(why),
        SurfaceProjectionState::from_surface_snapshot(&snapshot),
    ))
}

/// Why the parked call whose request is now `lifecycle` no longer waits for
/// an answer.
fn why_the_call_no_longer_waits(
    lifecycle: &deepanvil_runtime::surface::SurfaceInteractionLifecycle,
) -> CallNoLongerWaits {
    use deepanvil_runtime::surface::SurfaceInteractionLifecycle;
    match lifecycle {
        SurfaceInteractionLifecycle::Resolved { receipt } => CallNoLongerWaits::AnsweredBefore {
            allowed: allowed_by(receipt),
        },
        SurfaceInteractionLifecycle::Cancelled { .. } => CallNoLongerWaits::Cancelled,
        SurfaceInteractionLifecycle::Expired { .. } => CallNoLongerWaits::Expired,
        SurfaceInteractionLifecycle::Requested
        | SurfaceInteractionLifecycle::Transferred { .. } => {
            CallNoLongerWaits::AnsweredBefore { allowed: None }
        }
    }
}

/// The answer `receipt` records to a parked call, if it is one: whether it
/// allowed the call.
fn allowed_by(
    receipt: &deepanvil_runtime::surface::SurfaceInteractionResolutionReceipt,
) -> Option<bool> {
    match receipt.safe_projection {
        deepanvil_runtime::surface::SurfaceInteractionSafeProjection::BackgroundApproval { allowed } => {
            Some(allowed)
        }
        _ => None,
    }
}

/// What tests run once the answer to a parked call is ready to go and
/// before it is sent, by the call's id: what another terminal may do in
/// that window.
#[cfg(test)]
type BeforeTheAnswerIsSent = Vec<(String, Box<dyn FnOnce() + Send>)>;
#[cfg(test)]
static BEFORE_THE_ANSWER_IS_SENT: std::sync::Mutex<BeforeTheAnswerIsSent> =
    std::sync::Mutex::new(Vec::new());

/// Runs `then` once the answer to the parked call `call_id` is ready to go,
/// before it is sent.
#[cfg(test)]
pub(crate) fn before_the_answer_is_sent_for_test(
    call_id: &str,
    then: impl FnOnce() + Send + 'static,
) {
    BEFORE_THE_ANSWER_IS_SENT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((call_id.to_string(), Box::new(then)));
}

/// The parked calls whose next answer fails, for tests of what the TUI does
/// then.
#[cfg(test)]
static ANSWERS_THAT_FAIL: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// The next answer to the parked call `call_id` fails before it is sent.
#[cfg(test)]
pub(crate) fn the_next_answer_fails_for_test(call_id: &str) {
    ANSWERS_THAT_FAIL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(call_id.to_string());
}

/// Whether a test made this answer to the parked call `call_id` fail.
fn the_answer_fails(call_id: &str) -> bool {
    #[cfg(test)]
    {
        let mut failing = ANSWERS_THAT_FAIL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        failing
            .iter()
            .position(|id| id == call_id)
            .map(|index| failing.remove(index))
            .is_some()
    }
    #[cfg(not(test))]
    {
        let _ = call_id;
        false
    }
}

/// What tests run once the TUI found the task it brings back to the
/// foreground and before it does, by the task's id: what its turn may do
/// in that window.
#[cfg(test)]
static BEFORE_THE_TASK_COMES_BACK: std::sync::Mutex<BeforeTheAnswerIsSent> =
    std::sync::Mutex::new(Vec::new());

/// Runs `then` once the TUI found the task `task_id` to bring back to the
/// foreground, before it does.
#[cfg(test)]
pub(crate) fn before_the_task_comes_back_for_test(
    task_id: &str,
    then: impl FnOnce() + Send + 'static,
) {
    BEFORE_THE_TASK_COMES_BACK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((task_id.to_string(), Box::new(then)));
}

fn before_the_task_comes_back(task_id: &str) {
    #[cfg(test)]
    {
        let then = {
            let mut hooks = BEFORE_THE_TASK_COMES_BACK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            hooks
                .iter()
                .position(|(id, _)| id == task_id)
                .map(|index| hooks.remove(index).1)
        };
        if let Some(then) = then {
            then();
        }
    }
    #[cfg(not(test))]
    let _ = task_id;
}

fn before_the_answer_is_sent(call_id: &str) {
    #[cfg(test)]
    {
        let then = {
            let mut hooks = BEFORE_THE_ANSWER_IS_SENT
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            hooks
                .iter()
                .position(|(id, _)| id == call_id)
                .map(|index| hooks.remove(index).1)
        };
        if let Some(then) = then {
            then();
        }
    }
    #[cfg(not(test))]
    let _ = call_id;
}

pub(crate) fn resolve_background_approval(
    thread: &RuntimeSurfaceThreadHandle,
    approval_id: &str,
    approved: bool,
    confirmed_mcp_definition_digest: Option<&str>,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> Result<(BackgroundApprovalAnswer, SurfaceProjectionState), String> {
    if the_answer_fails(approval_id) {
        return Err(format!(
            "the answer to '{approval_id}' failed, as a test asked"
        ));
    }
    let surface = thread.surface();
    let deadline = Instant::now() + Duration::from_secs(5);
    let (attachment, interaction) = loop {
        let attachment = match surface.attach_fresh(FreshAttachRequest {
            request_id: SurfaceRequestId::new(),
            role: SurfaceAttachmentRole::Tui,
            requested_capabilities: BTreeSet::from([
                SurfaceCapability::ReadSnapshot,
                SurfaceCapability::ManageTask,
                SurfaceCapability::ControlBoundOperation,
                SurfaceCapability::RespondGrantedInteraction,
            ]),
            interaction_capabilities: BTreeSet::from([
                SurfaceInteractionKind::ToolApproval,
                SurfaceInteractionKind::PermissionRequest,
                SurfaceInteractionKind::UserInput,
                SurfaceInteractionKind::McpElicitation,
                SurfaceInteractionKind::BackgroundApproval,
            ]),
        }) {
            AttachResult::FreshAttached { attachment } => attachment,
            _ if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
                continue;
            }
            _ => return Err("background approval responder attachment unavailable".to_string()),
        };
        let snapshot = &attachment.baseline.snapshot;
        let for_the_call = |interaction: &&deepanvil_runtime::surface::SurfaceInteractionView| {
            matches!(
                &interaction.request,
                deepanvil_runtime::surface::SurfaceInteractionRequest::BackgroundApproval {
                    tool,
                    ..
                } if tool.tool_call_id.as_str() == approval_id
            )
        };
        let open = snapshot
            .interactions
            .iter()
            .filter(for_the_call)
            .find(|interaction| {
                matches!(
                    interaction.lifecycle,
                    deepanvil_runtime::surface::SurfaceInteractionLifecycle::Requested
                )
            })
            .cloned();
        if let Some(interaction) = open {
            break (attachment, interaction);
        }
        // A card shown before the call was answered, here or in another
        // terminal: the answer is not sent, and the task stays where it is.
        if let Some(answered) = snapshot.interactions.iter().find(for_the_call) {
            let why = why_the_call_no_longer_waits(&answered.lifecycle);
            let projection = SurfaceProjectionState::from_surface_snapshot(snapshot);
            detach(&surface, &attachment.client);
            return Ok((BackgroundApprovalAnswer::NotUsed(why), projection));
        }
        let last_observed = format!(
            "tasks={} interactions={} background={} history={}",
            attachment.baseline.snapshot.tasks.len(),
            attachment.baseline.snapshot.interactions.len(),
            attachment.baseline.snapshot.background_operations.len(),
            attachment.baseline.snapshot.operation_history.len(),
        );
        detach(&surface, &attachment.client);
        if Instant::now() >= deadline {
            return Err(format!(
                "pending background approval '{approval_id}' did not become durable; {}",
                last_observed
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .ok_or_else(|| "background approval subscription unavailable".to_string())?;
    let task_fence = match &interaction.request {
        deepanvil_runtime::surface::SurfaceInteractionRequest::BackgroundApproval { task, .. } => {
            task.clone()
        }
        _ => return Err("background approval request kind is invalid".to_string()),
    };
    let task_id = task_fence.task_id.as_str().to_string();
    let task = attachment
        .baseline
        .snapshot
        .tasks
        .iter()
        .find(|task| task.task_id == task_fence.task_id)
        .cloned()
        .ok_or_else(|| "background approval task disappeared".to_string())?;
    let operation_id = task
        .parent_operation
        .clone()
        .ok_or_else(|| "background approval task has no owning operation".to_string())?;
    let mut foreground_run = if approved {
        let mut activation =
            SurfaceActivationGuard::begin(controller).map_err(|error| error.to_string())?;
        controller.retire_surface_presentation(&operation_id);
        let mut guard = SurfaceRunGuard::new(&surface, attachment.client.clone(), controller);
        guard.bind_operation(operation_id.clone());
        guard.preserve_operation();
        if task.backgrounded {
            before_the_task_comes_back(&task_id);
            match attachment.client.task_control(
                SurfaceRequestId::new(),
                TaskControlAction::Foreground {
                    fence: SurfaceTaskFence {
                        task_id: task.task_id.clone(),
                        task_revision: task.revision,
                        background_owner: task.background_fence.clone(),
                    },
                },
            ) {
                Ok(MutationReply::Committed { .. }) => {}
                Ok(MutationReply::Deferred { mutation, .. }) => {
                    return Err(format!(
                        "background approval task foreground deferred: request={:?} commit={:?}",
                        mutation.request_id, mutation.commit_id
                    ));
                }
                Ok(MutationReply::Uncommitted { mutation }) => {
                    // Another answer landed after the look and moved the
                    // turn on: this answer is not used, and the turn stays
                    // where the other answer left it.
                    if let Some(answered) =
                        answered_since_the_look(thread, &interaction.interaction_id)
                    {
                        return Ok(answered);
                    }
                    return Err(format!(
                        "background approval task foreground did not commit: {mutation:?}"
                    ));
                }
                Err(error) => {
                    return Err(format!(
                        "background approval task foreground failed: {error:?}"
                    ));
                }
            }
        }
        let mut projection =
            TuiSurfaceProjection::from_surface_snapshot(&attachment.baseline.snapshot);
        projection.focus_operation(operation_id.clone());
        let delivery_watermark = controller.surface_delivery_watermark(&operation_id);
        let _ = event_tx.send(TuiEvent::BackgroundTaskOutputAttached {
            task_id: task_id.clone(),
        });
        // The calls of the reply were requested before this attached: their
        // rows show what they do before they run.
        for event in projection
            .hydrate_after_delivery_watermark(&operation_id, &delivery_watermark)
            .map_err(|error| format!("typed TUI approval hydration failed: {error:?}"))?
            .into_iter()
            .chain(projection.requests_of_unfinished_calls(&operation_id))
        {
            let _ = event_tx.send(event);
        }
        controller
            .install_surface(attachment.client.clone(), operation_id.clone())
            .map_err(|error| error.to_string())?;
        activation.disarm();
        guard.controller_installed();
        Some((guard, projection))
    } else {
        None
    };
    let decision = if approved {
        SurfaceAllowDeny::Allow
    } else {
        SurfaceAllowDeny::Deny
    };
    before_the_answer_is_sent(approval_id);
    // Whether an earlier try may have reached the runtime unanswered.
    let mut tried_before = false;
    let result = loop {
        match attachment.client.respond_interaction_by_id(
            SurfaceRequestId::new(),
            interaction.interaction_id.clone(),
            SurfaceClientInteractionAnswer::BackgroundApproval {
                decision,
                confirmed_mcp_definition_digest: confirmed_mcp_definition_digest
                    .filter(|_| approved)
                    .and_then(|digest| NonEmptyText::try_new(digest.to_string()).ok()),
            },
        ) {
            Err(deepanvil_runtime::surface::SurfaceClientCommandError::RuntimeUnavailable)
                if Instant::now() < deadline =>
            {
                tried_before = true;
                std::thread::sleep(Duration::from_millis(10));
            }
            result => break result,
        }
    }
    .map_err(|error| format!("background approval response failed: {error:?}"));
    // Another terminal may answer between the look above and this answer:
    // the runtime then keeps the first, and says so. The same answer, kept
    // from a try that reached the runtime but heard nothing back, is this
    // one.
    let answered_before = match result? {
        MutationReply::Committed { value, .. } => match value.disposition {
            deepanvil_runtime::surface::RespondInteractionDisposition::Resolved { .. } => None,
            deepanvil_runtime::surface::RespondInteractionDisposition::AlreadyResolved {
                winning_receipt,
            } => {
                let allowed = allowed_by(&winning_receipt);
                (!tried_before || allowed != Some(approved)).then_some(allowed)
            }
        },
        MutationReply::Deferred { .. } => {
            return Err("background approval response was deferred".to_string());
        }
        MutationReply::Uncommitted { mutation } => {
            return Err(format!(
                "background approval response was not committed: {mutation:?}"
            ));
        }
    };
    if let Some((mut guard, mut projection)) = foreground_run.take() {
        projection.focus_operation(operation_id.clone());
        let outcome = drain_operation(
            &surface,
            &attachment.client,
            &operation_id,
            &mut subscription,
            &mut projection,
            controller,
            event_tx,
        )
        .map_err(|error| error.to_string())?;
        if !matches!(
            outcome,
            TuiHostedOperationOutcome::Turn { ref status } if status == "backgrounded"
        ) {
            guard.terminal_observed();
        }
    } else {
        detach(&surface, &attachment.client);
    }
    let snapshot = read_snapshot(thread).map_err(|error| error.to_string())?;
    Ok((
        match answered_before {
            Some(allowed) => {
                BackgroundApprovalAnswer::NotUsed(CallNoLongerWaits::AnsweredBefore { allowed })
            }
            None => BackgroundApprovalAnswer::Answered(task_id),
        },
        SurfaceProjectionState::from_surface_snapshot(&snapshot),
    ))
}

pub(crate) fn read_goal(
    thread: &RuntimeSurfaceThreadHandle,
) -> io::Result<Option<deepanvil_core::goal_types::ThreadGoal>> {
    let snapshot = read_snapshot(thread)?;
    Ok(snapshot.goal.as_ref().map(|goal| {
        crate::surface_projection::thread_goal_from_surface(
            goal,
            snapshot.thread.created_at,
            snapshot.thread.updated_at,
        )
    }))
}

pub(crate) fn edit_goal_with_committed(
    thread: &RuntimeSurfaceThreadHandle,
    objective: String,
    committed: impl FnOnce(),
) -> io::Result<SurfaceProjectionState> {
    mutate_idle_goal_with_committed(thread, committed, |goal| {
        Ok(GoalMutationAction::Edit {
            fence: goal_fence(goal),
            objective: NonEmptyText::try_new(objective)
                .map_err(|error| io::Error::other(error.to_string()))?,
            token_budget: GoalTokenBudgetUpdate::Keep,
        })
    })
}

pub(crate) fn clear_goal(
    thread: &RuntimeSurfaceThreadHandle,
) -> io::Result<SurfaceProjectionState> {
    mutate_idle_goal(thread, |goal| {
        Ok(GoalMutationAction::Clear {
            fence: goal_fence(goal),
        })
    })
}

pub(crate) fn pause_goal(
    thread: &RuntimeSurfaceThreadHandle,
) -> io::Result<SurfaceProjectionState> {
    let surface = thread.surface();
    let attachment = attach_goal(&surface, false)?;
    let snapshot = &attachment.baseline.snapshot;
    let current = snapshot
        .goal
        .as_ref()
        .ok_or_else(|| io::Error::other("no goal is currently set"))?;
    let result = attachment
        .client
        .pause_goal_operation(SurfaceRequestId::new(), goal_fence(current));
    detach(&surface, &attachment.client);
    let output = match result
        .map_err(|error| io::Error::other(format!("typed TUI Goal pause failed: {error:?}")))?
    {
        MutationReply::Committed { value, .. } => value,
        MutationReply::Deferred { mutation, .. } => {
            return Err(io::Error::other(format!(
                "typed TUI Goal pause deferred: request={:?} commit={:?}",
                mutation.request_id, mutation.commit_id
            )));
        }
        MutationReply::Uncommitted { mutation } => {
            return Err(io::Error::other(format!(
                "typed TUI Goal pause did not commit: {mutation:?}"
            )));
        }
    };
    committed_goal_projection(thread, &output.goal_cursor)
}

fn mutate_idle_goal(
    thread: &RuntimeSurfaceThreadHandle,
    action: impl FnOnce(&SurfaceGoal) -> io::Result<GoalMutationAction>,
) -> io::Result<SurfaceProjectionState> {
    mutate_idle_goal_with_committed(thread, || {}, action)
}

fn mutate_idle_goal_with_committed(
    thread: &RuntimeSurfaceThreadHandle,
    committed: impl FnOnce(),
    action: impl FnOnce(&SurfaceGoal) -> io::Result<GoalMutationAction>,
) -> io::Result<SurfaceProjectionState> {
    let surface = thread.surface();
    let attachment = attach_goal(&surface, false)?;
    let snapshot = &attachment.baseline.snapshot;
    let current = snapshot
        .goal
        .as_ref()
        .ok_or_else(|| io::Error::other("no goal is currently set"))?;
    let result = attachment
        .client
        .goal_mutation(SurfaceRequestId::new(), action(current)?);
    detach(&surface, &attachment.client);
    let output = committed_goal_output(
        result.map_err(|error| io::Error::other(format!("typed TUI Goal failed: {error:?}")))?,
    )?;
    committed();
    committed_goal_projection(thread, &output.change_cursor)
}

fn committed_goal_projection(
    thread: &RuntimeSurfaceThreadHandle,
    change_cursor: &deepanvil_runtime::surface::SurfaceCursor,
) -> io::Result<SurfaceProjectionState> {
    let snapshot = read_snapshot(thread).map_err(|error| {
        io::Error::other(format!(
            "Goal mutation committed but TUI projection failed: {error}"
        ))
    })?;
    if !goal_projection_cursor_covers_commit(&snapshot.cursor, change_cursor) {
        return Err(io::Error::other(
            "Goal mutation committed but TUI projection failed: fresh snapshot did not include the committed cursor",
        ));
    }
    let projection = SurfaceProjectionState::from_surface_snapshot(&snapshot);
    let presentation = if projection.current_goal.is_some() {
        GoalProjectionPresentation::Updated
    } else {
        GoalProjectionPresentation::Cleared
    };
    Ok(projection.with_goal_presentation(presentation))
}

fn goal_projection_cursor_covers_commit(
    snapshot_cursor: &deepanvil_runtime::surface::SurfaceCursor,
    committed_cursor: &deepanvil_runtime::surface::SurfaceCursor,
) -> bool {
    snapshot_cursor.thread_id == committed_cursor.thread_id
        && snapshot_cursor.incarnation == committed_cursor.incarnation
        && snapshot_cursor.next_seq >= committed_cursor.next_seq
}

pub(crate) fn set_goal_and_run_with_committed(
    thread: &RuntimeSurfaceThreadHandle,
    objective: String,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
    committed: impl FnOnce(),
) -> io::Result<TuiHostedOperationOutcome> {
    run_goal_mutation(
        thread,
        controller,
        event_tx,
        committed,
        || {},
        move |snapshot| {
            let objective = NonEmptyText::try_new(objective)
                .map_err(|error| io::Error::other(error.to_string()))?;
            Ok(GoalMutationAction::SetAndRun {
                expected_goal: snapshot
                    .goal
                    .as_ref()
                    .map(|goal| ExpectedGoal::Exact(goal_fence(goal)))
                    .unwrap_or(ExpectedGoal::None),
                token_budget: snapshot.goal.as_ref().and_then(|goal| goal.token_budget),
                input: supplied_goal_input(objective.as_str(), None, &[])?,
                objective,
            })
        },
    )
}

pub(crate) fn resume_goal_and_run(
    thread: &RuntimeSurfaceThreadHandle,
    prompt: String,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<TuiHostedOperationOutcome> {
    run_goal_mutation(
        thread,
        controller,
        event_tx,
        || {},
        || {},
        move |snapshot| {
            let goal = snapshot
                .goal
                .as_ref()
                .ok_or_else(|| io::Error::other("no goal is currently set"))?;
            Ok(GoalMutationAction::ResumeAndRun {
                fence: goal_fence(goal),
                input: supplied_goal_input(&prompt, None, &[])?,
            })
        },
    )
}

pub(crate) fn resume_goal_and_run_multimodal(
    thread: &RuntimeSurfaceThreadHandle,
    prompt: String,
    typed: Option<deepanvil_core::conversation::TypedParts>,
    images: Vec<ImageInput>,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<TuiHostedOperationOutcome> {
    run_goal_mutation(
        thread,
        controller,
        event_tx,
        || {},
        || {},
        move |snapshot| {
            let goal = snapshot
                .goal
                .as_ref()
                .ok_or_else(|| io::Error::other("no goal is currently set"))?;
            Ok(GoalMutationAction::ResumeAndRun {
                fence: goal_fence(goal),
                input: supplied_goal_input(&prompt, typed.as_ref(), &images)?,
            })
        },
    )
}

pub(crate) fn resume_goal_and_run_with_started(
    thread: &RuntimeSurfaceThreadHandle,
    prompt: String,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
    started: impl FnOnce(),
) -> io::Result<TuiHostedOperationOutcome> {
    run_goal_mutation(
        thread,
        controller,
        event_tx,
        || {},
        started,
        move |snapshot| {
            let goal = snapshot
                .goal
                .as_ref()
                .ok_or_else(|| io::Error::other("no goal is currently set"))?;
            Ok(GoalMutationAction::ResumeAndRun {
                fence: goal_fence(goal),
                input: supplied_goal_input(&prompt, None, &[])?,
            })
        },
    )
}

fn run_goal_mutation(
    thread: &RuntimeSurfaceThreadHandle,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
    committed: impl FnOnce(),
    started: impl FnOnce(),
    action: impl FnOnce(&SurfaceSnapshot) -> io::Result<GoalMutationAction>,
) -> io::Result<TuiHostedOperationOutcome> {
    let mut activation = SurfaceActivationGuard::begin(controller)?;
    let surface = thread.surface();
    let attachment = attach_goal(&surface, true)?;
    let mut guard = SurfaceRunGuard::new(&surface, attachment.client.clone(), controller);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .ok_or_else(|| io::Error::other("typed TUI Goal subscription unavailable"))?;
    let mut projection = TuiSurfaceProjection::from_surface_snapshot(&attachment.baseline.snapshot);
    let output = committed_goal_output(
        attachment
            .client
            .goal_mutation(
                SurfaceRequestId::new(),
                action(&attachment.baseline.snapshot)?,
            )
            .map_err(|error| io::Error::other(format!("typed TUI Goal failed: {error:?}")))?,
    )?;
    committed();
    let goal = output
        .goal
        .as_ref()
        .ok_or_else(|| io::Error::other("typed TUI Goal mutation removed the goal"))?;
    let operation_id = output
        .operation_id
        .ok_or_else(|| io::Error::other("typed TUI Goal mutation did not start an operation"))?;
    guard.bind_operation(operation_id.clone());
    projection.focus_operation(operation_id.clone());
    controller.install_surface_goal(
        attachment.client.clone(),
        operation_id.clone(),
        goal_fence(goal),
    )?;
    started();
    activation.disarm();
    guard.controller_installed();
    let result = drain_operation(
        &surface,
        &attachment.client,
        &operation_id,
        &mut subscription,
        &mut projection,
        controller,
        event_tx,
    );
    if result.is_ok() {
        guard.terminal_observed();
    }
    result
}

fn attach_goal(
    surface: &RuntimeSurfaceHandle,
    running: bool,
) -> io::Result<deepanvil_runtime::surface::FreshSurfaceAttachment> {
    let mut capabilities = BTreeSet::from([
        SurfaceCapability::ReadSnapshot,
        SurfaceCapability::ManageGoal,
    ]);
    let mut interaction_capabilities = BTreeSet::new();
    if running {
        capabilities.extend([
            SurfaceCapability::SubmitOperation,
            SurfaceCapability::ControlBoundOperation,
            SurfaceCapability::RespondGrantedInteraction,
        ]);
        interaction_capabilities.extend([
            SurfaceInteractionKind::ToolApproval,
            SurfaceInteractionKind::PermissionRequest,
            SurfaceInteractionKind::UserInput,
            SurfaceInteractionKind::McpElicitation,
        ]);
    }
    match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: capabilities,
        interaction_capabilities,
    }) {
        AttachResult::FreshAttached { attachment } => Ok(attachment),
        _ => Err(io::Error::other("typed TUI Goal attachment unavailable")),
    }
}

fn committed_goal_output(
    reply: MutationReply<deepanvil_runtime::surface::GoalMutationOutput>,
) -> io::Result<deepanvil_runtime::surface::GoalMutationOutput> {
    match reply {
        MutationReply::Committed { value, .. } => Ok(value),
        MutationReply::Deferred { mutation, .. } => Err(io::Error::other(format!(
            "typed TUI Goal mutation deferred: request={:?} commit={:?}",
            mutation.request_id, mutation.commit_id
        ))),
        MutationReply::Uncommitted { mutation } => Err(io::Error::other(format!(
            "typed TUI Goal mutation did not commit: {mutation:?}"
        ))),
    }
}

fn supplied_goal_input(
    prompt: &str,
    typed: Option<&deepanvil_core::conversation::TypedParts>,
    images: &[ImageInput],
) -> io::Result<GoalRunInput> {
    Ok(GoalRunInput::Supplied {
        request: SurfaceInputRequest::prompt(prompt, typed, images.iter().map(surface_image_block)),
    })
}

fn surface_image_block(image: &ImageInput) -> SurfaceInputRequestBlock {
    let detail = match image.detail {
        deepanvil_core::conversation::ImageDetail::Low => SurfaceImageDetail::Low,
        deepanvil_core::conversation::ImageDetail::High => SurfaceImageDetail::High,
        deepanvil_core::conversation::ImageDetail::Original => SurfaceImageDetail::Original,
        deepanvil_core::conversation::ImageDetail::Auto => SurfaceImageDetail::Auto,
    };
    let source = match &image.source {
        ImageSource::Base64 { media_type, data } => SurfaceImageSource::Base64 {
            media_type: deepanvil_runtime::surface::CanonicalMime::try_new(media_type.clone())
                .expect("validated image MIME"),
            data: data.clone(),
            digest: Sha256Digest::digest(
                &base64::Engine::decode(
                    &base64::engine::general_purpose::STANDARD,
                    data.as_bytes(),
                )
                .expect("validated image base64"),
            ),
        },
        ImageSource::Url { url } => SurfaceImageSource::Url {
            url: deepanvil_runtime::surface::CanonicalUri::try_new(url.clone())
                .expect("validated image URL"),
        },
        ImageSource::File { file_id } => SurfaceImageSource::File {
            file_id: NonEmptyText::try_new(file_id.clone()).expect("validated image file id"),
        },
    };
    SurfaceInputRequestBlock::Image { source, detail }
}

fn goal_fence(goal: &SurfaceGoal) -> SurfaceGoalFence {
    SurfaceGoalFence {
        goal_id: goal.goal_id.clone(),
        goal_revision: goal.goal_revision,
        goal_owner_epoch: goal.goal_owner_epoch,
    }
}

pub(crate) fn launch_workflow(
    thread: &RuntimeSurfaceThreadHandle,
    name: &str,
    raw_args: Option<&str>,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<()> {
    if thread.session_id().is_none() {
        return Err(io::Error::other(
            "typed workflow launch requires recorded conversation history",
        ));
    }
    let surface = thread.surface();
    let attach_deadline = Instant::now() + Duration::from_secs(5);
    let attachment = loop {
        match surface.attach_fresh(FreshAttachRequest {
            request_id: SurfaceRequestId::new(),
            role: SurfaceAttachmentRole::Tui,
            requested_capabilities: BTreeSet::from([
                SurfaceCapability::ReadSnapshot,
                SurfaceCapability::ControlBoundOperation,
                SurfaceCapability::ManageWorkflow,
            ]),
            interaction_capabilities: BTreeSet::new(),
        }) {
            AttachResult::FreshAttached { attachment } => break attachment,
            AttachResult::Unavailable {
                reason: SurfaceUnavailableReason::RuntimeUnavailable,
            } if Instant::now() < attach_deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            AttachResult::Denied { reason } => {
                return Err(io::Error::other(format!(
                    "typed TUI workflow attachment denied: {reason:?}"
                )));
            }
            AttachResult::Unavailable { reason } => {
                return Err(io::Error::other(format!(
                    "typed TUI workflow attachment unavailable: {reason:?}"
                )));
            }
            AttachResult::ThreadClosed { .. } => {
                return Err(io::Error::other(
                    "typed TUI workflow attachment found a closed thread",
                ));
            }
            AttachResult::CursorAttached { .. }
            | AttachResult::SnapshotRequired { .. }
            | AttachResult::InvalidCursor { .. } => {
                return Err(io::Error::other(
                    "typed TUI workflow fresh attachment returned an invalid result",
                ));
            }
        }
    };
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .ok_or_else(|| io::Error::other("typed TUI workflow subscription unavailable"))?;
    let mut projection = TuiSurfaceProjection::from_surface_snapshot(&attachment.baseline.snapshot);
    let result = attachment.client.workflow_control(
        SurfaceRequestId::new(),
        WorkflowControlAction::Launch {
            catalog_entry_id: SurfaceCatalogEntryId::try_new(name)
                .map_err(|error| io::Error::other(error.to_string()))?,
            observed_catalog_revision: WorkflowCatalogRevision::try_new(1)
                .expect("initial workflow catalog revision is positive"),
            args: parse_workflow_args(raw_args)?,
            parent: None,
        },
    );
    use crate::diagnostics::WORKFLOW_NOT_STARTED_PREFIX;
    let output = match result.map_err(|error| {
        let cause = match error {
            SurfaceClientCommandError::RuntimeUnavailable => "the runtime is unavailable",
            SurfaceClientCommandError::Unauthorized => {
                "the TUI may not manage workflows in this conversation"
            }
        };
        io::Error::other(format!("{WORKFLOW_NOT_STARTED_PREFIX}{cause}"))
    })? {
        MutationReply::Committed { value, .. } => value,
        MutationReply::Deferred { mutation, .. } => {
            detach(&surface, &attachment.client);
            return Err(io::Error::other(format!(
                "typed TUI workflow launch deferred: request={:?} commit={:?}",
                mutation.request_id, mutation.commit_id
            )));
        }
        MutationReply::Uncommitted { mutation } => {
            detach(&surface, &attachment.client);
            let cause = match &mutation {
                UncommittedMutation::Invalid { error, .. } => error.error().message.as_str(),
                UncommittedMutation::Stale { error, .. } => error.error().message.as_str(),
                UncommittedMutation::Unavailable { error, .. } => error.error().message.as_str(),
                UncommittedMutation::CommitFailed { error, .. } => error.error().message.as_str(),
            };
            return Err(io::Error::other(format!(
                "{WORKFLOW_NOT_STARTED_PREFIX}{cause}"
            )));
        }
    };
    let operation_id = output
        .operation_id
        .ok_or_else(|| io::Error::other("typed TUI workflow launch has no operation"))?;
    let monitor_client = attachment.client.clone();
    let monitor_surface = surface.clone();
    let monitor_events = event_tx.clone();
    let monitor_operation_id = operation_id.clone();
    let monitor_workflow_run_id = output.workflow.workflow_run_id.clone();
    std::thread::Builder::new()
        .name(format!("tui-workflow-{}", output.workflow.task_id.as_str()))
        .spawn(move || {
            let mut notification_sent = false;
            let mut retry_visible = false;
            loop {
                let Some(item) = subscription.recv_timeout(Duration::from_millis(100)) else {
                    continue;
                };
                match item {
                    SurfaceSubscriptionItem::Batch { batch } => {
                        let terminal = batch.events.as_slice().iter().any(|envelope| {
                            matches!(
                                &envelope.event,
                                SurfaceEvent::Operation(OperationPatch::Terminal { record })
                                    if record.operation_id == monitor_operation_id
                            )
                        });
                        let workflow_terminal =
                            batch_contains_workflow_terminal(&batch, &monitor_workflow_run_id);
                        match projection.project_typed_batch(&batch) {
                            Ok(events) => {
                                // The projection follows the whole
                                // conversation. The text, tool rows and notes
                                // of its turns come from their own
                                // subscriptions; from here they would show
                                // twice.
                                for event in events.into_iter().filter(|event| {
                                    matches!(event, TuiEvent::SurfaceProjectionSynced(_))
                                }) {
                                    let _ = monitor_events.send(event);
                                }
                                if workflow_terminal && !notification_sent {
                                    if let Some(event) = projection
                                        .terminal_workflow_notification(&monitor_workflow_run_id)
                                    {
                                        let _ = monitor_events.send(event);
                                        notification_sent = true;
                                    }
                                }
                            }
                            Err(error) => {
                                let _ = monitor_events.send(TuiEvent::Error(format!(
                                    "typed TUI workflow projection failed: {error:?}"
                                )));
                                let _ = monitor_client.cancel_operation(
                                    SurfaceRequestId::new(),
                                    monitor_operation_id.clone(),
                                );
                                break;
                            }
                        }
                        if terminal {
                            break;
                        }
                    }
                    SurfaceSubscriptionItem::ProviderRetry {
                        operation_id,
                        retry,
                    } => {
                        if operation_id == monitor_operation_id {
                            retry_visible = retry.is_some();
                            let _ = monitor_events.send(TuiEvent::WorkflowProviderRetry {
                                operation_id,
                                retry,
                            });
                        }
                    }
                    SurfaceSubscriptionItem::Gap { required } => {
                        let _ = monitor_events.send(TuiEvent::Error(format!(
                            "typed TUI workflow subscription gap requires {:?}",
                            required.reason
                        )));
                        let _ = monitor_client.cancel_operation(
                            SurfaceRequestId::new(),
                            monitor_operation_id.clone(),
                        );
                        break;
                    }
                    SurfaceSubscriptionItem::Sealed { .. } => break,
                }
            }
            if retry_visible {
                let _ = monitor_events.send(TuiEvent::WorkflowProviderRetry {
                    operation_id: monitor_operation_id,
                    retry: None,
                });
            }
            detach(&monitor_surface, &monitor_client);
        })
        .map_err(|error| {
            let _ = attachment
                .client
                .cancel_operation(SurfaceRequestId::new(), operation_id);
            detach(&surface, &attachment.client);
            io::Error::other(format!(
                "failed to start typed TUI workflow monitor: {error}"
            ))
        })?;
    Ok(())
}

fn batch_contains_workflow_terminal(
    batch: &deepanvil_runtime::surface::SurfaceCommitBatch,
    workflow_run_id: &SurfaceWorkflowRunId,
) -> bool {
    batch.events.as_slice().iter().any(|event| {
        matches!(
            &event.event,
            SurfaceEvent::Workflow(
                WorkflowPatch::Completed { fence, .. }
                    | WorkflowPatch::Failed { fence, .. }
                    | WorkflowPatch::Stopped { fence, .. }
                    | WorkflowPatch::Cancelled { fence, .. }
            ) if &fence.workflow_run_id == workflow_run_id
        )
    })
}

fn parse_workflow_args(raw_args: Option<&str>) -> io::Result<Vec<(NonEmptyText, DisplayText)>> {
    let Some(raw) = raw_args.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(Vec::new());
    };
    let mut args = std::collections::BTreeMap::<String, serde_json::Value>::new();
    if raw.starts_with('{') {
        let value: serde_json::Value =
            serde_json::from_str(raw).map_err(|error| io::Error::other(error.to_string()))?;
        let object = value
            .as_object()
            .ok_or_else(|| io::Error::other("workflow args JSON must be an object"))?;
        for (name, value) in object {
            args.insert(name.clone(), value.clone());
        }
    } else {
        for part in raw.split_whitespace() {
            let (name, value) = part.split_once('=').ok_or_else(|| {
                io::Error::other(format!("workflow arg `{part}` must use key=value"))
            })?;
            if name.trim().is_empty() {
                return Err(io::Error::other("workflow arg key cannot be empty"));
            }
            let value = serde_json::from_str(value)
                .unwrap_or_else(|_| serde_json::Value::String(value.to_string()));
            if args.insert(name.to_string(), value).is_some() {
                return Err(io::Error::other(format!(
                    "workflow arg `{name}` was provided more than once"
                )));
            }
        }
    }
    args.into_iter()
        .map(|(name, value)| {
            Ok((
                NonEmptyText::try_new(name).map_err(|error| io::Error::other(error.to_string()))?,
                DisplayText::new(value.to_string()),
            ))
        })
        .collect()
}

pub(crate) fn add_pinned_context(
    thread: &RuntimeSurfaceThreadHandle,
    note: &str,
) -> io::Result<()> {
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::ManagePinnedContext,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        _ => {
            return Err(io::Error::other(
                "typed TUI pinned context attachment unavailable",
            ));
        }
    };
    let revision = attachment.baseline.snapshot.pinned_context.revision;
    let entry = SurfacePinnedContextEntry {
        id: SurfaceCatalogEntryId::try_new(format!(
            "tui-note-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ))
        .map_err(|error| io::Error::other(error.to_string()))?,
        kind: SurfacePinnedContextKind::User,
        label: deepanvil_runtime::surface::NonEmptyText::try_new("remembered note")
            .map_err(|error| io::Error::other(error.to_string()))?,
        content: DisplayText::new(note),
        content_digest: Sha256Digest::digest(note.as_bytes()),
        source_revision: PinnedContextSourceRevision::User(
            PinnedUserRevision::try_new(1).expect("user pinned revision is positive"),
        ),
    };
    let result = attachment.client.pinned_context_mutation(
        SurfaceRequestId::new(),
        PinnedContextAction::Add {
            expected_revision: revision,
            entry,
            memory_receipt: None,
        },
    );
    detach(&surface, &attachment.client);
    match result
        .map_err(|error| io::Error::other(format!("typed TUI pinned context failed: {error:?}")))?
    {
        MutationReply::Committed { .. } => Ok(()),
        MutationReply::Uncommitted { mutation } => Err(io::Error::other(format!(
            "typed TUI pinned context did not commit: {mutation:?}"
        ))),
        MutationReply::Deferred { .. } => {
            Err(io::Error::other("typed TUI pinned context deferred"))
        }
    }
}

fn run_typed_thread(
    thread: &RuntimeSurfaceThreadHandle,
    request: HostedTurnRequest,
    config: RunConfig,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<TuiHostedOperationOutcome> {
    let surface = thread.surface();
    run_typed_surface(&surface, request, config, controller, event_tx)
}

fn run_typed_surface(
    surface: &RuntimeSurfaceHandle,
    request: HostedTurnRequest,
    config: RunConfig,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<TuiHostedOperationOutcome> {
    let mut activation = SurfaceActivationGuard::begin(controller)?;
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::SubmitOperation,
            SurfaceCapability::ControlBoundOperation,
            SurfaceCapability::RespondGrantedInteraction,
        ]),
        interaction_capabilities: BTreeSet::from([
            SurfaceInteractionKind::ToolApproval,
            SurfaceInteractionKind::PermissionRequest,
            SurfaceInteractionKind::UserInput,
            SurfaceInteractionKind::McpElicitation,
        ]),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        AttachResult::Denied { .. } => {
            return Err(io::Error::other("typed TUI surface attachment denied"));
        }
        AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. }
        | AttachResult::ThreadClosed { .. }
        | AttachResult::Unavailable { .. } => {
            return Err(io::Error::other("typed TUI surface unavailable"));
        }
    };
    let mut guard = SurfaceRunGuard::new(&surface, attachment.client.clone(), controller);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .ok_or_else(|| io::Error::other("typed TUI surface subscription unavailable"))?;
    let mut projection = TuiSurfaceProjection::from_surface_snapshot(&attachment.baseline.snapshot);
    if !typed_config_matches_surface(&config, &attachment.baseline.snapshot) {
        return Err(io::Error::other(
            "typed TUI config differs from runtime surface settings; update settings before submitting",
        ));
    }
    for event in projection.hydrate_open_streams() {
        let _ = event_tx
            .send(event.at_surface_cursor(controller.view().is_some(), projection.cursor()));
    }
    let intent = OperationRequestIntent {
        correlation: OperationIngressCorrelation::TuiUser,
        kind: OperationKind::UserTurn,
        input: Some(SurfaceInputRequest::prompt(
            request.prompt(),
            request.typed_parts(),
            request.images().iter().map(surface_image_block),
        )),
        replayability: ReplayabilityRequest::CaptureReplayableCapsule,
        settings_preparation: OperationSettingsPreparation::UseCurrent {
            expected_settings_revision: attachment.baseline.snapshot.settings.thread_revision,
            expected_policy_epoch: attachment.baseline.snapshot.settings.effective.policy_epoch,
        },
    };
    let reserved = match attachment
        .client
        .reserve_operation(SurfaceRequestId::new(), intent)
        .map_err(|error| io::Error::other(format!("typed TUI reserve failed: {error:?}")))?
    {
        MutationReply::Committed { value, .. } => value,
        MutationReply::Deferred {
            mutation,
            partial: deepanvil_runtime::surface::DeferredCommandValue::Provisional { value },
        } => {
            guard.bind_operation(value.operation_id.clone());
            return Err(io::Error::other(format!(
                "typed TUI reserve deferred and requires runtime reconciliation: request={:?} commit={:?}",
                mutation.request_id, mutation.commit_id
            )));
        }
        MutationReply::Deferred {
            mutation,
            partial: deepanvil_runtime::surface::DeferredCommandValue::NoValue,
        } => {
            return Err(io::Error::other(format!(
                "typed TUI reserve deferred without provisional operation: request={:?} commit={:?}",
                mutation.request_id, mutation.commit_id
            )));
        }
        MutationReply::Uncommitted { mutation } => {
            return Err(io::Error::other(format!(
                "typed TUI reserve did not commit: {mutation:?}"
            )));
        }
    };
    let operation_id = reserved.operation_id.clone();
    guard.bind_operation(operation_id.clone());
    projection.focus_operation(operation_id.clone());
    match attachment
        .client
        .admit_reserved(
            SurfaceRequestId::new(),
            operation_id.clone(),
            reserved.lease.lease_id,
        )
        .map_err(|error| io::Error::other(format!("typed TUI admission failed: {error:?}")))?
    {
        MutationReply::Committed { .. } => {}
        MutationReply::Deferred { mutation, .. } => {
            return Err(io::Error::other(format!(
                "typed TUI admission deferred and requires runtime reconciliation: request={:?} commit={:?}",
                mutation.request_id, mutation.commit_id
            )));
        }
        MutationReply::Uncommitted { mutation } => {
            return Err(io::Error::other(format!(
                "typed TUI admission did not commit: {mutation:?}"
            )));
        }
    }
    controller.install_surface(attachment.client.clone(), operation_id.clone())?;
    activation.disarm();
    guard.controller_installed();

    let result = drain_operation(
        &surface,
        &attachment.client,
        &operation_id,
        &mut subscription,
        &mut projection,
        controller,
        event_tx,
    );
    if result.is_ok() {
        guard.terminal_observed();
    }
    result
}

#[derive(Clone, Copy)]
enum RecoveryControl {
    Resume,
    Cancel,
}

fn control_recovered_operation(
    thread: &RuntimeSurfaceThreadHandle,
    expected_operation_id: &SurfaceOperationId,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
    control: RecoveryControl,
) -> io::Result<TuiHostedOperationOutcome> {
    let mut activation = SurfaceActivationGuard::begin(controller)?;
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::ControlBoundOperation,
            SurfaceCapability::RespondGrantedInteraction,
        ]),
        interaction_capabilities: BTreeSet::from([
            SurfaceInteractionKind::ToolApproval,
            SurfaceInteractionKind::PermissionRequest,
            SurfaceInteractionKind::UserInput,
            SurfaceInteractionKind::McpElicitation,
        ]),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        AttachResult::Denied { .. } => {
            return Err(io::Error::other("typed TUI recovery attachment denied"));
        }
        AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. }
        | AttachResult::ThreadClosed { .. }
        | AttachResult::Unavailable { .. } => {
            return Err(io::Error::other(
                "typed TUI recovery attachment unavailable",
            ));
        }
    };
    let mut guard = SurfaceRunGuard::new(&surface, attachment.client.clone(), controller);
    guard.preserve_operation();
    let recovery = attachment
        .baseline
        .snapshot
        .recoverable_user_operation()
        .ok_or_else(|| io::Error::other("no recoverable operation is available"))?;
    let operation_id = recovery.operation_id().clone();
    if &operation_id != expected_operation_id {
        return Err(io::Error::other(
            "recoverable operation changed before the command was admitted",
        ));
    }
    guard.bind_operation(operation_id.clone());
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .ok_or_else(|| io::Error::other("typed TUI recovery subscription unavailable"))?;
    let mut projection = TuiSurfaceProjection::from_surface_snapshot(&attachment.baseline.snapshot);
    projection.focus_operation(operation_id.clone());
    for event in projection.hydrate_open_streams() {
        let _ = event_tx
            .send(event.at_surface_cursor(controller.view().is_some(), projection.cursor()));
    }

    match control {
        RecoveryControl::Resume => {
            match attachment
                .client
                .resume_recoverable(SurfaceRequestId::new(), recovery)
                .map_err(|error| io::Error::other(format!("typed TUI resume failed: {error:?}")))?
            {
                MutationReply::Committed { .. } => guard.operation_started(),
                MutationReply::Deferred { mutation, .. } => {
                    return Err(io::Error::other(format!(
                        "typed TUI resume deferred and requires runtime reconciliation: request={:?} commit={:?}",
                        mutation.request_id, mutation.commit_id
                    )));
                }
                MutationReply::Uncommitted { mutation } => {
                    return Err(io::Error::other(format!(
                        "typed TUI resume did not commit: {mutation:?}"
                    )));
                }
            }
        }
        RecoveryControl::Cancel => {
            match attachment
                .client
                .cancel_operation(SurfaceRequestId::new(), operation_id.clone())
                .map_err(|error| {
                    io::Error::other(format!("typed TUI recovery cancel failed: {error:?}"))
                })? {
                MutationReply::Committed { .. } => {}
                MutationReply::Deferred { mutation, .. } => {
                    return Err(io::Error::other(format!(
                        "typed TUI recovery cancel deferred and requires runtime reconciliation: request={:?} commit={:?}",
                        mutation.request_id, mutation.commit_id
                    )));
                }
                MutationReply::Uncommitted { mutation } => {
                    return Err(io::Error::other(format!(
                        "typed TUI recovery cancel did not commit: {mutation:?}"
                    )));
                }
            }
        }
    }

    controller.install_surface(attachment.client.clone(), operation_id.clone())?;
    activation.disarm();
    guard.controller_installed();
    let result = drain_operation(
        &surface,
        &attachment.client,
        &operation_id,
        &mut subscription,
        &mut projection,
        controller,
        event_tx,
    );
    if result.is_ok() {
        guard.terminal_observed();
    }
    result
}

fn typed_config_matches_surface(
    config: &RunConfig,
    snapshot: &deepanvil_runtime::surface::SurfaceSnapshot,
) -> bool {
    let expected_cwd = config.cwd.clone().unwrap_or_else(|| {
        std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from("/"))
    });
    let Ok(expected_cwd) = deepanvil_runtime::surface::CanonicalPath::try_new(expected_cwd) else {
        return false;
    };
    let expected_roots = config
        .runtime_workspace_roots
        .clone()
        .unwrap_or_else(|| vec![expected_cwd.as_path().to_path_buf()]);
    let expected_roots = expected_roots
        .into_iter()
        .map(deepanvil_runtime::surface::CanonicalPath::try_new)
        .collect::<Result<Vec<_>, _>>();
    let Ok(expected_roots) = expected_roots else {
        return false;
    };
    let expected_approval_mode = match config.approval_mode {
        deepanvil_core::approval_types::ApprovalMode::Suggest => {
            deepanvil_runtime::surface::SurfaceApprovalMode::Suggest
        }
        deepanvil_core::approval_types::ApprovalMode::AutoEdit => {
            deepanvil_runtime::surface::SurfaceApprovalMode::AutoEdit
        }
        deepanvil_core::approval_types::ApprovalMode::FullAuto => {
            deepanvil_runtime::surface::SurfaceApprovalMode::FullAuto
        }
        deepanvil_core::approval_types::ApprovalMode::Plan => {
            deepanvil_runtime::surface::SurfaceApprovalMode::Plan
        }
    };
    let expected_reasoning = match config.reasoning_effort {
        deepanvil_core::config::ReasoningEffort::Low => {
            deepanvil_runtime::surface::SurfaceReasoningEffort::Low
        }
        deepanvil_core::config::ReasoningEffort::High => {
            deepanvil_runtime::surface::SurfaceReasoningEffort::High
        }
        deepanvil_core::config::ReasoningEffort::Max => {
            deepanvil_runtime::surface::SurfaceReasoningEffort::Max
        }
    };
    snapshot.settings.effective.model.as_str() == config.model.display_name()
        && snapshot.settings.effective.cwd == expected_cwd
        && snapshot.settings.effective.workspace_roots == expected_roots
        && snapshot.settings.effective.approval_mode == expected_approval_mode
        && snapshot.settings.effective.reasoning_effort == expected_reasoning
}

fn drain_operation(
    surface: &RuntimeSurfaceHandle,
    client: &RuntimeSurfaceClientHandle,
    operation_id: &SurfaceOperationId,
    subscription: &mut deepanvil_runtime::surface::SurfaceSubscriptionReceiver,
    projection: &mut TuiSurfaceProjection,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
) -> io::Result<TuiHostedOperationOutcome> {
    drain_operation_with_boundary(
        surface,
        client,
        operation_id,
        subscription,
        projection,
        controller,
        event_tx,
        false,
    )
}

struct TerminalWaiterGuard {
    cancellation: OptionalProcessLocalCancel,
    waiter: Option<std::thread::JoinHandle<()>>,
}

type TerminalWaitReceiver =
    mpsc::Receiver<Result<WaitOperationTerminalResult, SurfaceClientCommandError>>;

impl TerminalWaiterGuard {
    fn start(
        client: &RuntimeSurfaceClientHandle,
        operation: &SurfaceOperationId,
    ) -> (Self, TerminalWaitReceiver) {
        let (sender, receiver) = mpsc::bounded(1);
        let cancellation = OptionalProcessLocalCancel::new();
        let caller = cancellation.clone();
        let client = client.clone();
        let operation = operation.clone();
        let waiter = std::thread::spawn(move || {
            let result = client.wait_operation_terminal_with_cancel(
                SurfaceRequestId::new(),
                operation,
                caller,
            );
            let _ = sender.send(result);
        });
        (
            Self {
                cancellation,
                waiter: Some(waiter),
            },
            receiver,
        )
    }

    fn cancel_and_join(&mut self) {
        self.cancellation.cancel();
        self.join();
    }

    fn join(&mut self) {
        if let Some(waiter) = self.waiter.take() {
            let _ = waiter.join();
        }
    }
}

impl Drop for TerminalWaiterGuard {
    fn drop(&mut self) {
        self.cancel_and_join();
    }
}

struct OperationDeliveryGuard<'sender> {
    sender: &'sender mpsc::Sender<TuiEvent>,
    operation: SurfaceOperationId,
    routed: bool,
    release_at: Option<deepanvil_runtime::surface::SurfaceCursor>,
    reader: Option<crate::operation_controller::MainReader>,
}

impl<'sender> OperationDeliveryGuard<'sender> {
    fn new(
        sender: &'sender mpsc::Sender<TuiEvent>,
        operation: &SurfaceOperationId,
        routed: bool,
    ) -> Self {
        Self {
            sender,
            operation: operation.clone(),
            routed,
            release_at: None,
            reader: None,
        }
    }

    fn for_reader(
        sender: &'sender mpsc::Sender<TuiEvent>,
        operation: &SurfaceOperationId,
        controller: &TuiSurfaceTaskControl,
    ) -> Self {
        let mut guard = Self::new(sender, operation, controller.view().is_some());
        guard.reader = controller.main_reader(operation);
        if let Some(reader) = &guard.reader {
            reader.begin();
        }
        guard
    }

    fn send(&mut self, event: TuiEvent, cursor: &deepanvil_runtime::surface::SurfaceCursor) -> bool {
        let terminal = matches!(
            event,
            TuiEvent::SessionCompleted { .. } | TuiEvent::TerminalRecoveryNeeded(_)
        );
        let event = event.at_operation_cursor(self.routed, cursor, &self.operation);
        let owned = matches!(&event, TuiEvent::SurfaceDelivery(delivery) if delivery.2.is_some());
        if terminal && let Some(reader) = self.reader.take() {
            reader.close();
        }
        if self.sender.send(event).is_err() {
            return false;
        }
        if terminal {
            self.release_at = None;
        } else if owned || self.release_at.is_some() {
            self.release_at = Some(cursor.clone());
        }
        true
    }

    fn failed(&mut self, cursor: &deepanvil_runtime::surface::SurfaceCursor) {
        self.send(
            TuiEvent::SessionCompleted {
                status: "failed".into(),
            },
            cursor,
        );
    }

    fn error(&mut self, message: String, cursor: &deepanvil_runtime::surface::SurfaceCursor) {
        let event = if self.routed {
            TuiEvent::Diagnostic(crate::diagnostics::TuiDiagnostic::from_message(
                crate::diagnostics::DiagnosticContext::Runtime,
                message,
            ))
        } else {
            TuiEvent::Error(message)
        };
        self.send(event, cursor);
    }
}

impl Drop for OperationDeliveryGuard<'_> {
    fn drop(&mut self) {
        let seeded = self.reader.take().and_then(|reader| reader.close());
        if let Some(cursor) = self.release_at.take().or(seeded) {
            let _ = self
                .sender
                .send(TuiEvent::OperationReleased.at_operation_cursor(
                    true,
                    &cursor,
                    &self.operation,
                ));
        }
    }
}

fn drain_operation_with_boundary(
    surface: &RuntimeSurfaceHandle,
    client: &RuntimeSurfaceClientHandle,
    operation_id: &SurfaceOperationId,
    subscription: &mut deepanvil_runtime::surface::SurfaceSubscriptionReceiver,
    projection: &mut TuiSurfaceProjection,
    controller: &TuiSurfaceTaskControl,
    event_tx: &mpsc::Sender<TuiEvent>,
    defer_compacted_until_terminal: bool,
) -> io::Result<TuiHostedOperationOutcome> {
