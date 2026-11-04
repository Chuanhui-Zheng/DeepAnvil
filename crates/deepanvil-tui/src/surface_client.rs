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
