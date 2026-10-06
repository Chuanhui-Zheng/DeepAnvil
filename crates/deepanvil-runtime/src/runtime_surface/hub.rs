use super::commands::{
    AcpAttachmentCapabilityProfile, AcpStandardCapabilitySet, AttachDeniedReason, AttachResult,
    CursorAttachRequest, CursorSurfaceAttachment, DetachRequest, DetachResult,
    DetachRevocationReceipt, FreshAttachRequest, FreshSurfaceAttachment, InvalidCursor,
    InvalidCursorReason, RuntimeSurfaceClientHandle, RuntimeSurfaceCommandDispatcher,
    SURFACE_RETAINED_BYTE_LIMIT, SURFACE_RETAINED_EVENT_LIMIT, SURFACE_SUBSCRIBER_BYTE_LIMIT,
    SURFACE_SUBSCRIBER_EVENT_LIMIT, SnapshotAtCursor, SnapshotRequired, SnapshotRequiredReason,
    SurfaceAttachAuthority, SurfaceAttachmentCapabilities, SurfaceCommitBatch, SurfaceEvent,
    SurfaceSnapshot, SurfaceSubscriptionHandle, SurfaceSubscriptionItem,
    SurfaceSubscriptionSealReason,
};
use super::identity::{
    CanonicalPath, CapabilityRevision, HostIncarnation, NonEmptySet, NonEmptyText, Sha256Digest,
    SurfaceAttachmentGrant, SurfaceAttachmentId, SurfaceAttachmentRole, SurfaceCapability,
    SurfaceCapabilityCallId, SurfaceCursor, SurfaceOperationId, SurfaceRemoteTerminalId,
    SurfaceThreadId, SurfaceUnavailableReason,
};
use super::interaction::SurfaceInteractionKind;
use super::projection::{OperationPatch, SurfaceCapabilityCallKind, SurfaceTerminalExitStatus};
use super::reducer::canonical_batch_encoded_bytes;
use deepanvil_core::provider_types::ProviderRetry;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{
    Receiver as SyncReceiver, SyncSender, TryRecvError, TrySendError, sync_channel,
};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SurfaceHubConfig {
    pub retained_event_limit: u64,
    pub retained_byte_limit: u64,
    pub subscriber_event_limit: u64,
    pub subscriber_byte_limit: u64,
    pub maximum_subscribers: usize,
}

impl Default for SurfaceHubConfig {
    fn default() -> Self {
        Self {
            retained_event_limit: SURFACE_RETAINED_EVENT_LIMIT,
            retained_byte_limit: SURFACE_RETAINED_BYTE_LIMIT,
            subscriber_event_limit: SURFACE_SUBSCRIBER_EVENT_LIMIT,
            subscriber_byte_limit: SURFACE_SUBSCRIBER_BYTE_LIMIT,
            maximum_subscribers: 1_024,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SurfaceHubCreateError {
    RequiredCapabilitiesExceedMaximum,
    ReadSnapshotNotRequired,
    WrongThread,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SurfaceHubBindError {
    AlreadyBound,
    WrongThread,
}

#[derive(Clone)]
pub struct SurfaceHub {
    inner: Arc<Mutex<SurfaceHubState>>,
    notify: Arc<Condvar>,
    authority: SurfaceAttachAuthority,
    scope: Arc<()>,
    config: SurfaceHubConfig,
    dispatcher: Option<Arc<dyn RuntimeSurfaceCommandDispatcher>>,
}

struct SurfaceHubState {
    ready: bool,
    seal_reason: Option<SurfaceSubscriptionSealReason>,
    snapshot: Arc<SurfaceSnapshot>,
    retained: VecDeque<Arc<SharedSurfaceBatch>>,
    retained_events: u64,
    retained_bytes: u64,
    replay_hole: bool,
    subscriptions: BTreeMap<SurfaceAttachmentId, SurfaceSubscriber>,
    retired_subscriptions: BTreeMap<SurfaceAttachmentId, SurfaceSubscriber>,
}

struct SurfaceSubscriber {
    grant: SurfaceAttachmentGrant,
    interaction_kinds: BTreeSet<SurfaceInteractionKind>,
    acp_capabilities: Option<AcpAttachmentCapabilityProfile>,
    acp_read_dispatch_tx: Option<SyncSender<AcpReadTextFileDispatch>>,
    acp_read_dispatch_rx: Option<SyncReceiver<AcpReadTextFileDispatch>>,
    acp_write_dispatch_tx: Option<SyncSender<AcpWriteTextFileDispatch>>,
    acp_write_dispatch_rx: Option<SyncReceiver<AcpWriteTextFileDispatch>>,
    acp_terminal_create_dispatch_tx: Option<SyncSender<AcpTerminalCreateDispatch>>,
    acp_terminal_create_dispatch_rx: Option<SyncReceiver<AcpTerminalCreateDispatch>>,
    acp_terminal_observation_dispatch_tx: Option<SyncSender<AcpTerminalObservationDispatch>>,
    acp_terminal_observation_dispatch_rx: Option<SyncReceiver<AcpTerminalObservationDispatch>>,
    acp_terminal_cleanup_dispatch_tx: Option<SyncSender<AcpTerminalCleanupDispatch>>,
    acp_terminal_cleanup_dispatch_rx: Option<SyncReceiver<AcpTerminalCleanupDispatch>>,
    queue: VecDeque<QueuedSubscriptionItem>,
    delivered_retries: BTreeSet<SurfaceOperationId>,
    queued_events: u64,
    queued_bytes: u64,
    claimed: bool,
    origin_only: bool,
    gapped: Arc<AtomicBool>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AcpCapabilityAttachmentRoute {
    pub(crate) attachment_id: SurfaceAttachmentId,
    pub(crate) capability_revision: CapabilityRevision,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct AcpReadTextFileDispatch {
    pub(crate) call_id: SurfaceCapabilityCallId,
    pub(crate) acp_session_id: NonEmptyText,
    pub(crate) capability_revision: CapabilityRevision,
    pub(crate) path: CanonicalPath,
    pub(crate) line: Option<u32>,
    pub(crate) limit: Option<u32>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum AcpReadTextFileSettlement {
    Completed { content: String },
    RemoteError { code: String, message: String },
    FailedBeforeWrite { message: String },
    ObservationUnavailable { message: String },
}

#[derive(Eq, PartialEq)]
pub(crate) struct AcpWriteTextFileDispatch {
    pub(crate) call_id: SurfaceCapabilityCallId,
    pub(crate) acp_session_id: NonEmptyText,
    pub(crate) capability_revision: CapabilityRevision,
    pub(crate) path: CanonicalPath,
    pub(crate) content: String,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum AcpWriteTextFileSettlement {
    Completed,
    RemoteError { code: String, message: String },
    FailedBeforeWrite { message: String },
    ExternalEffectAmbiguous { message: String },
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct AcpTerminalCreateDispatch {
    pub(crate) call_id: SurfaceCapabilityCallId,
    pub(crate) acp_session_id: NonEmptyText,
    pub(crate) capability_revision: CapabilityRevision,
    pub(crate) command: String,
    pub(crate) args: Vec<String>,
    pub(crate) env: Vec<(String, String)>,
    pub(crate) cwd: Option<CanonicalPath>,
    pub(crate) output_byte_limit: Option<u64>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum AcpTerminalCreateSettlement {
    Completed { terminal_id: String },
    RemoteError { code: String, message: String },
    FailedBeforeWrite { message: String },
    ExternalEffectAmbiguous { message: String },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AcpTerminalObservationDispatch {
    pub(crate) call_id: SurfaceCapabilityCallId,
    pub(crate) acp_session_id: NonEmptyText,
    pub(crate) capability_revision: CapabilityRevision,
    pub(crate) terminal_id: SurfaceRemoteTerminalId,
    pub(crate) kind: SurfaceCapabilityCallKind,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum AcpTerminalObservationSettlement {
    Output {
        output: String,
        truncated: bool,
        exit_status: Option<SurfaceTerminalExitStatus>,
    },
    Exit {
        exit_status: SurfaceTerminalExitStatus,
    },
    RemoteError {
        code: String,
        message: String,
    },
    FailedBeforeWrite {
        message: String,
    },
    ObservationUnavailable {
        message: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AcpTerminalCleanupDispatch {
    pub(crate) call_id: SurfaceCapabilityCallId,
    pub(crate) acp_session_id: NonEmptyText,
    pub(crate) capability_revision: CapabilityRevision,
    pub(crate) terminal_id: SurfaceRemoteTerminalId,
    pub(crate) kind: SurfaceCapabilityCallKind,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum AcpTerminalCleanupSettlement {
    Completed,
    RemoteError { code: String, message: String },
    ExternalEffectAmbiguous { message: String },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AcpCapabilityDispatchError {
    StaleRoute,
    Full,
    Empty,
    Disconnected,
}

pub(crate) struct AcpReadTextFileDispatchReceiver {
    receiver: SyncReceiver<AcpReadTextFileDispatch>,
}

pub(crate) struct AcpWriteTextFileDispatchReceiver {
    receiver: SyncReceiver<AcpWriteTextFileDispatch>,
}

pub(crate) struct AcpTerminalCreateDispatchReceiver {
    receiver: SyncReceiver<AcpTerminalCreateDispatch>,
}

pub(crate) struct AcpTerminalObservationDispatchReceiver {
    receiver: SyncReceiver<AcpTerminalObservationDispatch>,
}

pub(crate) struct AcpTerminalCleanupDispatchReceiver {
    receiver: SyncReceiver<AcpTerminalCleanupDispatch>,
}

impl AcpTerminalCleanupDispatchReceiver {
    pub(crate) fn try_recv(
        &self,
    ) -> Result<AcpTerminalCleanupDispatch, AcpCapabilityDispatchError> {
        match self.receiver.try_recv() {
            Ok(dispatch) => Ok(dispatch),
            Err(TryRecvError::Empty) => Err(AcpCapabilityDispatchError::Empty),
            Err(TryRecvError::Disconnected) => Err(AcpCapabilityDispatchError::Disconnected),
        }
    }
}

impl AcpTerminalCreateDispatchReceiver {
    pub(crate) fn try_recv(&self) -> Result<AcpTerminalCreateDispatch, AcpCapabilityDispatchError> {
        match self.receiver.try_recv() {
            Ok(dispatch) => Ok(dispatch),
            Err(TryRecvError::Empty) => Err(AcpCapabilityDispatchError::Empty),
            Err(TryRecvError::Disconnected) => Err(AcpCapabilityDispatchError::Disconnected),
        }
    }
}

impl AcpTerminalObservationDispatchReceiver {
    pub(crate) fn try_recv(
        &self,
    ) -> Result<AcpTerminalObservationDispatch, AcpCapabilityDispatchError> {
        match self.receiver.try_recv() {
            Ok(dispatch) => Ok(dispatch),
            Err(TryRecvError::Empty) => Err(AcpCapabilityDispatchError::Empty),
            Err(TryRecvError::Disconnected) => Err(AcpCapabilityDispatchError::Disconnected),
        }
    }
}

impl AcpWriteTextFileDispatchReceiver {
    pub(crate) fn try_recv(&self) -> Result<AcpWriteTextFileDispatch, AcpCapabilityDispatchError> {
        match self.receiver.try_recv() {
            Ok(dispatch) => Ok(dispatch),
            Err(TryRecvError::Empty) => Err(AcpCapabilityDispatchError::Empty),
            Err(TryRecvError::Disconnected) => Err(AcpCapabilityDispatchError::Disconnected),
        }
    }
}

impl AcpReadTextFileDispatchReceiver {
    pub(crate) fn try_recv(&self) -> Result<AcpReadTextFileDispatch, AcpCapabilityDispatchError> {
        match self.receiver.try_recv() {
            Ok(dispatch) => Ok(dispatch),
            Err(TryRecvError::Empty) => Err(AcpCapabilityDispatchError::Empty),
            Err(TryRecvError::Disconnected) => Err(AcpCapabilityDispatchError::Disconnected),
        }
    }
}

struct SharedSurfaceBatch {
    batch: SurfaceCommitBatch,
    encoded_bytes: u64,
}

impl SharedSurfaceBatch {
    fn new(batch: SurfaceCommitBatch) -> Self {
        let encoded_bytes = canonical_batch_encoded_bytes(&batch);
        Self {
            batch,
            encoded_bytes,
        }
    }
}

enum QueuedSubscriptionItem {
    Batch(Arc<SharedSurfaceBatch>),
    ProviderRetry(SurfaceOperationId, Option<ProviderRetry>),
    Gap(SnapshotRequired),
    Sealed(SurfaceSubscriptionSealReason),
}

pub struct SurfaceSubscriptionReceiver {
    gapped: Arc<AtomicBool>,
    hub: Weak<Mutex<SurfaceHubState>>,
    attachment_id: SurfaceAttachmentId,
    dispatcher: Option<Arc<dyn RuntimeSurfaceCommandDispatcher>>,
    notify: Arc<Condvar>,
}

impl SurfaceSubscriptionReceiver {
    pub(crate) fn gap_signal(&self) -> Arc<AtomicBool> {
        self.gapped.clone()
    }

    pub fn try_recv(&mut self) -> Option<SurfaceSubscriptionItem> {
        let hub = self.hub.upgrade()?;
        let item = {
            let mut state = lock(&hub);
            take_subscription_item(&mut state, &self.attachment_id)
        };
        item.map(materialize_subscription_item)
    }

    pub fn recv_timeout(
        &mut self,
        timeout: std::time::Duration,
    ) -> Option<SurfaceSubscriptionItem> {
        let hub = self.hub.upgrade()?;
        let deadline = std::time::Instant::now() + timeout;
        let mut state = lock(&hub);
        loop {
            if let Some(item) = take_subscription_item(&mut state, &self.attachment_id) {
                drop(state);
                return Some(materialize_subscription_item(item));
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            let (next, result) = self
                .notify
                .wait_timeout(state, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state = next;
            if result.timed_out() {
                let item = take_subscription_item(&mut state, &self.attachment_id);
                drop(state);
                return item.map(materialize_subscription_item);
            }
        }
    }

    pub(crate) fn sealed_snapshot(&self) -> Option<SnapshotAtCursor> {
        let hub = self.hub.upgrade()?;
        let state = lock(&hub);
        state.seal_reason?;
        Some(SnapshotAtCursor {
            snapshot: state.snapshot.clone(),
            cursor: state.snapshot.cursor.clone(),
        })
    }
}

impl Drop for SurfaceSubscriptionReceiver {
    fn drop(&mut self) {
        let Some(hub) = self.hub.upgrade() else {
            return;
        };
        let lost = {
            let mut state = lock(&hub);
            state
                .subscriptions
                .remove(&self.attachment_id)
                .or_else(|| state.retired_subscriptions.remove(&self.attachment_id))
                .map(|_| self.attachment_id.clone())
        };
        if lost.is_some() {
            if let Some(dispatcher) = self.dispatcher.as_ref() {
                dispatcher.notify_interaction_capability_changed();
            }
        }
    }
}

/// Delivers one ACP capability dispatch with a bounded retry through a
/// full lane: the client drain polls every 100ms, and the executor's
/// concurrent close() calls dispatch back-to-back, so a capacity-1 lane
/// can legitimately be full for up to one poll interval. The retry budget
/// (200ms = two drain polls) covers that race; a wedged client still fails
/// closed into the existing ambiguous settlement instead of blocking the
/// actor unboundedly. `Disconnected` never retries.
const ACP_DISPATCH_FULL_RETRY_BUDGET: std::time::Duration = std::time::Duration::from_millis(200);
const ACP_DISPATCH_FULL_RETRY_BACKOFF: std::time::Duration = std::time::Duration::from_millis(5);

fn send_acp_dispatch_retrying_full<T>(
    sender: &SyncSender<T>,
    mut dispatch: T,
) -> Result<(), AcpCapabilityDispatchError> {
    let deadline = std::time::Instant::now() + ACP_DISPATCH_FULL_RETRY_BUDGET;
    loop {
        match sender.try_send(dispatch) {
            Ok(()) => return Ok(()),
            Err(TrySendError::Full(returned)) => {
                if std::time::Instant::now() >= deadline {
                    return Err(AcpCapabilityDispatchError::Full);
                }
                dispatch = returned;
                std::thread::sleep(ACP_DISPATCH_FULL_RETRY_BACKOFF);
            }
            Err(TrySendError::Disconnected(_)) => {
                return Err(AcpCapabilityDispatchError::Disconnected);
            }
        }
    }
}

impl SurfaceHub {
    pub fn new_tui(
        snapshot: SurfaceSnapshot,
        host_incarnation: HostIncarnation,
        config: SurfaceHubConfig,
    ) -> Result<Self, SurfaceHubCreateError> {
        let maximum_capabilities = NonEmptySet::try_new(BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::SubmitOperation,
            SurfaceCapability::ControlBoundOperation,
            SurfaceCapability::ManageTask,
            SurfaceCapability::ManageWorkflow,
            SurfaceCapability::ManageThreadSettings,
            SurfaceCapability::ManagePinnedContext,
            SurfaceCapability::RespondGrantedInteraction,
            SurfaceCapability::RepairThread,
        ]))
        .expect("fixed TUI surface capabilities are non-empty");
        let required_capabilities =
            NonEmptySet::try_new(BTreeSet::from([SurfaceCapability::ReadSnapshot]))
                .expect("fixed TUI required capabilities are non-empty");
        let authority = SurfaceAttachAuthority::new(
            host_incarnation.clone(),
            snapshot.thread.thread_id.clone(),
            SurfaceAttachmentRole::Tui,
            maximum_capabilities,
            required_capabilities,
            BTreeSet::from([
                SurfaceInteractionKind::ToolApproval,
                SurfaceInteractionKind::PermissionRequest,
                SurfaceInteractionKind::UserInput,
                SurfaceInteractionKind::McpElicitation,
            ]),
        );
        Self::from_authority(snapshot, authority, config)
    }

    pub(crate) fn from_authority(
        snapshot: SurfaceSnapshot,
        authority: SurfaceAttachAuthority,
        config: SurfaceHubConfig,
    ) -> Result<Self, SurfaceHubCreateError> {
        let maximum_capabilities = authority.maximum_capabilities();
        let required_capabilities = authority.required_capabilities();
        if !required_capabilities
            .as_set()
            .is_subset(maximum_capabilities.as_set())
        {
            return Err(SurfaceHubCreateError::RequiredCapabilitiesExceedMaximum);
        }
        if !required_capabilities
            .as_set()
            .contains(&SurfaceCapability::ReadSnapshot)
        {
            return Err(SurfaceHubCreateError::ReadSnapshotNotRequired);
        }
        if authority.thread_id() != &snapshot.thread.thread_id
            || authority.thread_id() != &snapshot.cursor.thread_id
        {
            return Err(SurfaceHubCreateError::WrongThread);
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(SurfaceHubState {
                ready: false,
                seal_reason: None,
                snapshot: Arc::new(snapshot),
                retained: VecDeque::new(),
                retained_events: 0,
                retained_bytes: 0,
                replay_hole: false,
                subscriptions: BTreeMap::new(),
                retired_subscriptions: BTreeMap::new(),
            })),
            notify: Arc::new(Condvar::new()),
            authority,
            scope: Arc::new(()),
            config,
            dispatcher: None,
        })
    }

    pub(crate) fn with_dispatcher(
        mut self,
        dispatcher: Arc<dyn RuntimeSurfaceCommandDispatcher>,
    ) -> Self {
        self.dispatcher = Some(dispatcher);
        self
    }

    pub(crate) fn with_authority(
        &self,
        authority: SurfaceAttachAuthority,
    ) -> Result<Self, SurfaceHubCreateError> {
        let maximum_capabilities = authority.maximum_capabilities();
        let required_capabilities = authority.required_capabilities();
        if !required_capabilities
            .as_set()
            .is_subset(maximum_capabilities.as_set())
        {
            return Err(SurfaceHubCreateError::RequiredCapabilitiesExceedMaximum);
        }
        if !required_capabilities
            .as_set()
            .contains(&SurfaceCapability::ReadSnapshot)
        {
            return Err(SurfaceHubCreateError::ReadSnapshotNotRequired);
        }
        if authority.thread_id() != &self.thread_id()
            || authority.host_incarnation() != self.authority.host_incarnation()
        {
            return Err(SurfaceHubCreateError::WrongThread);
        }
        Ok(Self {
            inner: self.inner.clone(),
            notify: self.notify.clone(),
            authority,
            scope: self.scope.clone(),
            config: self.config,
            dispatcher: self.dispatcher.clone(),
        })
    }

    pub fn attach_fresh(&self, request: FreshAttachRequest) -> AttachResult {
        self.attach_fresh_with_acp_capabilities(request, None)
    }

    pub(crate) fn attach_acp_fresh(
        &self,
        request: FreshAttachRequest,
        capability_profile: AcpAttachmentCapabilityProfile,
    ) -> AttachResult {
        if self.authority.connection_id().is_none() {
            return AttachResult::Unavailable {
                reason: SurfaceUnavailableReason::RuntimeUnavailable,
            };
        }
        if request.role != SurfaceAttachmentRole::Acp {
            return AttachResult::Denied {
                reason: AttachDeniedReason::RoleMismatch,
            };
        }
        self.attach_fresh_with_acp_capabilities(request, Some(capability_profile))
    }

    fn attach_fresh_with_acp_capabilities(
        &self,
        request: FreshAttachRequest,
        capability_profile: Option<AcpAttachmentCapabilityProfile>,
    ) -> AttachResult {
        let mut state = lock(&self.inner);
        if !state.ready {
            return AttachResult::Unavailable {
                reason: SurfaceUnavailableReason::RuntimeUnavailable,
            };
        }
        let mut capabilities = match self.authorize(
            request.role,
            &request.requested_capabilities,
            &request.interaction_capabilities,
            &state.snapshot.cursor,
        ) {
            Ok(capabilities) => capabilities,
            Err(reason) => return AttachResult::Denied { reason },
        };
        capabilities.acp_capability_revision =
            capability_profile.map(|capabilities| capabilities.revision);
        if state.snapshot.thread.closed {
            return AttachResult::ThreadClosed {
                thread_id: state.snapshot.thread.thread_id.clone(),
            };
        }
        if !has_registration_capacity(&state, self.config) {
            return AttachResult::Unavailable {
                reason: SurfaceUnavailableReason::CapacityExceeded,
            };
        }
        let baseline = SnapshotAtCursor {
            snapshot: state.snapshot.clone(),
            cursor: state.snapshot.cursor.clone(),
        };
        let (attachment_id, client, subscription, capabilities) =
            self.register(&mut state, capabilities, capability_profile);
        AttachResult::FreshAttached {
            attachment: FreshSurfaceAttachment {
                attachment_id,
                client,
                baseline,
                subscription,
                capabilities,
            },
        }
    }

    pub fn attach_after(&self, request: CursorAttachRequest) -> AttachResult {
        let (attachment_id, client, from, head, replay, subscription, capabilities) = {
            let mut state = lock(&self.inner);
            if !state.ready {
                return AttachResult::Unavailable {
                    reason: SurfaceUnavailableReason::RuntimeUnavailable,
                };
            }
            let head = state.snapshot.cursor.clone();
            let capabilities = match self.authorize(
                request.role,
                &request.requested_capabilities,
                &request.interaction_capabilities,
                &head,
            ) {
                Ok(capabilities) => capabilities,
                Err(reason) => return AttachResult::Denied { reason },
            };
            if state.snapshot.thread.closed {
                return AttachResult::ThreadClosed {
                    thread_id: state.snapshot.thread.thread_id.clone(),
                };
            }
            if !has_registration_capacity(&state, self.config) {
                return AttachResult::Unavailable {
                    reason: SurfaceUnavailableReason::CapacityExceeded,
                };
            }
            let replay = match capture_retained_replay(&state, &request.cursor) {
                Ok(replay) => replay,
                Err(result) => return result,
            };
            let from = request.cursor;
            let (attachment_id, client, subscription, capabilities) =
                self.register(&mut state, capabilities, None);
            (
                attachment_id,
                client,
                from,
                head,
                replay,
                subscription,
                capabilities,
            )
        };
        let replay = materialize_replay(replay);
        AttachResult::CursorAttached {
            attachment: CursorSurfaceAttachment {
                attachment_id,
                client,
                from,
                head,
                replay,
                subscription,
                capabilities,
            },
        }
    }

    pub fn claim_subscription(
        &self,
        handle: &SurfaceSubscriptionHandle,
    ) -> Option<SurfaceSubscriptionReceiver> {
        self.claim_for_route(handle, false)
    }

    pub(crate) fn claim_origin_subscription(
        &self,
        handle: &SurfaceSubscriptionHandle,
    ) -> Option<SurfaceSubscriptionReceiver> {
        self.claim_for_route(handle, true)
    }

    fn claim_for_route(
        &self,
        handle: &SurfaceSubscriptionHandle,
        origin_only: bool,
    ) -> Option<SurfaceSubscriptionReceiver> {
        let attachment_id = handle.attachment_id();
        let mut state = lock(&self.inner);
        let subscriber = subscriber_mut(&mut state, attachment_id)?;
        if subscriber.claimed {
            return None;
        }
        subscriber.claimed = true;
        subscriber.origin_only = origin_only;
        Some(SurfaceSubscriptionReceiver {
            gapped: subscriber.gapped.clone(),
            hub: Arc::downgrade(&self.inner),
            attachment_id: attachment_id.clone(),
            dispatcher: self.dispatcher.clone(),
            notify: self.notify.clone(),
        })
    }

    pub(crate) fn select_acp_capability_attachment(
        &self,
        kind: SurfaceCapabilityCallKind,
        origin: &SurfaceAttachmentId,
    ) -> Option<AcpCapabilityAttachmentRoute> {
        let state = lock(&self.inner);
        if !state.ready || state.seal_reason.is_some() {
            return None;
        }
        state
            .subscriptions
            .iter()
            .filter(|(attachment_id, subscriber)| {
                origin == *attachment_id
                    && subscriber.claimed
                    && subscriber.grant.role == SurfaceAttachmentRole::Acp
                    && subscriber.acp_capabilities.is_some_and(|capabilities| {
                        acp_standard_capability_supports(capabilities.standard, kind)
                    })
            })
            .filter_map(|(attachment_id, subscriber)| {
                subscriber
                    .acp_capabilities
                    .map(|capabilities| AcpCapabilityAttachmentRoute {
                        attachment_id: attachment_id.clone(),
                        capability_revision: capabilities.revision,
                    })
            })
            .next()
    }

    pub(crate) fn claim_acp_read_text_file_dispatch(
        &self,
        client: &RuntimeSurfaceClientHandle,
    ) -> Option<AcpReadTextFileDispatchReceiver> {
        let mut state = lock(&self.inner);
        if !state.ready || state.seal_reason.is_some() {
            return None;
        }
        if !client.belongs_to(
            &self.scope,
            &state.snapshot.thread.thread_id,
            self.authority.host_incarnation(),
        ) || client.detached_receipt().is_some()
        {
            return None;
        }
        let subscriber = state.subscriptions.get_mut(client.attachment_id())?;
        if !subscriber.claimed
            || &subscriber.grant != client.grant()
            || !subscriber
                .acp_capabilities
                .is_some_and(|profile| profile.standard.file_read)
        {
            return None;
        }
        subscriber
            .acp_read_dispatch_rx
            .take()
            .map(|receiver| AcpReadTextFileDispatchReceiver { receiver })
    }

    pub(crate) fn dispatch_acp_read_text_file(
        &self,
        route: &AcpCapabilityAttachmentRoute,
        dispatch: AcpReadTextFileDispatch,
    ) -> Result<(), AcpCapabilityDispatchError> {
        let state = lock(&self.inner);
        if !state.ready || state.seal_reason.is_some() {
            return Err(AcpCapabilityDispatchError::StaleRoute);
        }
        let subscriber = state
            .subscriptions
            .get(&route.attachment_id)
            .ok_or(AcpCapabilityDispatchError::StaleRoute)?;
        if !subscriber.claimed
            || subscriber.grant.role != SurfaceAttachmentRole::Acp
            || dispatch.capability_revision != route.capability_revision
            || !subscriber.acp_capabilities.is_some_and(|profile| {
                profile.revision == route.capability_revision && profile.standard.file_read
            })
        {
            return Err(AcpCapabilityDispatchError::StaleRoute);
        }
        let sender = subscriber
            .acp_read_dispatch_tx
            .clone()
            .ok_or(AcpCapabilityDispatchError::StaleRoute)?;
        drop(state);
        send_acp_dispatch_retrying_full(&sender, dispatch)
    }

    pub(crate) fn claim_acp_write_text_file_dispatch(
        &self,
        client: &RuntimeSurfaceClientHandle,
    ) -> Option<AcpWriteTextFileDispatchReceiver> {
        let mut state = lock(&self.inner);
        if !state.ready || state.seal_reason.is_some() {
            return None;
        }
        if !client.belongs_to(
            &self.scope,
            &state.snapshot.thread.thread_id,
            self.authority.host_incarnation(),
        ) || client.detached_receipt().is_some()
        {
            return None;
        }
        let subscriber = state.subscriptions.get_mut(client.attachment_id())?;
        if !subscriber.claimed
            || &subscriber.grant != client.grant()
            || !subscriber
                .acp_capabilities
                .is_some_and(|profile| profile.standard.file_write)
        {
            return None;
        }
        subscriber
            .acp_write_dispatch_rx
            .take()
            .map(|receiver| AcpWriteTextFileDispatchReceiver { receiver })
    }

    pub(crate) fn dispatch_acp_write_text_file(
        &self,
        route: &AcpCapabilityAttachmentRoute,
        dispatch: AcpWriteTextFileDispatch,
    ) -> Result<(), AcpCapabilityDispatchError> {
        let state = lock(&self.inner);
        if !state.ready || state.seal_reason.is_some() {
            return Err(AcpCapabilityDispatchError::StaleRoute);
        }
        let subscriber = state
            .subscriptions
            .get(&route.attachment_id)
            .ok_or(AcpCapabilityDispatchError::StaleRoute)?;
        if !subscriber.claimed
            || subscriber.grant.role != SurfaceAttachmentRole::Acp
            || dispatch.capability_revision != route.capability_revision
            || !subscriber.acp_capabilities.is_some_and(|profile| {
                profile.revision == route.capability_revision && profile.standard.file_write
            })
        {
            return Err(AcpCapabilityDispatchError::StaleRoute);
        }
        let sender = subscriber
            .acp_write_dispatch_tx
            .clone()
            .ok_or(AcpCapabilityDispatchError::StaleRoute)?;
        drop(state);
        send_acp_dispatch_retrying_full(&sender, dispatch)
    }

    pub(crate) fn claim_acp_terminal_create_dispatch(
        &self,
        client: &RuntimeSurfaceClientHandle,
    ) -> Option<AcpTerminalCreateDispatchReceiver> {
        let mut state = lock(&self.inner);
        if !state.ready || state.seal_reason.is_some() {
            return None;
        }
        if !client.belongs_to(
            &self.scope,
            &state.snapshot.thread.thread_id,
            self.authority.host_incarnation(),
        ) || client.detached_receipt().is_some()
        {
            return None;
        }
        let subscriber = state.subscriptions.get_mut(client.attachment_id())?;
        if !subscriber.claimed
            || &subscriber.grant != client.grant()
            || !subscriber
                .acp_capabilities
                .is_some_and(|profile| profile.standard.terminal)
        {
            return None;
        }
        subscriber
            .acp_terminal_create_dispatch_rx
            .take()
            .map(|receiver| AcpTerminalCreateDispatchReceiver { receiver })
    }

    pub(crate) fn dispatch_acp_terminal_create(
        &self,
        route: &AcpCapabilityAttachmentRoute,
        dispatch: AcpTerminalCreateDispatch,
    ) -> Result<(), AcpCapabilityDispatchError> {
        let state = lock(&self.inner);
        if !state.ready || state.seal_reason.is_some() {
