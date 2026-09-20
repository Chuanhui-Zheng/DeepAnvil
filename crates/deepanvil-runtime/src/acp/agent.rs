//! The ACP agent, projected onto the runtime-owned typed surface.
//!
//! The adapter retains only ACP transport correlation. Runtime threads,
//! operation lifecycle, interactions, cancellation and terminal facts remain
//! owned by the runtime surface.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc as std_mpsc};

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::schema::v1::{
    AgentCapabilities, AuthenticateRequest, AuthenticateResponse, CancelNotification,
    ClientCapabilities, ContentBlock, EmbeddedResourceResource, Error, Implementation,
    InitializeRequest, InitializeResponse, LoadSessionRequest, LoadSessionResponse,
    McpCapabilities, McpServer, NewSessionRequest, NewSessionResponse, PermissionOption,
    PermissionOptionKind, Plan, PlanEntry, PlanEntryPriority, PlanEntryStatus, PromptRequest,
    PromptResponse, RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    SelectedPermissionOutcome, SessionAdditionalDirectoriesCapabilities, SessionCapabilities,
    SessionId, SessionNotification, SessionUpdate, StopReason, ToolCall, ToolCallContent,
    ToolCallId, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields, ToolKind,
};
use base64::Engine as _;
use deepanvil_core::config::{AdditionalWorkingDirectory, HistoryMode, RunConfig};
use deepanvil_core::mcp_types::{McpServerConfig, McpTransportKind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, mpsc};

use super::legacy_model::{SetSessionModelRequest, SetSessionModelResponse, WithModels};
use crate::surface::{
    AcpRequestId, AssistantPatch, AttachResult, CanonicalMime, CanonicalPath, CanonicalUri,
    DisplayText, FailureClass, FreshAttachRequest, MutationReply, NonEmptyText, NonEmptyVec,
    NotAdmittedReason, OperationBudget, OperationIngressCorrelation, OperationKind,
    OperationRequestIntent, OperationSettingsPreparation, OperationTerminal, ReplayabilityRequest,
    RuntimeSurfaceClientHandle, RuntimeSurfaceHandle, RuntimeSurfaceHostHandle, SequenceNumber,
    Sha256Digest, SurfaceAllowDeny, SurfaceAttachmentId, SurfaceAttachmentRole, SurfaceCapability,
    SurfaceClientCommandError, SurfaceClientInteractionAnswer, SurfaceEvent, SurfaceImageDetail,
    SurfaceImageSource, SurfaceInputRequest, SurfaceInputRequestBlock, SurfaceInteractionId,
    SurfaceInteractionKind, SurfaceInteractionRequest, SurfaceInteractionRoute,
    SurfaceInteractionView, SurfaceItemId, SurfaceMcpElicitationDecision,
    SurfaceMcpElicitationRequest, SurfaceOperationId, SurfacePermissionClientDecision,
    SurfacePermissionProfile, SurfaceRequestId, SurfaceSchema, SurfaceStreamId,
    SurfaceSubscriptionItem, SurfaceToolResultKind, SurfaceTurnId, SurfaceUserInputDecision,
    ToolPatch, TurnRequestBudgetScope, UncommittedMutation,
};

use crate::runtime_surface::{
    AcpAttachmentCapabilityProfile, AcpStandardCapabilitySet, AssistantChannel, CapabilityRevision,
    OperationPatch, RuntimeSurfaceRecordedThreadLoadError, SurfaceItem, SurfacePlanPriority,
    SurfacePlanStatus, SurfaceToolAction, SurfaceToolViewState,
};

pub(crate) const ACP_NOTIFICATION_CAPACITY: usize = 256;
const ACP_INTERACTION_REQUEST_CAPACITY: usize = 64;
const ACP_TERMINAL_CLEANUP_REQUEST_CAPACITY: usize = 32;
const ACP_MAX_IMAGE_COUNT: usize = 600;
const ACP_MAX_INLINE_IMAGE_BYTES: usize = 5 * 1024 * 1024;
const ACP_MAX_IMAGE_URL_BYTES: usize = 8_192;
const DEEPANVIL_ACP_INTERACTION_EXTENSION_VERSION: u32 = 1;

pub(super) fn startup_warnings_meta(
    warnings: &[String],
) -> Option<serde_json::Map<String, serde_json::Value>> {
    (!warnings.is_empty()).then(|| {
        serde_json::Map::from_iter([(
            super::READINESS_META.to_string(),
            serde_json::json!({
                "version": 1,
                "startupWarnings": warnings,
            }),
        )])
    })
}

pub(super) fn settings_startup_warnings(
    base_config: &RunConfig,
    settings: &crate::surface::SurfaceRuntimeSettings,
) -> Vec<String> {
    let mut config = base_config.clone();
    config.cwd = Some(settings.cwd.as_path().to_path_buf());
    let readiness =
        crate::shell_readiness::ShellReadiness::for_surface_settings(base_config, settings);
    readiness
        .startup_warning()
        .into_iter()
        .chain(crate::shell_readiness::ShellReadiness::untrusted_workspace_warning(&config))
        .collect()
}
pub(crate) const DEEPANVIL_ACP_INTERACTION_CAPABILITIES_META_KEY: &str =
    "deepanvil.dev/interactionCapabilities";
pub(crate) const DEEPANVIL_ACP_USER_INPUT_METHOD: &str = "deepanvil.dev/session/request_user_input";
pub(crate) const DEEPANVIL_ACP_MCP_ELICITATION_METHOD: &str = "deepanvil.dev/session/request_mcp_elicitation";

#[derive(Clone)]
pub(crate) enum AcpNotificationSender {
    Buffered(mpsc::Sender<SessionNotification>),
    Acknowledged(mpsc::Sender<AcpNotificationDelivery>),
    Silent,
    Standard(Box<AcpNotificationSender>),
}

pub(crate) struct AcpNotificationDelivery {
    pub(crate) notification: SessionNotification,
    pub(crate) acknowledgement: std_mpsc::SyncSender<Result<(), String>>,
}

impl AcpNotificationSender {
    pub(super) fn send(&self, notification: SessionNotification) -> Result<(), ()> {
        match self {
            Self::Silent => Ok(()),
            Self::Standard(sender) => {
                let mut notification = notification;
                notification.meta = None;
                sender.send(notification)
            }
            Self::Buffered(sender) => sender.blocking_send(notification).map_err(|_| ()),
            Self::Acknowledged(sender) => {
                let (acknowledgement, receipt) = std_mpsc::sync_channel(1);
                sender
                    .blocking_send(AcpNotificationDelivery {
                        notification,
                        acknowledgement,
                    })
                    .map_err(|_| ())?;
                receipt.recv().map_err(|_| ())?.map_err(|_| ())
            }
        }
    }
}

/// Per-session runtime state held on the single-threaded ACP task.
struct SessionEntry {
    thread: crate::surface::RuntimeSurfaceThreadHandle,
    surface: RuntimeSurfaceHandle,
    prompt_binding: Option<AcpPromptBinding>,
    next_prompt_seq: u64,
    shared: Option<super::shared::SharedThread>,
    _observer: Option<super::observer::Observer>,
}

enum AcpPromptBinding {
    Decoded {
        ready: Rc<Notify>,
    },
    Bound {
        ready: Rc<Notify>,
        client: RuntimeSurfaceClientHandle,
        inbound_seq: SequenceNumber,
    },
}

#[derive(Default)]
struct AgentState {
    sessions: HashMap<SessionId, SessionEntry>,
    client_capabilities: Option<AcpClientCapabilityProfile>,
    projection_extension: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct AcpClientCapabilityProfile {
    revision: CapabilityRevision,
    read_text_file: bool,
    write_text_file: bool,
    terminal: bool,
    user_input: bool,
    mcp_elicitation: bool,
}

impl AcpClientCapabilityProfile {
    #[cfg(test)]
    fn negotiated_for_test() -> Self {
        Self {
            revision: CapabilityRevision::try_new(1).expect("one is a valid capability revision"),
            read_text_file: false,
            write_text_file: false,
            terminal: false,
            user_input: false,
            mcp_elicitation: false,
        }
    }

    fn attachment_profile(self) -> AcpAttachmentCapabilityProfile {
        AcpAttachmentCapabilityProfile {
            revision: self.revision,
            standard: AcpStandardCapabilitySet {
                file_read: self.read_text_file,
                file_write: self.write_text_file,
                terminal: self.terminal,
                ..AcpStandardCapabilitySet::default()
            },
        }
    }
}

impl From<&ClientCapabilities> for AcpClientCapabilityProfile {
    /// Frozen intent: derive one fail-closed capability snapshot from the
    /// initialize request; extension interactions are advertised only by an
    /// explicit, schema-valid v1 declaration for the corresponding kind.
    fn from(capabilities: &ClientCapabilities) -> Self {
        let extension_capabilities = capabilities
            .meta
            .as_ref()
            .and_then(|meta| meta.get(DEEPANVIL_ACP_INTERACTION_CAPABILITIES_META_KEY))
            .and_then(|value| {
                serde_json::from_value::<DeepAnvilAcpInteractionCapabilitiesV1>(value.clone()).ok()
            })
            .filter(|capabilities| capabilities.version == DEEPANVIL_ACP_INTERACTION_EXTENSION_VERSION);
        Self {
            revision: CapabilityRevision::try_new(1)
                .expect("initial ACP capability revision is valid"),
            read_text_file: capabilities.fs.read_text_file,
            write_text_file: capabilities.fs.write_text_file,
            terminal: capabilities.terminal,
            user_input: extension_capabilities
                .as_ref()
                .is_some_and(|capabilities| capabilities.user_input),
            mcp_elicitation: extension_capabilities
                .as_ref()
                .is_some_and(|capabilities| capabilities.mcp_elicitation),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct DeepAnvilAcpInteractionCapabilitiesV1 {
    version: u32,
    #[serde(default)]
    user_input: bool,
    #[serde(default)]
    mcp_elicitation: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DeepAnvilAcpUserInputRequestV1 {
    question: NonEmptyText,
    suggestions: Vec<DisplayText>,
    #[serde(skip_serializing_if = "Option::is_none")]
    questionnaire: Option<crate::surface::SurfaceUserInputQuestionnaire>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeepAnvilAcpUserInputExtensionRequestV1 {
    version: u32,
    session_id: SessionId,
    interaction_id: SurfaceInteractionId,
    request: DeepAnvilAcpUserInputRequestV1,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeepAnvilAcpUserInputExtensionResponseV1 {
    version: u32,
    session_id: SessionId,
    interaction_id: SurfaceInteractionId,
    response: DeepAnvilAcpUserInputResponseV1,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum DeepAnvilAcpUserInputResponseV1 {
    Answer {
        value: DisplayText,
    },
    Submitted {
        response: crate::surface::SurfaceUserInputResponse,
    },
    Chat {
        value: DisplayText,
    },
    Cancelled,
}

#[derive(Clone, Debug, Serialize)]
#[serde(
    tag = "mode",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum DeepAnvilAcpMcpElicitationRequestV1 {
    Form {
        requested_schema: Option<crate::surface::SurfaceDataValue>,
        supported_schema: Option<SurfaceSchema>,
    },
    Url {
        raw_url: Option<DisplayText>,
        requested_schema: Option<crate::surface::SurfaceDataValue>,
    },
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeepAnvilAcpMcpElicitationExtensionRequestV1 {
    version: u32,
    session_id: SessionId,
    interaction_id: SurfaceInteractionId,
    server_name: NonEmptyText,
    server_request_id: NonEmptyText,
    message: DisplayText,
    request: DeepAnvilAcpMcpElicitationRequestV1,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeepAnvilAcpMcpElicitationExtensionResponseV1 {
    version: u32,
    session_id: SessionId,
    interaction_id: SurfaceInteractionId,
    response: DeepAnvilAcpMcpElicitationResponseV1,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum DeepAnvilAcpMcpElicitationResponseV1 {
    Accept {
        content: crate::surface::SurfaceDataValue,
    },
    Decline,
    Cancelled,
}

/// ACP agent backed by the DeepAnvil runtime host.
pub struct DeepAnvilAcpAgent {
    surface_host: RuntimeSurfaceHostHandle,
    base_config: RunConfig,
    note_tx: AcpNotificationSender,
    state: Rc<RefCell<AgentState>>,
    client_bridge: Option<Arc<AcpClientBridge>>,
    shared: Option<super::shared::SharedSessions>,
}

pub(crate) struct AcpClientBridge {
    request_tx: mpsc::Sender<AcpInteractionRequest>,
    read_text_file_tx: Mutex<Option<mpsc::Sender<AcpReadTextFileRequest>>>,
    write_text_file_tx: Mutex<Option<mpsc::Sender<AcpWriteTextFileRequest>>>,
    terminal_create_tx: Mutex<Option<mpsc::Sender<AcpTerminalCreateRequest>>>,
    terminal_observation_tx: Mutex<Option<mpsc::Sender<AcpTerminalObservationRequest>>>,
    terminal_cleanup_tx: Mutex<Option<mpsc::Sender<AcpTerminalCleanupRequest>>>,
    state: Mutex<AcpClientBridgeState>,
    capability_write_notify: tokio::sync::Notify,
    next_key: AtomicU64,
}

struct AcpClientBridgeState {
    pending: HashMap<
        String,
        std_mpsc::SyncSender<Result<AcpInteractionWireResponse, AcpInteractionWaitError>>,
    >,
    cancelled_sessions: HashSet<String>,
    capability_writes: HashMap<String, usize>,
    capability_lanes_closed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AcpInteractionWaitError {
    Cancelled,
    BridgeClosed,
    ResponseDropped,
    Client(String),
}

#[derive(Clone, Copy)]
pub(crate) enum AcpInteractionResponseKind {
    Permission,
    UserInput,
    McpElicitation,
}

pub(crate) enum AcpInteractionWireRequest {
    Permission(RequestPermissionRequest),
    UserInput(DeepAnvilAcpUserInputExtensionRequestV1),
    McpElicitation(DeepAnvilAcpMcpElicitationExtensionRequestV1),
}

impl AcpInteractionWireRequest {
    pub(crate) fn session_id(&self) -> &SessionId {
        match self {
            Self::Permission(request) => &request.session_id,
            Self::UserInput(request) => &request.session_id,
            Self::McpElicitation(request) => &request.session_id,
        }
    }

    /// Frozen intent: return the exact JSON-RPC method placed on the wire.
    /// ACP extension methods carry one leading underscore; standard
    /// permission requests retain their standard method name.
    pub(crate) fn wire_method(&self) -> String {
        match self {
            Self::Permission(_) => "session/request_permission".to_string(),
            Self::UserInput(_) => format!("_{DEEPANVIL_ACP_USER_INPUT_METHOD}"),
            Self::McpElicitation(_) => format!("_{DEEPANVIL_ACP_MCP_ELICITATION_METHOD}"),
        }
    }

    pub(crate) fn response_kind(&self) -> AcpInteractionResponseKind {
        match self {
            Self::Permission(_) => AcpInteractionResponseKind::Permission,
            Self::UserInput(_) => AcpInteractionResponseKind::UserInput,
            Self::McpElicitation(_) => AcpInteractionResponseKind::McpElicitation,
        }
    }

    /// Frozen intent: serialize exactly the request parameters expected by
    /// ACP `ExtRequest`/standard request dispatch, without a method or params
    /// wrapper.
    pub(crate) fn params_value(&self) -> Result<serde_json::Value, serde_json::Error> {
        match self {
            Self::Permission(request) => serde_json::to_value(request),
            Self::UserInput(request) => serde_json::to_value(request),
            Self::McpElicitation(request) => serde_json::to_value(request),
        }
    }
}

pub(crate) enum AcpInteractionWireResponse {
    Permission(RequestPermissionResponse),
    UserInput(DeepAnvilAcpUserInputExtensionResponseV1),
    McpElicitation(DeepAnvilAcpMcpElicitationExtensionResponseV1),
}

impl AcpInteractionWireResponse {
    /// Frozen intent: decode a raw JSON-RPC result into the private,
    /// versioned response schema selected when the reverse request route was
    /// registered; never infer a response kind from payload shape.
    pub(crate) fn decode(
        kind: AcpInteractionResponseKind,
        value: serde_json::Value,
    ) -> Result<Self, serde_json::Error> {
        match kind {
            AcpInteractionResponseKind::Permission => {
                serde_json::from_value(value).map(Self::Permission)
            }
            AcpInteractionResponseKind::UserInput => {
                serde_json::from_value(value).map(Self::UserInput)
            }
            AcpInteractionResponseKind::McpElicitation => {
                serde_json::from_value(value).map(Self::McpElicitation)
            }
        }
    }
}

pub(crate) struct AcpInteractionRequest {
    pub request: AcpInteractionWireRequest,
    pub key: String,
}

pub(crate) struct AcpReadTextFileRequest {
    pub(crate) client: RuntimeSurfaceClientHandle,
    pub(crate) dispatch: crate::runtime_surface::AcpReadTextFileDispatch,
}

pub(crate) struct AcpWriteTextFileRequest {
    pub(crate) client: RuntimeSurfaceClientHandle,
    pub(crate) dispatch: crate::runtime_surface::AcpWriteTextFileDispatch,
}

pub(crate) struct AcpTerminalCreateRequest {
    pub(crate) client: RuntimeSurfaceClientHandle,
    pub(crate) dispatch: crate::runtime_surface::AcpTerminalCreateDispatch,
}

pub(crate) struct AcpTerminalObservationRequest {
    pub(crate) client: RuntimeSurfaceClientHandle,
    pub(crate) dispatch: crate::runtime_surface::AcpTerminalObservationDispatch,
}

pub(crate) struct AcpTerminalCleanupRequest {
    pub(crate) client: RuntimeSurfaceClientHandle,
    pub(crate) dispatch: crate::runtime_surface::AcpTerminalCleanupDispatch,
}

impl AcpClientBridge {
    #[cfg(test)]
    pub(crate) fn new() -> (Arc<Self>, mpsc::Receiver<AcpInteractionRequest>) {
        let (request_tx, request_rx) = mpsc::channel(ACP_INTERACTION_REQUEST_CAPACITY);
        (
            Arc::new(Self {
                request_tx,
                read_text_file_tx: Mutex::new(None),
                write_text_file_tx: Mutex::new(None),
                terminal_create_tx: Mutex::new(None),
                terminal_observation_tx: Mutex::new(None),
                terminal_cleanup_tx: Mutex::new(None),
                state: Mutex::new(AcpClientBridgeState {
                    pending: HashMap::new(),
                    cancelled_sessions: HashSet::new(),
                    capability_writes: HashMap::new(),
                    capability_lanes_closed: false,
                }),
                capability_write_notify: tokio::sync::Notify::new(),
                next_key: AtomicU64::new(1),
            }),
            request_rx,
        )
    }

    pub(crate) fn new_with_capability_lanes() -> (
        Arc<Self>,
        mpsc::Receiver<AcpInteractionRequest>,
        mpsc::Receiver<AcpReadTextFileRequest>,
        mpsc::Receiver<AcpWriteTextFileRequest>,
        mpsc::Receiver<AcpTerminalCreateRequest>,
        mpsc::Receiver<AcpTerminalObservationRequest>,
        mpsc::Receiver<AcpTerminalCleanupRequest>,
    ) {
        let (request_tx, request_rx) = mpsc::channel(ACP_INTERACTION_REQUEST_CAPACITY);
        let (read_text_file_tx, read_text_file_rx) = mpsc::channel(1);
        let (write_text_file_tx, write_text_file_rx) = mpsc::channel(1);
        let (terminal_create_tx, terminal_create_rx) = mpsc::channel(1);
        let (terminal_observation_tx, terminal_observation_rx) = mpsc::channel(1);
        let (terminal_cleanup_tx, terminal_cleanup_rx) =
            mpsc::channel(ACP_TERMINAL_CLEANUP_REQUEST_CAPACITY);
        (
            Arc::new(Self {
                request_tx,
                read_text_file_tx: Mutex::new(Some(read_text_file_tx)),
                write_text_file_tx: Mutex::new(Some(write_text_file_tx)),
                terminal_create_tx: Mutex::new(Some(terminal_create_tx)),
                terminal_observation_tx: Mutex::new(Some(terminal_observation_tx)),
                terminal_cleanup_tx: Mutex::new(Some(terminal_cleanup_tx)),
                state: Mutex::new(AcpClientBridgeState {
                    pending: HashMap::new(),
                    cancelled_sessions: HashSet::new(),
                    capability_writes: HashMap::new(),
                    capability_lanes_closed: false,
                }),
                capability_write_notify: tokio::sync::Notify::new(),
                next_key: AtomicU64::new(1),
            }),
            request_rx,
            read_text_file_rx,
            write_text_file_rx,
            terminal_create_rx,
            terminal_observation_rx,
            terminal_cleanup_rx,
        )
    }

    fn dispatch_read_text_file(
        &self,
        client: RuntimeSurfaceClientHandle,
        dispatch: crate::runtime_surface::AcpReadTextFileDispatch,
    ) -> Result<(), crate::runtime_surface::AcpReadTextFileDispatch> {
        let Some(sender) = self
            .read_text_file_tx
            .lock()
            .expect("ACP read sender mutex is not poisoned")
            .as_ref()
            .cloned()
        else {
            return Err(dispatch);
        };
        sender
            .try_send(AcpReadTextFileRequest { client, dispatch })
            .map_err(|error| error.into_inner().dispatch)
    }

    fn dispatch_write_text_file(
        &self,
        client: RuntimeSurfaceClientHandle,
        dispatch: crate::runtime_surface::AcpWriteTextFileDispatch,
    ) -> Result<(), crate::runtime_surface::AcpWriteTextFileDispatch> {
        let Some(sender) = self
            .write_text_file_tx
            .lock()
            .expect("ACP write sender mutex is not poisoned")
            .as_ref()
            .cloned()
        else {
            return Err(dispatch);
        };
        sender
            .try_send(AcpWriteTextFileRequest { client, dispatch })
            .map_err(|error| error.into_inner().dispatch)
    }

    fn dispatch_terminal_create(
        &self,
        client: RuntimeSurfaceClientHandle,
        dispatch: crate::runtime_surface::AcpTerminalCreateDispatch,
    ) -> Result<(), crate::runtime_surface::AcpTerminalCreateDispatch> {
        let Some(sender) = self
            .terminal_create_tx
            .lock()
            .expect("ACP terminal create sender mutex is not poisoned")
            .as_ref()
            .cloned()
        else {
            return Err(dispatch);
        };
        sender
            .try_send(AcpTerminalCreateRequest { client, dispatch })
            .map_err(|error| error.into_inner().dispatch)
    }

    fn dispatch_terminal_cleanup(
        &self,
        client: RuntimeSurfaceClientHandle,
        dispatch: crate::runtime_surface::AcpTerminalCleanupDispatch,
    ) -> Result<(), crate::runtime_surface::AcpTerminalCleanupDispatch> {
        let Some(sender) = self
            .terminal_cleanup_tx
            .lock()
            .expect("ACP terminal cleanup sender mutex is not poisoned")
            .as_ref()
            .cloned()
        else {
            return Err(dispatch);
        };
        sender
            .try_send(AcpTerminalCleanupRequest { client, dispatch })
            .map_err(|error| error.into_inner().dispatch)
    }

    fn dispatch_terminal_observation(
        &self,
        client: RuntimeSurfaceClientHandle,
        dispatch: crate::runtime_surface::AcpTerminalObservationDispatch,
    ) -> Result<(), crate::runtime_surface::AcpTerminalObservationDispatch> {
        let Some(sender) = self
            .terminal_observation_tx
            .lock()
            .expect("ACP terminal observation sender mutex is not poisoned")
            .as_ref()
            .cloned()
        else {
            return Err(dispatch);
        };
        sender
            .try_send(AcpTerminalObservationRequest { client, dispatch })
            .map_err(|error| error.into_inner().dispatch)
    }

    pub(crate) fn begin_capability_write(&self, session_id: &SessionId) -> bool {
        let session_id = session_id.to_string();
        let mut state = self
            .state
            .lock()
            .expect("ACP client bridge mutex is not poisoned");
        if state.capability_lanes_closed || state.cancelled_sessions.contains(&session_id) {
            return false;
        }
        *state.capability_writes.entry(session_id).or_default() += 1;
        true
    }

    pub(crate) fn finish_capability_write(&self, session_id: &SessionId) {
        let session_id = session_id.to_string();
        let mut state = self
            .state
            .lock()
            .expect("ACP client bridge mutex is not poisoned");
        if let Some(count) = state.capability_writes.get_mut(&session_id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                state.capability_writes.remove(&session_id);
            }
        }
        drop(state);
        self.capability_write_notify.notify_waiters();
    }

    async fn wait_for_capability_writes(&self, session_id: &SessionId) {
        let session_id = session_id.to_string();
        loop {
            let notified = self.capability_write_notify.notified();
            if !self
                .state
                .lock()
                .expect("ACP client bridge mutex is not poisoned")
                .capability_writes
                .contains_key(&session_id)
            {
                return;
            }
            notified.await;
        }
    }

    fn request_interaction(
        &self,
        request: AcpInteractionWireRequest,
    ) -> Result<AcpInteractionWireResponse, AcpInteractionWaitError> {
        let key = format!(
            "{}\0{}",
            request.session_id(),
            self.next_key.fetch_add(1, Ordering::Relaxed)
        );
        let (reply_tx, reply_rx) = std_mpsc::sync_channel(1);
        let session_id = request.session_id().to_string();
        let mut state = self
            .state
            .lock()
            .expect("ACP interaction bridge mutex is not poisoned");
        if state.cancelled_sessions.contains(&session_id) {
            return Err(AcpInteractionWaitError::Cancelled);
        }
        state.pending.insert(key.clone(), reply_tx);
        drop(state);
        self.request_tx
            .try_send(AcpInteractionRequest {
                request,
                key: key.clone(),
            })
            .map_err(|_| {
                self.state
                    .lock()
                    .expect("ACP interaction bridge mutex is not poisoned")
                    .pending
                    .remove(&key);
                AcpInteractionWaitError::BridgeClosed
            })?;
        let result = reply_rx
            .recv()
            .map_err(|_| AcpInteractionWaitError::ResponseDropped)?;
        self.state
            .lock()
            .expect("ACP interaction bridge mutex is not poisoned")
            .pending
            .remove(&key);
        result
    }

    #[cfg(test)]
    pub(crate) fn request_permission(
        &self,
        request: RequestPermissionRequest,
    ) -> Result<RequestPermissionResponse, AcpInteractionWaitError> {
        match self.request_interaction(AcpInteractionWireRequest::Permission(request))? {
            AcpInteractionWireResponse::Permission(response) => Ok(response),
            AcpInteractionWireResponse::UserInput(_)
            | AcpInteractionWireResponse::McpElicitation(_) => {
                Err(AcpInteractionWaitError::Client(
                    "ACP permission request received an incompatible response".to_string(),
                ))
            }
        }
    }

    pub(crate) fn begin_session(&self, session_id: &SessionId) {
        self.state
            .lock()
            .expect("ACP interaction bridge mutex is not poisoned")
            .cancelled_sessions
            .remove(&session_id.to_string());
    }

    pub(crate) fn cancel_session(&self, session_id: &SessionId) {
        let prefix = format!("{}\0", session_id);
        let pending = {
            let mut pending = self
                .state
                .lock()
                .expect("ACP interaction bridge mutex is not poisoned");
            pending.cancelled_sessions.insert(session_id.to_string());
            let keys = pending
                .pending
                .keys()
                .filter(|key| key.starts_with(&prefix))
                .cloned()
                .collect::<Vec<_>>();
            keys.into_iter()
                .filter_map(|key| pending.pending.remove(&key))
                .collect::<Vec<_>>()
        };
        for reply in pending {
            let _ = reply.send(Err(AcpInteractionWaitError::Cancelled));
        }
    }

    pub(crate) fn complete_interaction(
        &self,
        key: &str,
        result: Result<AcpInteractionWireResponse, AcpInteractionWaitError>,
    ) {
        let reply = self
            .state
            .lock()
            .expect("ACP interaction bridge mutex is not poisoned")
            .pending
            .remove(key);
        if let Some(reply) = reply {
            let _ = reply.send(result);
        }
    }

    pub(crate) fn is_pending(&self, key: &str) -> bool {
        self.state
            .lock()
            .expect("ACP interaction bridge mutex is not poisoned")
            .pending
            .contains_key(key)
    }

    pub(crate) fn cancel_all(&self) {
        self.read_text_file_tx
            .lock()
            .expect("ACP read sender mutex is not poisoned")
            .take();
        self.write_text_file_tx
            .lock()
            .expect("ACP write sender mutex is not poisoned")
            .take();
        self.terminal_create_tx
            .lock()
            .expect("ACP terminal create sender mutex is not poisoned")
            .take();
        self.terminal_observation_tx
            .lock()
            .expect("ACP terminal observation sender mutex is not poisoned")
            .take();
        self.terminal_cleanup_tx
            .lock()
            .expect("ACP terminal cleanup sender mutex is not poisoned")
            .take();
        let pending = {
            let mut state = self
                .state
                .lock()
                .expect("ACP interaction bridge mutex is not poisoned");
            state.capability_lanes_closed = true;
            state
                .pending
                .drain()
                .map(|(_, reply)| reply)
                .collect::<Vec<_>>()
        };
        for reply in pending {
            let _ = reply.send(Err(AcpInteractionWaitError::Cancelled));
        }
    }
}

impl DeepAnvilAcpAgent {
    fn negotiated_client_capabilities(&self) -> Result<AcpClientCapabilityProfile, Error> {
        self.state
            .borrow()
            .client_capabilities
            .ok_or_else(|| Error::invalid_request().data("ACP connection is not initialized"))
    }

    pub fn new(
        host: RuntimeSurfaceHostHandle,
        base_config: RunConfig,
        note_tx: mpsc::Sender<SessionNotification>,
    ) -> Self {
        Self {
            surface_host: host.bind_new_connection(),
            base_config,
            note_tx: AcpNotificationSender::Buffered(note_tx),
            state: Rc::new(RefCell::new(AgentState::default())),
            client_bridge: None,
            shared: None,
        }
    }

    pub(crate) fn new_supervised(
        host: RuntimeSurfaceHostHandle,
        base_config: RunConfig,
        note_tx: mpsc::Sender<AcpNotificationDelivery>,
    ) -> Self {
        Self {
            surface_host: host.bind_new_connection(),
            base_config,
            note_tx: AcpNotificationSender::Acknowledged(note_tx),
            state: Rc::new(RefCell::new(AgentState::default())),
            client_bridge: None,
            shared: None,
        }
    }

    pub(crate) fn with_client_bridge(mut self, bridge: Arc<AcpClientBridge>) -> Self {
        self.client_bridge = Some(bridge);
        self
    }

    pub(super) fn with_shared_sessions(mut self, shared: super::shared::SharedSessions) -> Self {
        self.shared = Some(shared);
        self
    }

    pub(super) fn is_shared(&self) -> bool {
        self.shared.is_some()
    }

    pub(crate) fn prompt_queue(
        &self,
        session_id: &SessionId,
        action: crate::prompt_queue::PromptQueueAction,
    ) -> Result<crate::prompt_queue::PromptQueueSnapshot, Error> {
        if self.is_shared() {
            return Err(
                Error::method_not_found().data("queue control is unavailable on daemon ACP")
            );
        }
        let state = self.state.borrow();
        let entry = state
            .sessions
            .get(session_id)
            .ok_or_else(|| Error::invalid_params().data("unknown ACP session"))?;
        entry
            .thread
            .prompt_queue(action)
            .map_err(|error| Error::invalid_params().data(error.to_string()))
    }

    /// Builds a per-session config from the base config with the session cwd
    /// applied. Events flow through the observer, not the writer, so the
    /// output format is irrelevant.
    fn build_session_config(
        &self,
        cwd: PathBuf,
        mcp_servers: Vec<McpServer>,
        additional_directories: Vec<PathBuf>,
    ) -> Result<RunConfig, String> {
        if self.is_shared() {
            super::shared::validate_workspace(&self.base_config, &cwd)?;
            if !mcp_servers.is_empty() || !additional_directories.is_empty() {
                return Err(
                    "daemon attachments cannot supply MCP servers or additional roots".into(),
                );
            }
        }
        let mut config = build_acp_session_config(
            self.base_config.clone(),
            cwd,
            mcp_servers,
            additional_directories,
        )?;
        config.prompt = String::new();
        config.show_session_picker = false;
        config.desktop_notifications = false;
        config.history_mode = HistoryMode::Record;
        // Only a client that declared the user-input extension can answer
        // `ask_user_question`; for any other client the tool is not offered.
        // A daemon thread outlives the client that opened it, so each of its
        // turns checks the clients attached when it starts instead.
        config.tools.headless_exec = !self.is_shared()
            && !self
                .state
                .borrow()
                .client_capabilities
                .is_some_and(|capabilities| capabilities.user_input);
        Ok(config)
    }

    pub(crate) async fn admit_prompt(
        &self,
        args: PromptRequest,
        inbound_seq: Option<u64>,
    ) -> Result<AdmittedAcpPrompt, Error> {
        let client_capabilities = self.negotiated_client_capabilities()?;
        let ready = Rc::new(Notify::new());
        let (surface, inbound_seq, lease) = {
            let mut state = self.state.borrow_mut();
            let entry = state
                .sessions
                .get_mut(&args.session_id)
                .ok_or_else(Error::invalid_params)?;
            if entry.prompt_binding.is_some() {
                return Err(Error::invalid_params().data("session already has an active prompt"));
            }
            let lease = entry
                .shared
                .as_ref()
                .map(|shared| super::shared::TurnLease::acquire(&shared.busy))
                .transpose()?;
            let sequence = match inbound_seq {
                Some(sequence) => sequence,
                None => {
                    let sequence = entry.next_prompt_seq;
                    entry.next_prompt_seq =
                        entry.next_prompt_seq.checked_add(1).ok_or_else(|| {
                            Error::internal_error().data("ACP prompt sequence exhausted")
                        })?;
                    sequence
                }
            };
            entry.prompt_binding = Some(AcpPromptBinding::Decoded {
                ready: ready.clone(),
            });
            (entry.surface.clone(), sequence, lease)
        };
        if let Some(bridge) = self.client_bridge.as_ref() {
            bridge.begin_session(&args.session_id);
        }
        let input = match decode_prompt_content(&args.prompt, client_capabilities) {
            Ok(input) => input,
            Err(message) => {
                self.clear_prompt_binding(&args.session_id, &ready);
                return Err(Error::invalid_params().data(message));
            }
        };
        let session_id = args.session_id.clone();
        let client_bridge = self.client_bridge.clone();
        let prepared = match tokio::task::spawn_blocking(move || {
            let mut prepared = prepare_surface_prompt(
                &surface,
                &session_id,
                input,
                inbound_seq,
                client_capabilities,
                client_bridge,
            )?;
            prepared._turn_lease = lease;
            Ok::<_, AcpPromptPrepareError>(prepared)
        })
        .await
        {
            Ok(Ok(prepared)) => prepared,
            Ok(Err(error)) => {
                self.clear_prompt_binding(&args.session_id, &ready);
                return Err(error.into_protocol_error());
            }
            Err(error) => {
                self.clear_prompt_binding(&args.session_id, &ready);
                return Err(Error::into_internal_error(error));
            }
        };

        {
            let mut state = self.state.borrow_mut();
            let entry = state
                .sessions
                .get_mut(&args.session_id)
                .ok_or_else(Error::invalid_params)?;
            entry.prompt_binding = Some(AcpPromptBinding::Bound {
                ready: ready.clone(),
                client: prepared.client.clone(),
                inbound_seq: SequenceNumber::new(inbound_seq),
            });
        }
        ready.notify_waiters();
        Ok(AdmittedAcpPrompt {
            session_id: args.session_id,
            ready,
            prepared,
        })
    }

    pub(crate) async fn complete_prompt(
        &self,
        admitted: AdmittedAcpPrompt,
    ) -> Result<PromptResponse, Error> {
        let note_tx = if self.is_shared() {
            AcpNotificationSender::Silent
        } else {
            self.note_tx.clone()
        };
        let session_id = admitted.session_id.clone();
        let operation_id = admitted.prepared.operation_id.clone();
        let delivery = self
            .state
            .borrow()
            .sessions
            .get(&session_id)
            .and_then(|entry| {
                entry
                    ._observer
                    .as_ref()
                    .map(super::observer::Observer::delivery)
            });
        let result = tokio::task::spawn_blocking(move || {
            drain_surface_prompt(admitted.prepared, session_id, note_tx)
        })
        .await;

        self.clear_prompt_binding(&admitted.session_id, &admitted.ready);
        let result = result
            .map_err(Error::into_internal_error)?
            .map_err(|message| Error::internal_error().data(message))?;
        if let Some(delivery) = delivery {
            delivery.wait_terminal(&operation_id).await?;
        }
        Ok(PromptResponse::new(result))
    }

    fn clear_prompt_binding(&self, session_id: &SessionId, ready: &Rc<Notify>) {
        let mut state = self.state.borrow_mut();
        if let Some(entry) = state.sessions.get_mut(session_id) {
            let matches_prompt = match entry.prompt_binding.as_ref() {
                Some(AcpPromptBinding::Decoded { ready: current })
                | Some(AcpPromptBinding::Bound { ready: current, .. }) => {
                    Rc::ptr_eq(current, ready)
                }
                None => false,
            };
            if matches_prompt {
                entry.prompt_binding = None;
            }
        }
        ready.notify_waiters();
    }

    async fn open_shared_session(
        &self,
        config: RunConfig,
        selector: Option<String>,
    ) -> Result<SessionId, Error> {
        if self.state.borrow().sessions.len() >= 4 {
            return Err(Error::invalid_request().data("ACP connection attachment limit reached"));
        }
        let readiness_config = config.clone();
        let (id, shared, surface) = self
            .shared
            .as_ref()
            .expect("shared agent")
            .open(self.surface_host.clone(), config, selector)
            .await?;
        let session_id = SessionId::new(id);
        if self.state.borrow().sessions.contains_key(&session_id) {
            return Err(
                Error::invalid_request().data("session already attached; reconnect to reload")
            );
        }
        let observer = super::observer::Observer::start(
            surface.clone(),
            session_id.clone(),
            if self.state.borrow().projection_extension {
                self.note_tx.clone()
            } else {
                AcpNotificationSender::Standard(Box::new(self.note_tx.clone()))
            },
            self.base_config.approval_mode,
            readiness_config,
        )
        .await?;
        self.state.borrow_mut().sessions.insert(
            session_id.clone(),
            SessionEntry {
                thread: shared.thread.clone(),
                surface,
                prompt_binding: None,
                next_prompt_seq: 1,
                shared: Some(shared),
                _observer: Some(observer),
            },
        );
        Ok(session_id)
    }

    async fn session_settings(
        &self,
        id: &SessionId,
        patch: Option<crate::surface::RuntimeSettingsPatch>,
    ) -> Result<crate::surface::SurfaceRuntimeSettings, Error> {
        self.negotiated_client_capabilities()?;
        let (surface, lease) = {
            let state = self.state.borrow();
            let entry = state.sessions.get(id).ok_or_else(Error::invalid_params)?;
            let lease = if patch.is_some() {
                let shared = entry.shared.as_ref().ok_or_else(Error::method_not_found)?;
                Some(super::shared::TurnLease::acquire(&shared.busy)?)
            } else {
                None
            };
            (entry.surface.clone(), lease)
        };
        tokio::task::spawn_blocking(move || {
            let _lease = lease;
            if let Some(patch) = patch {
                super::settings::change(&surface, Some(patch))?;
            }
            super::settings::read(&surface)
        })
        .await
        .map_err(Error::into_internal_error)?
    }
}

fn build_acp_session_config(
    mut config: RunConfig,
    cwd: PathBuf,
    mcp_servers: Vec<McpServer>,
    additional_directories: Vec<PathBuf>,
) -> Result<RunConfig, String> {
    CanonicalPath::try_new(cwd.clone())
        .map_err(|error| format!("invalid ACP session cwd: {error:?}"))?;
    config.cwd = Some(cwd.clone());

    let mut roots = vec![cwd.clone()];
    let mut root_set = BTreeSet::from([cwd]);
    for root in config.runtime_workspace_roots.take().unwrap_or_default() {
        CanonicalPath::try_new(root.clone())
            .map_err(|error| format!("invalid ACP base workspace root: {error:?}"))?;
        if root_set.insert(root.clone()) {
            roots.push(root);
        }
    }
    for directory in &config.additional_working_directories {
        CanonicalPath::try_new(directory.path.clone())
            .map_err(|error| format!("invalid ACP base additional directory: {error:?}"))?;
        if root_set.insert(directory.path.clone()) {
            roots.push(directory.path.clone());
        }
    }
    for directory in additional_directories {
        CanonicalPath::try_new(directory.clone())
            .map_err(|error| format!("invalid ACP additional directory: {error:?}"))?;
        if !root_set.insert(directory.clone()) {
            return Err("duplicate ACP additional directory".to_string());
        }
        roots.push(directory.clone());
        config
            .additional_working_directories
            .push(AdditionalWorkingDirectory::new(directory, "acp"));
    }
    config.runtime_workspace_roots = Some(roots);

    let mut server_names = config
        .mcp_servers
        .iter()
        .map(|server| deepanvil_mcp::canonical_server_name(&server.name))
        .collect::<HashSet<_>>();
    for server in mcp_servers {
        let mapped = map_acp_mcp_server(server)?;
        let canonical_name = deepanvil_mcp::canonical_server_name(&mapped.name);
        if canonical_name.is_empty() || !server_names.insert(canonical_name) {
            return Err(format!("duplicate ACP MCP server '{}'", mapped.name));
        }
        config.mcp_servers.push(mapped);
    }
    Ok(config)
}

fn map_acp_mcp_server(server: McpServer) -> Result<McpServerConfig, String> {
    match server {
        McpServer::Stdio(server) => {
            validate_mcp_name(&server.name)?;
            CanonicalPath::try_new(server.command.clone()).map_err(|error| {
                format!(
                    "ACP MCP server '{}' has invalid absolute command: {error:?}",
                    server.name
                )
            })?;
            let command = server
                .command
                .to_str()
                .filter(|command| !command.is_empty())
                .ok_or_else(|| format!("ACP MCP server '{}' has invalid command", server.name))?
                .to_string();
            let mut env = HashMap::new();
            for variable in server.env {
                if variable.name.is_empty()
                    || env.insert(variable.name.clone(), variable.value).is_some()
                {
                    return Err(format!(
                        "ACP MCP server '{}' has invalid or duplicate environment name",
                        server.name
                    ));
                }
            }
            Ok(McpServerConfig {
                name: server.name,
                transport: McpTransportKind::Stdio,
                command: Some(command),
                args: server.args,
                url: None,
                env,
                headers: HashMap::new(),
                disabled: false,
                capabilities: Default::default(),
                startup_timeout_ms: None,
                tool_timeout_ms: None,
                bearer_token_env_var: None,
                oauth_client_id: None,
                oauth_callback_port: None,
                enabled_tools: None,
                disabled_tools: None,
                tool_loading: Default::default(),
            })
        }
        McpServer::Sse(server) => {
            validate_mcp_name(&server.name)?;
            CanonicalUri::try_new(server.url.clone()).map_err(|error| {
                format!(
                    "ACP MCP server '{}' has invalid SSE URL: {error:?}",
                    server.name
                )
            })?;
            if !matches!(
                server.url.split_once(':').map(|(scheme, _)| scheme),
                Some("http" | "https")
            ) {
                return Err(format!(
                    "ACP MCP server '{}' SSE URL must use http or https",
                    server.name
                ));
            }
            let mut headers = HashMap::new();
            for header in server.headers {
                let name = reqwest::header::HeaderName::from_bytes(header.name.as_bytes())
                    .map_err(|_| {
                        format!("ACP MCP server '{}' has invalid header name", server.name)
                    })?
                    .as_str()
                    .to_string();
                reqwest::header::HeaderValue::from_bytes(header.value.as_bytes()).map_err(
                    |_| format!("ACP MCP server '{}' has invalid header value", server.name),
                )?;
                if headers.insert(name, header.value).is_some() {
                    return Err(format!(
                        "ACP MCP server '{}' has duplicate header name",
                        server.name
                    ));
                }
            }
            Ok(McpServerConfig {
                name: server.name,
                transport: McpTransportKind::Sse,
                command: None,
                args: Vec::new(),
                url: Some(server.url),
                env: HashMap::new(),
                headers,
                disabled: false,
                capabilities: Default::default(),
                startup_timeout_ms: None,
                tool_timeout_ms: None,
                bearer_token_env_var: None,
                oauth_client_id: None,
                oauth_callback_port: None,
                enabled_tools: None,
                disabled_tools: None,
                tool_loading: Default::default(),
            })
        }
        McpServer::Http(server) => Err(format!(
            "HTTP MCP transport is not supported for ACP server '{}'",
            server.name
        )),
        _ => Err("unsupported ACP MCP transport".to_string()),
    }
}

fn validate_mcp_name(name: &str) -> Result<(), String> {
    if name.trim().is_empty() {
        Err("ACP MCP server name cannot be empty".to_string())
    } else {
        Ok(())
    }
}

pub(crate) struct AdmittedAcpPrompt {
    session_id: SessionId,
    ready: Rc<Notify>,
    prepared: PreparedSurfacePrompt,
}

struct PreparedSurfacePrompt {
    surface: RuntimeSurfaceHandle,
    client: RuntimeSurfaceClientHandle,
    operation_id: SurfaceOperationId,
    subscription: crate::surface::SurfaceSubscriptionReceiver,
    read_text_file_dispatch: Option<crate::runtime_surface::AcpReadTextFileDispatchReceiver>,
    write_text_file_dispatch: Option<crate::runtime_surface::AcpWriteTextFileDispatchReceiver>,
    terminal_create_dispatch: Option<crate::runtime_surface::AcpTerminalCreateDispatchReceiver>,
    terminal_observation_dispatch:
        Option<crate::runtime_surface::AcpTerminalObservationDispatchReceiver>,
    terminal_cleanup_dispatch: Option<crate::runtime_surface::AcpTerminalCleanupDispatchReceiver>,
    client_bridge: Option<Arc<AcpClientBridge>>,
    tool_outputs: HashMap<String, ToolOutputAccumulator>,
    assistant_streams: HashMap<SurfaceStreamId, StreamedItem>,
    detached: bool,
    _turn_lease: Option<super::shared::TurnLease>,
}

#[derive(Default)]
pub(super) struct ToolOutputAccumulator {
    text: String,
    next_offset: u64,
}

struct StreamedItem {
    item_id: SurfaceItemId,
    turn_id: SurfaceTurnId,
    channel: AssistantChannel,
    text: String,
}

impl PreparedSurfacePrompt {
    fn detach_once(&mut self) {
        if self.detached {
            return;
        }
        let _ = self.surface.detach(
            &self.client,
            crate::surface::DetachRequest {
                request_id: SurfaceRequestId::new(),
            },
        );
        self.detached = true;
    }
}

impl Drop for PreparedSurfacePrompt {
    fn drop(&mut self) {
        if self.detached {
            return;
        }
        self.detach_once();
    }
}

struct SurfaceAttachmentGuard<'a> {
    surface: &'a RuntimeSurfaceHandle,
    client: RuntimeSurfaceClientHandle,
    operation_id: Option<SurfaceOperationId>,
    armed: bool,
}

impl<'a> SurfaceAttachmentGuard<'a> {
    fn new(surface: &'a RuntimeSurfaceHandle, client: RuntimeSurfaceClientHandle) -> Self {
        Self {
            surface,
            client,
            operation_id: None,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for SurfaceAttachmentGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(operation_id) = self.operation_id.take() {
            let _ = self
                .client
                .cancel_operation(SurfaceRequestId::new(), operation_id);
        }
        let _ = self.surface.detach(
            &self.client,
            crate::surface::DetachRequest {
                request_id: SurfaceRequestId::new(),
            },
        );
    }
}

/// Decodes ACP prompt content into the closed runtime input algebra without
/// flattening away block identity or order.
fn decode_prompt_content(
    blocks: &[ContentBlock],
    client_capabilities: AcpClientCapabilityProfile,
) -> Result<SurfaceInputRequest, String> {
    let mut decoded = Vec::with_capacity(blocks.len());
    let mut image_count = 0usize;
    let mut inline_image_bytes = 0usize;
    for block in blocks {
        match block {
            ContentBlock::Text(text) => {
                decoded.push(SurfaceInputRequestBlock::Text {
                    text: DisplayText::new(text.text.clone()),
                });
            }
            ContentBlock::Image(image) => {
                image_count = image_count.saturating_add(1);
                if image_count > ACP_MAX_IMAGE_COUNT {
                    return Err(format!(
                        "ACP prompt exceeds the {ACP_MAX_IMAGE_COUNT}-image limit"
                    ));
                }
                let media_type = CanonicalMime::try_new(image.mime_type.clone())
                    .map_err(|error| format!("invalid ACP image MIME: {error}"))?;
                if !matches!(
                    media_type.as_str(),
                    "image/jpeg" | "image/png" | "image/gif" | "image/webp"
                ) {
                    return Err(format!(
                        "unsupported ACP image MIME: {}",
                        media_type.as_str()
                    ));
                }
                let source = if let Some(uri) = image.uri.as_ref() {
                    if !uri.starts_with("https://") && !uri.starts_with("http://") {
                        return Err("ACP image URI must use http or https".to_string());
                    }
                    if uri.len() > ACP_MAX_IMAGE_URL_BYTES {
                        return Err(format!(
                            "ACP image URI exceeds {ACP_MAX_IMAGE_URL_BYTES} bytes"
                        ));
                    }
                    SurfaceImageSource::Url {
                        url: CanonicalUri::try_new(uri.clone())
                            .map_err(|error| format!("invalid ACP image URI: {error}"))?,
                    }
                } else {
                    let decoded_image = base64::engine::general_purpose::STANDARD
                        .decode(image.data.as_bytes())
                        .map_err(|_| "ACP image data is not valid base64".to_string())?;
                    inline_image_bytes = inline_image_bytes.saturating_add(decoded_image.len());
                    if inline_image_bytes > ACP_MAX_INLINE_IMAGE_BYTES {
                        return Err(format!(
                            "ACP image input exceeds DeepAnvil's {} MiB inline limit",
                            ACP_MAX_INLINE_IMAGE_BYTES / (1024 * 1024)
                        ));
                    }
                    SurfaceImageSource::Base64 {
                        media_type,
                        data: image.data.clone(),
                        digest: Sha256Digest::new(Sha256::digest(&decoded_image).into()),
                    }
                };
                decoded.push(SurfaceInputRequestBlock::Image {
                    source,
                    detail: SurfaceImageDetail::High,
                });
            }
            ContentBlock::ResourceLink(link) => {
                if !client_capabilities.read_text_file {
                    return Err(
                        "ACP client did not advertise fs/read_text_file for resource links"
                            .to_string(),
                    );
                }
                let uri = CanonicalUri::try_new(link.uri.clone())
                    .map_err(|error| format!("invalid ACP resource link URI: {error}"))?;
                let name = NonEmptyText::try_new(link.name.clone())
                    .map_err(|error| format!("invalid ACP resource link name: {error}"))?;
                let mime = link
                    .mime_type
                    .as_ref()
                    .map(|mime| {
                        CanonicalMime::try_new(mime.clone())
                            .map_err(|error| format!("invalid ACP resource link MIME: {error}"))
                    })
                    .transpose()?;
                decoded.push(SurfaceInputRequestBlock::ResourceLink {
                    uri,
                    name,
                    description: link.description.clone().map(DisplayText::new),
                    mime,
                });
            }
            ContentBlock::Resource(resource) => match &resource.resource {
                EmbeddedResourceResource::TextResourceContents(resource) => {
                    let mime = resource.mime_type.as_deref().unwrap_or("text/plain");
                    if !mime.starts_with("text/") {
                        return Err(format!("unsupported ACP embedded text MIME: {mime}"));
                    }
                    let uri = CanonicalUri::try_new(resource.uri.clone())
                        .map_err(|error| format!("invalid ACP embedded resource URI: {error}"))?;
                    let mime = CanonicalMime::try_new(mime.to_string())
                        .map_err(|error| format!("invalid ACP embedded resource MIME: {error}"))?;
                    let digest = Sha256Digest::new(Sha256::digest(resource.text.as_bytes()).into());
                    decoded.push(SurfaceInputRequestBlock::EmbeddedText {
                        uri,
                        mime,
                        text: DisplayText::new(resource.text.clone()),
                        digest,
                    });
                }
                EmbeddedResourceResource::BlobResourceContents(_) => {
                    return Err("unsupported ACP prompt content block: embedded_blob".to_string());
                }
                _ => {
                    return Err(
                        "unsupported ACP prompt content block: embedded_resource".to_string()
                    );
                }
            },
            ContentBlock::Audio(_) => {
                return Err(format!(
                    "unsupported ACP prompt content block: {}",
                    content_block_name(block)
                ));
            }
            _ => return Err("unsupported ACP prompt content block: unknown".to_string()),
        }
    }
    let blocks = NonEmptyVec::try_new(decoded)
        .map_err(|error| format!("invalid ACP prompt content: {error}"))?;
    Ok(SurfaceInputRequest {
        blocks,
        typed: None,
    })
}

fn content_block_name(block: &ContentBlock) -> &'static str {
    match block {
        ContentBlock::Text(_) => "text",
        ContentBlock::Image(_) => "image",
        ContentBlock::Audio(_) => "audio",
        ContentBlock::ResourceLink(_) => "resource_link",
        ContentBlock::Resource(_) => "resource",
        _ => "unknown",
    }
}

fn replay_surface_snapshot(
    surface: &RuntimeSurfaceHandle,
    session_id: &SessionId,
    note_tx: &AcpNotificationSender,
) -> Result<(), String> {
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Acp,
        requested_capabilities: BTreeSet::from([SurfaceCapability::ReadSnapshot]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        AttachResult::Denied { .. } => return Err("ACP history attachment denied".to_string()),
        AttachResult::CursorAttached { .. }
        | AttachResult::SnapshotRequired { .. }
        | AttachResult::InvalidCursor { .. }
        | AttachResult::ThreadClosed { .. }
        | AttachResult::Unavailable { .. } => {
            return Err("ACP history snapshot unavailable".to_string());
        }
    };
    let cleanup = SurfaceAttachmentGuard::new(surface, attachment.client.clone());
    replay_snapshot(
        &attachment.baseline.snapshot,
        session_id,
        &AcpNotificationSender::Standard(Box::new(note_tx.clone())),
    );
    drop(cleanup);
    Ok(())
}

/// The snapshot's items in the order a client shows them. The surface keeps
/// a response's message before its reasoning; a turn's run of assistant items
/// replays its reasoning first, the order they streamed in and the TUI's
/// restored history shows.
fn replay_order(items: &[SurfaceItem]) -> Vec<&SurfaceItem> {
    fn assistant_turn(item: &SurfaceItem) -> Option<&crate::runtime_surface::SurfaceTurnId> {
        match item {
            SurfaceItem::AssistantMessage { turn_id, .. }
            | SurfaceItem::AssistantReasoning { turn_id, .. }
            | SurfaceItem::AssistantPlan { turn_id, .. } => Some(turn_id),
            _ => None,
        }
    }
    let reasoning = |item: &&SurfaceItem| matches!(item, SurfaceItem::AssistantReasoning { .. });
    let mut ordered = Vec::with_capacity(items.len());
    let mut index = 0;
    while index < items.len() {
        let Some(turn_id) = assistant_turn(&items[index]) else {
            ordered.push(&items[index]);
            index += 1;
            continue;
        };
        let start = index;
        while index < items.len() && assistant_turn(&items[index]) == Some(turn_id) {
            index += 1;
        }
        let run = &items[start..index];
        ordered.extend(run.iter().filter(reasoning));
        ordered.extend(run.iter().filter(|item| !reasoning(item)));
    }
    ordered
}

pub(super) fn replay_snapshot(
    snapshot: &crate::runtime_surface::SurfaceSnapshot,
    session_id: &SessionId,
    note_tx: &AcpNotificationSender,
) {
    for item in replay_order(&snapshot.items) {
        let update = match item {
            SurfaceItem::UserMessage { input, .. } => replay_user_update(input),
            SurfaceItem::AssistantMessage { text, .. } => Some(SessionUpdate::AgentMessageChunk(
                agent_client_protocol::schema::v1::ContentChunk::new(ContentBlock::from(
                    text.as_str().to_string(),
                )),
            )),
            SurfaceItem::AssistantReasoning { content, .. } => {
                Some(SessionUpdate::AgentThoughtChunk(
                    agent_client_protocol::schema::v1::ContentChunk::new(ContentBlock::from(
                        content.as_str().to_string(),
                    )),
                ))
            }
            SurfaceItem::AssistantPlan { .. } => None,
            SurfaceItem::ToolResultMessage { .. } => None,
            SurfaceItem::SystemMessage { .. } => None,
        };
        if let Some(update) = update {
            let _ = note_tx.send(
                SessionNotification::new(session_id.clone(), update)
                    .meta(super::observer::item_meta(item, 0)),
            );
        }
        if let SurfaceItem::UserMessage {
            id,
            input: crate::surface::SurfaceUserInputState::Resolved { fact },
            ..
        } = item
        {
            let _ = super::observer::emit_user_images(note_tx, session_id, id.as_str(), fact);
        }
    }
    let known_tool_ids = snapshot
        .tools
        .iter()
        .map(|tool| tool.request.tool_call_id.clone())
        .collect::<HashSet<_>>();
    for tool in snapshot.tools.iter() {
        let call = ToolCall::new(
