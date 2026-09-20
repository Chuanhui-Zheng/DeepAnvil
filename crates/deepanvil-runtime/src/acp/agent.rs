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
