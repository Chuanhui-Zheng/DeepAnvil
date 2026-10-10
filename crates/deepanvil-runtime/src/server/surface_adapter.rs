use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use deepanvil_core::approval_types::ActionKind;
use deepanvil_core::config::{HistoryMode, OutputFormat, RunConfig};
use deepanvil_core::thread_identity::TurnId;
use sha2::{Digest, Sha256};

use super::direct_interaction_adapter::{
    JsonlDirectInteractionAdapter, JsonlDirectInteractionKind, JsonlDirectInteractionRoute,
};
use super::opaque_permission_router::{
    JsonlOpaquePermissionRouter, JsonlPermissionRoute, JsonlRetiredRequestOwner,
};
use super::{
    PermissionProfileOverride, ServerThreadSubmissionContext, ServerThreadView,
    apply_permission_override,
};
use crate::protocol::ServerEvent;
use crate::runtime_host::{
    HostedOperationWriter, RuntimeHost, RuntimeHostError, RuntimeThreadStartRequest,
};
use crate::surface::{
    AssistantChannel, AssistantPatch, AttachResult, DetachRequest, DisplayText, FreshAttachRequest,
    InteractionPatch, LegacyTurnId, MutationReply, NonEmptyVec, OperationIngressCorrelation,
    OperationKind, OperationPatch, OperationRequestIntent, OperationSettingsPreparation,
    OperationTerminal, ReplayabilityRequest, RuntimeSettingsPatch, RuntimeSurfaceClientHandle,
    RuntimeSurfaceHandle, RuntimeSurfaceHostHandle, RuntimeSurfaceThreadHandle, Sha256Digest,
    SurfaceAdmissionLeaseId, SurfaceAssistantStream, SurfaceAttachmentRole, SurfaceCapability,
    SurfaceCommitBatch, SurfaceEvent, SurfaceInputRequest, SurfaceInteractionKind,
    SurfaceInteractionRequest, SurfaceInteractionRoute, SurfaceOperationId, SurfaceRequestId,
    SurfaceScope, SurfaceSubscriptionItem, SurfaceSubscriptionReceiver, SurfaceToolAction,
    SurfaceToolRequest, SurfaceToolResultKind, SurfaceWorkflowResultStatus, ToolPatch,
    ToolTerminalSource, UncommittedMutation, WorkflowPatch,
};
use crate::thread_store::{
    SortDirection, StoredThreadItemPage, StoredThreadProjection, StoredThreadSearchPage,
    StoredThreadSummaryPage, StoredThreadTurnPage, ThreadListFilters, ThreadMetadataPatch,
    ThreadSortKey, TurnItemsView,
};

#[derive(Clone)]
pub(crate) struct JsonlInteractionTransport {
    permissions: JsonlOpaquePermissionRouter<JsonlPermissionRoute>,
    direct: JsonlDirectInteractionAdapter<JsonlDirectInteractionRoute>,
}

impl JsonlInteractionTransport {
    pub(super) fn new(
        permissions: JsonlOpaquePermissionRouter<JsonlPermissionRoute>,
        direct: JsonlDirectInteractionAdapter<JsonlDirectInteractionRoute>,
    ) -> Self {
        Self {
            permissions,
            direct,
        }
    }
}

pub struct JsonlSurfaceAdapter {
    host: Option<RuntimeHost>,
    surface_host: RuntimeSurfaceHostHandle,
    threads: HashMap<String, JsonlThreadBinding>,
    ephemeral_threads: Arc<Mutex<HashMap<String, RuntimeSurfaceThreadHandle>>>,
    transport_turns: Vec<JsonlTransportTurn>,
}

struct JsonlThreadBinding {
    thread: RuntimeSurfaceThreadHandle,
}

pub(crate) struct PreparedJsonlTurn {
    thread_id: String,
    expected_turn_id: Option<TurnId>,
    surface: RuntimeSurfaceHandle,
    client: RuntimeSurfaceClientHandle,
    operation_id: SurfaceOperationId,
    admission_lease_id: SurfaceAdmissionLeaseId,
    subscription: SurfaceSubscriptionReceiver,
    interactions: Option<JsonlInteractionTransport>,
    runtime_workspace_roots: Vec<std::path::PathBuf>,
    ephemeral_thread: Option<EphemeralRuntimeThread>,
    clean_eof_policy: JsonlCleanEofPolicy,
}

pub(crate) struct JsonlTransportTurn {
    thread_id: String,
    turn_id: TurnId,
    clean_eof_policy: JsonlCleanEofPolicy,
    worker: Option<std::thread::JoinHandle<io::Result<()>>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum JsonlCleanEofPolicy {
    CancelOnConnectionClose,
    CompleteEphemeralOneShot,
}

pub(crate) trait JsonlSurfaceOutput: HostedOperationWriter {
    fn write_server_event(&mut self, _event: ServerEvent) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "JSONL surface output does not support direct protocol events",
        ))
    }

    fn supports_direct_server_events(&self) -> bool {
        false
    }
}

struct EphemeralRuntimeThread {
    thread: Option<RuntimeSurfaceThreadHandle>,
    thread_id: String,
    registry: Arc<Mutex<HashMap<String, RuntimeSurfaceThreadHandle>>>,
}

impl EphemeralRuntimeThread {
    fn register(
        thread: RuntimeSurfaceThreadHandle,
        registry: Arc<Mutex<HashMap<String, RuntimeSurfaceThreadHandle>>>,
    ) -> io::Result<Self> {
        let thread_id = thread.thread_id().to_string();
        registry
            .lock()
            .map_err(|_| io::Error::other("ephemeral runtime registry lock poisoned"))?
            .insert(thread_id.clone(), thread.clone());
        Ok(Self {
            thread: Some(thread),
            thread_id,
            registry,
        })
    }
}

impl Drop for EphemeralRuntimeThread {
    fn drop(&mut self) {
        if let Ok(mut registry) = self.registry.lock() {
            registry.remove(&self.thread_id);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.shutdown();
        }
    }
}

impl JsonlSurfaceAdapter {
    pub fn start() -> io::Result<Self> {
        let host = RuntimeHost::start().map_err(runtime_host_error)?;
        let surface_host = host.surface_handle().bind_new_connection();
        Ok(Self {
            host: Some(host),
            surface_host,
            threads: HashMap::new(),
            ephemeral_threads: Arc::new(Mutex::new(HashMap::new())),
            transport_turns: Vec::new(),
        })
    }

    pub fn shutdown(&mut self) -> io::Result<()> {
        self.threads.clear();
        let result = self
            .host
            .take()
            .map(|host| host.shutdown().map_err(runtime_host_error))
            .unwrap_or(Ok(()));
        for turn in &mut self.transport_turns {
            let _ = turn.wait_terminal();
        }
        self.transport_turns.clear();
        result
    }

    pub(crate) fn connection_id(&self) -> Option<crate::surface::SurfaceConnectionId> {
        self.surface_host.connection_id().cloned()
    }

    pub fn start_thread(&mut self, config: &RunConfig) -> io::Result<String> {
        let config = jsonl_thread_config(config);
        self.start_record(config, "(empty prompt)")
    }

    pub fn resume_thread(&mut self, config: &RunConfig, thread_id: &str) -> io::Result<String> {
        self.resume_thread_with_permissions(config, thread_id, PermissionProfileOverride::default())
    }

    pub fn fork_thread(&mut self, config: &RunConfig, thread_id: &str) -> io::Result<String> {
        self.fork_thread_with_permissions(config, thread_id, PermissionProfileOverride::default())
    }

    pub fn resume_thread_with_permissions(
        &mut self,
        config: &RunConfig,
        thread_id: &str,
        permissions: PermissionProfileOverride,
    ) -> io::Result<String> {
        if self.threads.contains_key(thread_id) {
            if !permissions.is_empty() {
                self.persist_permission_override(thread_id, config, permissions)?;
            }
            return Ok(thread_id.to_string());
        }
        let mut config = config.clone();
        config.output_format = OutputFormat::Jsonl;
        config.history_mode = HistoryMode::Resume(thread_id.to_string());
        config.show_session_picker = false;
        config.desktop_notifications = false;
        apply_permission_override(&mut config, permissions);
        self.start_record(config, "(resumed prompt)")
    }

    pub fn fork_thread_with_permissions(
        &mut self,
        config: &RunConfig,
        thread_id: &str,
        permissions: PermissionProfileOverride,
    ) -> io::Result<String> {
        let binding = self.threads.get(thread_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown thread: {thread_id}"),
            )
        })?;
        let surface = binding
            .thread
            .jsonl_surface()
            .ok_or_else(|| io::Error::other("JSONL runtime surface unavailable"))?;
        let attachment = match surface.attach_fresh(FreshAttachRequest {
            request_id: SurfaceRequestId::new(),
            role: SurfaceAttachmentRole::Jsonl,
            requested_capabilities: BTreeSet::from([SurfaceCapability::ReadSnapshot]),
            interaction_capabilities: BTreeSet::new(),
        }) {
            AttachResult::FreshAttached { attachment } => attachment,
            _ => return Err(io::Error::other("JSONL fork source snapshot unavailable")),
        };
        let mut config = config.clone();
        apply_surface_settings_to_run_config(
            &mut config,
            &attachment.baseline.snapshot.settings.effective,
        )?;
        let _ = surface.detach(
            &attachment.client,
            DetachRequest {
                request_id: SurfaceRequestId::new(),
            },
        );
        config.output_format = OutputFormat::Jsonl;
        config.history_mode = HistoryMode::Fork(thread_id.to_string());
        config.show_session_picker = false;
        config.desktop_notifications = false;
        apply_permission_override(&mut config, permissions);
        self.start_record(config, "(empty prompt)")
    }

    fn start_record(&mut self, config: RunConfig, title: &str) -> io::Result<String> {
        let thread = self
            .surface_host
            .start_thread(config, title)
            .map_err(runtime_host_error)?;
        let thread_id = thread.thread_id().to_string();
        self.threads
            .insert(thread_id.clone(), JsonlThreadBinding { thread });
        Ok(thread_id)
    }

    pub fn has_thread(&self, thread_id: &str) -> bool {
        self.threads.contains_key(thread_id)
    }

    pub fn task_registry(&self, thread_id: &str) -> Option<crate::tasks::TaskRegistry> {
        self.threads
            .get(thread_id)
            .map(|binding| binding.thread.task_registry())
    }

    pub(crate) fn mcp_registry(&self, thread_id: &str) -> Option<deepanvil_mcp::McpRegistry> {
        self.threads
            .get(thread_id)
            .map(|binding| binding.thread.mcp_registry())
            .or_else(|| {
                self.ephemeral_thread(thread_id)
                    .map(|thread| thread.mcp_registry())
            })
    }

    pub(crate) fn jsonl_surface(&self, thread_id: &str) -> Option<RuntimeSurfaceHandle> {
        self.threads
            .get(thread_id)
            .and_then(|binding| binding.thread.jsonl_surface())
            .or_else(|| {
                self.ephemeral_thread(thread_id)
                    .and_then(|thread| thread.jsonl_surface())
            })
    }

    pub fn prompt_queue(
        &self,
        thread_id: &str,
        action: crate::prompt_queue::PromptQueueAction,
    ) -> Result<
        crate::prompt_queue::PromptQueueSnapshot,
        crate::prompt_queue::PromptQueueMutationError,
    > {
        if let Some(binding) = self.threads.get(thread_id) {
            return binding.thread.prompt_queue(action);
        }
        self.ephemeral_thread(thread_id)
            .ok_or(crate::prompt_queue::PromptQueueMutationError::RuntimeUnavailable)?
            .prompt_queue(action)
    }

    fn ephemeral_thread(&self, thread_id: &str) -> Option<RuntimeSurfaceThreadHandle> {
        self.ephemeral_threads
            .lock()
            .ok()
            .and_then(|threads| threads.get(thread_id).cloned())
    }

    pub(crate) fn accepts_turn(&self, thread_id: &str, turn_id: &str) -> bool {
        self.thread_has_turn(thread_id, turn_id, true)
    }

    fn thread_has_turn(&self, thread_id: &str, turn_id: &str, active_only: bool) -> bool {
        let Some(surface) = self.jsonl_surface(thread_id) else {
            return false;
        };
        let attachment = match surface.attach_fresh(FreshAttachRequest {
            request_id: SurfaceRequestId::new(),
            role: SurfaceAttachmentRole::Jsonl,
            requested_capabilities: BTreeSet::from([SurfaceCapability::ReadSnapshot]),
            interaction_capabilities: BTreeSet::new(),
        }) {
            AttachResult::FreshAttached { attachment } => attachment,
            _ => return false,
        };
        let snapshot = &attachment.baseline.snapshot;
        let accepts = snapshot
            .foreground_operation
            .iter()
            .chain(snapshot.queued_operations.iter())
            .chain(snapshot.operation_history.iter())
            .any(|operation| {
                (!active_only || operation.terminal.is_none())
                    && match &operation.intent.origin {
                        crate::surface::OperationOrigin::JsonlThreadTurn {
                            legacy_turn_id, ..
                        } => legacy_turn_id.0.as_str() == turn_id,
                        crate::surface::OperationOrigin::JsonlStatelessSubmit { .. } => operation
                            .initial_logical_turn_id
                            .as_ref()
                            .is_some_and(|logical_turn_id| logical_turn_id.to_string() == turn_id),
                        _ => false,
                    }
            });
        let _ = surface.detach(
            &attachment.client,
            DetachRequest {
                request_id: SurfaceRequestId::new(),
            },
        );
        accepts
    }

    pub(crate) fn resolve_turn_thread_id(&self, turn_id: &str) -> Option<String> {
        let mut thread_ids = self.control_thread_ids();
        thread_ids.sort();
        thread_ids
            .into_iter()
            .find(|thread_id| self.accepts_turn(thread_id, turn_id))
    }

    pub(crate) fn resolve_known_turn_thread_id(&self, turn_id: &str) -> Option<String> {
        let mut thread_ids = self.control_thread_ids();
        thread_ids.sort();
        thread_ids
            .into_iter()
            .find(|thread_id| self.thread_has_turn(thread_id, turn_id, false))
    }

    pub(crate) fn list_sessions(
        &self,
        cursor: Option<&str>,
        limit: usize,
        filters: ThreadListFilters,
        sort_key: ThreadSortKey,
        sort_direction: SortDirection,
        search_term: Option<&str>,
    ) -> io::Result<StoredThreadSummaryPage> {
        self.surface_host.jsonl_list_sessions(
            cursor,
            limit,
            filters,
            sort_key,
            sort_direction,
            search_term,
        )
    }

    pub(crate) fn search_sessions(
        &self,
        query: &str,
        cursor: Option<&str>,
        limit: usize,
        include_archived: bool,
        sort_key: ThreadSortKey,
        sort_direction: SortDirection,
    ) -> io::Result<StoredThreadSearchPage> {
        self.surface_host.jsonl_search_sessions(
            query,
            cursor,
            limit,
            include_archived,
            sort_key,
            sort_direction,
        )
    }

    pub(crate) fn read_session(
        &self,
        thread_id: &str,
        include_messages: bool,
        include_turns: bool,
    ) -> io::Result<StoredThreadProjection> {
        if (include_messages || include_turns)
            && let Some(binding) = self.threads.get(thread_id)
        {
            return binding
                .thread
                .jsonl_read_live_projection(include_messages, include_turns)
                .map_err(runtime_host_error);
        }
        self.surface_host
            .jsonl_read_session(thread_id, include_messages, include_turns)
    }

    pub(crate) fn list_turns(
        &self,
        thread_id: &str,
        cursor: Option<&str>,
        limit: usize,
        sort_direction: SortDirection,
        items_view: TurnItemsView,
    ) -> io::Result<StoredThreadTurnPage> {
        if let Some(binding) = self.threads.get(thread_id) {
            return binding
                .thread
                .jsonl_list_live_turns(cursor, limit, sort_direction, items_view)
                .map_err(runtime_host_error);
        }
        self.surface_host
            .jsonl_list_turns(thread_id, cursor, limit, sort_direction, items_view)
    }

    pub(crate) fn list_items(
        &self,
        thread_id: &str,
        turn_id: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
        sort_direction: SortDirection,
    ) -> io::Result<StoredThreadItemPage> {
        if let Some(binding) = self.threads.get(thread_id) {
            return binding
                .thread
                .jsonl_list_live_items(turn_id, cursor, limit, sort_direction)
                .map_err(runtime_host_error);
        }
        self.surface_host
            .jsonl_list_items(thread_id, turn_id, cursor, limit, sort_direction)
    }

    pub(crate) fn update_metadata(
        &self,
        thread_id: &str,
        patch: ThreadMetadataPatch,
    ) -> io::Result<()> {
        self.surface_host
            .jsonl_update_session_metadata(thread_id, patch)
    }

    fn control_turn_inner(
        &self,
        thread_id: Option<&str>,
        turn_id: &str,
        action: crate::surface::JsonlTurnControlAction,
        preferred_client: Option<RuntimeSurfaceClientHandle>,
    ) -> io::Result<crate::surface::JsonlTurnControlResult> {
        let candidate_ids = match thread_id {
            Some(thread_id) => vec![thread_id.to_string()],
            None => {
                let mut ids = self.control_thread_ids();
                ids.sort();
                ids
            }
        };
        let legacy_turn_id = LegacyTurnId(DisplayText::new(turn_id));
        for candidate_id in candidate_ids {
            let Some(surface) = self.jsonl_surface(&candidate_id) else {
                continue;
            };
            let mut transient_attachment = None;
            let client = if let Some(client) = preferred_client
                .as_ref()
                .filter(|client| client.thread_id() == surface.thread_id())
            {
                client.clone()
            } else {
                let attachment = match surface.attach_fresh(FreshAttachRequest {
                    request_id: SurfaceRequestId::new(),
                    role: SurfaceAttachmentRole::Jsonl,
                    requested_capabilities: BTreeSet::from([
                        SurfaceCapability::ReadSnapshot,
                        SurfaceCapability::ControlBoundOperation,
                    ]),
                    interaction_capabilities: BTreeSet::new(),
                }) {
                    AttachResult::FreshAttached { attachment } => attachment,
                    _ => {
                        return Err(io::Error::other("JSONL control surface attach failed"));
                    }
                };
                let client = attachment.client.clone();
                transient_attachment = Some(attachment);
                client
            };
            let result = self
                .surface_host
                .control_jsonl_turn(
                    client,
                    SurfaceRequestId::new(),
                    Some(surface.thread_id().clone()),
                    legacy_turn_id.clone(),
                    action.clone(),
                )
                .map_err(|error| io::Error::other(format!("JSONL turn control failed: {error:?}")));
            if let Some(attachment) = transient_attachment {
                let client = attachment.client;
                let keep_attached = matches!(
                    result.as_ref(),
                    Ok(crate::surface::JsonlTurnControlResult::Resolved {
                        mutation: MutationReply::Committed { value, .. }
                    }) if value.echo.status
                        == crate::surface::JsonlResolvedTurnControlStatus::Resumed
                );
                if !keep_attached {
                    let _ = surface.detach(
                        &client,
                        DetachRequest {
                            request_id: SurfaceRequestId::new(),
                        },
                    );
                }
            }
            let result = result?;
            if thread_id.is_some()
                || matches!(
                    result,
                    crate::surface::JsonlTurnControlResult::Resolved { .. }
                )
            {
                return Ok(result);
            }
        }
        Ok(crate::surface::JsonlTurnControlResult::Idle {
            request_id: SurfaceRequestId::new(),
            echo: crate::surface::JsonlIdleTurnControlWireEcho {
                legacy_turn_id,
                action: match action {
                    crate::surface::JsonlTurnControlAction::Interrupt => {
                        crate::surface::JsonlTurnControlWireAction::Interrupt
                    }
                    crate::surface::JsonlTurnControlAction::Resume => {
                        crate::surface::JsonlTurnControlWireAction::Resume
                    }
                    crate::surface::JsonlTurnControlAction::Steer { .. } => {
                        crate::surface::JsonlTurnControlWireAction::Steer
                    }
                },
                status: crate::surface::JsonlIdleTurnControlStatus::Idle,
                legacy_input: None,
            },
        })
    }

    fn control_thread_ids(&self) -> Vec<String> {
        let mut ids = self.threads.keys().cloned().collect::<Vec<_>>();
        if let Ok(ephemeral) = self.ephemeral_threads.lock() {
            ids.extend(ephemeral.keys().cloned());
        }
        ids.sort();
        ids.dedup();
        ids
    }

    fn prepare_turn_inner(
        &self,
        config: &RunConfig,
        thread_id: &str,
        prompt: &str,
        typed: Option<&deepanvil_core::conversation::TypedParts>,
        permissions: PermissionProfileOverride,
        rpc_id: &serde_json::Value,
        interactions: Option<JsonlInteractionTransport>,
    ) -> io::Result<PreparedJsonlTurn> {
        let binding = self.threads.get(thread_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown thread: {thread_id}"),
            )
        })?;
        let surface = binding
            .thread
            .jsonl_surface()
            .ok_or_else(|| io::Error::other("JSONL runtime surface unavailable"))?;
        let attachment = match surface.attach_fresh(FreshAttachRequest {
            request_id: SurfaceRequestId::new(),
            role: SurfaceAttachmentRole::Jsonl,
            requested_capabilities: BTreeSet::from([
                SurfaceCapability::ReadSnapshot,
                SurfaceCapability::SubmitOperation,
                SurfaceCapability::ControlBoundOperation,
                SurfaceCapability::ManageThreadSettings,
                SurfaceCapability::RespondGrantedInteraction,
            ]),
            interaction_capabilities: jsonl_turn_interaction_capabilities(),
        }) {
            AttachResult::FreshAttached { attachment } => attachment,
            _ => return Err(io::Error::other("JSONL runtime surface attach failed")),
        };
        let baseline = &attachment.baseline.snapshot;
        let runtime_workspace_roots =
            permissions
                .runtime_workspace_roots
                .clone()
                .unwrap_or_else(|| {
                    baseline
                        .settings
                        .effective
                        .workspace_roots
                        .iter()
                        .map(|root| root.as_path().to_path_buf())
                        .collect()
                });
        let settings_preparation = settings_preparation(config, permissions, baseline)?;
        let turn_id = TurnId::new();
        let input = SurfaceInputRequest::prompt(prompt, typed, []);
        let rpc_id_digest = Sha256Digest::new(Sha256::digest(rpc_id.to_string().as_bytes()).into());
        let intent = OperationRequestIntent {
            correlation: OperationIngressCorrelation::JsonlThreadTurn {
                rpc_id_digest,
                legacy_turn_id: LegacyTurnId(DisplayText::new(turn_id.to_string())),
            },
            kind: OperationKind::UserTurn,
            input: Some(input),
            replayability: ReplayabilityRequest::CaptureReplayableCapsule,
            settings_preparation,
        };
        let reserved = committed(
            attachment
                .client
                .reserve_operation(SurfaceRequestId::new(), intent),
            "JSONL surface reserve",
        )?;
        let operation_id = reserved.operation_id.clone();
        let admission_lease_id = reserved.lease.lease_id;

        let subscription = surface
            .claim_subscription(&attachment.subscription)
            .ok_or_else(|| io::Error::other("JSONL surface subscription unavailable"))?;

        Ok(PreparedJsonlTurn {
            thread_id: thread_id.to_string(),
            expected_turn_id: Some(turn_id),
            surface,
            client: attachment.client,
            operation_id,
            admission_lease_id,
            subscription,
            interactions,
            runtime_workspace_roots,
            ephemeral_thread: None,
            clean_eof_policy: JsonlCleanEofPolicy::CancelOnConnectionClose,
        })
    }

    /// `typed` is what of `prompt` a person typed, when not all of it.
    pub(crate) fn prepare_stateless_turn_with_interactions(
        &self,
        config: &RunConfig,
        prompt: &str,
        typed: Option<&deepanvil_core::conversation::TypedParts>,
        permissions: PermissionProfileOverride,
        rpc_id: &serde_json::Value,
        interactions: JsonlInteractionTransport,
    ) -> io::Result<PreparedJsonlTurn> {
        let mut config = config.clone();
        config.output_format = OutputFormat::Jsonl;
        config.history_mode = HistoryMode::Disabled;
        config.show_session_picker = false;
        config.desktop_notifications = false;
        apply_permission_override(&mut config, permissions.clone());

        let thread = self
            .surface_host
            .start_thread_with_request(
                RuntimeThreadStartRequest::new(config.clone(), "(stateless submit)")
                    .with_ephemeral_non_catalogued_one_shot(
                        crate::surface::FirstOperationCompletionPolicy::Terminal,
                    ),
            )
            .map_err(runtime_host_error)?;
        let ephemeral_thread =
            EphemeralRuntimeThread::register(thread, Arc::clone(&self.ephemeral_threads))?;
        let runtime_thread = ephemeral_thread
            .thread
            .as_ref()
            .expect("ephemeral runtime thread is retained until transport completion");
        let thread_id = runtime_thread.thread_id().to_string();
        let surface = runtime_thread
            .jsonl_surface()
            .ok_or_else(|| io::Error::other("JSONL ephemeral runtime surface unavailable"))?;
        let attachment = match surface.attach_fresh(FreshAttachRequest {
            request_id: SurfaceRequestId::new(),
            role: SurfaceAttachmentRole::Jsonl,
            requested_capabilities: BTreeSet::from([
                SurfaceCapability::ReadSnapshot,
                SurfaceCapability::SubmitOperation,
                SurfaceCapability::ControlBoundOperation,
                SurfaceCapability::RespondGrantedInteraction,
            ]),
            interaction_capabilities: jsonl_turn_interaction_capabilities(),
        }) {
            AttachResult::FreshAttached { attachment } => attachment,
            _ => {
                return Err(io::Error::other(
                    "JSONL ephemeral runtime surface attach failed",
                ));
            }
        };
        let baseline = &attachment.baseline.snapshot;
        let runtime_workspace_roots =
            permissions
                .runtime_workspace_roots
                .clone()
                .unwrap_or_else(|| {
                    baseline
                        .settings
                        .effective
                        .workspace_roots
                        .iter()
                        .map(|root| root.as_path().to_path_buf())
                        .collect()
                });
        let input = SurfaceInputRequest::prompt(prompt, typed, []);
        let rpc_id_digest = Sha256Digest::new(Sha256::digest(rpc_id.to_string().as_bytes()).into());
        let intent = OperationRequestIntent {
            correlation: OperationIngressCorrelation::JsonlStatelessSubmit { rpc_id_digest },
            kind: OperationKind::UserTurn,
            input: Some(input),
            replayability: ReplayabilityRequest::NonReplayable {
                reason: crate::surface::NonReplayableReason::HistoryDisabled,
            },
            settings_preparation: settings_preparation(
                &config,
                PermissionProfileOverride::default(),
                baseline,
            )?,
        };
        let reserved = committed(
            attachment
                .client
                .reserve_operation(SurfaceRequestId::new(), intent),
            "JSONL stateless surface reserve",
        )?;
        let subscription = surface
            .claim_subscription(&attachment.subscription)
            .ok_or_else(|| io::Error::other("JSONL stateless surface subscription unavailable"))?;

        Ok(PreparedJsonlTurn {
            thread_id,
            expected_turn_id: None,
            surface,
            client: attachment.client,
            operation_id: reserved.operation_id,
            admission_lease_id: reserved.lease.lease_id,
            subscription,
            interactions: Some(interactions),
            runtime_workspace_roots,
            ephemeral_thread: Some(ephemeral_thread),
            clean_eof_policy: JsonlCleanEofPolicy::CompleteEphemeralOneShot,
        })
    }

    fn persist_permission_override(
        &self,
        thread_id: &str,
        config: &RunConfig,
        permissions: PermissionProfileOverride,
    ) -> io::Result<()> {
        let binding = self.threads.get(thread_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown thread: {thread_id}"),
            )
        })?;
        let surface = binding
            .thread
            .jsonl_surface()
            .ok_or_else(|| io::Error::other("JSONL runtime surface unavailable"))?;
        let attachment = match surface.attach_fresh(FreshAttachRequest {
            request_id: SurfaceRequestId::new(),
            role: SurfaceAttachmentRole::Jsonl,
            requested_capabilities: BTreeSet::from([
                SurfaceCapability::ReadSnapshot,
                SurfaceCapability::ManageThreadSettings,
            ]),
            interaction_capabilities: BTreeSet::new(),
        }) {
            AttachResult::FreshAttached { attachment } => attachment,
            _ => return Err(io::Error::other("JSONL settings surface attach failed")),
        };
        let preparation = settings_preparation(config, permissions, &attachment.baseline.snapshot)?;
        if let OperationSettingsPreparation::ApplyThreadOverridesBeforeRequested {
            expected_settings_revision,
            patches,
            ..
        } = preparation
        {
            committed(
                attachment.client.update_settings(
                    SurfaceRequestId::new(),
                    expected_settings_revision,
                    patches,
                ),
                "JSONL settings update",
            )?;
        }
        let _ = surface.detach(
            &attachment.client,
            DetachRequest {
                request_id: SurfaceRequestId::new(),
            },
        );
        Ok(())
    }
}

fn apply_surface_settings_to_run_config(
    config: &mut RunConfig,
    settings: &crate::surface::SurfaceRuntimeSettings,
) -> io::Result<()> {
    config.cwd = Some(settings.cwd.as_path().to_path_buf());
    config.runtime_workspace_roots = Some(
        settings
            .workspace_roots
            .iter()
            .map(|root| root.as_path().to_path_buf())
            .collect(),
    );
    config.approval_mode = match settings.approval_mode {
        crate::surface::SurfaceApprovalMode::Suggest => {
            deepanvil_core::approval_types::ApprovalMode::Suggest
        }
        crate::surface::SurfaceApprovalMode::AutoEdit => {
            deepanvil_core::approval_types::ApprovalMode::AutoEdit
        }
        crate::surface::SurfaceApprovalMode::FullAuto => {
            deepanvil_core::approval_types::ApprovalMode::FullAuto
