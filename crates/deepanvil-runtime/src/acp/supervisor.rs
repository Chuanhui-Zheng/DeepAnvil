use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use agent_client_protocol::schema::v1::{
    AuthenticateRequest, CancelNotification, CreateTerminalRequest, CreateTerminalResponse,
    EnvVariable, InitializeRequest, KillTerminalRequest, KillTerminalResponse, LoadSessionRequest,
    NewSessionRequest, PromptRequest, ReadTextFileRequest, ReadTextFileResponse,
    ReleaseTerminalRequest, ReleaseTerminalResponse, SessionId, TerminalOutputRequest,
    TerminalOutputResponse, WaitForTerminalExitRequest, WaitForTerminalExitResponse,
    WriteTextFileRequest, WriteTextFileResponse,
};
use deepanvil_core::config::RunConfig;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Notify, oneshot};

#[derive(serde::Deserialize)]
struct AcpPromptQueueParams {
    #[serde(rename = "sessionId")]
    session_id: SessionId,
    #[serde(rename = "expectedRevision", default)]
    expected_revision: Option<u64>,
    #[serde(rename = "queueId", default)]
    queue_id: Option<String>,
    #[serde(rename = "orderedIds", default)]
    ordered_ids: Vec<String>,
    #[serde(default)]
    input: String,
}

use super::agent::{
    ACP_NOTIFICATION_CAPACITY, AcpClientBridge, AcpInteractionRequest, AcpInteractionResponseKind,
    AcpInteractionWaitError, AcpInteractionWireResponse, AcpNotificationDelivery, DeepAnvilAcpAgent,
};
use super::rpc_facade::{
    FrameDirection, InboundFrame, LocalHandlerCompletion, LocalHandlerFuture,
    ResponseSessionResolver, RpcFacadeConfig, RpcFacadeError, RpcFacadeHandle, TransportFrame,
    spawn_local_rpc_facade_with_response_session_resolver,
};
use crate::runtime_surface::{
    AcpReadTextFileSettlement, AcpTerminalCleanupSettlement, AcpTerminalCreateSettlement,
    AcpTerminalObservationSettlement, AcpWriteTextFileSettlement, CapabilityRevision, NonEmptyText,
    SurfaceCapabilityCallId, SurfaceCapabilityCallKind, SurfaceTerminalExitStatus,
};
use crate::surface::{RuntimeSurfaceClientHandle, RuntimeSurfaceHostHandle};

const ACP_REVERSE_REQUEST_DEADLINE: Duration = Duration::from_secs(120);

struct PendingInteractionRoute {
    session_id: SessionId,
    key: String,
    response_kind: AcpInteractionResponseKind,
    completed: oneshot::Sender<()>,
}

#[derive(Default)]
struct InteractionRoutes {
    next_request_id: Cell<i64>,
    pending: Arc<Mutex<HashMap<i64, PendingInteractionRoute>>>,
}

struct PendingReadTextFileRoute {
    session_id: SessionId,
    call_id: SurfaceCapabilityCallId,
    capability_revision: CapabilityRevision,
    client: RuntimeSurfaceClientHandle,
    physically_written: bool,
    completed: oneshot::Sender<AcpReadTextFileSettlement>,
}

#[derive(Default)]
struct ReadTextFileRoutes {
    pending: Arc<Mutex<HashMap<i64, PendingReadTextFileRoute>>>,
}

struct WriteTextFileRoutes {
    pending: Arc<Mutex<HashMap<i64, PendingWriteTextFileRoute>>>,
    response_observer: Option<Arc<Notify>>,
    written_observer: Option<Arc<Notify>>,
}

impl Default for WriteTextFileRoutes {
    fn default() -> Self {
        Self {
            pending: Arc::new(Mutex::new(HashMap::new())),
            response_observer: None,
            written_observer: None,
        }
    }
}

struct PendingWriteTextFileRoute {
    session_id: SessionId,
    call_id: SurfaceCapabilityCallId,
    capability_revision: CapabilityRevision,
    client: RuntimeSurfaceClientHandle,
    delivery_possible: bool,
    completed: oneshot::Sender<AcpWriteTextFileSettlement>,
}

#[derive(Default)]
struct TerminalCreateRoutes {
    pending: Arc<Mutex<HashMap<i64, PendingTerminalCreateRoute>>>,
}

struct PendingTerminalCreateRoute {
    session_id: SessionId,
    call_id: SurfaceCapabilityCallId,
    capability_revision: CapabilityRevision,
    client: RuntimeSurfaceClientHandle,
    delivery_possible: bool,
    completed: oneshot::Sender<AcpTerminalCreateSettlement>,
}

#[derive(Default)]
struct TerminalObservationRoutes {
    pending: Arc<Mutex<HashMap<i64, PendingTerminalObservationRoute>>>,
}

struct PendingTerminalObservationRoute {
    session_id: SessionId,
    call_id: SurfaceCapabilityCallId,
    capability_revision: CapabilityRevision,
    client: RuntimeSurfaceClientHandle,
    kind: SurfaceCapabilityCallKind,
    physically_written: bool,
    completed: oneshot::Sender<AcpTerminalObservationSettlement>,
}

struct TerminalCleanupRoutes {
    pending: Arc<Mutex<HashMap<i64, PendingTerminalCleanupRoute>>>,
    response_observer: Option<Arc<Notify>>,
}

impl Default for TerminalCleanupRoutes {
    fn default() -> Self {
        Self {
            pending: Arc::new(Mutex::new(HashMap::new())),
            response_observer: None,
        }
    }
}

struct PendingTerminalCleanupRoute {
    session_id: SessionId,
    call_id: SurfaceCapabilityCallId,
    capability_revision: CapabilityRevision,
    kind: SurfaceCapabilityCallKind,
    client: RuntimeSurfaceClientHandle,
    completed: oneshot::Sender<AcpTerminalCleanupSettlement>,
}

struct CapabilityRequestIds {
    next_request_id: Cell<i64>,
}

impl Default for CapabilityRequestIds {
    fn default() -> Self {
        Self {
            next_request_id: Cell::new(-1),
        }
    }
}

impl CapabilityRequestIds {
    fn reserve(&self) -> Option<i64> {
        let request_id = self.next_request_id.get();
        self.next_request_id.set(request_id.checked_sub(1)?);
        Some(request_id)
    }
}

pub(crate) async fn run_connection<R, W>(
    surface_host: RuntimeSurfaceHostHandle,
    config: RunConfig,
    reader: R,
    writer: W,
) -> Result<(), RpcFacadeError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    run_connection_inner(surface_host, config, reader, writer, None, None).await
}

#[cfg(any(unix, test))]
pub(super) async fn run_shared_connection<R, W>(
    surface_host: RuntimeSurfaceHostHandle,
    config: RunConfig,
    reader: R,
    writer: W,
    shared: super::shared::SharedSessions,
) -> Result<(), RpcFacadeError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    run_connection_impl(
        surface_host,
        config,
        reader,
        writer,
        None,
        None,
        Some(shared),
    )
    .await
}

async fn run_connection_inner<R, W>(
    surface_host: RuntimeSurfaceHostHandle,
    config: RunConfig,
    reader: R,
    writer: W,
    write_response_observer: Option<Arc<Notify>>,
    write_written_observer: Option<Arc<Notify>>,
) -> Result<(), RpcFacadeError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    run_connection_impl(
        surface_host,
        config,
        reader,
        writer,
        write_response_observer,
        write_written_observer,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_connection_impl<R, W>(
    surface_host: RuntimeSurfaceHostHandle,
    config: RunConfig,
    reader: R,
    writer: W,
    write_response_observer: Option<Arc<Notify>>,
    write_written_observer: Option<Arc<Notify>>,
    shared: Option<super::shared::SharedSessions>,
) -> Result<(), RpcFacadeError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (notification_tx, notification_rx) = tokio::sync::mpsc::channel(ACP_NOTIFICATION_CAPACITY);
    let (
        client_bridge,
        interaction_rx,
        read_text_file_rx,
        write_text_file_rx,
        terminal_create_rx,
        terminal_observation_rx,
        terminal_cleanup_rx,
    ) = AcpClientBridge::new_with_capability_lanes();
    let mut agent = DeepAnvilAcpAgent::new_supervised(surface_host, config, notification_tx)
        .with_client_bridge(Arc::clone(&client_bridge));
    if let Some(shared) = shared {
        agent = agent.with_shared_sessions(shared);
    }
    let agent = Rc::new(agent);
    let facade_slot = Rc::new(RefCell::new(None::<RpcFacadeHandle>));
    let interaction_routes = Rc::new(InteractionRoutes::default());
    let read_text_file_routes = Rc::new(ReadTextFileRoutes::default());
    let write_text_file_routes = Rc::new(WriteTextFileRoutes {
        response_observer: write_response_observer.clone(),
        written_observer: write_written_observer,
        ..WriteTextFileRoutes::default()
    });
    let terminal_create_routes = Rc::new(TerminalCreateRoutes::default());
    let terminal_observation_routes = Rc::new(TerminalObservationRoutes::default());
    let terminal_cleanup_routes = Rc::new(TerminalCleanupRoutes {
        response_observer: write_response_observer,
        ..TerminalCleanupRoutes::default()
    });
    let capability_request_ids = Rc::new(CapabilityRequestIds::default());
    let handler = {
        let agent = Rc::clone(&agent);
        let facade_slot = Rc::clone(&facade_slot);
        let client_bridge = Arc::clone(&client_bridge);
        let interaction_routes = Rc::clone(&interaction_routes);
        let read_text_file_routes = Rc::clone(&read_text_file_routes);
        let write_text_file_routes = Rc::clone(&write_text_file_routes);
        let terminal_create_routes = Rc::clone(&terminal_create_routes);
        let terminal_observation_routes = Rc::clone(&terminal_observation_routes);
        let terminal_cleanup_routes = Rc::clone(&terminal_cleanup_routes);
        Rc::new(move |frame: InboundFrame| {
            handle_inbound(
                Rc::clone(&agent),
                Rc::clone(&facade_slot),
                Arc::clone(&client_bridge),
                Rc::clone(&interaction_routes),
                Rc::clone(&read_text_file_routes),
                Rc::clone(&write_text_file_routes),
                Rc::clone(&terminal_create_routes),
                Rc::clone(&terminal_observation_routes),
                Rc::clone(&terminal_cleanup_routes),
                frame,
            )
        })
    };
    let response_routes = Arc::clone(&interaction_routes.pending);
    let read_response_routes = Arc::clone(&read_text_file_routes.pending);
    let write_response_routes = Arc::clone(&write_text_file_routes.pending);
    let terminal_create_response_routes = Arc::clone(&terminal_create_routes.pending);
    let terminal_observation_response_routes = Arc::clone(&terminal_observation_routes.pending);
    let terminal_cleanup_response_routes = Arc::clone(&terminal_cleanup_routes.pending);
    let response_session_resolver: ResponseSessionResolver = Arc::new(move |request_id| {
        response_routes
            .lock()
            .expect("ACP interaction route mutex is not poisoned")
            .get(&request_id)
            .map(|route| route.session_id.to_string())
            .or_else(|| {
                read_response_routes
                    .lock()
                    .expect("ACP read route mutex is not poisoned")
                    .get(&request_id)
                    .map(|route| route.session_id.to_string())
            })
            .or_else(|| {
                write_response_routes
                    .lock()
                    .expect("ACP write route mutex is not poisoned")
                    .get(&request_id)
                    .map(|route| route.session_id.to_string())
            })
            .or_else(|| {
                terminal_create_response_routes
                    .lock()
                    .expect("ACP terminal create route mutex is not poisoned")
                    .get(&request_id)
                    .map(|route| route.session_id.to_string())
            })
            .or_else(|| {
                terminal_observation_response_routes
                    .lock()
                    .expect("ACP terminal observation route mutex is not poisoned")
                    .get(&request_id)
                    .map(|route| route.session_id.to_string())
            })
            .or_else(|| {
                terminal_cleanup_response_routes
                    .lock()
                    .expect("ACP terminal cleanup route mutex is not poisoned")
                    .get(&request_id)
                    .map(|route| route.session_id.to_string())
            })
    });
    let (facade, supervisor) = spawn_local_rpc_facade_with_response_session_resolver(
        reader,
        writer,
        handler,
        response_session_resolver,
        RpcFacadeConfig::default(),
    );
    *facade_slot.borrow_mut() = Some(facade.clone());

    let notification_task =
        tokio::task::spawn_local(dispatch_notifications(facade.clone(), notification_rx));
    let interaction_task = tokio::task::spawn_local(dispatch_interactions(
        facade.clone(),
        Arc::clone(&client_bridge),
        Rc::clone(&interaction_routes),
        interaction_rx,
    ));
    let mut read_text_file_task = tokio::task::spawn_local(dispatch_read_text_files(
        facade.clone(),
        Arc::clone(&client_bridge),
        Rc::clone(&read_text_file_routes),
        Rc::clone(&capability_request_ids),
        read_text_file_rx,
    ));
    let mut write_text_file_task = tokio::task::spawn_local(dispatch_write_text_files(
        facade.clone(),
        Arc::clone(&client_bridge),
        Rc::clone(&write_text_file_routes),
        Rc::clone(&capability_request_ids),
        write_text_file_rx,
    ));
    let mut terminal_create_task = tokio::task::spawn_local(dispatch_terminal_creates(
        facade.clone(),
        Arc::clone(&client_bridge),
        Rc::clone(&terminal_create_routes),
        Rc::clone(&capability_request_ids),
        terminal_create_rx,
    ));
    let mut terminal_observation_task = tokio::task::spawn_local(dispatch_terminal_observations(
        facade.clone(),
        Arc::clone(&client_bridge),
        Rc::clone(&terminal_observation_routes),
        Rc::clone(&capability_request_ids),
        terminal_observation_rx,
    ));
    let mut terminal_cleanup_task = tokio::task::spawn_local(dispatch_terminal_cleanups(
        facade,
        Arc::clone(&client_bridge),
        Rc::clone(&terminal_cleanup_routes),
        capability_request_ids,
        terminal_cleanup_rx,
    ));

    let result = supervisor.wait().await.map(|_| ());
    client_bridge.cancel_all();
    retire_all_interaction_routes(&interaction_routes);
    retire_all_read_text_file_routes(&read_text_file_routes);
    retire_all_write_text_file_routes(&write_text_file_routes);
    retire_all_terminal_create_routes(&terminal_create_routes);
    retire_all_terminal_observation_routes(&terminal_observation_routes);
    retire_all_terminal_cleanup_routes(&terminal_cleanup_routes);
    notification_task.abort();
    interaction_task.abort();
    let _ = notification_task.await;
    let _ = interaction_task.await;
    if tokio::time::timeout(Duration::from_secs(5), &mut read_text_file_task)
        .await
        .is_err()
    {
        read_text_file_task.abort();
        let _ = read_text_file_task.await;
    }
    if tokio::time::timeout(Duration::from_secs(5), &mut write_text_file_task)
        .await
        .is_err()
    {
        write_text_file_task.abort();
        let _ = write_text_file_task.await;
    }
    if tokio::time::timeout(Duration::from_secs(5), &mut terminal_create_task)
        .await
        .is_err()
    {
        terminal_create_task.abort();
        let _ = terminal_create_task.await;
    }
    if tokio::time::timeout(Duration::from_secs(5), &mut terminal_observation_task)
        .await
        .is_err()
    {
        terminal_observation_task.abort();
        let _ = terminal_observation_task.await;
    }
    if tokio::time::timeout(Duration::from_secs(5), &mut terminal_cleanup_task)
        .await
        .is_err()
    {
        terminal_cleanup_task.abort();
        let _ = terminal_cleanup_task.await;
    }
    result
}

fn handle_inbound(
    agent: Rc<DeepAnvilAcpAgent>,
    facade_slot: Rc<RefCell<Option<RpcFacadeHandle>>>,
    client_bridge: Arc<AcpClientBridge>,
    interaction_routes: Rc<InteractionRoutes>,
    read_text_file_routes: Rc<ReadTextFileRoutes>,
    write_text_file_routes: Rc<WriteTextFileRoutes>,
    terminal_create_routes: Rc<TerminalCreateRoutes>,
    terminal_observation_routes: Rc<TerminalObservationRoutes>,
    terminal_cleanup_routes: Rc<TerminalCleanupRoutes>,
    frame: InboundFrame,
) -> LocalHandlerFuture {
    Box::pin(async move {
        let value = frame.json_value()?;
        if frame.method().is_none() {
            if !handle_read_text_file_response(&read_text_file_routes, &value)
                && !handle_write_text_file_response(&write_text_file_routes, &value)
                && !handle_terminal_create_response(&terminal_create_routes, &value)
                && !handle_terminal_observation_response(&terminal_observation_routes, &value)
                && !handle_terminal_cleanup_response(&terminal_cleanup_routes, &value)
            {
                handle_interaction_response(&client_bridge, &interaction_routes, &value);
            }
            return Ok(empty_completion());
        }
        let method = frame.method().expect("checked method").to_string();
        let request_id = value.get("id").cloned();
        let params = value.get("params").cloned().unwrap_or(Value::Null);
        let facade = facade_slot
            .borrow()
            .as_ref()
            .cloned()
            .ok_or(RpcFacadeError::Sealed)?;

        match method.as_str() {
            "initialize" => {
                let result = decode_request::<InitializeRequest>(params);
                let result = match result {
                    Ok(args) => agent.initialize(args).await,
                    Err(error) => Err(error),
                };
                Ok(response_completion(facade, request_id, result))
            }
            "authenticate" => {
                let result = decode_request::<AuthenticateRequest>(params);
                let result = match result {
                    Ok(args) => agent.authenticate(args).await,
                    Err(error) => Err(error),
                };
                Ok(response_completion(facade, request_id, result))
            }
            "session/new" => {
                let result = decode_request::<NewSessionRequest>(params);
                let result = match result {
                    Ok(args) => agent.new_session_with_models(args).await,
                    Err(error) => Err(error),
                };
                Ok(response_completion(facade, request_id, result))
            }
            "session/load" => {
                let result = decode_request::<LoadSessionRequest>(params);
                let result = match result {
                    Ok(args) => agent.load_session_with_models(args).await,
                    Err(error) => Err(error),
                };
                Ok(response_completion(facade, request_id, result))
            }
            "session/list" => {
                let result = match decode_list_sessions(params) {
                    Ok((args, additional_directories)) => {
                        agent.list_sessions(args, additional_directories).await
                    }
                    Err(error) => {
                        Err(agent_client_protocol::Error::invalid_params().data(error.to_string()))
                    }
                };
                Ok(response_completion(facade, request_id, result))
            }
            "session/set_model" => {
                let result = match decode::<super::legacy_model::SetSessionModelRequest>(params) {
                    Ok(args) => agent.set_session_model(args).await,
                    Err(error) => {
                        Err(agent_client_protocol::Error::invalid_params().data(error.to_string()))
                    }
                };
                Ok(response_completion(facade, request_id, result))
            }
            "session/set_mode" => {
                let result = match decode::<agent_client_protocol::schema::v1::SetSessionModeRequest>(
                    params,
                ) {
                    Ok(args) => agent.set_session_mode(args).await,
                    Err(error) => {
                        Err(agent_client_protocol::Error::invalid_params().data(error.to_string()))
                    }
                };
                Ok(response_completion(facade, request_id, result))
            }
            "session/set_config_option" => {
                let result = match decode::<
                    agent_client_protocol::schema::v1::SetSessionConfigOptionRequest,
                >(params)
                {
                    Ok(args) => agent.set_session_config_option(args).await,
                    Err(error) => {
                        Err(agent_client_protocol::Error::invalid_params().data(error.to_string()))
                    }
                };
                Ok(response_completion(facade, request_id, result))
            }
            "session/prompt" => {
                let result = match decode::<PromptRequest>(params) {
                    Ok(args) => {
                        let inbound_sequence = frame.session_sequence().ok_or_else(|| {
                            agent_client_protocol::Error::invalid_params()
                                .data("ACP prompt is missing a session sequence")
                        });
                        match inbound_sequence {
                            Ok(inbound_sequence) => {
                                agent.admit_prompt(args, Some(inbound_sequence)).await
                            }
                            Err(error) => Err(error),
                        }
                    }
                    Err(error) => Err(agent_client_protocol::Error::invalid_params()
                        .data(format!("invalid ACP prompt: {error}"))),
                };
                match result {
                    Ok(admitted) if agent.is_shared() => {
                        // The daemon, not the transport's handler future, owns
                        // completion. Dropping this wait must not drop the turn.
                        let turn = tokio::task::spawn_local(async move {
                            agent.complete_prompt(admitted).await
                        });
                        Ok(Box::pin(async move {
                            let result = turn.await.unwrap_or_else(|error| {
                                Err(agent_client_protocol::Error::into_internal_error(error))
                            });
                            let _ = send_response(&facade, request_id, result).await;
                        }) as LocalHandlerCompletion)
                    }
                    Ok(admitted) => Ok(Box::pin(async move {
                        let result = agent.complete_prompt(admitted).await;
                        let _ = send_response(&facade, request_id, result).await;
                    }) as LocalHandlerCompletion),
                    Err(error) => Ok(response_completion::<Value>(facade, request_id, Err(error))),
                }
            }
            "session/cancel" => {
                let args: CancelNotification =
                    decode(params).map_err(|error| RpcFacadeError::Protocol {
                        message: format!("invalid ACP cancel: {error}"),
                    })?;
                let session_id = args.session_id.clone();
                agent
                    .cancel(args)
                    .await
                    .map_err(|error| RpcFacadeError::Protocol {
                        message: format!("ACP cancel failed: {error:?}"),
                    })?;
                retire_session_interaction_routes(&client_bridge, &interaction_routes, &session_id);
                retire_session_read_text_file_routes(&read_text_file_routes, &session_id);
                retire_session_write_text_file_routes(&write_text_file_routes, &session_id);
                retire_session_terminal_create_routes(&terminal_create_routes, &session_id);
                retire_session_terminal_observation_routes(
                    &terminal_observation_routes,
                    &session_id,
                );
                retire_session_terminal_cleanup_routes(&terminal_cleanup_routes, &session_id);
                Ok(empty_completion())
            }
            method @ ("deepanvil.dev/session/queue/list"
            | "deepanvil.dev/session/queue/add"
            | "deepanvil.dev/session/queue/update"
            | "deepanvil.dev/session/queue/delete"
            | "deepanvil.dev/session/queue/reorder"
            | "deepanvil.dev/session/queue/pause"
            | "deepanvil.dev/session/queue/start") => {
                let result = decode_request::<AcpPromptQueueParams>(params).and_then(|params| {
                    let parse_id = |value: Option<String>| {
                        crate::prompt_queue::QueuedSubmissionId::parse(value.unwrap_or_default())
                            .map_err(|message| {
                                agent_client_protocol::Error::invalid_params().data(message)
                            })
                    };
                    let action = match method {
                        "deepanvil.dev/session/queue/list" => {
                            crate::prompt_queue::PromptQueueAction::List
                        }
                        "deepanvil.dev/session/queue/add" => {
                            crate::prompt_queue::PromptQueueAction::Add {
                                input: params.input.into(),
                            }
                        }
                        "deepanvil.dev/session/queue/update" => {
                            crate::prompt_queue::PromptQueueAction::Update {
                                expected_revision: required_queue_revision(
                                    params.expected_revision,
                                )?,
                                id: parse_id(params.queue_id)?,
                                input: params.input.into(),
                            }
                        }
                        "deepanvil.dev/session/queue/delete" => {
                            crate::prompt_queue::PromptQueueAction::Delete {
                                expected_revision: required_queue_revision(
                                    params.expected_revision,
                                )?,
                                id: parse_id(params.queue_id)?,
                            }
                        }
                        "deepanvil.dev/session/queue/reorder" => {
                            crate::prompt_queue::PromptQueueAction::Reorder {
                                expected_revision: required_queue_revision(
                                    params.expected_revision,
                                )?,
                                ordered_ids: params
                                    .ordered_ids
                                    .into_iter()
                                    .map(crate::prompt_queue::QueuedSubmissionId::parse)
                                    .collect::<Result<Vec<_>, _>>()
                                    .map_err(|message| {
                                        agent_client_protocol::Error::invalid_params().data(message)
                                    })?,
                            }
                        }
                        "deepanvil.dev/session/queue/pause" => {
                            crate::prompt_queue::PromptQueueAction::Pause {
                                expected_revision: required_queue_revision(
                                    params.expected_revision,
                                )?,
                            }
                        }
                        "deepanvil.dev/session/queue/start" => {
                            crate::prompt_queue::PromptQueueAction::Start {
                                expected_revision: required_queue_revision(
                                    params.expected_revision,
                                )?,
                            }
                        }
                        _ => unreachable!(),
                    };
                    agent
                        .prompt_queue(&params.session_id, action)
                        .and_then(|snapshot| {
                            serde_json::to_value(snapshot)
                                .map_err(agent_client_protocol::Error::into_internal_error)
                        })
                });
                Ok(response_completion(facade, request_id, result))
            }
            _ => {
                let error = agent_client_protocol::Error::method_not_found()
                    .data(format!("unsupported ACP method '{method}'"));
                Ok(response_completion::<Value>(facade, request_id, Err(error)))
            }
        }
    })
}

/// Decode a request's `params`, reporting a client mistake as `-32602 Invalid params`
/// (with the field-level cause) instead of `-32603 Internal error`. Four methods used the
/// internal-error mapping, so a malformed request looked like an agent fault.
fn decode_request<T: DeserializeOwned>(params: Value) -> Result<T, agent_client_protocol::Error> {
    decode::<T>(params)
        .map_err(|error| agent_client_protocol::Error::invalid_params().data(error.to_string()))
}

#[cfg(test)]
mod decode_request_tests {
    use super::*;
    use agent_client_protocol::schema::v1::InitializeRequest;

    #[test]
    fn malformed_params_report_invalid_params_not_internal_error() {
        for params in [serde_json::json!("not-an-object"), serde_json::json!([])] {
            let error = decode_request::<InitializeRequest>(params)
                .expect_err("malformed params must be refused");
            assert_eq!(error.code, agent_client_protocol::ErrorCode::InvalidParams);
            assert!(error.data.is_some(), "field-level cause should be attached");
        }
    }
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T, serde_json::Error> {
    serde_json::from_value(value)
}

/// Schema 1.x dropped the unstable `additionalDirectories` filter from
/// `session/list`. DeepAnvil still refuses a non-empty one rather than list every
/// directory's sessions.
fn decode_list_sessions(
    params: Value,
) -> Result<
    (
        agent_client_protocol::schema::v1::ListSessionsRequest,
        Vec<std::path::PathBuf>,
    ),
    serde_json::Error,
> {
    #[derive(serde::Deserialize)]
    struct Filter {
        #[serde(default, rename = "additionalDirectories")]
        additional_directories: Vec<std::path::PathBuf>,
    }
    let request = decode(params.clone())?;
    let filter = decode::<Filter>(params)?;
    Ok((request, filter.additional_directories))
}

fn required_queue_revision(
    value: Option<u64>,
) -> Result<crate::prompt_queue::QueueRevision, agent_client_protocol::Error> {
    value
        .map(crate::prompt_queue::QueueRevision::from_u64)
        .ok_or_else(|| {
            agent_client_protocol::Error::invalid_params()
                .data("queue mutation params.expectedRevision is required")
        })
}

fn empty_completion() -> LocalHandlerCompletion {
    Box::pin(async {})
}

fn response_completion<T>(
    facade: RpcFacadeHandle,
    request_id: Option<Value>,
    result: Result<T, agent_client_protocol::Error>,
) -> LocalHandlerCompletion
where
    T: Serialize + 'static,
{
    Box::pin(async move {
        let _ = send_response(&facade, request_id, result).await;
    })
}

async fn send_response<T>(
    facade: &RpcFacadeHandle,
    request_id: Option<Value>,
    result: Result<T, agent_client_protocol::Error>,
) -> Result<(), RpcFacadeError>
where
    T: Serialize,
{
    let Some(request_id) = request_id else {
        return Ok(());
    };
    let value = match result {
        Ok(result) => json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": result,
        }),
        Err(error) => json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "error": error,
        }),
    };
    enqueue_json(facade, value).await
}

async fn dispatch_notifications(
    facade: RpcFacadeHandle,
    mut notifications: tokio::sync::mpsc::Receiver<AcpNotificationDelivery>,
) {
    while let Some(delivery) = notifications.recv().await {
        let value = json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": delivery.notification,
        });
        let result = enqueue_json(&facade, value)
            .await
            .map_err(|error| error.to_string());
        let failed = result.is_err();
        let _ = delivery.acknowledgement.send(result);
        if failed {
            break;
        }
    }
}

/// Frozen intent: expose broker-selected ACP interactions as one reverse
/// JSON-RPC request whose method and params exactly match the standard ACP or
/// extension wire contract, and retire every response route on completion,
/// transport failure, timeout, or cancellation.
async fn dispatch_interactions(
    facade: RpcFacadeHandle,
    client_bridge: Arc<AcpClientBridge>,
    routes: Rc<InteractionRoutes>,
    mut requests: tokio::sync::mpsc::Receiver<AcpInteractionRequest>,
) {
    while let Some(request) = requests.recv().await {
        if !client_bridge.is_pending(&request.key) {
            continue;
        }
        let session_id = request.request.session_id().clone();
        let wire_method = request.request.wire_method();
        let response_kind = request.request.response_kind();
        let params = match request.request.params_value() {
            Ok(params) => params,
            Err(error) => {
                client_bridge.complete_interaction(
                    &request.key,
                    Err(AcpInteractionWaitError::Client(format!(
                        "ACP interaction request could not be encoded: {error}"
                    ))),
                );
                continue;
            }
        };
        let request_id = routes.next_request_id.get();
        let Some(next_request_id) = request_id.checked_add(1) else {
            client_bridge.complete_interaction(
                &request.key,
                Err(AcpInteractionWaitError::Client(
                    "ACP reverse request id exhausted".to_string(),
                )),
            );
            break;
        };
        routes.next_request_id.set(next_request_id);
        let (completed, completion) = oneshot::channel();
        routes
            .pending
            .lock()
            .expect("ACP interaction route mutex is not poisoned")
            .insert(
                request_id,
                PendingInteractionRoute {
                    session_id,
                    key: request.key.clone(),
                    response_kind,
                    completed,
                },
            );
        let value = json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": wire_method,
            "params": params,
        });
        if let Err(error) = enqueue_json(&facade, value).await {
