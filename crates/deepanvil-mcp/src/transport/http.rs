//! The HTTP transports: streamable HTTP, whose responses come as JSON or as
//! an event stream, and the SSE transport, which tries streamable HTTP first
//! and falls back to the legacy SSE transport.

use std::io::Read;
use std::sync::mpsc;
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::header::{ACCEPT, HeaderMap, HeaderName, HeaderValue};
use serde_json::{Value, json};

use deepanvil_core::capability::CapabilityReceipt;
use deepanvil_core::mcp_types::McpServerConfig;

use crate::auth::{AuthAttempt, RemoteAuth, is_auth_required};
use crate::legacy_sse::LegacySseTransport;
use crate::sse::{SseDecoder, SseEvent};

use super::*;

pub(crate) const MAX_SSE_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// A streamable HTTP POST accepts both ways a server may answer it.
pub(crate) const HTTP_ACCEPT: &str = "application/json, text/event-stream";

static NEXT_SESSION_GENERATION: AtomicU64 = AtomicU64::new(1);

const MCP_SESSION_ID_HEADER: &str = "mcp-session-id";

const MCP_PROTOCOL_VERSION_HEADER: &str = "mcp-protocol-version";

/// How long the DELETE that ends a dropped transport's session may take.
const HTTP_SESSION_END_TIMEOUT: Duration = Duration::from_secs(2);

struct SseElicitationEnvelope {
    request: Value,
    response: tokio::sync::oneshot::Sender<Value>,
}

struct SseRequestContext {
    endpoint: String,
    /// Every header the request carries: configured, protocol, and session.
    headers: HeaderMap,
    id: u64,
    method: String,
    timeout: Duration,
}

struct SseAsyncRequest {
    client: reqwest::Client,
    context: SseRequestContext,
    params: Value,
    cancel: Arc<AtomicBool>,
    elicitation_sender: mpsc::Sender<SseElicitationEnvelope>,
}

/// Talks to a remote MCP server over streamable HTTP: each message is a POST
/// to one endpoint, and the server answers with JSON or an SSE stream.
pub(super) struct StreamableHttpTransport {
    server_name: String,
    endpoint: String,
    /// The configured headers, checked once when the transport is created.
    headers: HeaderMap,
    auth: Arc<RemoteAuth>,
    session: Mutex<HttpSession>,
    session_generation: AtomicU64,
    next_id: Mutex<u64>,
    client: reqwest::blocking::Client,
    startup_timeout: Duration,
    tool_timeout: Duration,
}

/// What `initialize` agreed with the server.
#[derive(Clone, Default)]
struct HttpSession {
    /// The `Mcp-Session-Id` the server assigned, when it uses sessions.
    id: Option<HeaderValue>,
    /// The protocol version the server answered with.
    protocol_version: Option<&'static str>,
}

/// Why a streamable HTTP request failed.
#[derive(Debug)]
enum HttpRequestError {
    /// The server answered with an error status, which `message` names, as
    /// in "failed with 405 Method Not Allowed".
    Status {
        status: StatusCode,
        /// Whether the request carried an `Mcp-Session-Id`.
        in_session: bool,
        message: String,
    },
    /// Any other failure, already worded for the user.
    Failed(String),
}

impl HttpRequestError {
    fn status(context: &SseRequestContext, status: StatusCode) -> Self {
        Self::Status {
            status,
            in_session: context.headers.contains_key(MCP_SESSION_ID_HEADER),
            message: format!("MCP SSE request '{}' failed with {status}", context.method),
        }
    }

    /// Whether the server turned the request's credentials away.
    fn unauthorized(&self) -> bool {
        matches!(self, Self::Status { status, .. } if *status == StatusCode::UNAUTHORIZED)
    }

    /// Whether the server has ended the session the request carried: it
    /// answers 404 to a session ID it no longer knows.
    fn ended_session(&self) -> bool {
        matches!(
            self,
            Self::Status { status, in_session: true, .. } if *status == StatusCode::NOT_FOUND
        )
    }

    fn into_message(self) -> String {
        match self {
            Self::Status { message, .. } | Self::Failed(message) => message,
        }
    }
}

impl From<String> for HttpRequestError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

/// The url a remote server is reached at.
pub(crate) fn remote_url(config: &McpServerConfig) -> Result<String, String> {
    config
        .url
        .clone()
        .ok_or_else(|| format!("MCP SSE server '{}' is missing url", config.name))
}

/// The headers a remote server is configured with, checked. A configured
/// session or protocol version header is left out: those are the
/// transport's to send, and a new session must start without either.
pub(crate) fn configured_headers(config: &McpServerConfig) -> Result<HeaderMap, String> {
    let mut headers = HeaderMap::new();
    for (name, value) in &config.headers {
        let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
            format!(
                "MCP server '{}' has an invalid header name '{name}'",
                config.name
            )
        })?;
        let header_value = HeaderValue::from_str(value).map_err(|_| {
            format!(
                "MCP server '{}' has an invalid value for header '{name}'",
                config.name
            )
        })?;
        headers.append(header_name, header_value);
    }
    headers.remove(MCP_SESSION_ID_HEADER);
    headers.remove(MCP_PROTOCOL_VERSION_HEADER);
    Ok(headers)
}

impl StreamableHttpTransport {
    pub(super) fn new(config: &McpServerConfig, auth: Arc<RemoteAuth>) -> Result<Self, String> {
        Ok(Self {
            server_name: config.name.clone(),
            endpoint: remote_url(config)?,
            headers: configured_headers(config)?,
            auth,
            session: Mutex::new(HttpSession::default()),
            session_generation: AtomicU64::new(0),
            next_id: Mutex::new(1),
            client: crate::http::blocking_client().map_err(|error| {
                format!(
                    "MCP server '{}' could not start an HTTP client: {error}",
                    config.name
                )
            })?,
            startup_timeout: timeout_from_ms(config.startup_timeout_ms),
            tool_timeout: timeout_from_ms(config.tool_timeout_ms),
        })
    }
}

impl McpTransport for StreamableHttpTransport {
    fn session_generation(&self) -> u64 {
        self.session_generation.load(Ordering::Relaxed)
    }

    fn initialize(&self) -> Result<Value, String> {
        self.start_session().map_err(HttpRequestError::into_message)
    }

    fn list_tools(&self, cursor: Option<&str>) -> Result<Value, String> {
        self.request_with_timeout("tools/list", list_params(cursor), self.startup_timeout)
    }

    fn call_tool(&self, name: &str, arguments: Value) -> Result<Value, String> {
        self.request_with_timeout_or_cancel(
            "tools/call",
            json!({
                "name": name,
                "arguments": arguments
            }),
            self.tool_timeout,
            None,
            &|| false,
        )
    }

    fn call_tool_with_elicitation_handler(
        &self,
        name: &str,
        arguments: Value,
        handler: Option<&dyn McpElicitationHandler>,
    ) -> Result<Value, String> {
        self.request_with_timeout_or_cancel(
            "tools/call",
            json!({
                "name": name,
                "arguments": arguments
            }),
            self.tool_timeout,
            handler,
            &|| false,
        )
    }

    fn call_tool_with_elicitation_handler_or_cancel(
        &self,
        name: &str,
        arguments: Value,
        handler: Option<&dyn McpElicitationHandler>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        self.request_with_timeout_or_cancel(
            "tools/call",
            json!({
                "name": name,
                "arguments": arguments
            }),
            self.tool_timeout,
            handler,
            should_cancel,
        )
    }

    fn list_resources(&self, cursor: Option<&str>) -> Result<Value, String> {
        self.request_with_timeout("resources/list", list_params(cursor), self.startup_timeout)
    }

    fn list_resources_or_cancel(
        &self,
        cursor: Option<&str>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        self.request_with_timeout_or_cancel(
            "resources/list",
            list_params(cursor),
            self.startup_timeout,
            None,
            should_cancel,
        )
    }

    fn list_resource_templates(&self, cursor: Option<&str>) -> Result<Value, String> {
        self.request_with_timeout(
            "resources/templates/list",
            list_params(cursor),
            self.startup_timeout,
        )
    }

    fn list_resource_templates_or_cancel(
        &self,
        cursor: Option<&str>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        self.request_with_timeout_or_cancel(
            "resources/templates/list",
            list_params(cursor),
            self.startup_timeout,
            None,
            should_cancel,
        )
    }

    fn read_resource(&self, uri: &str) -> Result<Value, String> {
        self.request_with_timeout(
            "resources/read",
            json!({
                "uri": uri
            }),
            self.tool_timeout,
        )
    }

    fn read_resource_or_cancel(
        &self,
        uri: &str,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        self.request_with_timeout_or_cancel(
            "resources/read",
            json!({
                "uri": uri
            }),
            self.tool_timeout,
            None,
            should_cancel,
        )
    }

    fn list_prompts(&self, cursor: Option<&str>) -> Result<Value, String> {
        self.request_with_timeout("prompts/list", list_params(cursor), self.startup_timeout)
    }

    fn get_prompt(&self, name: &str, arguments: Value) -> Result<Value, String> {
        self.request_with_timeout(
            "prompts/get",
            json!({
                "name": name,
                "arguments": arguments
            }),
            self.tool_timeout,
        )
    }
}

impl StreamableHttpTransport {
    /// Starts a session: sends `initialize` without session headers, keeps the
    /// session ID and protocol version the server answers with, and sends
    /// `notifications/initialized` in the new session.
    ///
    /// An earlier session stays in place until the server answers. So after a
    /// failed attempt, the next request carries the ended session again, gets
    /// 404, and tries once more to start a new one.
    fn start_session(&self) -> Result<Value, HttpRequestError> {
        let (result, response_headers) = self.authorized(|auth| {
            let context = SseRequestContext {
                endpoint: self.endpoint.clone(),
                headers: self.request_headers(&HttpSession::default(), auth),
                id: self.next_request_id()?,
                method: "initialize".to_string(),
                timeout: self.startup_timeout,
            };
            request_sse_with_client(
                &self.client,
                &self.server_name,
                &context,
                initialize_params(),
            )
        })?;
        let session_id = response_headers
            .get(MCP_SESSION_ID_HEADER)
            .filter(|id| !id.is_empty())
            .cloned();
        self.session_generation.store(
            NEXT_SESSION_GENERATION.fetch_add(1, Ordering::Relaxed),
            Ordering::Relaxed,
        );
        let protocol_version = match negotiated_protocol_version(&self.server_name, &result) {
            Ok(version) => version,
            Err(error) => {
                // Keep the session, so that dropping the transport ends it.
                *self.session()? = HttpSession {
                    id: session_id,
                    protocol_version: None,
                };
                return Err(error.into());
            }
        };
        *self.session()? = HttpSession {
            id: session_id,
            protocol_version,
        };
        self.notify("notifications/initialized", json!({}), self.startup_timeout)?;
        Ok(result)
    }

    fn session(&self) -> Result<std::sync::MutexGuard<'_, HttpSession>, String> {
        self.session
            .lock()
            .map_err(|_| "MCP SSE session lock poisoned".to_string())
    }

    /// The headers for a request in the current session.
    fn session_headers(&self, auth: &AuthAttempt) -> Result<HeaderMap, String> {
        let session = self.session()?.clone();
        Ok(self.request_headers(&session, auth))
    }

    /// The configured headers and the auth, then the headers the protocol
    /// requires, which replace any configured value of the same name.
    fn request_headers(&self, session: &HttpSession, auth: &AuthAttempt) -> HeaderMap {
        let mut headers = self.headers.clone();
        auth.apply(&mut headers);
        headers.insert(ACCEPT, HeaderValue::from_static(HTTP_ACCEPT));
        if let Some(id) = &session.id {
            headers.insert(MCP_SESSION_ID_HEADER, id.clone());
        }
        if let Some(version) = session.protocol_version {
            headers.insert(
                MCP_PROTOCOL_VERSION_HEADER,
                HeaderValue::from_static(version),
            );
        }
        headers
    }

    fn notify(&self, method: &str, params: Value, timeout: Duration) -> Result<(), String> {
        let message = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        self.authorized(|auth| {
            let headers = self.session_headers(auth)?;
            let in_session = headers.contains_key(MCP_SESSION_ID_HEADER);
            let response = self
                .client
                .post(&self.endpoint)
                .headers(headers)
                .timeout(timeout)
                .json(&message)
                .send()
                .map_err(|error| {
                    if error.is_timeout() {
                        format!(
                            "MCP SSE notify '{method}' timed out after {}",
                            format_duration(timeout)
                        )
                    } else {
                        format!("MCP SSE notify '{method}' failed: {}", error.without_url())
                    }
                })?;
            // Servers acknowledge a notification with 202 and no body; some send 200.
            let status = response.status();
            if !status.is_success() {
                return Err(HttpRequestError::Status {
                    status,
                    in_session,
                    message: format!("MCP SSE notify '{method}' failed with {status}"),
                });
            }
            Ok(())
        })
        .map_err(HttpRequestError::into_message)
    }

    /// Sends a request with the auth it goes out with. When the server
    /// answers 401, the token is refreshed, once, and the request sent again.
    fn authorized<T>(
        &self,
        mut send: impl FnMut(&AuthAttempt) -> Result<T, HttpRequestError>,
    ) -> Result<T, HttpRequestError> {
        let mut attempt = self.auth.begin()?;
        loop {
            match send(&attempt) {
                Err(error) if error.unauthorized() => {
                    match self.auth.after_unauthorized(&attempt)? {
                        Some(retry) => attempt = retry,
                        None => return Err(error),
                    }
                }
                result => return result,
            }
        }
    }

    fn request_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, String> {
        let first = self.post_request(method, params.clone(), timeout);
        self.retry_in_new_session(first, || self.post_request(method, params, timeout))
    }

    fn post_request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, HttpRequestError> {
        self.authorized(|auth| {
            let context = SseRequestContext {
                endpoint: self.endpoint.clone(),
                headers: self.session_headers(auth)?,
                id: self.next_request_id()?,
                method: method.to_string(),
                timeout,
            };
            request_sse_with_client(&self.client, &self.server_name, &context, params.clone())
                .map(|(result, _)| result)
        })
    }

    /// Handles the 404 a server answers once it has ended the session a
    /// request carried: starts a new session and sends the request once more.
    fn retry_in_new_session(
        &self,
        first: Result<Value, HttpRequestError>,
        retry: impl FnOnce() -> Result<Value, HttpRequestError>,
    ) -> Result<Value, String> {
        match first {
            Err(error) if error.ended_session() => {}
            first => return first.map_err(HttpRequestError::into_message),
        }
        self.renew_session()?;
        retry().map_err(|error| {
            if error.ended_session() {
                format!(
                    "MCP server '{}' ended its new session too: {}",
                    self.server_name,
                    error.into_message()
                )
            } else {
                error.into_message()
            }
        })
    }

    fn renew_session(&self) -> Result<(), String> {
        self.start_session().map(|_| ()).map_err(|error| {
            format!(
                "MCP server '{}' ended its session, and starting a new one failed: {}",
                self.server_name,
                error.into_message()
            )
        })
    }

    fn request_with_timeout_or_cancel(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        handler: Option<&dyn McpElicitationHandler>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, String> {
        let first = self.stream_request(method, params.clone(), timeout, handler, should_cancel);
        if method == "tools/call" && first.as_ref().is_err_and(HttpRequestError::ended_session) {
            self.renew_session()?;
            return Err(format!(
                "MCP server '{}' renewed its session. Review its current tools and submit the tool call again.",
                self.server_name
            ));
        }
        self.retry_in_new_session(first, || {
            self.stream_request(method, params, timeout, handler, should_cancel)
        })
    }

    fn stream_request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        handler: Option<&dyn McpElicitationHandler>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, HttpRequestError> {
        self.authorized(|auth| {
            self.stream_request_with(
                auth,
                method,
                params.clone(),
                timeout,
                handler,
                should_cancel,
            )
        })
    }

    /// Sends one request whose answer may stream, with `auth`.
    fn stream_request_with(
        &self,
        auth: &AuthAttempt,
        method: &str,
        params: Value,
        timeout: Duration,
        handler: Option<&dyn McpElicitationHandler>,
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<Value, HttpRequestError> {
        if should_cancel() {
            return Err("MCP tool call cancelled".to_string().into());
        }
        let context = SseRequestContext {
            endpoint: self.endpoint.clone(),
            headers: self.session_headers(auth)?,
            id: self.next_request_id()?,
            method: method.to_string(),
            timeout,
        };
        let cancel = Arc::new(AtomicBool::new(false));
        let worker_cancel = Arc::clone(&cancel);
        let (sender, receiver) = mpsc::channel();
        let (elicitation_sender, elicitation_receiver) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| {
                    HttpRequestError::from(format!(
                        "failed to start MCP SSE request runtime: {error}"
                    ))
                })
                .and_then(|runtime| {
                    let client = crate::http::client().map_err(|error| {
                        HttpRequestError::from(format!(
                            "failed to start MCP SSE request client: {error}"
                        ))
                    })?;
                    runtime.block_on(request_sse_with_async_client(SseAsyncRequest {
                        client,
                        context,
                        params,
                        cancel: worker_cancel,
                        elicitation_sender,
                    }))
                });
            let _ = sender.send(result);
        });
        loop {
            match receiver.try_recv() {
                Ok(result) => {
                    worker
                        .join()
                        .map_err(|_| "MCP SSE worker panicked before returning".to_string())?;
                    return result;
                }
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => {
                    worker
                        .join()
                        .map_err(|_| "MCP SSE worker panicked before returning".to_string())?;
                    return Err("MCP SSE worker stopped before returning".to_string().into());
                }
            }
            if let Ok(envelope) = elicitation_receiver.try_recv() {
                let response =
                    resolve_sse_elicitation(&self.server_name, &envelope.request, handler);
                let _ = envelope.response.send(response);
                continue;
            }
            if should_cancel() {
                cancel.store(true, Ordering::Release);
                while let Ok(envelope) = elicitation_receiver.try_recv() {
                    let _ = envelope.response.send(mcp_jsonrpc_error_response(
                        &envelope.request,
                        -32800,
                        "MCP tool call cancelled".to_string(),
                    ));
                }
                let result = receiver.recv();
                let joined = worker.join();
                if joined.is_err() {
                    return Err("MCP SSE worker panicked during cancellation"
                        .to_string()
                        .into());
                }
                return result
                    .map_err(|_| "MCP SSE worker stopped during cancellation".to_string())?;
            }
            match receiver.recv_timeout(Duration::from_millis(25)) {
                Ok(result) => {
                    worker
                        .join()
                        .map_err(|_| "MCP SSE worker panicked before returning".to_string())?;
                    return result;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    worker
                        .join()
                        .map_err(|_| "MCP SSE worker panicked before returning".to_string())?;
                    return Err("MCP SSE worker stopped before returning".to_string().into());
                }
            }
        }
    }

    fn next_request_id(&self) -> Result<u64, String> {
        let mut next_id = self
            .next_id
            .lock()
            .map_err(|_| "MCP SSE id lock poisoned".to_string())?;
        let id = *next_id;
        *next_id += 1;
        Ok(id)
    }
}

impl Drop for StreamableHttpTransport {
    /// Ends the server's session, best effort. The DELETE goes out on a
    /// detached thread because a transport may be dropped on an async runtime
    /// thread, where a blocking request panics.
    fn drop(&mut self) {
        let session = match self.session.get_mut() {
            Ok(session) => session.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        if session.id.is_none() {
            return;
        }
        let request = self
            .client
            .delete(&self.endpoint)
            .headers(self.request_headers(&session, &self.auth.current()))
            .timeout(HTTP_SESSION_END_TIMEOUT);
        let _ = std::thread::Builder::new()
            .name("mcp-http-session-end".to_string())
            .spawn(move || {
                let _ = request.send();
            });
    }
}

/// `transport = "sse"`: streamable HTTP when the server speaks it, otherwise
/// the legacy HTTP+SSE transport of protocol 2024-11-05. `initialize` picks
/// one the way the MCP spec advises clients that must also reach older
/// servers: it POSTs `initialize`, and only a 400, 404 or 405 answer sends it
/// to legacy SSE. Every later call goes to the transport it picked.
pub(super) struct SseFallbackTransport {
    config: McpServerConfig,
    /// The auth both transports share, so a token either refreshes serves
    /// the other.
    auth: Arc<RemoteAuth>,
    /// The transport `initialize` picked.
    transport: OnceLock<Box<dyn McpTransport>>,
}

impl SseFallbackTransport {
    pub(super) fn new(config: &McpServerConfig, auth: Arc<RemoteAuth>) -> Result<Self, String> {
        // Report a missing url or a bad header now, as `http` does.
        remote_url(config)?;
        configured_headers(config)?;
        Ok(Self {
            config: config.clone(),
            auth,
            transport: OnceLock::new(),
        })
    }

    /// Starts a session over streamable HTTP, or over legacy SSE when the
    /// server turns the `initialize` POST away.
    fn start(&self) -> Result<(Box<dyn McpTransport>, Value), String> {
        let http = StreamableHttpTransport::new(&self.config, Arc::clone(&self.auth))?;
        match http.start_session() {
            Ok(result) => Ok((Box::new(http), result)),
            Err(HttpRequestError::Status { status, .. })
                if matches!(status.as_u16(), 400 | 404 | 405) =>
            {
                drop(http);
                // Keep the first failure in view: the server may not speak
                // legacy SSE either. A login the user must make is reported
                // as it is.
                let legacy = LegacySseTransport::connect(&self.config, Arc::clone(&self.auth))
                    .map_err(|error| {
                        if is_auth_required(&error) {
                            error
                        } else {
                            format!("{error}; the streamable HTTP initialize failed with {status}")
                        }
                    })?;
                let result = legacy.initialize()?;
                Ok((Box::new(legacy), result))
            }
            Err(error) => Err(error.into_message()),
        }
    }

    fn transport(&self) -> Result<&dyn McpTransport, String> {
        self.transport
            .get()
            .map(|transport| transport.as_ref())
            .ok_or_else(|| format!("MCP server '{}' is not initialized", self.config.name))
    }
}
