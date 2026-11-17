//! Logging in to a remote MCP server with OAuth 2.1, as the MCP
//! authorization spec lays out:
//!
//! 1. an `initialize` sent without credentials is answered with 401, whose
//!    `WWW-Authenticate` header names the server's protected resource
//!    metadata (RFC 9728);
//! 2. that metadata names the authorization server, whose own metadata
//!    (RFC 8414, or OpenID discovery) names its endpoints;
//! 3. DeepAnvil registers itself as a public client (RFC 7591), unless the config
//!    names a client ID;
//! 4. the browser authorizes DeepAnvil with PKCE (S256), naming the server's url
//!    as the resource (RFC 8707), and comes back to a loopback callback that
//!    checks the `state`;
//! 5. the code is exchanged for tokens, which are stored for the transports
//!    to send, and to refresh with [`refresh`].
//!
//! Along the way the metadata must be for this server (RFC 9728 §3.3) and
//! for the issuer asked (RFC 8414 §3.3); the authorization server must take
//! S256 when it lists PKCE methods, and use https for its metadata and
//! endpoints unless it is on this machine; and the tokens must be Bearer
//! tokens.
//!
//! No token is ever part of an error, and a code or token is only ever sent
//! to the endpoint named, never along a redirect. Metadata may come after a
//! redirect, but never after one from https to plain http.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use reqwest::StatusCode;
use reqwest::blocking::{Client, Response};
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderMap, WWW_AUTHENTICATE};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::{Host, Url};
use uuid::Uuid;

use deepanvil_core::config::mcp_credentials::{
    LockedMcpCredentials, McpCredential, save_mcp_credential,
};
use deepanvil_core::mcp_types::{McpServerConfig, McpTransportKind};

use crate::transport::{HTTP_ACCEPT, configured_headers, initialize_params, timeout_from_ms};

#[cfg(any(test, feature = "test-utils"))]
pub mod test_server;

/// How long [`login`] waits for the browser, unless told otherwise.
pub const DEFAULT_CALLBACK_TIMEOUT: Duration = Duration::from_secs(300);

/// The largest metadata, registration, or token response DeepAnvil reads.
const MAX_RESPONSE_BYTES: u64 = 1024 * 1024;
/// The largest request head the callback reads.
const MAX_CALLBACK_REQUEST_BYTES: usize = 16 * 1024;
/// How long a connection to the callback may take to send its request.
const CALLBACK_READ_TIMEOUT: Duration = Duration::from_secs(5);
/// How often the callback checks for a connection, and, while it reads
/// one, whether the login was cancelled.
const CALLBACK_POLL: Duration = Duration::from_millis(20);
/// How often a login that waits for a step to hear from a server checks
/// whether it was cancelled.
const LOGIN_STEP_POLL: Duration = Duration::from_millis(25);
/// A token this close to expiring is refreshed before it is sent.
const REFRESH_MARGIN_SECS: u64 = 60;

/// Opens a url in the user's browser.
pub type OpenBrowser = Box<dyn FnOnce(&str) -> io::Result<()> + Send>;

/// What [`login`] needs besides the server.
pub struct McpLoginOptions {
    /// Where the tokens are stored: `$DEEPANVIL_HOME/mcp-credentials.json`.
    pub credentials_path: PathBuf,
    /// Opens the authorization url in the user's browser. When it fails,
    /// the login still waits for the callback: the caller also prints the
    /// url, for the user to open by hand.
    pub open_browser: OpenBrowser,
    /// How long to wait for the browser to come back.
    pub callback_timeout: Duration,
    /// Stops the login. It is checked as the login starts, over and over
    /// while a step before it opens the browser waits on a server, and over
    /// and over while it waits for the browser to come back: a login
    /// cancelled then stops at once, and frees the callback's port. Once the
    /// browser is back with a code, the login finishes, and no longer stops.
    pub cancel: McpLoginCancel,
}

impl McpLoginOptions {
    /// Options that wait [`DEFAULT_CALLBACK_TIMEOUT`] for the browser, and
    /// that only their `cancel` stops.
    pub fn new(credentials_path: PathBuf, open_browser: OpenBrowser) -> Self {
        Self {
            credentials_path,
            open_browser,
            callback_timeout: DEFAULT_CALLBACK_TIMEOUT,
            cancel: McpLoginCancel::default(),
        }
    }
}

/// What stops a [`login`], until the browser comes back with a code. The
/// login then claims the code, and finishes: exactly one of a cancel and the
/// code wins, so a caller never reports cancelled a login that goes on to
/// log in. Clones stop the same login.
#[derive(Clone, Debug, Default)]
pub struct McpLoginCancel(Arc<AtomicU8>);

impl McpLoginCancel {
    const WAITING: u8 = 0;
    const CANCELLED: u8 = 1;
    const FINISHING: u8 = 2;

    /// Stops the login, and says whether this did: `false` when it was
    /// stopped already, or is past stopping, the browser being back with
    /// its code.
    pub fn cancel(&self) -> bool {
        self.claim(Self::CANCELLED)
    }

    /// Whether the login was stopped.
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire) == Self::CANCELLED
    }

    /// Whether the browser came back with a code: the login is finishing,
    /// and no longer stops.
    pub fn is_finishing(&self) -> bool {
        self.0.load(Ordering::Acquire) == Self::FINISHING
    }

    /// The cancel of a login whose browser is back with its code, for tests
    /// of what shows then: it is finishing, and a cancel stops nothing.
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn finishing_for_test() -> Self {
        let cancel = Self::default();
        cancel.finish();
        cancel
    }

    /// Claims the code the browser came back with: from now on the login
    /// finishes. `false` when it was stopped first.
    fn finish(&self) -> bool {
        self.claim(Self::FINISHING)
    }

    /// Moves a login still waiting to `state`; `false` when it is not
    /// waiting anymore.
    fn claim(&self, state: u8) -> bool {
        self.0
            .compare_exchange(Self::WAITING, state, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

/// Two are equal when they stop the same login.
impl PartialEq for McpLoginCancel {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for McpLoginCancel {}

/// Logs in to the remote MCP server `server` in the user's browser, and
/// stores the tokens in `options.credentials_path` under the server's name
/// and url, where its transports find them.
pub fn login(server: &McpServerConfig, options: McpLoginOptions) -> Result<(), String> {
    let name = &server.name;
    stop_if_cancelled(&options.cancel, name)?;
    let server_url = server
        .url
        .as_deref()
        .filter(|_| server.transport != McpTransportKind::Stdio)
        .ok_or_else(|| format!("MCP server '{name}' is not a remote server"))?;
    let resource = Url::parse(server_url)
        .map_err(|error| format!("MCP server '{name}' has an invalid url: {error}"))?;
    let client = http_client(server, true)?;
    let cancel = &options.cancel;

    // The steps before the browser opens that wait on a server run by
    // `until_cancelled`: a cancel stops the login at once, not when the
    // server answers, and no step starts once it has come.
    let metadata_url = until_cancelled(cancel, name, {
        let (client, server, resource, cancel) = (
            client.clone(),
            server.clone(),
            resource.clone(),
            cancel.clone(),
        );
        move || discover(&client, &server, &resource, &cancel)
    })?;
    let protected: ProtectedResource = until_cancelled(cancel, name, {
        let (client, name) = (client.clone(), name.clone());
        move || {
            get_json(&client, &metadata_url).map_err(|why| {
                format!("failed to read the protected resource metadata of MCP server '{name}' from {metadata_url}: {why}")
            })
        }
    })?;
    // The metadata must be for this server (RFC 9728 §3.3), so that a
    // server cannot have DeepAnvil log in to another resource for it.
    match protected.resource.as_deref() {
        Some(covered) if resource_covers(covered, &resource) => {}
        Some(other) => {
            return Err(format!(
                "the protected resource metadata of MCP server '{name}' is for another resource: '{}'",
                printable(other)
            ));
        }
        None => {
            return Err(format!(
                "the protected resource metadata of MCP server '{name}' names no resource"
            ));
        }
    }
    let issuer = protected
        .authorization_servers
        .as_deref()
        .and_then(<[String]>::first)
        .ok_or_else(|| format!("MCP server '{name}' names no authorization server"))?;
    let issuer_url = oauth_url(issuer).ok_or_else(|| {
        format!(
            "the authorization server '{}' of MCP server '{name}' must use https",
            printable(issuer)
        )
    })?;
    let endpoints = until_cancelled(cancel, name, {
        let (client, server, issuer, issuer_url, cancel) = (
            client.clone(),
            server.clone(),
            issuer.to_string(),
            issuer_url.clone(),
            cancel.clone(),
        );
        move || authorization_server(&client, &server, &issuer, &issuer_url, &cancel)
    })?;
    if endpoints
        .code_challenge_methods_supported
        .as_ref()
        .is_some_and(|methods| !methods.iter().any(|method| method == "S256"))
    {
        return Err(format!(
            "the authorization server of MCP server '{name}' does not support PKCE with S256"
        ));
    }
    let insecure = |endpoint: &str| {
        format!("the authorization server of MCP server '{name}' must use https for its {endpoint}")
    };
    let mut authorization_url = oauth_url(&endpoints.authorization_endpoint)
        .ok_or_else(|| insecure("authorization endpoint"))?;
    oauth_url(&endpoints.token_endpoint).ok_or_else(|| insecure("token endpoint"))?;

    // From here this thread holds the port, and frees it when the login ends,
    // however it ends: a step left behind on a thread of its own holds none.
    let callback = Callback::listen(server)?;
    let redirect_uri = callback.redirect_uri.clone();
    let client_id = match &server.oauth_client_id {
        Some(client_id) => client_id.clone(),
        None => until_cancelled(cancel, name, {
            let (client, server, endpoint, redirect_uri) = (
                client.clone(),
                server.clone(),
                endpoints.registration_endpoint.clone(),
                redirect_uri.clone(),
            );
            move || register(&client, &server, endpoint.as_deref(), &redirect_uri)
        })?,
    };
    let verifier = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let state = Uuid::new_v4().simple().to_string();
    let scope = protected.scope();
    let challenge = pkce_challenge(&verifier);
    let mut params = vec![
        ("response_type", "code"),
        ("client_id", client_id.as_str()),
        ("redirect_uri", redirect_uri.as_str()),
        ("code_challenge", challenge.as_str()),
        ("code_challenge_method", "S256"),
        ("state", state.as_str()),
        ("resource", server_url),
    ];
    if let Some(scope) = &scope {
        params.push(("scope", scope));
    }
    authorization_url.query_pairs_mut().extend_pairs(&params);
    // Cancelled while it looked the server up: no browser opens.
    stop_if_cancelled(cancel, name)?;
    // The url is also printed for the user to open by hand, so a browser
    // that does not open is no reason to stop waiting.
    let _ = (options.open_browser)(authorization_url.as_str());
    let code = callback.wait_for_code(name, &state, options.callback_timeout, cancel)?;

    let tokens = request_tokens(
        server,
        &endpoints.token_endpoint,
        &[
            ("grant_type", "authorization_code"),
            ("code", &code),
            ("redirect_uri", &redirect_uri),
            ("client_id", &client_id),
            ("code_verifier", &verifier),
            ("resource", server_url),
        ],
    )?;
    let credential = McpCredential {
        server_url: server_url.to_string(),
        access_token: tokens.access_token,
        refresh_token: tokens.refresh_token,
        expires_at: tokens.expires_at,
        token_endpoint: endpoints.token_endpoint,
        client_id,
        resource: server_url.to_string(),
        scope: tokens.scope.or(scope),
    };
    save_mcp_credential(&options.credentials_path, name, &credential)
        .map_err(|error| format!("failed to save the login for MCP server '{name}': {error}"))
}

/// Why the login of the MCP server named `name` stops, once `cancel` has
/// stopped it.
fn stop_if_cancelled(cancel: &McpLoginCancel, name: &str) -> Result<(), String> {
    if cancel.is_cancelled() {
        Err(cancelled(name))
    } else {
        Ok(())
    }
}

/// What a login of the MCP server named `name` that was stopped returns.
fn cancelled(name: &str) -> String {
    format!("login to MCP server '{name}' cancelled")
}

/// Runs `step`, which waits on a server, on a thread of its own, and waits
/// for its result [`LOGIN_STEP_POLL`] at a time. Once `cancel` has stopped
/// the login of the MCP server named `name`, it returns at once, rather than
/// when the server answers, and drops the result, a late one included. No
/// step starts for a login stopped already.
///
/// Nothing waits for the thread, and it holds no port: it ends with its
/// request, which the client's timeout bounds. A `step` of several requests
/// checks `cancel` between them, so that one left behind ends with the
/// request it was in. `step` owns whatever it uses.
fn until_cancelled<T: Send + 'static>(
    cancel: &McpLoginCancel,
    name: &str,
    step: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    stop_if_cancelled(cancel, name)?;
    let (result_tx, result) = mpsc::channel();
    std::thread::Builder::new()
        .name("deepanvil-mcp-login-step".to_string())
        .spawn(move || {
            // A login stopped meanwhile takes no result.
            let _ = result_tx.send(step());
        })
        .map_err(|error| {
            format!("failed to start a step of the login for MCP server '{name}': {error}")
        })?;
    loop {
        let waited = result.recv_timeout(LOGIN_STEP_POLL);
        stop_if_cancelled(cancel, name)?;
        match waited {
            Ok(result) => return result,
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                return Err(format!(
                    "a step of the login for MCP server '{name}' stopped without a result"
                ));
            }
        }
    }
}

/// Replaces `credential`, the login in use, with a fresh one, and returns
/// it.
///
/// The credentials file stays locked from the read of the stored login to
/// the save of the new one, so a logout, a login, or another DeepAnvil's refresh
/// waits for this one, and this one sees theirs:
/// - a login no longer stored has been logged out of, and is neither
///   refreshed nor stored again;
/// - a stored token that has replaced `credential`'s, and is not about to
///   expire, is used as it is, without a request;
/// - otherwise the stored refresh token, the newest, is spent, and the new
///   tokens are stored.
pub(crate) fn refresh(
    server: &McpServerConfig,
    credentials_path: &Path,
    credential: &McpCredential,
) -> Result<McpCredential, String> {
    let name = &server.name;
    let store = LockedMcpCredentials::lock(credentials_path)
        .map_err(|error| format!("failed to lock the MCP credentials: {error}"))?;
    let stored = store
        .load(name, &credential.server_url)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("MCP server '{name}' is no longer logged in"))?;
    if stored.access_token != credential.access_token && !expires_soon(&stored) {
        return Ok(stored);
    }
    let refresh_token = stored
        .refresh_token
        .as_deref()
        .ok_or_else(|| format!("MCP server '{name}' has no refresh token"))?;
    let tokens = request_tokens(
        server,
        &stored.token_endpoint,
        &[
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("client_id", &stored.client_id),
            ("resource", &stored.resource),
        ],
    )?;
    let refreshed = McpCredential {
        access_token: tokens.access_token,
        // A server that does not rotate refresh tokens keeps the one it
        // issued before.
        refresh_token: tokens.refresh_token.or(stored.refresh_token),
        expires_at: tokens.expires_at,
        scope: tokens.scope.or(stored.scope),
        ..stored
    };
    store.save(name, &refreshed).map_err(|error| {
        format!("failed to save the refreshed login for MCP server '{name}': {error}")
    })?;
    Ok(refreshed)
}

/// Whether `credential`'s access token expires within the next minute.
pub(crate) fn expires_soon(credential: &McpCredential) -> bool {
    credential
        .expires_at
        .is_some_and(|expires_at| expires_at <= unix_now().saturating_add(REFRESH_MARGIN_SECS))
}

/// The time now, in Unix seconds.
pub(crate) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

/// A client that gives each request the server's startup timeout.
/// `follow_redirects` is false for requests that carry a code or a token,
/// which are never redirected. The others, the metadata requests among them,
/// follow redirects as [`metadata_redirect`] allows.
fn http_client(server: &McpServerConfig, follow_redirects: bool) -> Result<Client, String> {
    let redirects = if follow_redirects {
        reqwest::redirect::Policy::custom(|attempt| {
            match metadata_redirect(attempt.previous(), attempt.url()) {
                Ok(()) => attempt.follow(),
                Err(why) => attempt.error(why),
            }
        })
    } else {
        reqwest::redirect::Policy::none()
    };
    crate::http::blocking_client_builder()
        .timeout(timeout_from_ms(server.startup_timeout_ms))
        .redirect(redirects)
        .build()
        .map_err(|error| {
            format!(
                "failed to start an HTTP client for MCP server '{}': {}",
                server.name,
                crate::http::build_error(&error)
            )
        })
}

/// The most redirects a metadata request follows: as many as reqwest
/// follows by default.
const MAX_METADATA_REDIRECTS: usize = 10;

/// Whether a metadata request may follow the redirect to `next`, after the
/// urls in `previous`, the first of which it was sent to. It follows up to
/// [`MAX_METADATA_REDIRECTS`] of them, and none that
/// [`allows_metadata_redirect`] turns down. The error says why not.
fn metadata_redirect(previous: &[Url], next: &Url) -> Result<(), &'static str> {
    if previous
        .last()
        .is_some_and(|previous| !allows_metadata_redirect(previous, next))
    {
        return Err("a redirect from https to http is not followed");
    }
    // The first url is the one the request was sent to, not a redirect.
    if previous.len() > MAX_METADATA_REDIRECTS {
        return Err("too many redirects");
    }
    Ok(())
}

/// Whether a metadata request may follow a redirect from `previous` to
/// `next`: never from https to plain http, where anyone on the way could
/// read the metadata or change it, and with it where the login goes.
fn allows_metadata_redirect(previous: &Url, next: &Url) -> bool {
    previous.scheme() != "https" || next.scheme() == "https"
}

/// What went wrong with a request, with why a redirect was not followed:
/// reqwest names only the url.
fn request_error(error: &reqwest::Error) -> String {
    match std::error::Error::source(error) {
        Some(why) if error.is_redirect() => format!("{error}: {why}"),
        _ => error.to_string(),
    }
}

/// Asks the server, without credentials, where its protected resource
/// metadata is: the `resource_metadata` of the 401 it answers an
/// `initialize` POST with, or else a GET for an event stream, as a legacy
/// SSE server wants. When the 401 names none, the metadata is at the
/// well-known url on the server's origin.
fn discover(
    client: &Client,
    server: &McpServerConfig,
    url: &Url,
    cancel: &McpLoginCancel,
) -> Result<Url, String> {
    let name = &server.name;
    let mut headers = configured_headers(server)?;
    headers.remove(AUTHORIZATION);
    let unreachable = |error: reqwest::Error| {
        format!(
            "failed to reach MCP server '{name}': {}",
            request_error(&error)
        )
    };
    let post = client
        .post(url.clone())
        .headers(headers.clone())
        .header(ACCEPT, HTTP_ACCEPT)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": initialize_params()
        }))
        .send()
        .map_err(unreachable)?;
    let challenge = if post.status() == StatusCode::UNAUTHORIZED {
        post.headers().clone()
    } else {
        drop(post);
        stop_if_cancelled(cancel, name)?;
        let get = client
            .get(url.clone())
            .headers(headers)
            .header(ACCEPT, "text/event-stream")
            .send()
            .map_err(unreachable)?;
        if get.status() != StatusCode::UNAUTHORIZED {
            return Err(format!("MCP server '{name}' did not ask for login"));
        }
        get.headers().clone()
    };
    match resource_metadata(&challenge) {
        Some(metadata) => Url::parse(&metadata)
            .map_err(|_| format!("MCP server '{name}' named an invalid resource metadata url")),
        None => Ok(on_origin(url, "/.well-known/oauth-protected-resource")),
    }
}

/// What DeepAnvil reads of a protected resource's metadata (RFC 9728).
#[derive(Deserialize)]
struct ProtectedResource {
    #[serde(default)]
    resource: Option<String>,
    #[serde(default)]
    authorization_servers: Option<Vec<String>>,
    #[serde(default)]
    scopes_supported: Option<Vec<String>>,
}

impl ProtectedResource {
    /// The scopes to ask for: every scope the resource supports.
    fn scope(&self) -> Option<String> {
        self.scopes_supported
            .as_ref()
            .filter(|scopes| !scopes.is_empty())
            .map(|scopes| scopes.join(" "))
    }
}

/// What DeepAnvil reads of an authorization server's metadata (RFC 8414).
#[derive(Deserialize)]
struct AuthorizationServer {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    #[serde(default)]
    registration_endpoint: Option<String>,
    #[serde(default)]
    code_challenge_methods_supported: Option<Vec<String>>,
}

/// Reads the metadata of the authorization server `issuer`, from where
/// RFC 8414 puts it, or else from where OpenID discovery does. Metadata for
/// another issuer is refused (RFC 8414 §3.3).
fn authorization_server(
    client: &Client,
    server: &McpServerConfig,
    issuer: &str,
    issuer_url: &Url,
    cancel: &McpLoginCancel,
) -> Result<AuthorizationServer, String> {
    let mut failures = Vec::new();
    for url in authorization_server_metadata_urls(issuer_url) {
        stop_if_cancelled(cancel, &server.name)?;
        match get_json::<AuthorizationServer>(client, &url) {
            Ok(metadata) if metadata.issuer == issuer => return Ok(metadata),
            Ok(metadata) => {
                return Err(format!(
                    "the authorization server metadata of MCP server '{}' is for issuer '{}', not '{}'",
                    server.name,
                    printable(&metadata.issuer),
                    printable(issuer)
                ));
            }
            Err(why) => failures.push(format!("{url}: {why}")),
        }
    }
    Err(format!(
        "failed to read the authorization server metadata of MCP server '{}' ({})",
        server.name,
        failures.join("; ")
    ))
}

/// Where RFC 8414 puts an issuer's metadata, then where OpenID discovery
/// does. The well-known path goes before the path of an issuer that has one,
/// and for OpenID after it.
fn authorization_server_metadata_urls(issuer: &Url) -> [Url; 2] {
    let path = issuer.path().trim_end_matches('/');
    [
        on_origin(
            issuer,
            &format!("/.well-known/oauth-authorization-server{path}"),
        ),
        on_origin(issuer, &format!("{path}/.well-known/openid-configuration")),
    ]
}

/// Registers DeepAnvil with the authorization server as a public client
/// (RFC 7591), and returns the client ID it was given.
fn register(
    client: &Client,
    server: &McpServerConfig,
    registration_endpoint: Option<&str>,
    redirect_uri: &str,
) -> Result<String, String> {
    let name = &server.name;
    let endpoint = registration_endpoint.ok_or_else(|| {
        format!("the authorization server of MCP server '{name}' does not register clients; set oauth_client_id for the server")
    })?;
    let endpoint = oauth_url(endpoint).ok_or_else(|| {
        format!("the authorization server of MCP server '{name}' must use https for its registration endpoint")
    })?;
    let failed = |why: String| {
        format!(
            "failed to register DeepAnvil with the authorization server of MCP server '{name}': {why}"
        )
    };
    let response = client
        .post(endpoint)
        .header(ACCEPT, "application/json")
        .json(&json!({
            "client_name": "DeepAnvil",
            "redirect_uris": [redirect_uri],
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none"
        }))
        .send()
        .map_err(|error| failed(request_error(&error)))?;
    let status = response.status();
    if !status.is_success() {
        return Err(failed(format!("it answered {status}")));
    }
    #[derive(Deserialize)]
    struct Registration {
        client_id: String,
    }
    read_json::<Registration>(response)
        .map(|registration| registration.client_id)
        .filter(|client_id| !client_id.is_empty())
        .ok_or_else(|| failed("its answer names no client ID".to_string()))
}

/// The S256 code challenge for `verifier`: BASE64URL(SHA-256(verifier)),
/// without padding.
fn pkce_challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

/// What a token endpoint issued.
struct Tokens {
    access_token: String,
    refresh_token: Option<String>,
    /// When the access token expires, in Unix seconds.
    expires_at: Option<u64>,
    scope: Option<String>,
}

/// POSTs a token request and reads the tokens issued. The request is not
/// redirected, so the code or refresh token it carries goes to the endpoint
/// named and nowhere else.
fn request_tokens(
    server: &McpServerConfig,
    token_endpoint: &str,
    form: &[(&str, &str)],
) -> Result<Tokens, String> {
    let name = &server.name;
    let endpoint = oauth_url(token_endpoint).ok_or_else(|| {
        format!(
            "the authorization server of MCP server '{name}' must use https for its token endpoint"
        )
    })?;
    let failed = |why: String| format!("the token request for MCP server '{name}' failed: {why}");
    let response = http_client(server, false)?
        .post(endpoint)
        .header(ACCEPT, "application/json")
        .form(form)
        .send()
        .map_err(|error| failed(error.to_string()))?;
    let status = response.status();
    let body = read_json::<Value>(response);
    if !status.is_success() {
        // Only the error code is shown: the rest of the answer is the
        // server's to word.
        let code = body
            .as_ref()
            .and_then(|body| body.get("error")?.as_str())
            .map(|code| format!(" ({})", printable(code)))
            .unwrap_or_default();
        return Err(failed(format!("it answered {status}{code}")));
    }
    let body = body.ok_or_else(|| failed("its answer is not JSON".to_string()))?;
    issued_tokens(&body).map_err(failed)
}

/// The tokens in a token response, or why there are none to use. Only
/// Bearer tokens are, since that is how the transports send them.
fn issued_tokens(body: &Value) -> Result<Tokens, String> {
    let text = |key: &str| body.get(key).and_then(Value::as_str).map(str::to_string);
    let access_token = text("access_token")
        .filter(|token| !token.is_empty())
        .ok_or("its answer holds no access token")?;
    match text("token_type") {
        Some(token_type) if token_type.eq_ignore_ascii_case("Bearer") => {}
        Some(token_type) => {
            return Err(format!(
                "it issued a '{}' token, not a Bearer token",
                printable(&token_type)
            ));
        }
        None => return Err("its answer names no token type".to_string()),
    }
    // Some servers send the lifetime as a string.
    let expires_in = body
        .get("expires_in")
        .and_then(|value| value.as_u64().or_else(|| value.as_str()?.parse().ok()));
    Ok(Tokens {
        access_token,
        refresh_token: text("refresh_token"),
        expires_at: expires_in.map(|seconds| unix_now().saturating_add(seconds)),
        scope: text("scope"),
    })
}

/// GETs a JSON document.
fn get_json<T: DeserializeOwned>(client: &Client, url: &Url) -> Result<T, String> {
    let response = client
        .get(url.clone())
        .header(ACCEPT, "application/json")
        .send()
        .map_err(|error| request_error(&error))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("it answered {status}"));
    }
    read_json(response).ok_or_else(|| "its answer is not the JSON expected".to_string())
}

/// Reads a JSON body of at most [`MAX_RESPONSE_BYTES`] as a `T`.
fn read_json<T: DeserializeOwned>(response: Response) -> Option<T> {
    let mut body = Vec::new();
    response
        .take(MAX_RESPONSE_BYTES + 1)
        .read_to_end(&mut body)
        .ok()?;
    if body.len() as u64 > MAX_RESPONSE_BYTES {
        return None;
    }
    serde_json::from_slice(&body).ok()
}

/// The `resource_metadata` parameter of the Bearer challenge in the
/// `WWW-Authenticate` headers.
fn resource_metadata(headers: &HeaderMap) -> Option<String> {
    headers
        .get_all(WWW_AUTHENTICATE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find_map(|challenges| bearer_param(challenges, "resource_metadata"))
}

/// The value of the parameter `name` in the Bearer challenge of a
/// `WWW-Authenticate` value, which may hold several challenges. Scheme and
/// parameter names match in any case; values may be quoted or bare.
fn bearer_param(challenges: &str, name: &str) -> Option<String> {
    let mut rest = challenges;
    let mut in_bearer = false;
    loop {
        rest = rest.trim_start_matches(|c: char| c == ',' || c.is_ascii_whitespace());
        if rest.is_empty() {
            return None;
        }
        let token_end = rest
            .find(|c: char| c == '=' || c == ',' || c.is_ascii_whitespace())
            .unwrap_or(rest.len());
        let token = &rest[..token_end];
        let after = rest[token_end..].trim_start_matches(|c: char| c.is_ascii_whitespace());
        match after.strip_prefix('=') {
            Some(value) => {
                let (value, remaining) =
                    param_value(value.trim_start_matches(|c: char| c.is_ascii_whitespace()));
                if in_bearer && token.eq_ignore_ascii_case(name) {
                    return Some(value);
                }
                rest = remaining;
            }
            // A token not followed by `=` starts the next challenge.
            None => {
                in_bearer = token.eq_ignore_ascii_case("Bearer");
                rest = &rest[token_end..];
            }
        }
    }
}

/// Reads a parameter value, quoted or bare, and returns it with the text
/// after it.
fn param_value(text: &str) -> (String, &str) {
    let Some(quoted) = text.strip_prefix('"') else {
        let end = text
            .find(|c: char| c == ',' || c.is_ascii_whitespace())
            .unwrap_or(text.len());
        return (text[..end].to_string(), &text[end..]);
    };
    let mut value = String::new();
    let mut characters = quoted.char_indices();
    while let Some((index, character)) = characters.next() {
        match character {
            '"' => return (value, &quoted[index + 1..]),
            '\\' => value.extend(characters.next().map(|(_, escaped)| escaped)),
            character => value.push(character),
        }
    }
    (value, "")
}

/// `path` on `url`'s origin.
fn on_origin(url: &Url, path: &str) -> Url {
    let mut on_origin = url.clone();
    on_origin.set_path(path);
    on_origin.set_query(None);
    on_origin.set_fragment(None);
    on_origin
}

/// `url`, when OAuth may use it: over https, or over plain http only to
/// this machine, as the MCP authorization spec requires of authorization
/// server endpoints.
fn oauth_url(url: &str) -> Option<Url> {
    let url = Url::parse(url).ok()?;
    let on_this_machine = match url.host()? {
        Host::Domain(domain) => domain.eq_ignore_ascii_case("localhost"),
        Host::Ipv4(address) => address.is_loopback(),
        Host::Ipv6(address) => address.is_loopback(),
    };
    (url.scheme() == "https" || (url.scheme() == "http" && on_this_machine)).then_some(url)
}

/// Whether the protected resource `resource` covers the server at
/// `server_url`: it is on the same origin, and the server's url starts with
/// it (RFC 9728 §3.3, which asks for the same url, loosened to a prefix).
fn resource_covers(resource: &str, server_url: &Url) -> bool {
    Url::parse(resource).is_ok_and(|resource| {
        resource.origin() == server_url.origin()
            && server_url
                .as_str()
                .starts_with(resource.as_str().trim_end_matches('/'))
    })
}

/// Text a server sent, fit for a terminal: without control characters, and
/// no longer than 200 characters.
fn printable(text: &str) -> String {
    text.chars()
        .filter(|character| !character.is_control())
        .take(200)
        .collect()
}

/// The loopback listener the browser comes back to. Dropping it releases
/// the port.
struct Callback {
    listener: TcpListener,
    redirect_uri: String,
}

impl Callback {
    /// Listens on 127.0.0.1 only, at the configured port or any free one.
    fn listen(server: &McpServerConfig) -> Result<Self, String> {
        let failed = |error: io::Error| {
            format!(
                "failed to listen for the browser login of MCP server '{}': {error}",
                server.name
            )
        };
        let listener =
            TcpListener::bind((Ipv4Addr::LOCALHOST, server.oauth_callback_port.unwrap_or(0)))
                .map_err(failed)?;
        listener.set_nonblocking(true).map_err(failed)?;
        let port = listener.local_addr().map_err(failed)?.port();
        Ok(Self {
            listener,
            redirect_uri: format!("http://127.0.0.1:{port}/callback"),
        })
    }

    /// Waits up to `timeout` for the browser to come back to `/callback`
    /// with the `state` sent and a code, which it claims (see
    /// [`McpLoginCancel`]), or until `cancel` stops the login. Any other
    /// request is answered with 404, and a callback with another state with
    /// an error page; the wait goes on after both. However it ends, the
    /// port is freed.
    fn wait_for_code(
        self,
        name: &str,
        state: &str,
        timeout: Duration,
        cancel: &McpLoginCancel,
    ) -> Result<String, String> {
        let deadline = Instant::now() + timeout;
        loop {
            stop_if_cancelled(cancel, name)?;
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "timed out waiting for the browser login for MCP server '{name}'"
                ));
            }
            match self.listener.accept() {
                Ok((stream, _)) => {
                    if let Some(outcome) = answer_callback(stream, name, state, remaining, cancel) {
                        return outcome;
                    }
                }
                // Nothing yet, or a connection that failed before it could
                // be accepted.
                Err(_) => std::thread::sleep(CALLBACK_POLL.min(remaining)),
            }
        }
    }
}

/// Answers one connection to the callback listener, and returns what the
/// browser came back with: `None` for a request that is not the callback
/// for this login, that never arrives, or that is still arriving when
/// `cancel` stops the login. A code is claimed before the page says the
/// login is complete; one that comes after a cancel is turned away.
fn answer_callback(
    mut stream: TcpStream,
    name: &str,
    state: &str,
    remaining: Duration,
    cancel: &McpLoginCancel,
) -> Option<Result<String, String>> {
    // An accepted socket may or may not inherit the listener's nonblocking
    // mode. It is read without blocking (see `read_request_line`), and
    // answered blocking, which its write timeout bounds.
    stream.set_nonblocking(true).ok()?;
    stream.set_write_timeout(Some(CALLBACK_READ_TIMEOUT)).ok()?;
    let read_by = Instant::now() + remaining.clamp(Duration::from_millis(1), CALLBACK_READ_TIMEOUT);
    let (method, target) = read_request_line(&mut stream, read_by, cancel)?;
    stream.set_nonblocking(false).ok()?;
    let (path, query) = target.split_once('?').unwrap_or((target.as_str(), ""));
    if method != "GET" || path != "/callback" {
        respond(&mut stream, "404 Not Found", "Not found.");
        return None;
    }
    let params = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect::<HashMap<_, _>>();
    // Another state means another login, such as an old browser tab's, or a
    // page that forged it: it is turned away, and this login waits on.
    if params.get("state").map(String::as_str) != Some(state) {
        respond(
            &mut stream,
            "400 Bad Request",
            "This is not the login DeepAnvil is waiting for. Finish the login DeepAnvil opened most recently.",
        );
        return None;
    }
    // From here the login finishes, unless a cancel came first.
    let outcome = callback_code(name, &params).and_then(|code| {
        if cancel.finish() {
            Ok(code)
        } else {
            Err(cancelled(name))
        }
    });
    match &outcome {
        Ok(_) => respond(
            &mut stream,
            "200 OK",
            "Login complete. You can close this window.",
        ),
        Err(_) => respond(
            &mut stream,
            "400 Bad Request",
            "Login failed. Return to DeepAnvil to see why.",
        ),
    }
    Some(outcome)
}

/// The code a callback with the `state` sent came back with, or why the
/// login failed.
fn callback_code(name: &str, params: &HashMap<String, String>) -> Result<String, String> {
    if let Some(error) = params.get("error") {
        let description = params
            .get("error_description")
            .map(|description| format!(": {}", printable(description)))
            .unwrap_or_default();
        return Err(format!(
            "the authorization server refused the login for MCP server '{name}' ({}){description}",
            printable(error)
        ));
    }
    params
        .get("code")
        .filter(|code| !code.is_empty())
        .cloned()
        .ok_or_else(|| {
            format!("the browser login for MCP server '{name}' came back without a code")
        })
}

/// Reads a request's head from `stream`, which does not block, and returns
/// its method and target: `None` when the head is not whole by `deadline`,
/// or once `cancel` is set. While nothing more has come it sleeps a poll and
/// looks again, as the accept loop does, so a connection that sends nothing
/// keeps a cancelled login waiting a poll at most. A read that waited with a
/// timeout instead would do as much, but Windows leaves a socket whose
/// receive timed out in an indeterminate state, not to be read again.
fn read_request_line(
    stream: &mut TcpStream,
    deadline: Instant,
    cancel: &McpLoginCancel,
) -> Option<(String, String)> {
    let mut head = Vec::new();
    let mut chunk = [0u8; 1024];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let left = deadline.saturating_duration_since(Instant::now());
        if head.len() > MAX_CALLBACK_REQUEST_BYTES || left.is_zero() || cancel.is_cancelled() {
            return None;
        }
        match stream.read(&mut chunk) {
            Ok(0) => return None,
            Ok(read) => head.extend_from_slice(&chunk[..read]),
            // Nothing more yet.
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(CALLBACK_POLL.min(left));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return None,
        }
    }
    let head = String::from_utf8_lossy(&head);
    let mut request_line = head.lines().next()?.split_whitespace();
    Some((
        request_line.next()?.to_string(),
        request_line.next()?.to_string(),
    ))
}

/// Answers with a short page, and closes the connection.
fn respond(stream: &mut TcpStream, status: &str, message: &str) {
    let body =
        format!("<!doctype html><meta charset=\"utf-8\"><title>DeepAnvil</title><p>{message}</p>\n");
    let _ = write!(
        stream,
        "HTTP/1.1 {status}\r\ncontent-type: text/html; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.flush();
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::path::Path;
    use std::sync::mpsc;
    use std::time::Instant;

    use deepanvil_core::config::mcp_credentials::load_mcp_credential;
    use serde_json::json;

    use super::test_server::{
        FIXTURE_WAIT, OAuthTestBehavior, OAuthTestServer, TokenGate, test_browser,
    };
    use super::*;

    fn options(credentials_path: &Path, open_browser: OpenBrowser) -> McpLoginOptions {
        McpLoginOptions {
            callback_timeout: FIXTURE_WAIT,
            ..McpLoginOptions::new(credentials_path.to_path_buf(), open_browser)
        }
    }

    #[test]
    fn login_discovers_registers_and_stores_tokens() {
        let server = OAuthTestServer::start(OAuthTestBehavior::default());
        let home = tempfile::tempdir().expect("temp dir");
        let credentials = home.path().join("mcp-credentials.json");
        let (browser, page) = test_browser();

        login(&server.config("docs"), options(&credentials, browser)).expect("log in");

        assert_eq!(
            server.trail(),
            [
                "POST /mcp",
                "GET /.well-known/oauth-protected-resource/mcp",
                "GET /.well-known/oauth-authorization-server/tenant",
                "POST /register",
                "GET /authorize",
                "POST /token",
            ]
        );
        let probe = &server.requests_to("/mcp")[0];
        assert_eq!(probe.json()["method"], "initialize");
        assert_eq!(probe.header("authorization"), None);

        let registration = &server.requests_to("/register")[0];
        let redirect_uri = registration.json()["redirect_uris"][0]
            .as_str()
            .expect("a redirect uri")
            .to_string();
        assert!(
            redirect_uri.starts_with("http://127.0.0.1:") && redirect_uri.ends_with("/callback"),
            "{redirect_uri}"
        );
        assert_eq!(
            registration.json(),
            json!({
                "client_name": "DeepAnvil",
                "redirect_uris": [redirect_uri],
                "grant_types": ["authorization_code", "refresh_token"],
                "response_types": ["code"],
                "token_endpoint_auth_method": "none"
            })
        );

        let authorization = &server.requests_to("/authorize")[0].query;
        assert_eq!(authorization["response_type"], "code");
        assert_eq!(authorization["client_id"], "registered-client");
        assert_eq!(authorization["redirect_uri"], redirect_uri);
        assert_eq!(authorization["code_challenge_method"], "S256");
        assert_eq!(authorization["code_challenge"].len(), 43);
        assert_eq!(authorization["resource"], server.mcp_url());
        assert_eq!(authorization["scope"], "mcp.read mcp.write");
        assert!(!authorization["state"].is_empty());

        // The server issues tokens only for a verifier that matches the
        // challenge by S256.
        let exchange = server.requests_to("/token")[0].form();
        assert_eq!(exchange["grant_type"], "authorization_code");
        assert_eq!(exchange["code"], "code-1");
        assert_eq!(exchange["redirect_uri"], redirect_uri);
        assert_eq!(exchange["client_id"], "registered-client");
        assert_eq!(exchange["code_verifier"].len(), 64);
        assert_eq!(exchange["resource"], server.mcp_url());

        let credential = load_mcp_credential(&credentials, "docs", &server.mcp_url())
            .expect("read the credentials")
            .expect("a stored login");
        assert_eq!(credential.access_token, "at-1");
        assert_eq!(credential.refresh_token.as_deref(), Some("rt-1"));
        assert_eq!(credential.server_url, server.mcp_url());
        assert_eq!(credential.resource, server.mcp_url());
        assert_eq!(credential.token_endpoint, format!("{}/token", server.url()));
        assert_eq!(credential.client_id, "registered-client");
        assert_eq!(credential.scope.as_deref(), Some("mcp.read mcp.write"));
        assert!(
            credential
                .expires_at
                .is_some_and(|at| at > unix_now() + 3000)
        );
        assert!(
            page.recv_timeout(FIXTURE_WAIT)
                .expect("the callback page")
                .contains("Login complete. You can close this window.")
        );
    }

    #[test]
    fn login_uses_a_configured_client_id_without_registering() {
        let server = OAuthTestServer::start(OAuthTestBehavior::default());
        let home = tempfile::tempdir().expect("temp dir");
        let credentials = home.path().join("mcp-credentials.json");
        let mut config = server.config("docs");
        config.oauth_client_id = Some("configured-client".to_string());
        let (browser, _page) = test_browser();

        login(&config, options(&credentials, browser)).expect("log in");

        assert!(server.requests_to("/register").is_empty());
        assert_eq!(
            server.requests_to("/authorize")[0].query["client_id"],
            "configured-client"
        );
        assert_eq!(
            server.requests_to("/token")[0].form()["client_id"],
            "configured-client"
        );
        let credential = load_mcp_credential(&credentials, "docs", &server.mcp_url())
            .expect("read the credentials")
            .expect("a stored login");
        assert_eq!(credential.client_id, "configured-client");
        assert_eq!(credential.access_token, "at-1");
    }

    #[test]
    fn login_finds_the_resource_metadata_at_the_well_known_url() {
        let server = OAuthTestServer::start(OAuthTestBehavior {
            bare_challenge: true,
            ..Default::default()
        });
        let home = tempfile::tempdir().expect("temp dir");
        let credentials = home.path().join("mcp-credentials.json");
        let (browser, _page) = test_browser();

        login(&server.config("docs"), options(&credentials, browser)).expect("log in");

        assert_eq!(
            server.trail()[..3],
            [
                "POST /mcp",
                "GET /.well-known/oauth-protected-resource",
                "GET /.well-known/oauth-authorization-server/tenant",
            ]
        );
        assert!(
            load_mcp_credential(&credentials, "docs", &server.mcp_url())
                .expect("read the credentials")
                .is_some()
        );
    }

    /// A browser the authorization server sends back to the callback with a
    /// state of its own (`OAuthTestBehavior::wrong_state`), which then comes
    /// back again with the state DeepAnvil sent. It hands back both pages.
    fn browser_with_a_stray_callback() -> (OpenBrowser, std::sync::mpsc::Receiver<String>) {
        let (page_sender, pages) = std::sync::mpsc::channel();
        let browser = move |url: &str| {
            let authorization = url::Url::parse(url).map_err(io::Error::other)?;
            let sent_state = authorization
                .query_pairs()
                .find(|(name, _)| name == "state")
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default();
            std::thread::spawn(move || {
                let Ok(client) = crate::http::blocking_client_builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(FIXTURE_WAIT)
                    .build()
                else {
                    return;
                };
                let Some(stray) =
                    client
                        .get(authorization.as_str())
                        .send()
                        .ok()
                        .and_then(|response| {
                            let location = response.headers().get(reqwest::header::LOCATION)?;
                            url::Url::parse(location.to_str().ok()?).ok()
                        })
                else {
                    return;
                };
                let code = stray
                    .query_pairs()
                    .find(|(name, _)| name == "code")
                    .map(|(_, value)| value.into_owned())
                    .unwrap_or_default();
                let mut right = stray.clone();
                right
                    .query_pairs_mut()
                    .clear()
                    .append_pair("code", &code)
                    .append_pair("state", &sent_state);
                for callback in [stray, right] {
                    let page = client
                        .get(callback.as_str())
                        .send()
                        .and_then(Response::text)
                        .unwrap_or_default();
                    let _ = page_sender.send(page);
                }
            });
            Ok(())
        };
        (Box::new(browser), pages)
    }

    /// A browser that goes to the authorization url, then sends the request
    /// of the callback it is sent back to itself, in two pieces, a few of
    /// the callback's polls apart, as a slow connection might. It hands back
    /// the page it gets.
    fn browser_with_a_slow_callback() -> (OpenBrowser, std::sync::mpsc::Receiver<String>) {
        let (page_sender, page) = std::sync::mpsc::channel();
        let browser = move |url: &str| {
            let url = url.to_string();
            std::thread::spawn(move || {
                let Ok(client) = crate::http::blocking_client_builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(FIXTURE_WAIT)
                    .build()
                else {
                    return;
                };
                let Some(callback) = client.get(&url).send().ok().and_then(|response| {
                    let location = response.headers().get(reqwest::header::LOCATION)?;
                    url::Url::parse(location.to_str().ok()?).ok()
                }) else {
                    return;
                };
                let Ok(mut stream) =
                    TcpStream::connect(("127.0.0.1", callback.port().unwrap_or_default()))
                else {
                    return;
                };
                let _ = stream.set_read_timeout(Some(FIXTURE_WAIT));
                let request = format!(
                    "GET {}?{} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
                    callback.path(),
                    callback.query().unwrap_or_default()
                );
                let (first, rest) = request.split_at(request.len() / 2);
                let _ = stream.write_all(first.as_bytes());
                std::thread::sleep(CALLBACK_POLL * 5);
                let _ = stream.write_all(rest.as_bytes());
                let mut text = String::new();
                let _ = stream.read_to_string(&mut text);
                let _ = page_sender.send(text);
            });
            Ok(())
        };
        (Box::new(browser), page)
    }

    #[test]
    fn a_callback_that_arrives_in_pieces_is_read_whole() {
        let server = OAuthTestServer::start(OAuthTestBehavior::default());
        let home = tempfile::tempdir().expect("temp dir");
        let credentials = home.path().join("mcp-credentials.json");
        let (browser, page) = browser_with_a_slow_callback();

        login(&server.config("docs"), options(&credentials, browser)).expect("log in");

        let page = page.recv_timeout(FIXTURE_WAIT).expect("the callback page");
        assert!(page.starts_with("HTTP/1.1 200 OK"), "{page}");
        assert!(page.contains("Login complete."), "{page}");
        assert!(
            load_mcp_credential(&credentials, "docs", &server.mcp_url())
                .expect("read the credentials")
                .is_some()
        );
    }

    #[test]
    fn a_callback_with_another_state_is_turned_away_and_the_login_waits_on() {
        let server = OAuthTestServer::start(OAuthTestBehavior {
            wrong_state: true,
            ..Default::default()
        });
        let home = tempfile::tempdir().expect("temp dir");
        let credentials = home.path().join("mcp-credentials.json");
        let (browser, pages) = browser_with_a_stray_callback();

        login(&server.config("docs"), options(&credentials, browser))
            .expect("the callback with the state DeepAnvil sent logs in");

        let stray = pages.recv_timeout(FIXTURE_WAIT).expect("the stray page");
        assert!(
            stray.contains("This is not the login DeepAnvil is waiting for"),
            "{stray}"
        );
        let right = pages.recv_timeout(FIXTURE_WAIT).expect("the login page");
        assert!(right.contains("Login complete."), "{right}");
        assert_eq!(server.requests_to("/token").len(), 1);
        assert!(
            load_mcp_credential(&credentials, "docs", &server.mcp_url())
                .expect("read the credentials")
                .is_some()
        );
    }

    #[test]
    fn login_times_out_when_no_callback_arrives() {
        let server = OAuthTestServer::start(OAuthTestBehavior::default());
        let home = tempfile::tempdir().expect("temp dir");
        let port = free_port();
        let mut config = server.config("docs");
        config.oauth_callback_port = Some(port);
        let options = McpLoginOptions {
            callback_timeout: Duration::from_millis(200),
            ..McpLoginOptions::new(
                home.path().join("mcp-credentials.json"),
                Box::new(|_: &str| Ok(())),
            )
        };
        let started = Instant::now();

        let error = login(&config, options).expect_err("no browser comes back");

        assert_eq!(
            error,
            "timed out waiting for the browser login for MCP server 'docs'"
        );
        assert!(started.elapsed() < FIXTURE_WAIT, "{:?}", started.elapsed());
        assert_eq!(
            server.requests_to("/register")[0].json()["redirect_uris"][0],
            format!("http://127.0.0.1:{port}/callback")
        );
        assert_freed(port);
    }

    /// Asserts that the login has let `port` go. A process another test
    /// launches as the login ends holds a copy of the login's socket until
    /// its launch is done, so the port can stay taken a moment longer.
    fn assert_freed(port: u16) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while let Err(error) = TcpListener::bind(("127.0.0.1", port)) {
            assert!(
                Instant::now() < deadline,
                "the callback port is still taken: {error}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// A port nothing listens on, for a login's callback.
    fn free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("find a free port")
            .port()
    }

    /// Logs in to `config` on a thread of its own, with a browser that opens
    /// and never comes back, so the login waits for the callback until
