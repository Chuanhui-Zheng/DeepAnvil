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
