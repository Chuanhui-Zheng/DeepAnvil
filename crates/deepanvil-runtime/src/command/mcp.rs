use std::collections::HashMap;
use std::io::{self, Write};
use std::path::Path;

use deepanvil_core::mcp_types::{McpServerConfig, McpTransportKind};
use deepanvil_mcp::McpAuthKind;
use deepanvil_mcp::oauth::OpenBrowser;

/// A request to add, list, show, remove, log in to, or log out of an MCP
/// server in the user config.
#[derive(Clone, Debug)]
pub enum McpCommandRequest {
    Add(McpAddRequest),
    List { json: bool },
    Get { name: String, json: bool },
    Remove { name: String },
    Login { name: String },
    Logout { name: String },
}

/// Raw, unvalidated fields for `deepanvil mcp add`. String and list fields carry
/// CLI input verbatim; `run`/`run_in_with_browser` validate and parse them.
#[derive(Clone, Debug, Default)]
pub struct McpAddRequest {
    pub name: String,
    pub transport: Option<String>,
    pub env: Vec<String>,
    pub url: Option<String>,
    pub headers: Vec<String>,
    pub bearer_token_env_var: Option<String>,
    pub client_id: Option<String>,
    pub callback_port: Option<u16>,
    pub command: Vec<String>,
}

/// Run an `deepanvil mcp` request against the resolved DeepAnvil configuration
/// directory, reading and writing real process stdio.
///
/// For `Login`, the browser opener prints the two lines the brief specifies
/// before opening the url: `deepanvil_mcp::oauth::login` silently ignores an
/// opener error and keeps waiting for the callback, so the CLI itself is the
/// only place that ever prints the authorization url for the user to open by
/// hand. The closure prints straight to the process's own stdout rather than
/// through the `stdout` writer threaded through [`run_in_with_browser`]:
/// `OpenBrowser` is `Send` with no borrowed lifetime, so it cannot capture a
/// lock scoped to this function.
pub fn run(request: McpCommandRequest) -> i32 {
    let mut stdout = std::io::stdout().lock();
    let mut stderr = std::io::stderr().lock();
    let Some(config_dir) = deepanvil_core::config::file::config_dir() else {
        return fail(
            &mut stderr,
            "could not resolve the DeepAnvil configuration directory",
        );
    };
    let credentials_path =
        config_dir.join(deepanvil_core::config::mcp_credentials::MCP_CREDENTIALS_FILE);
    let open_browser = login_browser_opener(&request);
    run_in_with_browser(
        &config_dir,
        &credentials_path,
        request,
        &mut stdout,
        &mut stderr,
        open_browser,
    )
}

/// The browser opener [`run`] passes to [`run_in_with_browser`]: for a
/// `Login` request it prints the brief's two lines before handing `url` to
/// `deepanvil_platform::process::open_url`. Every other request never calls
/// `login`, so `open_browser` is never invoked for them and its body does
/// not matter.
fn login_browser_opener(request: &McpCommandRequest) -> OpenBrowser {
    let name = match request {
        McpCommandRequest::Login { name } => name.clone(),
        _ => String::new(),
    };
    Box::new(move |url: &str| {
        println!("Opening your browser to log in to MCP server {name}.");
        println!("If it does not open, visit: {url}");
        deepanvil_platform::process::open_url(url)
    })
}

/// Run an `deepanvil mcp` request against `config_dir` and `credentials_path`,
/// writing to the given streams and, for `Login`, opening the authorization
/// url with `open_browser`. Exposed separately from [`run`] so tests can
/// point it at a temporary directory, capture output, and drive the browser
/// step with a fixture instead of a real browser.
pub fn run_in_with_browser(
    config_dir: &Path,
    credentials_path: &Path,
    request: McpCommandRequest,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
    open_browser: OpenBrowser,
) -> i32 {
    match request {
        McpCommandRequest::Add(request) => add(config_dir, request, stdout, stderr),
        McpCommandRequest::List { json } => {
            list(config_dir, credentials_path, json, stdout, stderr)
        }
        McpCommandRequest::Get { name, json } => {
            get(config_dir, credentials_path, &name, json, stdout, stderr)
        }
        McpCommandRequest::Remove { name } => {
            remove(config_dir, credentials_path, &name, stdout, stderr)
        }
        McpCommandRequest::Login { name } => login(
            config_dir,
            credentials_path,
            &name,
            stdout,
            stderr,
            open_browser,
        ),
        McpCommandRequest::Logout { name } => {
            logout(config_dir, credentials_path, &name, stdout, stderr)
        }
    }
}

fn add(
    config_dir: &Path,
    request: McpAddRequest,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> i32 {
    let server = match build_server(request) {
        Ok(server) => server,
        Err((_, message)) => return fail(stderr, &message),
    };
    match deepanvil_core::config::user_edit::add_user_mcp_server_in(config_dir, &server) {
        Ok(path) => success(
            stdout,
            format_args!("added MCP server {} to {}", server.name, path.display()),
        ),
        Err(error) => fail(stderr, &error.to_string()),
    }
}

/// Lists the servers whose entries load, and names each entry that does
/// not, on stderr, which then makes `list` fail: the runtime does not load
/// a config with such an entry at all.
fn list(
    config_dir: &Path,
    credentials_path: &Path,
    json: bool,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> i32 {
    let listed = match deepanvil_core::config::user_edit::list_user_mcp_servers_in(config_dir) {
        Ok(listed) => listed,
        Err(error) => return fail(stderr, &error.to_string()),
    };
    let code = list_servers(&listed, credentials_path, json, stdout, stderr);
    for entry in &listed.invalid {
        fail(stderr, &entry.message);
    }
    if listed.invalid.is_empty() { code } else { 1 }
}

/// Writes `listed`'s servers, as JSON or a line each.
fn list_servers(
    listed: &deepanvil_core::config::user_edit::UserMcpServers,
    credentials_path: &Path,
    json: bool,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> i32 {
    let servers = &listed.servers;
    if json {
        let mut entries = Vec::with_capacity(servers.len());
        for server in servers {
            match to_json(server, credentials_path) {
                Ok(entry) => entries.push(entry),
                Err(error) => return fail(stderr, &error.to_string()),
            }
        }
        return write_json(stdout, stderr, &entries);
    }
    if servers.is_empty() && listed.invalid.is_empty() {
        return success(
            stdout,
            format_args!("no MCP servers configured in {}", listed.path.display()),
        );
    }
    for server in servers {
        let target = server_target(server);
        let transport = transport_str(&server.transport);
        let auth = match auth_status(server, credentials_path) {
            Ok(auth) => auth,
            Err(error) => return fail(stderr, &error.to_string()),
        };
        let line = if server.disabled {
            format!("{}\t{transport}\t{target}\tdisabled\t{auth}", server.name)
        } else {
            format!("{}\t{transport}\t{target}\t{auth}", server.name)
        };
        if writeln!(stdout, "{line}").is_err() {
            return 1;
        }
    }
    0
}

fn get(
    config_dir: &Path,
    credentials_path: &Path,
    name: &str,
    json: bool,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> i32 {
    let server = match find_configured_server(config_dir, name) {
        Ok(server) => server,
        Err(message) => return fail(stderr, &message),
    };
    if json {
        return match to_json(&server, credentials_path) {
            Ok(entry) => write_json(stdout, stderr, &entry),
            Err(error) => fail(stderr, &error.to_string()),
        };
    }
    let auth = match auth_status(&server, credentials_path) {
        Ok(auth) => auth,
        Err(error) => return fail(stderr, &error.to_string()),
    };
    print_server_text(stdout, &server, &auth)
}

fn remove(
    config_dir: &Path,
    credentials_path: &Path,
    name: &str,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> i32 {
    let path = match deepanvil_core::config::user_edit::remove_user_mcp_server_in(config_dir, name) {
        Ok(path) => path,
        Err(error) => return fail(stderr, &error.to_string()),
    };
    // The config entry is already gone at this point: a failure below is
    // reported, but it cannot be undone by leaving the config unchanged.
    match deepanvil_core::config::mcp_credentials::delete_mcp_credential(credentials_path, name) {
        Ok(_) => success(
            stdout,
            format_args!("removed MCP server {name} from {}", path.display()),
        ),
        Err(error) => fail(
            stderr,
            &format!(
                "removed MCP server '{name}' from {}, but failed to delete its saved login: {error}",
                path.display()
            ),
        ),
    }
}

fn login(
    config_dir: &Path,
    credentials_path: &Path,
    name: &str,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
    open_browser: OpenBrowser,
) -> i32 {
    let server = match find_configured_server(config_dir, name) {
        Ok(server) => server,
        Err(message) => return fail(stderr, &message),
    };
    if McpAuthKind::of(&server) != McpAuthKind::OAuth {
        return fail(
            stderr,
            &format!("MCP server '{name}' does not use OAuth login"),
        );
    }
    let options =
        deepanvil_mcp::oauth::McpLoginOptions::new(credentials_path.to_path_buf(), open_browser);
    match deepanvil_mcp::oauth::login(&server, options) {
        Ok(()) => success(stdout, format_args!("logged in to MCP server {name}")),
        Err(error) => fail(stderr, &error),
    }
}

fn logout(
    config_dir: &Path,
    credentials_path: &Path,
    name: &str,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> i32 {
    if let Err(message) = find_configured_server(config_dir, name) {
        return fail(stderr, &message);
    }
    match deepanvil_core::config::mcp_credentials::delete_mcp_credential(credentials_path, name) {
        Ok(true) => success(stdout, format_args!("logged out of MCP server {name}")),
        Ok(false) => fail(stderr, &format!("MCP server '{name}' is not logged in")),
        Err(error) => fail(stderr, &error.to_string()),
    }
}

/// The configured server named `name`; for an entry by that name that does
/// not load, what is wrong with it; or the "no MCP server named" error that
/// `get`, `remove`, `login`, and `logout` all report the same way for one
/// that does not exist. Another entry that does not load is no matter.
fn find_configured_server(config_dir: &Path, name: &str) -> Result<McpServerConfig, String> {
    let listed = deepanvil_core::config::user_edit::list_user_mcp_servers_in(config_dir)
        .map_err(|error| error.to_string())?;
    if let Some(server) = listed
        .servers
        .into_iter()
        .find(|server| server.name == name)
    {
        return Ok(server);
    }
    match listed
        .invalid
        .into_iter()
        .find(|entry| entry.name.as_deref() == Some(name))
    {
        Some(entry) => Err(entry.message),
        None => Err(format!(
            "no MCP server named '{name}' in {}",
            listed.path.display()
        )),
    }
}

/// The auth status shown in `list`'s trailing column, `get`'s `auth:` line,
/// and the `--json` `auth` field. Computed from configuration and the
/// credentials file alone — this never connects to the server.
fn auth_status(server: &McpServerConfig, credentials_path: &Path) -> io::Result<String> {
    Ok(match McpAuthKind::of(server) {
        McpAuthKind::Stdio => "-".to_string(),
        McpAuthKind::StaticHeader => "static header".to_string(),
        McpAuthKind::BearerEnvVar(variable) => format!("bearer: ${variable}"),
        McpAuthKind::OAuth => {
            let url = server.url.as_deref().unwrap_or_default();
            let logged_in = deepanvil_core::config::mcp_credentials::load_mcp_credential(
                credentials_path,
                &server.name,
                url,
            )?
            .is_some();
            if logged_in {
                "oauth: logged in".to_string()
            } else {
                "oauth: not logged in".to_string()
            }
        }
    })
}

/// Validate and translate raw `deepanvil mcp add` input into a server
/// configuration. A non-empty `command` always means a stdio server; a bare
/// `url` is remote, with `transport` selecting `http` (the default) or
/// `sse`.
///
/// clap's derived `ArgGroup` enforces that exactly one of `--url` or a
/// trailing command is given (see `McpAddArgs` in `src/cli.rs`), but clap's
/// `requires` relation does not fire for an argument that is itself an
/// `ArgGroup` member, so `--header`, `--bearer-token-env-var`, `--client-id`,
/// and `--callback-port` cannot lean on `requires = "url"` there. This
/// function is the actual enforcement point for "these need --url".
pub fn build_server(request: McpAddRequest) -> Result<McpServerConfig, (&'static str, String)> {
    deepanvil_core::config::user_edit::validate_mcp_server_name(&request.name)
        .map_err(|error| ("Name", error))?;
    if request.command.is_empty() && request.url.is_none() {
        return Err((
            "Command",
            "either a command or --url is required".to_string(),
        ));
    }

    let env = parse_key_value_pairs(&request.env, '=', "--env", "KEY=VALUE")
        .map_err(|error| ("Env var", error))?;

    if let Some((command, args)) = request.command.split_first() {
        if command.trim().is_empty() {
            return Err(("Command", "Enter a command.".into()));
        }
        if request.url.is_some() {
            return Err(("Command", "Choose either a command or a URL.".into()));
        }
        require_absent(&request.headers, "--header").map_err(|error| ("Command", error))?;
        require_absent(&request.bearer_token_env_var, "--bearer-token-env-var")
            .map_err(|error| ("Command", error))?;
        require_absent(&request.client_id, "--client-id").map_err(|error| ("Command", error))?;
        require_absent(&request.callback_port, "--callback-port")
            .map_err(|error| ("Command", error))?;
        return Ok(McpServerConfig {
            name: request.name,
            transport: McpTransportKind::Stdio,
            command: Some(command.clone()),
            args: args.to_vec(),
            env,
            ..McpServerConfig::default()
        });
    }

    let transport = match request.transport.as_deref() {
        None | Some("http") => McpTransportKind::Http,
        Some("sse") => McpTransportKind::Sse,
        Some(value) => {
            return Err((
                "Transport",
                format!("invalid --transport value '{value}': expected 'http' or 'sse'"),
            ));
        }
    };
    let url = request
        .url
        .as_deref()
        .and_then(|url| reqwest::Url::parse(url).ok())
        .filter(|url| matches!(url.scheme(), "http" | "https") && url.has_host())
        .ok_or_else(|| ("URL", "Enter an HTTP or HTTPS URL.".into()))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err((
            "URL",
            "Remove credentials from the URL. Use a token from the environment instead.".into(),
        ));
    }
    if request.bearer_token_env_var.as_deref().is_some_and(|name| {
        name.is_empty()
            || name.chars().any(|character| {
                character.is_whitespace() || character == '=' || character.is_control()
            })
    }) {
        return Err(("Env var", "Enter an environment variable name.".into()));
    }
    let headers = parse_key_value_pairs(&request.headers, ':', "--header", "'Name: value'")
        .map_err(|error| ("Headers", error))?
        .into_iter()
        .map(|(name, value)| (name, value.trim().to_string()))
        .collect();

    Ok(McpServerConfig {
        name: request.name,
        transport,
        url: request.url,
        env,
        headers,
        bearer_token_env_var: request.bearer_token_env_var,
        oauth_client_id: request.client_id,
        oauth_callback_port: request.callback_port,
        ..McpServerConfig::default()
    })
}

/// Parse `KEY=VALUE`-shaped entries (env: `=`, header: `:`), reporting the
/// first malformed one with `flag`'s name and `expected`'s format hint.
fn parse_key_value_pairs(
    entries: &[String],
    separator: char,
    flag: &str,
    expected: &str,
) -> Result<HashMap<String, String>, String> {
    let mut map = HashMap::new();
    for entry in entries {
        match entry.split_once(separator) {
            Some((key, value)) => {
                map.insert(key.to_string(), value.to_string());
            }
            None => {
                return Err(format!(
                    "invalid {flag} value '{entry}': expected {expected}"
                ));
            }
        }
    }
    Ok(map)
}

/// Reject a `--url`-only option carried by a stdio (`command`-based) add
/// request. clap cannot enforce this itself (see `build_server`'s doc
/// comment), so this is the real check.
fn require_absent(value: &impl IsAbsent, flag: &str) -> Result<(), String> {
    if value.is_absent() {
        Ok(())
    } else {
        Err(format!("{flag} requires --url"))
    }
}

/// Whether a `McpAddRequest` field carrying optional CLI input was left
/// unset, used by [`require_absent`] across `Vec`, `Option<String>`, and
/// `Option<u16>` fields alike.
trait IsAbsent {
    fn is_absent(&self) -> bool;
}

impl IsAbsent for Vec<String> {
    fn is_absent(&self) -> bool {
        self.is_empty()
    }
}

impl<T> IsAbsent for Option<T> {
    fn is_absent(&self) -> bool {
        self.is_none()
    }
}

/// The `list` command's target column: a stdio server's command and its
/// arguments, joined with single spaces and no quoting, or a remote
/// server's url.
fn server_target(server: &McpServerConfig) -> String {
    match &server.command {
        Some(command) => {
            let mut parts = vec![command.clone()];
            parts.extend(server.args.iter().cloned());
            parts.join(" ")
        }
        None => server.url.clone().unwrap_or_default(),
    }
}

fn print_server_text(stdout: &mut impl Write, server: &McpServerConfig, auth: &str) -> i32 {
    let lines = [
        format!("name: {}", server.name),
        format!("transport: {}", transport_str(&server.transport)),
        format!("command: {}", server.command.as_deref().unwrap_or("-")),
        format!("args: {}", join_or_dash(&server.args)),
        format!("url: {}", server.url.as_deref().unwrap_or("-")),
        format!("env: {}", keys_or_dash(&server.env)),
        format!("headers: {}", keys_or_dash(&server.headers)),
        format!(
            "bearer_token_env_var: {}",
            server.bearer_token_env_var.as_deref().unwrap_or("-")
        ),
        format!(
            "oauth_client_id: {}",
            server.oauth_client_id.as_deref().unwrap_or("-")
        ),
        format!(
            "oauth_callback_port: {}",
            opt_to_string(server.oauth_callback_port)
        ),
        format!(
            "startup_timeout_ms: {}",
            opt_to_string(server.startup_timeout_ms)
        ),
        format!("tool_timeout_ms: {}", opt_to_string(server.tool_timeout_ms)),
        format!(
            "enabled_tools: {}",
            list_or_dash(server.enabled_tools.as_deref())
        ),
        format!(
            "disabled_tools: {}",
            list_or_dash(server.disabled_tools.as_deref())
        ),
        format!("disabled: {}", server.disabled),
        format!("auth: {auth}"),
    ];
    for line in lines {
        if writeln!(stdout, "{line}").is_err() {
            return 1;
        }
    }
    0
}

fn join_or_dash(values: &[String]) -> String {
    if values.is_empty() {
        "-".to_string()
    } else {
        values.join(" ")
    }
}

/// A tool filter as `get` prints it: `-` when it is not set, and `none` when
/// it is set to an empty list, which for `enabled_tools` enables no tool.
fn list_or_dash(values: Option<&[String]>) -> String {
    match values {
        Some([]) => "none".to_string(),
        Some(values) => values.join(","),
        None => "-".to_string(),
    }
}

fn keys_or_dash(map: &HashMap<String, String>) -> String {
    if map.is_empty() {
        "-".to_string()
    } else {
        sorted_keys(map).join(",")
    }
}

fn opt_to_string<T: std::fmt::Display>(value: Option<T>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "-".to_string())
}

fn sorted_keys(map: &HashMap<String, String>) -> Vec<String> {
    let mut keys: Vec<String> = map.keys().cloned().collect();
    keys.sort();
    keys
}

fn non_empty(values: Vec<String>) -> Option<Vec<String>> {
    if values.is_empty() {
        None
    } else {
        Some(values)
    }
}

/// The `--json` shape for one server: field names are snake_case, and every
/// value that would be redacted or "-" in text mode is `null`. `auth` is
/// never redacted — it is a status word, never a secret.
#[derive(serde::Serialize)]
struct McpServerJson {
    name: String,
    transport: &'static str,
    command: Option<String>,
    args: Option<Vec<String>>,
    url: Option<String>,
    env_keys: Option<Vec<String>>,
    header_names: Option<Vec<String>>,
    bearer_token_env_var: Option<String>,
    oauth_client_id: Option<String>,
    oauth_callback_port: Option<u16>,
    startup_timeout_ms: Option<u64>,
    tool_timeout_ms: Option<u64>,
    enabled_tools: Option<Vec<String>>,
    disabled_tools: Option<Vec<String>>,
    disabled: bool,
    auth: String,
}

fn to_json(server: &McpServerConfig, credentials_path: &Path) -> io::Result<McpServerJson> {
    Ok(McpServerJson {
        name: server.name.clone(),
        transport: transport_str(&server.transport),
        command: server.command.clone(),
        args: non_empty(server.args.clone()),
        url: server.url.clone(),
        env_keys: non_empty(sorted_keys(&server.env)),
        header_names: non_empty(sorted_keys(&server.headers)),
        bearer_token_env_var: server.bearer_token_env_var.clone(),
        oauth_client_id: server.oauth_client_id.clone(),
        oauth_callback_port: server.oauth_callback_port,
        startup_timeout_ms: server.startup_timeout_ms,
        tool_timeout_ms: server.tool_timeout_ms,
        enabled_tools: server.enabled_tools.clone(),
        disabled_tools: server.disabled_tools.clone(),
        disabled: server.disabled,
        auth: auth_status(server, credentials_path)?,
    })
}

fn write_json(
    stdout: &mut impl Write,
    stderr: &mut impl Write,
    value: &impl serde::Serialize,
) -> i32 {
    match serde_json::to_string_pretty(value) {
        Ok(text) => success(stdout, format_args!("{text}")),
        Err(error) => fail(stderr, &error.to_string()),
    }
}

fn transport_str(transport: &McpTransportKind) -> &'static str {
    match transport {
        McpTransportKind::Stdio => "stdio",
        McpTransportKind::Sse => "sse",
        McpTransportKind::Http => "http",
    }
}

fn success(writer: &mut impl Write, args: std::fmt::Arguments<'_>) -> i32 {
    if writeln!(writer, "{args}").is_ok() {
        0
    } else {
        1
    }
}
