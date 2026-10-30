//! What `/mcp`'s reconnect, log in and log out do. Each runs on a worker of
//! its own, off the UI thread and the action dispatcher: a reconnect takes
//! up to the server's startup timeout, and a login waits for the browser
//! for up to five minutes. Each says how it went in notices, and ends with
//! `McpActionFinished`, which lets `/mcp` act on the server again. They act
//! on the MCP servers in view when they get to them: before the first
//! message, those that started with the TUI; after, the thread's, which are
//! the same ones once the thread has taken them.

use std::io;
use std::path::{Path, PathBuf};

use crossbeam_channel::Sender;
use deepanvil_core::config::mcp_credentials::delete_mcp_credential;
use deepanvil_core::mcp_types::McpServerConfig;
use deepanvil_mcp::oauth::{McpLoginCancel, McpLoginOptions, OpenBrowser};
use deepanvil_runtime::runtime_host::RuntimeThreadHandle;

use crate::prestart_mcp::McpServers;
use crate::protocol::{TuiEvent, UserAction};
use crate::surface_projection::{McpCatalogView, McpServerStatusView};

const NO_CONFIG_DIR: &str = "could not resolve the DeepAnvil configuration directory";

/// Why there is nothing to reconnect: no thread, and no MCP servers that
/// started with the TUI, as while a thread is taking them over.
const MCP_SERVERS_UNAVAILABLE: &str = "the conversation is unavailable";

/// A `/mcp` action whose worker could not start. Nothing else frees its
/// server, so the caller must deliver `McpActionFinished` for it.
#[derive(Debug)]
pub(crate) struct McpActionNotStarted {
    /// The catalog's name for the server.
    pub(crate) server: String,
    /// Why, for the user.
    pub(crate) notice: String,
}

/// Starts `action`, a `McpReconnect`, `McpLogin` or `McpLogout`, on a
/// worker of its own, on the MCP servers `servers` gives when the action
/// gets to them, saving and deleting logins in `credentials_path`. Closing
/// `/mcp` does not stop it.
pub(crate) fn spawn_mcp_server_action(
    action: UserAction,
    servers: impl Fn() -> Option<McpServers> + Send + 'static,
    credentials_path: Option<PathBuf>,
    event_tx: Sender<TuiEvent>,
) -> Result<(), McpActionNotStarted> {
    let Some(name) = action_server_name(&action).map(str::to_string) else {
        return Ok(());
    };
    std::thread::Builder::new()
        .name("deepanvil-tui-mcp-action".to_string())
        .spawn(move || {
            run_mcp_server_worker(
                action,
                &servers,
                credentials_path.as_deref(),
                &event_tx,
                |server, cancel| {
                    log_in_with_browser(server, cancel, credentials_path.as_deref(), &event_tx)
                },
            );
        })
        .map(|_| ())
        .map_err(|error| McpActionNotStarted {
            server: deepanvil_mcp::canonical_server_name(&name),
            notice: format!("failed to start the MCP action for {name}: {error}"),
        })
}

/// The name `action` gives its server: the config name, or the catalog's.
fn action_server_name(action: &UserAction) -> Option<&str> {
    match action {
        UserAction::McpReconnect { server } | UserAction::McpLogout { server } => Some(server),
        UserAction::McpLogin { server, .. } => Some(&server.name),
        _ => None,
    }
}

/// A worker's whole run: `action`, then `McpActionFinished` for its server,
/// however the action ends, a panic included.
fn run_mcp_server_worker(
    action: UserAction,
    servers: &dyn Fn() -> Option<McpServers>,
    credentials_path: Option<&Path>,
    event_tx: &Sender<TuiEvent>,
    log_in: impl FnOnce(&McpServerConfig, &McpLoginCancel) -> Result<(), String>,
) {
    let Some(name) = action_server_name(&action) else {
        return;
    };
    let _finished = FinishOnDrop {
        event_tx: event_tx.clone(),
        server: deepanvil_mcp::canonical_server_name(name),
    };
    run_mcp_server_action(action, servers, credentials_path, event_tx, log_in);
}

/// Sends `McpActionFinished` for `server` when dropped, which frees the
/// server in `/mcp` on every way out of a worker, unwinding included.
struct FinishOnDrop {
    event_tx: Sender<TuiEvent>,
    server: String,
}

impl Drop for FinishOnDrop {
    fn drop(&mut self) {
        // A worker's own thread may wait for room in the event channel.
        let _ = self.event_tx.send(TuiEvent::McpActionFinished {
            server: std::mem::take(&mut self.server),
        });
    }
}

/// Runs `action` on the MCP servers `servers` gives when it gets to them,
/// logging in with `log_in`, which a login's cancel flag stops, and deleting
/// logins from `credentials_path`.
fn run_mcp_server_action(
    action: UserAction,
    servers: &dyn Fn() -> Option<McpServers>,
    credentials_path: Option<&Path>,
    event_tx: &Sender<TuiEvent>,
    log_in: impl FnOnce(&McpServerConfig, &McpLoginCancel) -> Result<(), String>,
) {
    let notice = |text: String| {
        let _ = event_tx.send(TuiEvent::Notice(text));
    };
    // Asked for only now: a login started before the first message may end
    // after it, when the thread has the servers.
    let reconnect = |server: &str| reconnect_on(servers(), server);
    match action {
        UserAction::McpReconnect { server } => notice(reconnect(&server)),
        UserAction::McpLogin { server, cancel } => log_in_then_reconnect(
            &server.name,
            || log_in(&server, &cancel),
            || reconnect(&server.name),
            &cancel,
            &notice,
        ),
        UserAction::McpLogout { server } => {
            log_out_then_reconnect(&server, credentials_path, || reconnect(&server), &notice)
        }
        _ => {}
    }
}

/// Reconnects `server` (its config or catalog name) on `servers`, and says
/// what that left it as.
fn reconnect_on(servers: Option<McpServers>, server: &str) -> String {
    match servers {
        Some(McpServers::Thread(thread)) => reconnect_on_thread(&thread, server),
        Some(McpServers::Prestarted(registry)) => reconnect_prestarted(&registry, server),
        None => reconnect_failed(server, MCP_SERVERS_UNAVAILABLE),
    }
}

/// Reconnects `server` on the MCP servers of `thread`, through its typed
/// surface, and says what that left it as.
fn reconnect_on_thread(thread: &RuntimeThreadHandle, server: &str) -> String {
    let surface = thread.typed_surface();
    match crate::surface_client::reconnect_mcp_server(&surface, server) {
        Ok(status) => {
            let status = McpServerStatusView::from_surface(&status);
            // The catalog the reconnect published counts the server's tools.
            let tools = (status == McpServerStatusView::Connected)
                .then(|| crate::surface_client::read_snapshot(&surface).ok())
                .flatten()
                .map(|snapshot| {
                    McpCatalogView::from_surface(&snapshot.mcp_catalog)
                        .server_tools(&deepanvil_mcp::canonical_server_name(server))
                        .count()
                });
            status_notice(server, &status, tools)
        }
        Err(error) => reconnect_failed(server, &error),
    }
}

/// Reconnects `server` (its config or catalog name) on the MCP servers that
/// started with the TUI, and says what that left it as, as the thread's
/// catalog would (see [`reconnect_notice`]).
fn reconnect_prestarted(registry: &deepanvil_mcp::McpRegistry, server: &str) -> String {
    let result = registry.reconnect_server(server);
    let name = deepanvil_mcp::canonical_server_name(server);
    // A reconnect a newer one overtook fails with what its stopped attempt
    // hit, such as "MCP server closed stdout": the server is the newer one's
    // to connect, and how it ends up is waited for. Each request of that
    // attempt is bounded by the server's startup timeout.
    if result.is_err() {
        while registry
            .server_statuses()
            .iter()
            .any(|status| status.name == name && status.state == deepanvil_mcp::McpServerState::Starting)
        {
            std::thread::sleep(OVERTAKEN_RECONNECT_POLL);
        }
    }
    reconnect_notice(server, &McpCatalogView::from_registry(registry), result)
}

/// What a reconnect of `server` (its config or catalog name) that ended
/// with `result` says, `catalog` being how the servers stand after it: the
/// status the catalog gives the server, with its tools. For a server the
/// catalog does not list, such as a name no server has, it is what the
/// reconnect itself came to.
fn reconnect_notice(server: &str, catalog: &McpCatalogView, result: Result<(), String>) -> String {
    let name = deepanvil_mcp::canonical_server_name(server);
    match catalog.servers.iter().find(|listed| listed.name == name) {
        Some(listed) => status_notice(
            server,
            &listed.status,
            Some(catalog.server_tools(&name).count()),
        ),
        None => {
            let status = match result {
                Ok(()) => McpServerStatusView::Connected,
                Err(error) => McpServerStatusView::Failed(error),
            };
            status_notice(server, &status, None)
        }
    }
}

/// What became of accepting a changed MCP tool's new definition in `/mcp`.
pub(crate) struct DefinitionAcceptance {
    /// What the person reads.
    pub(crate) notice: String,
    /// The definition `/mcp` showed is trusted now.
    pub(crate) accepted: bool,
}

/// Trusts the new definition of `tool`, an MCP tool on `servers` whose
/// definition changed (`mcp__<server>__<tool>`), if it is still the one
/// `/mcp` showed (`digest`), and says how that went. The `/mcp` list loses
/// the tool's mark with the next MCP catalog; a definition that changed
/// again keeps it, with the newer change.
pub(crate) fn accept_tool_definition(
    servers: Option<McpServers>,
    tool: &str,
    digest: &str,
) -> DefinitionAcceptance {
    let accepted = match servers {
        Some(McpServers::Thread(thread)) => {
            thread.mcp_registry().confirm_shown_definition(tool, digest)
        }
        Some(McpServers::Prestarted(registry)) => registry.confirm_shown_definition(tool, digest),
        None => Err(MCP_SERVERS_UNAVAILABLE.to_string()),
    };
    let confirmed = matches!(accepted, Ok(deepanvil_mcp::McpDefinitionConfirmation::Confirmed));
    let notice = match accepted {
        Ok(deepanvil_mcp::McpDefinitionConfirmation::Confirmed) => {
            format!("accepted the new definition of MCP tool {tool}")
        }
        Ok(deepanvil_mcp::McpDefinitionConfirmation::ChangedAgain) => format!(
            "the definition of MCP tool {tool} changed again; \
             review the new change before accepting it"
        ),
        Ok(deepanvil_mcp::McpDefinitionConfirmation::AlreadyTrusted) => format!(
            "MCP tool {tool} is back to the definition you already trust; \
             there is nothing to accept"
        ),
        Err(error) => format!("failed to accept the new definition of MCP tool {tool}: {error}"),
    };
    DefinitionAcceptance {
        notice,
        accepted: confirmed,
    }
}

/// How often a reconnect a newer one overtook looks at how the server
/// stands.
const OVERTAKEN_RECONNECT_POLL: std::time::Duration = std::time::Duration::from_millis(25);

/// Logs in to `server` in the browser, saving the tokens in
/// `credentials_path` under its config name, as `deepanvil mcp login` does,
/// until `cancel` is set: a login waiting for the browser then stops, and
/// frees its callback's port.
fn log_in_with_browser(
    server: &McpServerConfig,
    cancel: &McpLoginCancel,
    credentials_path: Option<&Path>,
    event_tx: &Sender<TuiEvent>,
) -> Result<(), String> {
    let credentials_path = credentials_path.ok_or(NO_CONFIG_DIR)?.to_path_buf();
    let open_browser = browser_opener(
        deepanvil_mcp::canonical_server_name(&server.name),
        event_tx.clone(),
        deepanvil_platform::process::open_url,
    );
    deepanvil_mcp::oauth::login(
        server,
        McpLoginOptions {
            cancel: cancel.clone(),
            ..McpLoginOptions::new(credentials_path, open_browser)
        },
    )
}

/// Opens the authorization url with `open_url`, after handing it to `/mcp`
/// for the server the catalog names `server`, and to the conversation: a
/// browser that does not open leaves the login waiting, for the user to
/// open the url by hand.
fn browser_opener(
    server: String,
    event_tx: Sender<TuiEvent>,
    open_url: fn(&str) -> io::Result<()>,
) -> OpenBrowser {
    Box::new(move |url: &str| {
        let _ = event_tx.send(TuiEvent::McpLoginUrl {
            server,
            url: url.to_string(),
        });
        let _ = event_tx.send(TuiEvent::Notice(format!(
            "If your browser does not open, visit: {url}"
        )));
        open_url(url)
    })
}

/// `l`: logs in to `server` with `login`, and once that succeeds reconnects
/// it with `reconnect`, whose notice it shows. A login that fails is shown,
/// and nothing is reconnected; one that `cancel` stopped is not, as `/mcp`
/// said so when it was cancelled.
fn log_in_then_reconnect(
    server: &str,
    login: impl FnOnce() -> Result<(), String>,
    reconnect: impl FnOnce() -> String,
    cancel: &McpLoginCancel,
    notice: &dyn Fn(String),
) {
    notice(format!("waiting for browser login for {server}…"));
    match login() {
        Ok(()) => {
            notice(format!("logged in to MCP server {server}"));
            notice(reconnect());
        }
        Err(_) if cancel.is_cancelled() => {}
        Err(error) => notice(error),
    }
}

/// `Ctrl+X`: deletes the login saved in `credentials_path` under `server`, the
/// server's config name, and then reconnects it with `reconnect`, whose
/// notice it shows. With no login saved, it says so and reconnects nothing.
fn log_out_then_reconnect(
    server: &str,
    credentials_path: Option<&Path>,
    reconnect: impl FnOnce() -> String,
    notice: &dyn Fn(String),
) {
    let deleted = credentials_path
        .ok_or_else(|| io::Error::other(NO_CONFIG_DIR))
        .and_then(|path| delete_mcp_credential(path, server));
    match deleted {
        Ok(true) => {
            notice(format!("logged out of MCP server {server}"));
            notice(reconnect());
        }
        Ok(false) => notice(format!("MCP server '{server}' is not logged in")),
        Err(error) => notice(format!("failed to log out of MCP server {server}: {error}")),
    }
}

/// What a reconnect left `server` as, `status` with `tools` tools, in the
/// words of `/mcp`'s list. The panel's list itself changes only with the
/// catalog.
fn status_notice(server: &str, status: &McpServerStatusView, tools: Option<usize>) -> String {
    format!("MCP server {server}: {}", status.summary(tools))
}

/// What a reconnect of `server` that could not be made says, `error` being
/// why.
fn reconnect_failed(server: &str, error: &str) -> String {
    format!("failed to reconnect MCP server {server}: {error}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::time::Duration;

    use deepanvil_core::config::mcp_credentials::{
        MCP_CREDENTIALS_FILE, McpCredential, load_mcp_credential, save_mcp_credential,
    };
    use deepanvil_runtime::surface::{DisplayText, SurfaceMcpServerStatus};

    use crossterm::event::KeyCode;

    use crate::test_support::{last_notice, press_in_mcp_panel};

    /// Runs `step`, and returns the notices it showed, in order.
    fn notices_of(step: impl FnOnce(&dyn Fn(String))) -> Vec<String> {
        let notices = RefCell::new(Vec::new());
        step(&|text| notices.borrow_mut().push(text));
        notices.into_inner()
    }

    /// The notices among `events`, which hold nothing else but the end of
    /// the action.
    fn notices_among(events: impl IntoIterator<Item = TuiEvent>) -> Vec<String> {
        events
            .into_iter()
            .filter_map(|event| match event {
                TuiEvent::Notice(notice) => Some(notice),
                TuiEvent::McpActionFinished { .. } => None,
                other => panic!("the action sent {other:?}"),
            })
            .collect()
    }

    fn credential(server_url: &str) -> McpCredential {
        McpCredential {
            server_url: server_url.to_string(),
            access_token: "at-1".to_string(),
            refresh_token: Some("rt-1".to_string()),
            expires_at: None,
            token_endpoint: "https://auth.example/token".to_string(),
            client_id: "deepanvil".to_string(),
            resource: server_url.to_string(),
            scope: None,
        }
    }

    #[test]
    fn a_login_reconnects_the_server_once_it_succeeds() {
        let reconnects = Cell::new(0);
        let notices = notices_of(|notice| {
            log_in_then_reconnect(
                "linear",
                || Ok(()),
                || {
                    reconnects.set(reconnects.get() + 1);
                    "MCP server linear: connected · 2 tools".to_string()
                },
                &McpLoginCancel::default(),
                notice,
            )
        });

        assert_eq!(reconnects.get(), 1);
        assert_eq!(
            notices,
            [
                "waiting for browser login for linear…",
                "logged in to MCP server linear",
                "MCP server linear: connected · 2 tools",
            ]
        );
    }

    #[test]
    fn a_failed_login_reconnects_nothing() {
        let notices = notices_of(|notice| {
            log_in_then_reconnect(
                "linear",
                || Err("timed out waiting for the browser login for MCP server 'linear'".into()),
                || -> String { panic!("a failed login reconnected the server") },
                &McpLoginCancel::default(),
                notice,
            )
        });

        assert_eq!(
            notices,
            [
                "waiting for browser login for linear…",
                "timed out waiting for the browser login for MCP server 'linear'",
            ]
        );
    }

    #[test]
    fn logging_out_without_a_saved_login_reconnects_nothing() {
        let home = tempfile::tempdir().unwrap();
        let credentials = home.path().join(MCP_CREDENTIALS_FILE);

        let notices = notices_of(|notice| {
            log_out_then_reconnect(
                "linear",
                Some(&credentials),
                || -> String { panic!("a logout with no login to drop reconnected the server") },
                notice,
            )
        });

        assert_eq!(notices, ["MCP server 'linear' is not logged in"]);
    }

    #[test]
    fn logging_out_drops_the_login_saved_under_the_config_name_then_reconnects() {
        let home = tempfile::tempdir().unwrap();
        let credentials = home.path().join(MCP_CREDENTIALS_FILE);
        let url = "https://my-server.example/mcp";
        save_mcp_credential(&credentials, "My-Server", &credential(url)).unwrap();
        save_mcp_credential(&credentials, "my_server", &credential(url)).unwrap();
        let reconnects = Cell::new(0);

        let notices = notices_of(|notice| {
            log_out_then_reconnect(
                "My-Server",
                Some(&credentials),
                || {
                    reconnects.set(reconnects.get() + 1);
                    "MCP server My-Server: needs login".to_string()
                },
                notice,
            )
        });

        assert_eq!(reconnects.get(), 1);
        assert_eq!(
            notices,
            [
                "logged out of MCP server My-Server",
                "MCP server My-Server: needs login",
            ]
        );
        assert!(
            load_mcp_credential(&credentials, "My-Server", url)
                .unwrap()
                .is_none()
        );
        // The catalog's name for the server is not the one the login is
        // saved under.
        assert!(
            load_mcp_credential(&credentials, "my_server", url)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn logins_are_saved_and_deleted_where_the_config_says() {
        // The DeepAnvil home's own credentials file has no login.
        let _home = crate::test_support::isolate_deepanvil_home();
        let configured = tempfile::tempdir().unwrap();
        let credentials = configured.path().join(MCP_CREDENTIALS_FILE);
        let url = "https://linear.example/mcp";
        save_mcp_credential(&credentials, "linear", &credential(url)).unwrap();
        let logout = || UserAction::McpLogout {
            server: "linear".to_string(),
        };
        let (event_tx, event_rx) = crossbeam_channel::unbounded();

        run_mcp_server_worker(logout(), &|| None, Some(&credentials), &event_tx, |_, _| {
            unreachable!("a logout logs in")
        });

        assert_eq!(
            notices_among(event_rx.try_iter())
                .first()
                .map(String::as_str),
            Some("logged out of MCP server linear")
        );
        assert!(
            load_mcp_credential(&credentials, "linear", url)
                .unwrap()
                .is_none()
        );

        // A config without the path, as a test's, says so.
        run_mcp_server_worker(logout(), &|| None, None, &event_tx, |_, _| {
            unreachable!("a logout logs in")
        });
        assert_eq!(
            notices_among(event_rx.try_iter()),
            [
                "failed to log out of MCP server linear: could not resolve the DeepAnvil configuration directory"
            ]
        );
        assert_eq!(
            log_in_with_browser(
                &deepanvil_core::mcp_types::McpServerConfig {
                    name: "linear".to_string(),
                    transport: deepanvil_core::mcp_types::McpTransportKind::Http,
                    url: Some(url.to_string()),
                    ..Default::default()
                },
                &McpLoginCancel::default(),
                None,
                &event_tx,
            ),
            Err("could not resolve the DeepAnvil configuration directory".to_string())
        );
    }

    #[test]
    fn the_controller_deletes_logins_where_the_config_says() {
        use crate::test_support::hosted_tui::{Tui, config, notices};

        // The DeepAnvil home's own credentials file has no login.
        let home = crate::test_support::isolate_deepanvil_home();
        let configured = tempfile::tempdir().unwrap();
        let credentials = configured.path().join(MCP_CREDENTIALS_FILE);
        let url = "https://linear.example/mcp";
        save_mcp_credential(&credentials, "linear", &credential(url)).unwrap();
        let mut config = config(
            home.path(),
            // Listed, and never connected.
            vec![McpServerConfig {
                name: "linear".to_string(),
                transport: deepanvil_core::mcp_types::McpTransportKind::Http,
                url: Some(url.to_string()),
                disabled: true,
                ..Default::default()
            }],
        );
        config.mcp_credentials_path = Some(credentials.clone());
        let mut tui = Tui::start(config);
        tui.until("the server to be listed", |state| {
            !state.mcp_catalog.servers.is_empty()
        });

        // `Ctrl+X`, through the dispatcher the controller gave the path.
        tui.command("/mcp");
        tui.press('x');
        tui.until("the logout to end", |state| {
            state.mcp_actions_in_flight.is_empty()
        });

        assert!(
            notices(&tui.state).contains(&"logged out of MCP server linear"),
            "{:?}",
            notices(&tui.state)
        );
        assert!(
            load_mcp_credential(&credentials, "linear", url)
                .unwrap()
                .is_none()
        );
        tui.quit();
    }

    /// `deepanvil mcp add linear --url …`, `deepanvil`, `/mcp`, `l`, before the first
    /// message. Returns the TUI, the login `l` sent, and what the TUI sends
    /// next.
    fn login_pressed_before_the_first_message() -> (
        crate::types::AppState,
        UserAction,
        crossbeam_channel::Receiver<UserAction>,
    ) {
        login_pressed_on(deepanvil_core::mcp_types::McpServerConfig {
            name: "linear".to_string(),
            transport: deepanvil_core::mcp_types::McpTransportKind::Http,
            url: Some("https://linear.example/mcp".to_string()),
            ..Default::default()
        })
    }

    /// As [`login_pressed_before_the_first_message`], with `linear`'s config
    /// entry `server`.
    fn login_pressed_on(
        server: deepanvil_core::mcp_types::McpServerConfig,
    ) -> (
        crate::types::AppState,
        UserAction,
        crossbeam_channel::Receiver<UserAction>,
    ) {
        use std::sync::{Arc, Mutex};

        use crossterm::event::KeyCode;

        use crate::surface_projection::{McpCatalogView, McpServerView};

        let (action_tx, action_rx) = crossbeam_channel::unbounded();
        let mut state = crate::types::AppState::new(
            action_tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        // As the servers that started with the TUI stand.
        state.update(TuiEvent::McpCatalogPrestart(McpCatalogView {
            servers: vec![McpServerView {
                name: "linear".to_string(),
                status: McpServerStatusView::NeedsLogin,
                prompts_error: None,
            }],
            ..McpCatalogView::default()
        }));
        let mut config = crate::test_support::test_run_config();
        config.mcp_servers = vec![server];
        let shared = Arc::new(Mutex::new(config.clone()));
        crate::slash_command_actions::handle_slash_command(
            "/mcp",
            &mut config,
            &shared,
            &mut state,
            &action_tx,
        );
        crate::test_support::press_in_mcp_panel(&mut state, KeyCode::Char('l'));
        let action = action_rx.try_recv().expect("`l` sent a login");
        assert!(matches!(&action, UserAction::McpLogin { server, .. } if server.name == "linear"));
        assert!(state.mcp_actions_in_flight.contains_key("linear"));
        (state, action, action_rx)
    }

    /// The rows of the whole frame `state` shows at 100x30, `/mcp` panel
    /// included.
    fn frame_rows(state: &mut crate::types::AppState) -> Vec<String> {
        crate::test_support::frame_string(state, 100, 30)
            .lines()
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn pressing_l_again_cancels_a_waiting_login() {
        let (mut state, login, sent) = login_pressed_before_the_first_message();
        let UserAction::McpLogin { cancel, .. } = &login else {
            unreachable!("`l` sent a login");
        };
        let cancel = cancel.clone();
        assert!(
            frame_rows(&mut state)
                .iter()
                .any(|row| row.contains("waiting for browser login… (Ctrl+L to cancel)")),
            "{}",
            frame_rows(&mut state).join("\n")
        );
        // The login waits for the browser, as `deepanvil_mcp::oauth::login` does,
        // until it is cancelled.
        let (event_tx, events) = crossbeam_channel::unbounded();
        let worker = std::thread::spawn(move || {
            run_mcp_server_worker(login, &|| None, None, &event_tx, |server, cancel| {
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while !cancel.is_cancelled() {
                    if std::time::Instant::now() > deadline {
                        return Err("the login was never cancelled".to_string());
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(format!("login to MCP server '{}' cancelled", server.name))
            });
        });
        let waiting = events
            .recv_timeout(Duration::from_secs(5))
            .expect("the login says it waits");
        assert!(
            matches!(&waiting, TuiEvent::Notice(text) if text == "waiting for browser login for linear…"),
            "{waiting:?}"
        );
        state.update(waiting);

        // `r` and `Ctrl+X` still wait for it to end.
        for key in ['r', 'x'] {
            press_in_mcp_panel(&mut state, KeyCode::Char(key));
            assert!(sent.try_recv().is_err(), "'{key}' sent an action");
            assert_eq!(
                last_notice(&state),
                Some("an MCP action for linear is already running")
            );
        }
        assert!(!cancel.is_cancelled());

        // `l` cancels it.
        press_in_mcp_panel(&mut state, KeyCode::Char('l'));
        assert!(sent.try_recv().is_err(), "`l` started another login");
        assert!(cancel.is_cancelled());
        assert_eq!(
            last_notice(&state),
            Some("login to MCP server linear cancelled")
        );
        assert!(
            frame_rows(&mut state)
                .iter()
