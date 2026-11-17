use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};
use std::time::Duration;

use serde_json::Value;

use crate::auth::{is_auth_required, model_auth_error};
use crate::client::{
    McpClient, McpRequestError, McpServerCapabilities, instructions_from_initialize_result,
};
use crate::connection_stop::McpConnectionStop;
use crate::transport::{self, McpElicitationHandler, McpTransport};
use deepanvil_core::config::mcp_tool_definitions::{
    McpToolDefinitionChange, McpToolDefinitionCheck, McpToolFingerprint,
    check_mcp_tool_definitions, confirm_mcp_tool_definition, load_mcp_tool_definition,
    load_mcp_tool_definitions, mcp_tool_definitions_path, today,
};
use deepanvil_core::conversation::ImageInput;
use deepanvil_core::mcp_types::{
    CallToolResult, GetPromptResult, McpCatalogEntry, McpContent, McpPrompt, McpPromptContent,
    McpPromptDescriptor, McpResource, McpResourceTemplate, McpServerConfig, McpTool,
    McpToolCatalog, McpToolLoading, McpToolRef, McpTransportKind, PromptsListResult,
    ReadResourceResult, ResourceTemplatesListResult, ResourcesListResult, ToolsListResult,
    canonical_mcp_name, tool_is_enabled,
};
use deepanvil_core::tool_images::tool_image;
use deepanvil_core::tool_types::McpToolLoad;

/// The MCP servers of a session and their tools. Clones share one registry,
/// so a server reconnected through any clone serves every holder's next
/// call. Each server connects in the background, on a thread of its own;
/// [`McpRegistry::subscribe`] hears of each change.
///
/// Its servers stop once the last clone is dropped, those still connecting
/// too, or as soon as one holder closes it ([`McpRegistry::close`]).
#[derive(Clone)]
pub struct McpRegistry {
    shared: Arc<McpRegistryShared>,
    tool_scope: Arc<Mutex<McpToolScope>>,
}

impl Default for McpRegistry {
    /// A registry with no server, which has started already.
    fn default() -> Self {
        Self::from_inner(McpRegistryInner::default())
    }
}

/// What every clone of a registry shares.
struct McpRegistryShared {
    /// The command name the registry keeps for the lifetime of its connections.
    launch_command: &'static str,
    inner: RwLock<McpRegistryInner>,
    /// Who hears of each change. It has a lock of its own, so that a
    /// subscriber may read the registry while it is told.
    subscribers: Mutex<McpSubscribers>,
}

impl McpRegistryShared {
    fn subscribers(&self) -> MutexGuard<'_, McpSubscribers> {
        self.subscribers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for McpRegistryShared {
    fn drop(&mut self) {
        // The last clone is gone, so no one can use a server any more. A
        // connection still being made is stopped now: its thread holds the
        // registry only weakly, and the process may be about to exit, which
        // would end the thread and leave its server running.
        let inner = self.inner.get_mut().unwrap_or_else(PoisonError::into_inner);
        for server in &inner.servers {
            server.stop.stop();
        }
    }
}

type McpChangeCallback = Arc<dyn Fn(&McpRegistry) + Send + Sync>;

#[derive(Default)]
struct McpSubscribers {
    next_id: u64,
    callbacks: Vec<(u64, McpChangeCallback)>,
}

/// Calls made by [`McpRegistry::subscribe`]. Dropping it ends them.
#[must_use = "dropping the subscription ends it"]
pub struct McpChangeSubscription {
    registry: Weak<McpRegistryShared>,
    id: u64,
}

impl Drop for McpChangeSubscription {
    fn drop(&mut self) {
        if let Some(shared) = self.registry.upgrade() {
            shared
                .subscribers()
                .callbacks
                .retain(|(id, _)| *id != self.id);
        }
    }
}

/// How a configured MCP server stands.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum McpServerState {
    /// A connection is being made, and it has no client meanwhile: its
    /// first, or that of a stdio server being reconnected, which is stopped
    /// first.
    Starting,
    /// Connected, with its tools registered.
    Ready,
    /// The last attempt to connect failed.
    Failed { message: String },
    /// The server wants the user to log in (`deepanvil mcp login`).
    NeedsLogin,
    /// Turned off in the config, so never connected.
    Disabled,
}

/// A configured MCP server and how it stands.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct McpServerStatus {
    /// The canonical name, as in its tools' names.
    pub name: String,
    pub state: McpServerState,
    /// Why its prompts could not be listed, when it connected but
    /// `prompts/list` failed.
    pub prompts_error: Option<String>,
    /// What went wrong when it was last connected, as
    /// [`McpRegistry::errors`] lists it: why it failed to connect or needs a
    /// login, or the tools and prompts it offered that were left out; and
    /// since then, the resource lists it gave only part of.
    pub errors: Vec<String>,
}

/// How a registry stands at one moment ([`McpRegistry::snapshot`]): every
/// configured server and how it stands, and the tools and prompts of the
/// connected ones, all read together.
#[derive(Clone, Debug, Default)]
pub struct McpRegistrySnapshot {
    /// As [`McpRegistry::server_statuses`] lists them.
    pub servers: Vec<McpServerStatus>,
    /// As [`McpRegistry::tools`] lists them.
    pub tools: Vec<McpTool>,
    /// As [`McpRegistry::prompts`] lists them.
    pub prompts: Vec<McpPrompt>,
    /// The tools whose definition changed since the person last confirmed
    /// it, by runtime name ([`McpRegistry::definition_change`]).
    pub changed_tools: BTreeMap<String, McpToolDefinitionChange>,
}

/// What came of confirming the definition a person was shown
/// ([`McpRegistry::confirm_shown_definition`]).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum McpDefinitionConfirmation {
    /// The definition they were shown is the tool's definition now, and is
    /// recorded as the one they trust.
    Confirmed,
    /// The definition changed again after they were shown it: nothing is
    /// recorded, and the tool stays marked with the newer change.
    ChangedAgain,
    /// The definition changed back to the one they already trust after
    /// they were shown the change: nothing is recorded or marked.
    AlreadyTrusted,
}

#[derive(Clone, Default)]
struct McpRegistryInner {
    /// Every configured server that has a name, in config order.
    servers: Vec<McpServerEntry>,
    clients: HashMap<String, Arc<McpClient>>,
    tool_scopes: Vec<Weak<Mutex<McpToolScope>>>,
    /// The tools of every server, in config order.
    tools: Vec<McpTool>,
    lookup: HashMap<String, McpToolRef>,
    renewed_tool_list: bool,
    /// Problems with the config itself, such as a server without a name.
    errors: Vec<String>,
    /// Where a connection looks for a stored OAuth login. The tool
    /// definitions the person trusts are stored beside it.
    credentials_path: Option<PathBuf>,
    /// The kinds of problem with the definitions store already reported in
    /// `errors`: each kind is reported once.
    definitions_store_reported: BTreeSet<DefinitionsStoreProblem>,
    /// Definitions the person confirmed that the store could not take, by
    /// server and tool name: they are trusted for as long as the registry
    /// lives, a reconnect included, until a later confirmation reaches the
    /// store.
    unsaved_confirmations: HashMap<(String, String), UnsavedConfirmation>,
    /// Whether the registry was closed ([`McpRegistry::close`]): its servers
    /// are stopped for good, and no connection is put in place any more.
    closed: bool,
}

/// A kind of problem with the definitions store. A later problem of
/// another kind is reported too, since it may leave more unchecked.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum DefinitionsStoreProblem {
    /// It could not be locked or written: tools seen for the first time
    /// go unrecorded.
    Unrecorded,
    /// It could not be read: no tool is checked, and every one is trusted.
    Unchecked,
    /// It could not take a confirmation: the definition is trusted only
    /// while the registry lives.
    Unsaved,
}

pub type McpLoadedTools = BTreeMap<String, BTreeSet<String>>;

#[derive(Default)]
struct McpToolScope {
    loaded: McpLoadedTools,
    budget: Option<McpToolBudget>,
}

struct McpToolBudget {
    ordinary_slots: usize,
    allowed: Option<HashSet<String>>,
}

impl McpToolScope {
    fn retain_offered(&mut self, server: &McpServerEntry) {
        let Some(loaded) = self.loaded.get_mut(&server.name) else {
            return;
        };
        loaded.retain(|name| server.tools.iter().any(|tool| tool.name == *name));
    }
}

#[derive(Clone)]
struct McpServerEntry {
    /// The canonical name, as in its tools' names.
    name: String,
    config: McpServerConfig,
    state: McpServerState,
    /// The connection attempt the server takes its state from: 1 for the
    /// first, one more for each reconnect. An attempt whose number is no
    /// longer this one was overtaken, and is dropped when it is done.
    generation: u64,
    /// Stops the server of that attempt, and of the client it became.
    stop: Arc<McpConnectionStop>,
    /// Its registered tools.
    tools: Vec<McpTool>,
    /// The definition of each registered tool, by its own name, and how it
    /// stands against the one the person last confirmed.
    definitions: HashMap<String, McpToolDefinition>,
    tool_warnings: Vec<String>,
    tool_session_generation: Option<u64>,
    /// The prompts it offers.
    prompts: Vec<McpPrompt>,
    /// Why its prompts could not be listed, when `prompts/list` failed.
    prompts_error: Option<String>,
    /// What went wrong when it was last connected: the failure, or tools
    /// and prompts left out because their names were taken or missing, or
    /// lists it gave only part of; and since then, the resource lists it
    /// gave only part of.
    errors: Vec<String>,
    /// How it stood when its first connection ended, or the registry closed
    /// first ([`McpRegistryInner::note_startup_ends`]). `None` until then,
    /// and never changed after.
    startup: Option<McpServerStartup>,
}

/// A registered tool's definition, as the person's store judges it.
#[derive(Clone)]
struct McpToolDefinition {
    fingerprint: McpToolFingerprint,
    state: McpToolDefinitionState,
}

#[derive(Clone)]
enum McpToolDefinitionState {
    /// Not compared with the store yet: a tool of an on-demand server is
    /// compared once it is loaded.
    Unchecked,
    /// The definition the person trusts: seen first, or confirmed.
    Trusted,
    /// It differs from the one the person last confirmed.
    Changed(McpToolDefinitionChange),
}

#[derive(Clone)]
struct McpServerStartup {
    status: McpServerStatus,
    tool_names: Vec<String>,
}

impl McpServerEntry {
    fn is_on_demand(&self) -> bool {
        self.config.tool_loading == McpToolLoading::OnDemand
    }

    fn loader_name(&self) -> String {
        format!("mcp__{}__load_tools", self.name)
    }

    fn status(&self) -> McpServerStatus {
        McpServerStatus {
            name: self.name.clone(),
            state: self.state.clone(),
            prompts_error: self.prompts_error.clone(),
            errors: self.errors.clone(),
        }
    }
}

impl McpRegistryInner {
    /// Rebuilds the registry-wide tool list and lookup from the servers'.
    fn index_tools(&mut self) {
        self.tools = self
            .servers
            .iter()
            .flat_map(|server| server.tools.iter().cloned())
            .collect();
        self.lookup = tool_lookup(&self.tools);
        for server in &self.servers {
            for tool in &server.tools {
                if let Some(reference) = self.lookup.get_mut(&tool.schema_name) {
                    reference.session_generation = server.tool_session_generation;
                }
            }
        }
    }

    /// Every configured server and how it stands, in config order.
    fn server_statuses(&self) -> Vec<McpServerStatus> {
        self.servers.iter().map(McpServerEntry::status).collect()
    }

    /// Whether a server is [`McpServerState::Starting`].
    fn is_starting(&self) -> bool {
        self.servers
            .iter()
            .any(|server| server.state == McpServerState::Starting)
    }

    /// Keeps how each server stands as its startup, the first time it is not
    /// starting: it has connected, failed or needs a login, or is disabled.
    /// What can end a first connection calls this under the lock that made
    /// the change, so what each one keeps is how its own first connection
    /// ended, whatever reconnect or login follows, even one while another
    /// server is still on its first connection.
    fn note_startup_ends(&mut self) {
        for server in &mut self.servers {
            if server.startup.is_none() && server.state != McpServerState::Starting {
                server.startup = Some(McpServerStartup {
                    status: server.status(),
                    tool_names: if server.is_on_demand() && server.state == McpServerState::Ready {
                        vec![server.loader_name()]
                    } else {
                        server
                            .tools
                            .iter()
                            .map(|tool| tool.schema_name.clone())
                            .collect()
                    },
                });
            }
        }
    }

    /// How each server's first connection ended, in config order, once every
    /// one's has; `None` before.
    fn startup_statuses(&self) -> Option<Vec<McpServerStatus>> {
        self.servers
            .iter()
            .map(|server| {
                server
                    .startup
                    .as_ref()
                    .map(|startup| startup.status.clone())
            })
            .collect()
    }

    /// The prompts of every connected server, in config order.
    fn prompts(&self) -> Vec<McpPrompt> {
        self.servers
            .iter()
            .flat_map(|server| server.prompts.iter().cloned())
            .collect()
    }

    /// The index of `server_name`, while connection attempt `generation` is
    /// still the one it takes its state from, and the registry is open.
    fn current_attempt(&self, server_name: &str, generation: u64) -> Option<usize> {
        if self.closed {
            return None;
        }
        self.servers
            .iter()
            .position(|server| server.name == server_name && server.generation == generation)
    }

    /// Puts what a connection attempt came to in place of what the server
    /// at `index` had: its client, tools and prompts, or, when it failed,
    /// none and why. Returns the client it replaced, which stops its server
    /// when dropped; drop it once the lock is released. Should that end the
    /// server's first connection, how it stands is kept as its startup
    /// ([`Self::note_startup_ends`]).
    fn apply_connection(
        &mut self,
        index: usize,
        connected: Result<ConnectedServer, String>,
    ) -> Option<Arc<McpClient>> {
        let server_name = self.servers[index].name.clone();
        let server = &mut self.servers[index];
        server.errors.clear();
        let replaced = match connected {
            Ok(connected) => {
                server.prompts = connected.prompts;
                server.prompts_error = connected.prompts_error;
                server.errors = connected.warnings;
                server.state = McpServerState::Ready;
                self.replace_tools(index, connected.tools);
                self.clients.insert(server_name, Arc::new(connected.client))
            }
            Err(error) => {
                server.state = failed_state(&error);
                server.tools.clear();
                server.prompts.clear();
                server.prompts_error = None;
                server.errors.push(error);
                self.clients.remove(&server_name)
            }
        };
        self.index_tools();
        self.note_startup_ends();
        replaced
    }

    fn replace_tools(&mut self, index: usize, listing: McpToolListing) {
        let server_name = self.servers[index].name.clone();
        let mut taken = self
            .servers
            .iter()
            .filter(|server| server.name != server_name)
            .flat_map(|server| server.tools.iter().map(|tool| tool.schema_name.clone()))
            .chain(
                self.servers
                    .iter()
                    .filter(|server| server.is_on_demand())
                    .map(McpServerEntry::loader_name),
            )
            .collect::<HashSet<_>>();
        let server = &mut self.servers[index];
        server
            .errors
            .retain(|error| !server.tool_warnings.contains(error));
        server.tool_warnings = listing.warnings;
        server.tool_session_generation = listing.session_generation;
        let kept = take_tool_names(
            &server_name,
            listing.tools,
            &mut taken,
            &mut server.tool_warnings,
        );
        server.errors.extend(server.tool_warnings.iter().cloned());
        // Each kept tool is compared as it was listed, the very definition
        // the model sees, even when its name was listed twice.
        server.definitions = kept
            .iter()
            .map(|(tool, fingerprint)| {
                (
                    tool.name.clone(),
                    McpToolDefinition {
                        fingerprint: fingerprint.clone(),
                        state: McpToolDefinitionState::Unchecked,
                    },
                )
            })
            .collect();
        server.tools = kept.into_iter().map(|(tool, _)| tool).collect();
        let mut loaded = BTreeSet::new();
        if server.is_on_demand() {
            self.tool_scopes.retain(|scope| {
                let Some(scope) = scope.upgrade() else {
                    return false;
                };
                let mut scope = scope.lock().unwrap_or_else(PoisonError::into_inner);
                scope.retain_offered(server);
                loaded.extend(
                    scope
                        .loaded
                        .get(&server.name)
                        .into_iter()
                        .flatten()
                        .cloned(),
                );
                true
            });
        }
        // The model sees an eager server's tools at once, and an on-demand
        // server's once they are loaded.
        let shown: Vec<String> = if server.is_on_demand() {
            loaded.into_iter().collect()
        } else {
            server.tools.iter().map(|tool| tool.name.clone()).collect()
        };
        self.check_definitions(index, &shown);
    }

    /// Compares the definitions of `names`, tools of the server at `index`
    /// not compared yet, with the ones the person trusts: a tool seen for
    /// the first time is recorded, and a changed one is marked. Returns
    /// whether one was marked. Without a store, or with one that cannot be
    /// read, every tool is trusted. A store that cannot be locked or written
    /// still marks changed tools, and only the tools seen for the first time
    /// go unrecorded. Each kind of problem with the store is reported once.
    fn check_definitions(&mut self, index: usize, names: &[String]) -> bool {
        let server = &self.servers[index];
        let unchecked = names
            .iter()
            .filter_map(|name| {
                let definition = server.definitions.get(name)?;
                matches!(definition.state, McpToolDefinitionState::Unchecked)
                    .then_some((name.as_str(), &definition.fingerprint))
            })
            .collect::<Vec<_>>();
        if unchecked.is_empty() {
            return false;
        }
        let checked = match &self.credentials_path {
            Some(credentials) => check_mcp_tool_definitions(
                &mcp_tool_definitions_path(credentials),
                &server.name,
                &unchecked,
                &today(),
            )
            .map_err(|error| error.to_string()),
            None => Ok(McpToolDefinitionCheck::default()),
        };
        let names = unchecked
            .into_iter()
            .map(|(name, _)| name.to_string())
            .collect::<Vec<_>>();
        let mut changes = match checked {
            Ok(check) => {
                if let Some(error) = check.unrecorded {
                    self.report_definitions_store(
                        DefinitionsStoreProblem::Unrecorded,
                        format!("MCP tools seen for the first time are not recorded: {error}"),
                    );
                }
                check.changes
            }
            Err(error) => {
                self.report_definitions_store(
                    DefinitionsStoreProblem::Unchecked,
                    format!("MCP tool definitions are not checked for changes: {error}"),
                );
                BTreeMap::new()
            }
        };
        let server_name = self.servers[index].name.clone();
        if changes.keys().any(|name| {
            self.unsaved_confirmations
                .contains_key(&(server_name.clone(), name.clone()))
        }) {
            self.forget_superseded_confirmations(&server_name);
        }
        let mut marked = false;
        let server = &mut self.servers[index];
        for name in names {
            if let Some(definition) = server.definitions.get_mut(&name) {
                let confirmed_here = self
                    .unsaved_confirmations
                    .get(&(server.name.clone(), name.clone()))
                    .is_some_and(|unsaved| unsaved.digest == definition.fingerprint.digest);
                definition.state = match changes.remove(&name) {
                    Some(change) if !confirmed_here => {
                        marked = true;
                        McpToolDefinitionState::Changed(change)
                    }
                    _ => McpToolDefinitionState::Trusted,
                };
            }
        }
        marked
    }

    /// Records the current definition of the tool named `schema_name` as
    /// the one the person trusts, and marks it so. When the store cannot
    /// take it, it is trusted while the registry lives, until a later
    /// confirmation of the tool reaches the store, and that is reported
    /// once.
    fn trust_definition(&mut self, schema_name: &str) -> Result<(), String> {
        let (path, server, tool, definition) = self.definition_mut(schema_name)?;
        let saved =
            confirm_mcp_tool_definition(&path, &server, &tool, &definition.fingerprint, &today());
        definition.state = McpToolDefinitionState::Trusted;
        let digest = definition.fingerprint.digest.clone();
        let key = (server, tool);
        match saved {
            // The store holds this confirmation now: one kept in memory
            // before it no longer stands.
            Ok(()) => {
                self.unsaved_confirmations.remove(&key);
            }
            Err(error) => {
                note_definitions_store_read();
                let stored = match load_mcp_tool_definition(&path, &key.0, &key.1) {
                    Ok(Some(record)) => StoredRecord::Digest(record.fingerprint.digest),
                    Ok(None) => StoredRecord::Missing,
                    Err(_) => StoredRecord::Unread,
                };
                self.unsaved_confirmations
                    .insert(key, UnsavedConfirmation { digest, stored });
                self.report_definitions_store(
                    DefinitionsStoreProblem::Unsaved,
                    format!(
                        "Confirmed MCP tool definitions are not saved and hold only for this session: {error}"
                    ),
                );
            }
        }
        Ok(())
    }

    /// Forgets each confirmation of a tool of `server` kept in memory that
    /// the store no longer stands behind: the store holds another record of
    /// the tool than when the person confirmed it, so a later confirmation,
    /// in this session or another, reached it. A store that cannot be read
    /// forgets them all. For a confirmation made while the store could not
    /// be read, the record read now is taken as the one it held then.
    fn forget_superseded_confirmations(&mut self, server: &str) {
        let path = self
            .credentials_path
            .as_deref()
            .map(mcp_tool_definitions_path);
        let records = path.and_then(|path| {
            note_definitions_store_read();
            load_mcp_tool_definitions(&path).ok()
        });
        self.unsaved_confirmations.retain(|(owner, tool), unsaved| {
            if owner != server {
                return true;
            }
            let Some(records) = &records else {
                return false;
            };
            let stored = match records
                .get(server)
                .and_then(|records| records.get(&canonical_mcp_name(tool)))
            {
                Some(record) => StoredRecord::Digest(record.fingerprint.digest.clone()),
                None => StoredRecord::Missing,
            };
            if unsaved.stored == StoredRecord::Unread {
                unsaved.stored = stored;
                return true;
            }
            stored == unsaved.stored
        });
    }

    /// Reports a problem with the definitions store among the registry's
    /// errors, the first time there is one of its `kind`.
    fn report_definitions_store(&mut self, kind: DefinitionsStoreProblem, problem: String) {
        if self.definitions_store_reported.insert(kind) {
            self.errors.push(problem);
        }
    }

    /// Takes back the mark of each changed tool whose new definition the
    /// person has confirmed since, here or in another session. The store is
    /// read once, whatever the number of marked tools.
    fn forget_confirmed_changes(&mut self) {
        let Some(path) = self
            .credentials_path
            .as_deref()
            .map(mcp_tool_definitions_path)
        else {
            return;
        };
        note_definitions_store_read();
        let Ok(records) = load_mcp_tool_definitions(&path) else {
            return;
        };
        for server in &mut self.servers {
            let Some(records) = records.get(&server.name) else {
                continue;
            };
            for (name, definition) in &mut server.definitions {
                if matches!(definition.state, McpToolDefinitionState::Changed(_))
                    && records
                        .get(&canonical_mcp_name(name))
                        .is_some_and(|record| {
                            record.fingerprint.digest == definition.fingerprint.digest
                        })
                {
                    definition.state = McpToolDefinitionState::Trusted;
                }
            }
        }
    }

    /// Where the definition of the tool named `schema_name` is recorded,
    /// and the definition: the store, the server's and the tool's names.
    fn definition_mut(
        &mut self,
        schema_name: &str,
    ) -> Result<(PathBuf, String, String, &mut McpToolDefinition), String> {
        let tool = self
            .tools
            .iter()
            .find(|tool| tool.schema_name == schema_name)
            .cloned()
            .ok_or_else(|| format!("unknown MCP tool: {schema_name}"))?;
        let path = self
            .credentials_path
            .as_deref()
            .map(mcp_tool_definitions_path)
            .ok_or_else(|| format!("MCP tool '{schema_name}' has no change to confirm"))?;
        let server = self
            .servers
            .iter_mut()
            .find(|server| server.name == tool.server)
            .ok_or_else(|| format!("unknown MCP tool: {schema_name}"))?;
        let server_name = server.name.clone();
        let definition = server
            .definitions
            .get_mut(&tool.name)
            .ok_or_else(|| format!("unknown MCP tool: {schema_name}"))?;
        Ok((path, server_name, tool.name, definition))
    }

    /// The digest of the definition the registry holds for `server`'s tool
    /// `tool`.
    fn definition_digest(&self, server: &str, tool: &str) -> Option<String> {
        self.servers
            .iter()
            .find(|entry| entry.name == server)
            .and_then(|entry| entry.definitions.get(tool))
            .map(|definition| definition.fingerprint.digest.clone())
    }

    fn has_changed_definitions(&self) -> bool {
        self.servers.iter().any(|server| {
            server
                .definitions
                .values()
                .any(|definition| matches!(definition.state, McpToolDefinitionState::Changed(_)))
        })
    }

    /// The changed tools, by runtime name.
    fn changed_tools(&self) -> BTreeMap<String, McpToolDefinitionChange> {
        self.servers
            .iter()
            .flat_map(|server| {
                server.tools.iter().filter_map(|tool| {
                    match &server.definitions.get(&tool.name)?.state {
                        McpToolDefinitionState::Changed(change) => {
                            Some((tool.schema_name.clone(), change.clone()))
                        }
                        _ => None,
                    }
                })
            })
            .collect()
    }
}

/// The fingerprint of `tool` listed with `description`, as the test
/// registries list it.
#[cfg(any(test, feature = "test-utils"))]
fn fingerprint_for_test(tool: &McpTool, description: Option<String>) -> McpToolFingerprint {
    McpToolFingerprint::of(&deepanvil_core::mcp_types::McpToolDescriptor {
        name: tool.name.clone(),
        description,
        input_schema: tool.input_schema.clone(),
        annotations: Some(deepanvil_core::mcp_types::McpToolAnnotations {
            read_only_hint: Some(tool.read_only),
            ..Default::default()
        }),
    })
}

#[cfg(test)]
thread_local! {
    /// How often this thread had the registry read the definitions store
    /// to take back the marks of confirmed tools.
    static DEFINITIONS_STORE_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A definition the person confirmed that the store could not take.
#[derive(Clone, Debug)]
struct UnsavedConfirmation {
    /// The digest of the definition confirmed.
    digest: String,
    /// The record the store held for the tool then. The confirmation
    /// stands while the store still holds that record.
    stored: StoredRecord,
}

/// What the store held for a tool when a confirmation of it could not be
/// saved.
#[derive(Clone, Debug, PartialEq, Eq)]
enum StoredRecord {
    /// No record of the tool.
    Missing,
    /// The record of a definition with this digest.
    Digest(String),
    /// The store could not be read, so what it held is not known.
    Unread,
}

/// Counts a read of the definitions store, in tests.
fn note_definitions_store_read() {
    #[cfg(test)]
    DEFINITIONS_STORE_READS.with(|reads| reads.set(reads.get() + 1));
}

/// A prompt as its server expanded it (`prompts/get`): the text and the
/// images of its messages.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct McpPromptExpansion {
    pub text: String,
