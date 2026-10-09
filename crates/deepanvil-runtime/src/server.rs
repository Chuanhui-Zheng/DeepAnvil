use std::collections::HashMap;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod command_exec_manager;
mod command_exec_sandbox;
mod connection_supervisor;
mod direct_interaction_adapter;
mod fuzzy_file_search_manager;
mod mention_search_manager;
mod opaque_permission_router;
mod router;
mod shell_manager;
mod surface_adapter;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use serde_json::{Value, json};

use deepanvil_core::approval_rules::{PermissionRule, PermissionRules};
use deepanvil_core::approval_types::{ApprovalMode, Decision};
pub use deepanvil_core::config::{
    ActivePermissionProfile, AdditionalWorkingDirectory, PermissionProfileNetworkAccess,
};
use deepanvil_mcp::McpRegistry;

use crate::network_proxy::{
    RuntimeNetworkBlockReport, RuntimeNetworkPolicy, RuntimeNetworkProxy,
    runtime_network_block_channel,
};
use crate::protocol::{self, ClientOp, ServerEvent, Submission};
use crate::runtime_event_projector::RuntimeEventProjector;
use crate::runtime_host::HostedOperationWriter;
use crate::sandbox_denial::{SandboxDenialDiagnostic, diagnose_sandbox_denial};
use crate::shell_session::{ShellSandboxMode, ShellSessionCommand};
use crate::thread_store::{
    SortDirection, StoredThreadItem, StoredThreadSummary, StoredThreadTurn, ThreadListFilters,
    ThreadMetadataPatch, ThreadSortKey, TurnItemsView, stored_session_health_error_details,
};
use command_exec_manager::{
    CommandExecDrainOutcome, CommandExecManager, CommandExecPermissionPolicy, CommandExecProcess,
    CommandExecProcessSnapshot,
};
pub use command_exec_sandbox::{CommandExecSandbox, bash_sandbox_for_cwd};
use command_exec_sandbox::{command_exec_sandbox_mode, materialize_workspace_roots_paths};
use connection_supervisor::{
    JsonlConnectionServices, JsonlConnectionSupervisor, JsonlNonIoCloseTrigger,
    JsonlSupervisorCloseTrigger, JsonlSupervisorIoFailure,
};
use direct_interaction_adapter::JsonlDirectInteractionAdapter;
use fuzzy_file_search_manager::FuzzyFileSearchManager;
use mention_search_manager::MentionSearchManager;
use opaque_permission_router::{
    JsonlCommandExecPermissionRequest, JsonlCommittedReplay, JsonlConnectionAdmission,
    JsonlOpaquePermissionRouter, JsonlPermissionRoute, JsonlRetiredRequestOwner,
    JsonlRetiredRequestSettlement, jsonl_response_digest,
};
use deepanvil_core::config::{HistoryMode, OutputFormat, RunConfig};
use shell_manager::ServerShellManager;
pub use surface_adapter::JsonlSurfaceAdapter;

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub run_config: RunConfig,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PermissionProfileOverride {
    pub active_permission_profile: Option<ActivePermissionProfile>,
    pub approval_mode: Option<ApprovalMode>,
    pub runtime_workspace_roots: Option<Vec<PathBuf>>,
    pub permission_rules: Option<PermissionRules>,
    pub permission_updates: Vec<PermissionUpdate>,
}

impl PermissionProfileOverride {
    pub fn is_empty(&self) -> bool {
        self.active_permission_profile.is_none()
            && self.approval_mode.is_none()
            && self.runtime_workspace_roots.is_none()
            && self.permission_rules.is_none()
            && self.permission_updates.is_empty()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PermissionUpdate {
    AddRules {
        destination: String,
        behavior: Decision,
        rules: Vec<PermissionRuleValue>,
    },
    ReplaceRules {
        destination: String,
        behavior: Decision,
        rules: Vec<PermissionRuleValue>,
    },
    RemoveRules {
        destination: String,
        behavior: Decision,
        rules: Vec<PermissionRuleValue>,
    },
    SetMode {
        destination: String,
        mode: ApprovalMode,
    },
    AddDirectories {
        directories: Vec<AdditionalWorkingDirectory>,
    },
    RemoveDirectories {
        destination: String,
        directories: Vec<PathBuf>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PermissionRuleValue {
    pub tool: String,
    pub pattern: Option<String>,
}

impl PermissionRuleValue {
    pub fn new(tool: impl Into<String>, pattern: Option<impl Into<String>>) -> Self {
        Self {
            tool: tool.into(),
            pattern: pattern.map(Into::into),
        }
    }

    /// The rule this value adds. Without a pattern, it covers every call of
    /// the tool, as a config rule without one does.
    fn into_rule(self, behavior: Decision) -> PermissionRule {
        PermissionRule {
            tool: self.tool,
            pattern: self.pattern,
            decision: behavior,
        }
    }

    /// Whether this value selects `rule` to remove: a value without a
    /// pattern selects every rule for its tool.
    fn matches_rule(&self, rule: &PermissionRule, behavior: Decision) -> bool {
        rule.decision == behavior
            && rule.tool == self.tool
            && self
                .pattern
                .as_deref()
                .is_none_or(|pattern| rule.pattern.as_deref() == Some(pattern))
    }
}

pub(crate) struct ServerThreadSubmissionContext {
    pub(crate) cwd: String,
    pub(crate) runtime_workspace_roots: Vec<PathBuf>,
    pub(crate) mcp_registry: McpRegistry,
}

pub struct ServerThreadView {
    cwd: String,
    runtime_workspace_roots: Vec<PathBuf>,
    active_permission_profile: Option<ActivePermissionProfile>,
    additional_working_directories: Vec<AdditionalWorkingDirectory>,
    metadata_writable_directories: Vec<PathBuf>,
    network_domain_permissions: HashMap<String, PermissionProfileNetworkAccess>,
    mcp_registry: McpRegistry,
}

impl ServerThreadView {
    pub fn additional_working_directories(&self) -> &[AdditionalWorkingDirectory] {
        &self.additional_working_directories
    }

    pub fn metadata_writable_directories(&self) -> &[PathBuf] {
        &self.metadata_writable_directories
    }

    pub fn active_permission_profile(&self) -> Option<&ActivePermissionProfile> {
        self.active_permission_profile.as_ref()
    }

    pub fn runtime_workspace_roots(&self) -> &[PathBuf] {
        &self.runtime_workspace_roots
    }

    pub fn network_domain_permissions(&self) -> &HashMap<String, PermissionProfileNetworkAccess> {
        &self.network_domain_permissions
    }

    pub fn cwd(&self) -> &str {
        &self.cwd
    }

    pub fn mcp_registry(&self) -> &McpRegistry {
        &self.mcp_registry
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServerThreadTurn {
    prompt: String,
}

impl ServerThreadTurn {
    pub fn new(prompt: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
        }
    }

    pub fn prompt(&self) -> &str {
        &self.prompt
    }
}

pub(crate) fn apply_permission_override(
    config: &mut RunConfig,
    permissions: PermissionProfileOverride,
) {
    if let Some(active_permission_profile) = permissions.active_permission_profile {
        config.active_permission_profile = Some(active_permission_profile);
    }
    if let Some(approval_mode) = permissions.approval_mode {
        config.approval_mode = approval_mode;
    }
    if let Some(runtime_workspace_roots) = permissions.runtime_workspace_roots {
        config.runtime_workspace_roots = Some(runtime_workspace_roots);
    }
    if let Some(permission_rules) = permissions.permission_rules {
        config.permission_rules = permission_rules;
    }
    apply_permission_updates(config, permissions.permission_updates);
}

fn apply_permission_updates(config: &mut RunConfig, updates: Vec<PermissionUpdate>) {
    for update in updates {
        match update {
            PermissionUpdate::SetMode { mode, .. } => config.approval_mode = mode,
            PermissionUpdate::AddRules {
                behavior, rules, ..
            } => config
                .permission_rules
                .rules
                .extend(rules.into_iter().map(|rule| rule.into_rule(behavior))),
            PermissionUpdate::ReplaceRules {
                behavior, rules, ..
            } => {
                config
                    .permission_rules
                    .rules
                    .retain(|rule| rule.decision != behavior);
                config
                    .permission_rules
                    .rules
                    .extend(rules.into_iter().map(|rule| rule.into_rule(behavior)));
            }
            PermissionUpdate::RemoveRules {
                behavior, rules, ..
            } => config.permission_rules.rules.retain(|rule| {
                !rules
                    .iter()
                    .any(|remove| remove.matches_rule(rule, behavior))
            }),
            PermissionUpdate::AddDirectories { directories } => {
                for directory in directories {
                    if directory.source
                        == crate::runtime_permission::SESSION_METADATA_DIRECTORY_SOURCE
                    {
                        continue;
                    }
                    if let Some(existing) = config
                        .additional_working_directories
                        .iter_mut()
                        .find(|existing| existing.path == directory.path)
                    {
                        if existing.source
                            != crate::runtime_permission::SESSION_METADATA_DIRECTORY_SOURCE
                        {
                            existing.source = directory.source;
                        }
                    } else {
                        config.additional_working_directories.push(directory);
                    }
                }
            }
            PermissionUpdate::RemoveDirectories {
                destination,
                directories,
            } => config.additional_working_directories.retain(|directory| {
                directory.source == crate::runtime_permission::SESSION_METADATA_DIRECTORY_SOURCE
                    || directory.source != destination
                    || !directories.iter().any(|remove| remove == &directory.path)
            }),
        }
    }
}

pub struct ServerRequestWriter<W: Write> {
    id: Value,
    inner: W,
    buffer: Vec<u8>,
    projector: RuntimeEventProjector,
}

impl<W: Write> ServerRequestWriter<W> {
    pub fn new(id: Value, inner: W) -> Self {
        Self {
            id,
            inner,
            buffer: Vec::new(),
            projector: RuntimeEventProjector::default(),
        }
    }

    pub fn flush_remaining(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            let line = String::from_utf8_lossy(&self.buffer).to_string();
            self.buffer.clear();
            self.write_runtime_line(&line)?;
        }
        Ok(())
    }

    fn write_runtime_line(&mut self, line: &str) -> io::Result<()> {
        for event in self.projector.project_line(line) {
            protocol::write_server_event(&mut self.inner, &self.id, event)?;
        }
        Ok(())
    }

    fn write_server_event(&mut self, event: ServerEvent) -> io::Result<()> {
        protocol::write_server_event(&mut self.inner, &self.id, event)
    }
}

impl<W: Write> Write for ServerRequestWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buffer.extend_from_slice(buf);
        while let Some(pos) = self.buffer.iter().position(|&byte| byte == b'\n') {
            let line = String::from_utf8_lossy(&self.buffer[..pos]).to_string();
            self.buffer.drain(..=pos);
            self.write_runtime_line(&line)?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

pub fn thread_run_config(config: &RunConfig) -> RunConfig {
    let mut run_config = config.clone();
    run_config.output_format = OutputFormat::Jsonl;
    run_config.history_mode = match run_config.history_mode {
        HistoryMode::Record => HistoryMode::Record,
        HistoryMode::Disabled
        | HistoryMode::Resume(_)
        | HistoryMode::ResumeAt { .. }
        | HistoryMode::Fork(_) => HistoryMode::Disabled,
    };
    run_config.show_session_picker = false;
    run_config.desktop_notifications = false;
    run_config
}

pub fn thread_turn_to_json(turn: StoredThreadTurn) -> Value {
    json!({
        "threadId": turn.thread_id,
        "turnId": turn.turn_id,
        "index": turn.index,
        "role": turn.role,
        "itemsView": turn_items_view_to_json(turn.items_view),
        "items": turn.items,
    })
}

pub fn thread_item_to_json(item: StoredThreadItem) -> Value {
    json!({
        "threadId": item.thread_id,
        "turnId": item.turn_id,
        "itemId": item.item_id,
        "index": item.index,
        "item": item.item,
    })
}

fn turn_items_view_to_json(items_view: TurnItemsView) -> &'static str {
    match items_view {
        TurnItemsView::NotLoaded => "notLoaded",
        TurnItemsView::Summary => "summary",
        TurnItemsView::Full => "full",
    }
}

pub fn run(config: ServerConfig) -> i32 {
    match run_with_io(config, io::stdin().lock(), io::stdout()) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("deepanvil: server error: {error}");
            1
        }
    }
}

/// Errors that mean the client connection itself is gone; everything else is a
/// request-scoped failure and must be reported without closing the server.
fn is_connection_failure(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::NotConnected
            | io::ErrorKind::WriteZero
            | io::ErrorKind::UnexpectedEof
    )
}

fn run_with_io<R: BufRead, W: Write + Send + 'static>(
    config: ServerConfig,
    mut reader: R,
    writer: W,
) -> io::Result<()> {
    let mut line = String::new();
    let mut state = ServerState::start()?;
    let writer = Arc::new(Mutex::new(writer));
    let mut close_trigger = JsonlSupervisorCloseTrigger::NonIo(JsonlNonIoCloseTrigger::EndOfFile);
    let result = (|| -> io::Result<()> {
        loop {
            let bytes_read = match reader.read_line(&mut line) {
                Ok(bytes_read) => bytes_read,
                Err(error) => {
                    close_trigger = JsonlSupervisorCloseTrigger::Io(
                        JsonlSupervisorIoFailure::ReadFailed(error.to_string()),
                    );
                    return Err(error);
                }
            };
            if bytes_read == 0 {
                break;
            }
            let trimmed = line.trim();
            if !trimmed.is_empty() {
                if let Err(error) = handle_line(&config, &mut state, trimmed, Arc::clone(&writer)) {
                    if is_connection_failure(&error) {
                        close_trigger = JsonlSupervisorCloseTrigger::Io(
                            JsonlSupervisorIoFailure::WriteFailed(error.to_string()),
                        );
                        return Err(error);
                    }
                    // A request that failed must answer that request and leave the
                    // connection (and every other thread on it) alive: one bad line used to
                    // terminate the whole server, including unrelated in-flight turns.
                    let request_id = serde_json::from_str::<Value>(trimmed)
                        .ok()
                        .and_then(|value| value.get("id").cloned())
                        .unwrap_or(Value::Null);
                    let mut writer = writer.lock().map_err(lock_error)?;
                    protocol::write_server_event(
                        &mut *writer,
                        &request_id,
                        ServerEvent::error(error.to_string()),
                    )?;
                }
            }
            line.clear();
        }
        // The connection supervisor owns clean-EOF one-shot completion after it
        // settles any now-unreachable interaction routes.
        Ok(())
    })();
    let shutdown = state.shutdown(close_trigger);
    result.and(shutdown)
}

struct ServerState {
    supervisor: JsonlConnectionSupervisor,
    threads: JsonlSurfaceAdapter,
    shells: ServerShellManager,
    command_exec: CommandExecManager,
    permission_routes: JsonlOpaquePermissionRouter<JsonlPermissionRoute>,
    direct_interactions:
        JsonlDirectInteractionAdapter<direct_interaction_adapter::JsonlDirectInteractionRoute>,
    fuzzy_file_searches: FuzzyFileSearchManager,
    mention_searches: MentionSearchManager,
}

impl ServerState {
    fn start() -> io::Result<Self> {
        let threads = JsonlSurfaceAdapter::start()?;
        let connection_id = threads
            .connection_id()
            .ok_or_else(|| io::Error::other("JSONL surface connection is not bound"))?;
        let admission = JsonlConnectionAdmission::new(connection_id);
        let permission_router = JsonlOpaquePermissionRouter::new(admission.clone());
        let direct_interactions = JsonlDirectInteractionAdapter::new(admission.clone());
        let supervisor = JsonlConnectionSupervisor::new(
            admission,
            permission_router.clone(),
            direct_interactions.clone(),
        );
        Ok(Self {
            supervisor,
            threads,
            shells: ServerShellManager::default(),
            command_exec: CommandExecManager::default(),
            permission_routes: permission_router,
            direct_interactions,
            fuzzy_file_searches: FuzzyFileSearchManager::default(),
            mention_searches: MentionSearchManager::default(),
        })
    }

    fn shutdown(self, trigger: JsonlSupervisorCloseTrigger) -> io::Result<()> {
        let Self {
            supervisor,
            threads,
            shells,
            command_exec,
            permission_routes: _,
            direct_interactions: _,
            fuzzy_file_searches,
            mention_searches,
        } = self;
        supervisor
            .close(
                trigger,
                JsonlConnectionServices {
                    threads,
                    shells,
                    command_exec,
                    fuzzy_file_searches,
                    mention_searches,
                },
            )
            .into_io_result()
    }
}

impl ServerState {
    #[cfg(test)]
    fn join_active_turns(&mut self) {
        self.threads.wait_active_turns();
    }

    fn prune_finished_turns(&mut self) {
        self.threads.prune_finished_turns();
    }
}

#[cfg(test)]
impl Default for ServerState {
    fn default() -> Self {
        Self::start().expect("start server state")
    }
}

fn handle_line<W: Write + Send + 'static>(
    config: &ServerConfig,
    state: &mut ServerState,
    line: &str,
    writer: Arc<Mutex<W>>,
) -> io::Result<()> {
    state.prune_finished_turns();
    let submission = match Submission::decode(line) {
        Ok(submission) => submission,
        Err(error) => {
            write_locked_event(&writer, &error.id, ServerEvent::error(error.message))?;
            return Ok(());
        }
    };
    if let ClientOp::CommandExecRead {
        process_id,
        output_bytes_cap: Some(output_bytes_cap),
        ..
    } = &submission.op
    {
        state
            .command_exec
            .tighten_output_cap(process_id, *output_bytes_cap);
    }
    {
        let mut writer = writer.lock().map_err(lock_error)?;
        let outcome = drain_command_exec_processes(state, &mut *writer)?;
        write_command_exec_drain_outcome(state, outcome, &mut *writer)?;
    }

    router::dispatch_submission(config, state, submission, writer)?;
    state.prune_finished_turns();
    Ok(())
}

#[cfg(test)]
fn handle_line_for_test(
    config: &ServerConfig,
    state: &mut ServerState,
    line: &str,
    output: &mut Vec<u8>,
) -> io::Result<()> {
    let writer = Arc::new(Mutex::new(Vec::new()));
    handle_line(config, state, line, Arc::clone(&writer))?;
    state.join_active_turns();
    let mut writer = writer.lock().map_err(lock_error)?;
    output.extend_from_slice(&writer);
    writer.clear();
    Ok(())
}

fn write_locked_event<W: Write>(
    writer: &Arc<Mutex<W>>,
    id: &Value,
    event: ServerEvent,
) -> io::Result<()> {
    let mut writer = writer.lock().map_err(lock_error)?;
    protocol::write_server_event(&mut *writer, id, event)
}

fn lock_error<T>(_: std::sync::PoisonError<T>) -> io::Error {
    io::Error::other("server writer lock poisoned")
}

struct SharedServerRequestWriter<W: Write> {
    inner: Arc<Mutex<W>>,
    writer: ServerRequestWriter<LockedServerWriter<W>>,
}

impl<W: Write> SharedServerRequestWriter<W> {
    fn new(id: Value, inner: Arc<Mutex<W>>) -> Self {
        let locked = LockedServerWriter {
            inner: Arc::clone(&inner),
        };
        Self {
            inner,
            writer: ServerRequestWriter::new(id, locked),
        }
    }

    fn flush_remaining(&mut self) -> io::Result<()> {
        self.writer.flush_remaining()
    }

    fn write_server_event(&mut self, event: ServerEvent) -> io::Result<()> {
        self.writer.write_server_event(event)
    }
}

impl<W: Write> Write for SharedServerRequestWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writer.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.lock().map_err(lock_error)?.flush()
    }
}

struct ServerTurnOutput<W: Write + Send + 'static> {
    inner: SharedServerRequestWriter<W>,
    buffer: Vec<u8>,
    deferred_lines: Vec<Vec<u8>>,
}

impl<W: Write + Send + 'static> ServerTurnOutput<W> {
    fn new(id: Value, inner: Arc<Mutex<W>>) -> Self {
        Self {
            inner: SharedServerRequestWriter::new(id, inner),
            buffer: Vec::new(),
            deferred_lines: Vec::new(),
        }
    }

    fn process_line(&mut self, line: Vec<u8>) -> io::Result<()> {
        if is_runtime_generation_terminal_line(&line) {
            self.deferred_lines.push(line);
        } else {
            self.inner.write_all(&line)?;
        }
        Ok(())
    }

    fn flush_remaining(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            let line = std::mem::take(&mut self.buffer);
            self.process_line(line)?;
        }
        self.inner.flush_remaining()
    }

    fn finish(&mut self, commit_terminal: bool) -> io::Result<()> {
        self.flush_remaining()?;
        if commit_terminal {
            for line in self.deferred_lines.drain(..) {
                self.inner.write_all(&line)?;
            }
            self.inner.flush_remaining()?;
        } else {
            self.deferred_lines.clear();
        }
        Ok(())
    }
}

impl<W: Write + Send + 'static> Write for ServerTurnOutput<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buffer.extend_from_slice(buf);
        while let Some(pos) = self.buffer.iter().position(|byte| *byte == b'\n') {
            let line = self.buffer.drain(..=pos).collect::<Vec<_>>();
            self.process_line(line)?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<W: Write + Send + 'static> HostedOperationWriter for ServerTurnOutput<W> {
    fn finish_generation(&mut self, commit_terminal: bool) -> io::Result<()> {
        self.finish(commit_terminal)
    }
}

impl<W: Write + Send + 'static> surface_adapter::JsonlSurfaceOutput for ServerTurnOutput<W> {
    fn write_server_event(&mut self, event: ServerEvent) -> io::Result<()> {
        self.inner.write_server_event(event)
    }

    fn supports_direct_server_events(&self) -> bool {
        true
    }
}

#[derive(serde::Deserialize)]
struct RuntimeGenerationEventLine {
    #[serde(rename = "type")]
    event_type: deepanvil_core::event_schema::EventType,
    payload: Value,
}

fn is_runtime_generation_terminal_line(line: &[u8]) -> bool {
    let Ok(event) = serde_json::from_slice::<RuntimeGenerationEventLine>(line) else {
        return false;
    };
    match event.event_type {
        deepanvil_core::event_schema::EventType::SessionCompleted => true,
        deepanvil_core::event_schema::EventType::Error => {
            event.payload["message"].as_str() == Some("turn cancelled")
        }
        _ => false,
    }
}

struct LockedServerWriter<W: Write> {
    inner: Arc<Mutex<W>>,
}

impl<W: Write> Write for LockedServerWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // Write the entire buffer under a single lock acquisition. The inner
        // writer may return a partial write, and `write_all` on the caller
        // side would otherwise re-enter `write` (re-acquiring the lock) and
        // let another thread's JSON interleave inside one logical line.
        let mut inner = self.inner.lock().map_err(lock_error)?;
        let mut written = 0;
        while written < buf.len() {
            let n = inner.write(&buf[written..])?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "locked server writer made no progress",
                ));
            }
            written += n;
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.lock().map_err(lock_error)?.flush()
    }
}

struct PersistedSessionPermissionGrant {
    additional_working_directories: Vec<deepanvil_core::config::AdditionalWorkingDirectory>,
    metadata_writable_directories: Vec<PathBuf>,
    network_domain_permissions: HashMap<String, deepanvil_core::config::PermissionProfileNetworkAccess>,
}

fn push_unique_path(paths: &mut Vec<PathBuf>, path: PathBuf) {
    if !paths.contains(&path) {
        paths.push(path);
    }
}

fn materialize_session_permission_grant(
    threads: &JsonlSurfaceAdapter,
    thread_id: &str,
    runtime_workspace_roots: &[PathBuf],
    permissions: &protocol::RequestPermissionProfile,
) -> io::Result<PersistedSessionPermissionGrant> {
    let file_system = permissions.file_system.as_ref();
    let roots = file_system
        .into_iter()
        .flat_map(|file_system| file_system.write.iter().flatten())
        .filter(|path| !path.as_os_str().is_empty());
    let mut thread = threads.read_thread_result(thread_id, false, false)?;
    for root in roots {
        for root in materialize_workspace_roots_paths(&thread.cwd, runtime_workspace_roots, root) {
            if deepanvil_tools::sandbox::is_protected_metadata_root(&root) {
                if deepanvil_tools::sandbox::is_safe_metadata_writable_root(&root) {
                    push_unique_path(&mut thread.metadata_writable_directories, root);
                }
            } else if !thread
                .additional_working_directories
                .iter()
                .any(|directory| directory.path == root)
            {
                thread.additional_working_directories.push(
                    deepanvil_core::config::AdditionalWorkingDirectory::new(root, "session"),
                );
            }
        }
    }
    if let Some(network) = permissions.network.as_ref() {
        for (domain, access) in &network.domains {
            thread
                .network_domain_permissions
                .insert(domain.clone(), *access);
        }
    }
    Ok(PersistedSessionPermissionGrant {
        additional_working_directories: thread.additional_working_directories,
        metadata_writable_directories: thread.metadata_writable_directories,
        network_domain_permissions: thread.network_domain_permissions,
    })
}

fn run_shell_start<W: Write>(
    config: &ServerConfig,
    state: &mut ServerState,
    thread_id: Option<&str>,
    command: &str,
    description: Option<String>,
    terminal: crate::shell_session::ShellTerminalMode,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    if command.trim().is_empty() {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("shell command must not be empty"),
        );
    }
    let cwd = server_cwd(&config.run_config)?;
    let task_registry = match thread_id {
        Some(thread_id) => match state.threads.task_registry(thread_id) {
            Some(registry) => Some(registry),
            None => {
                return protocol::write_server_event(
                    writer,
                    &id,
                    ServerEvent::error(format!("unknown thread: {thread_id}")),
                );
            }
        },
        None => None,
    };
    let command_text = command.to_string();
    let command = ShellSessionCommand {
        command: command_text.clone(),
        argv: None,
        cwd: cwd.clone(),
        additional_readable_directories: Vec::new(),
        additional_working_directories: Vec::new(),
        denied_working_directories: Vec::new(),
        allowed_unix_socket_roots: Vec::new(),
        metadata_read_only_paths: Vec::new(),
        env: Default::default(),
        description: description.unwrap_or_else(|| command_text.clone()),
        terminal,
        sandbox: ShellSandboxMode::WorkspaceWrite {
            network_access: false,
            exclude_tmpdir_env_var: false,
            exclude_slash_tmp: false,
        },
    };
    let handle = match state.shells.spawn(&cwd, command, task_registry) {
        Ok(handle) => handle,
        Err(error) => {
            return protocol::write_server_event(
                writer,
                &id,
                ServerEvent::error(format!("failed to start shell: {error}")),
            );
        }
    };
    protocol::write_server_event(
        writer,
        &id,
        ServerEvent::ShellStarted {
            shell_id: Value::from(handle.id),
            task_id: Value::from(handle.task_id),
            command: Value::from(command_text),
            status: Value::from("running"),
            requested_terminal_mode: Value::from(handle.requested_terminal.as_str()),
            effective_terminal_mode: Value::from(handle.effective_terminal.as_str()),
        },
    )
}

fn run_shell_capabilities<W: Write>(id: Value, writer: &mut W) -> io::Result<()> {
    let capabilities = crate::shell_session::shell_runtime_capabilities();
    protocol::write_server_event(
        writer,
        &id,
        ServerEvent::ShellCapabilities {
            platform: Value::from(capabilities.platform),
            supports_pty: Value::from(capabilities.supports_pty),
            supports_pty_resize: Value::from(capabilities.supports_pty_resize),
            supported_terminal_modes: Value::from(vec![Value::from("pipe"), Value::from("pty")]),
            fallback_terminal_mode: Value::from(capabilities.fallback_terminal_mode.as_str()),
            command_exec_streaming_requires_process_id: Value::from(
                capabilities.command_exec_streaming_requires_process_id,
            ),
        },
    )
}

fn run_shell_write<W: Write>(
    state: &mut ServerState,
    shell_id: &str,
    input: &str,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    let Some(result) = state.shells.write_stdin(shell_id, input) else {
        return unknown_shell(writer, &id, shell_id);
    };
    if let Err(error) = result {
        return protocol::write_server_event(writer, &id, ServerEvent::error(error.to_string()));
    }
    protocol::write_server_event(
        writer,
        &id,
        ServerEvent::ShellUpdated {
            shell_id: Value::from(shell_id.to_string()),
            status: Value::from("running"),
            cols: Value::Null,
            rows: Value::Null,
            stdout: Value::Null,
            stderr: Value::Null,
            exit_code: Value::Null,
            cap_reached: Value::Null,
            description: Value::Null,
        },
    )
}

fn run_shell_update<W: Write>(
    state: &mut ServerState,
    shell_id: &str,
    description: Option<&str>,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    let Some(description) = description else {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("shell update did not include any supported fields"),
        );
    };
    let Some(result) = state.shells.update_description(shell_id, description) else {
        return unknown_shell(writer, &id, shell_id);
    };
    if let Err(error) = result {
        return protocol::write_server_event(writer, &id, ServerEvent::error(error.to_string()));
    }
    protocol::write_server_event(
        writer,
        &id,
        ServerEvent::ShellUpdated {
            shell_id: Value::from(shell_id.to_string()),
            status: Value::from("updated"),
            cols: Value::Null,
            rows: Value::Null,
            stdout: Value::Null,
            stderr: Value::Null,
            exit_code: Value::Null,
            cap_reached: Value::Null,
            description: Value::from(description.trim().to_string()),
        },
    )
}

fn run_shell_close<W: Write>(
    state: &mut ServerState,
    shell_id: &str,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    let Some(result) = state.shells.close_stdin(shell_id) else {
        return unknown_shell(writer, &id, shell_id);
    };
    if let Err(error) = result {
        return protocol::write_server_event(writer, &id, ServerEvent::error(error.to_string()));
    }
    protocol::write_server_event(
        writer,
        &id,
        ServerEvent::ShellUpdated {
            shell_id: Value::from(shell_id.to_string()),
            status: Value::from("stdin_closed"),
            cols: Value::Null,
            rows: Value::Null,
            stdout: Value::Null,
            stderr: Value::Null,
            exit_code: Value::Null,
            cap_reached: Value::Null,
            description: Value::Null,
        },
    )
}

fn run_shell_resize<W: Write>(
    state: &mut ServerState,
    shell_id: &str,
    cols: u16,
    rows: u16,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    if cols == 0 || rows == 0 {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("shell resize cols and rows must be greater than zero"),
        );
    }
    let Some(result) = state.shells.resize(shell_id, cols, rows) else {
        return unknown_shell(writer, &id, shell_id);
    };
    if let Err(error) = result {
        return protocol::write_server_event(writer, &id, ServerEvent::error(error.to_string()));
    }
    protocol::write_server_event(
        writer,
        &id,
        ServerEvent::ShellUpdated {
            shell_id: Value::from(shell_id.to_string()),
            status: Value::from("resized"),
            cols: Value::from(cols),
            rows: Value::from(rows),
            stdout: Value::Null,
            stderr: Value::Null,
            exit_code: Value::Null,
            cap_reached: Value::Null,
            description: Value::Null,
        },
    )
}

fn run_shell_list<W: Write>(state: &mut ServerState, id: Value, writer: &mut W) -> io::Result<()> {
    let command_exec_shell_ids = state.command_exec.active_shell_ids();
    for result in state.shells.reap_requested_stops() {
        write_reaped_shell(state, &id, result, writer)?;
    }
    for result in state
        .shells
        .reap_completed_except(&command_exec_shell_ids)?
    {
        write_reaped_shell(state, &id, result, writer)?;
    }
    let shells = state
        .shells
        .list()
        .into_iter()
        .filter(|snapshot| !command_exec_shell_ids.contains(&snapshot.id))
        .map(shell_snapshot_to_json)
        .collect::<Vec<_>>();
    protocol::write_server_event(
        writer,
        &id,
        ServerEvent::ShellListed {
            shells: Value::from(shells),
        },
    )
}

fn write_reaped_shell<W: Write>(
    state: &mut ServerState,
    id: &Value,
    result: io::Result<crate::shell_session::ShellSessionOutput>,
    writer: &mut W,
) -> io::Result<()> {
    match result {
        Ok(output) => write_shell_completed(writer, id, output),
        Err(error) => {
            if let Some(failure) = crate::shell_session::ShellSessionFinishError::from_io(&error)
                && state
                    .command_exec
                    .report_finish_failure(&failure.session_id, &error, writer)?
            {
                return Ok(());
            }
            protocol::write_server_event(writer, id, ServerEvent::error(error.to_string()))
        }
    }
}

fn run_shell_read<W: Write>(
    state: &mut ServerState,
    shell_id: &str,
    timeout_ms: u64,
    output_bytes_cap: Option<usize>,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    let mut target = None;
    for result in state.shells.reap_requested_stops() {
        let matches_target = match &result {
            Ok(output) => output.id == shell_id,
            Err(error) => crate::shell_session::ShellSessionFinishError::from_io(error)
                .is_some_and(|failure| failure.session_id == shell_id),
        };
        if matches_target {
            target = Some(result);
        } else {
            write_reaped_shell(state, &id, result, writer)?;
        }
    }
    if let Some(result) = target {
        return match result {
            Ok(output) => write_shell_completed_with_cap(writer, &id, output, output_bytes_cap),
            Err(error) => write_reaped_shell(state, &id, Err(error), writer),
        };
    }
    let Some(result) = state
        .shells
        .read(shell_id, Duration::from_millis(timeout_ms.max(1)))
    else {
        return unknown_shell(writer, &id, shell_id);
    };
    let output = match result {
        Ok(output) => output,
        Err(error) => {
            return write_reaped_shell(state, &id, Err(error), writer);
        }
    };
    if output.status == deepanvil_core::task_types::TaskStatus::Running {
        let stdout = cap_text(&output.stdout, output_bytes_cap);
        let stderr = cap_text(&output.stderr, output_bytes_cap);
        let cap_reached = shell_output_cap_reached(&output, output_bytes_cap);
        write_shell_output_deltas_with_cap(writer, &id, &output, false, output_bytes_cap)?;
        protocol::write_server_event(
            writer,
            &id,
            ServerEvent::ShellUpdated {
                shell_id: Value::from(output.id),
                status: Value::from("running"),
                cols: Value::Null,
                rows: Value::Null,
                stdout: Value::from(stdout),
                stderr: Value::from(stderr),
                exit_code: Value::Null,
                cap_reached: shell_cap_reached_value(output_bytes_cap, cap_reached),
                description: Value::Null,
            },
        )
    } else {
        write_shell_completed_with_cap(writer, &id, output, output_bytes_cap)
    }
}

fn run_shell_kill<W: Write>(
    state: &mut ServerState,
    shell_id: &str,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    let Some(result) = state.shells.kill(shell_id) else {
        return unknown_shell(writer, &id, shell_id);
    };
    write_reaped_shell(state, &id, result, writer)
}

fn run_command_exec<W: Write>(
    config: &ServerConfig,
    state: &mut ServerState,
    thread_id: Option<&str>,
    command: &[String],
    command_is_argv: bool,
    process_id: Option<&str>,
    cwd: Option<&PathBuf>,
    env: &protocol::CommandEnvOverrides,
    options: &protocol::CommandExecOptions,
    approved_permissions: Option<&protocol::RequestPermissionProfile>,
    terminal: crate::shell_session::ShellTerminalMode,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    if command.is_empty() {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("command/exec command must not be empty"),
        );
    }
    if options.sandbox_policy != protocol::CommandSandboxPolicy::Default
        && options.permission_profile.is_some()
    {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("`permissionProfile` cannot be combined with `sandboxPolicy`"),
        );
    }
    if options.disable_timeout && options.timeout_ms.is_some() {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("command/exec cannot set both timeoutMs and disableTimeout"),
        );
    }
    if options.disable_output_cap && options.output_bytes_cap.is_some() {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("command/exec cannot set both outputBytesCap and disableOutputCap"),
        );
    }
    if options.has_size && !terminal.is_pty() {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("command/exec size requires tty: true"),
        );
    }
    let (terminal_cols, terminal_rows) = terminal.size();
    if terminal_cols == Some(0) || terminal_rows == Some(0) {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("command/exec size rows and cols must be greater than 0"),
        );
    }
    let timeout_ms = match options.timeout_ms {
        Some(timeout_ms) => match u64::try_from(timeout_ms) {
            Ok(timeout_ms) => timeout_ms,
            Err(_) => {
                return protocol::write_server_event(
                    writer,
                    &id,
                    ServerEvent::error(format!(
                        "command/exec timeoutMs must be non-negative, got {timeout_ms}"
                    )),
                );
            }
        },
        None => 120_000,
    };
    if process_id.is_none()
        && (terminal.is_pty() || options.stream_stdin || options.stream_stdout_stderr)
    {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error(
                "command/exec tty or streaming requires a client-supplied processId",
            ),
        );
    }
    let command_text = if command_is_argv {
        protocol::shell_join(command)
    } else {
        command[0].clone()
    };
    let workspace_root = server_cwd(&config.run_config)?;
    let requested_cwd = cwd.cloned().unwrap_or_else(|| workspace_root.clone());
    let identity = match deepanvil_core::workspace_identity::WorkspaceIdentity::new(&workspace_root) {
        Ok(identity) => identity,
        Err(error) => {
            return protocol::write_server_event(
                writer,
                &id,
                ServerEvent::error(format!("workspace identity unavailable: {error:?}")),
            );
        }
    };
    let cwd = match identity.resolve_cwd(&requested_cwd) {
        Ok(cwd) => cwd,
        Err(error) => {
            return protocol::write_server_event(
                writer,
                &id,
                ServerEvent::error(format!("command/exec cwd rejected: {error:?}")),
            );
        }
    };
    let (
        mut additional_working_directories,
        mut metadata_writable_directories,
        thread_permission_profile,
        runtime_workspace_roots,
        thread_network_domain_permissions,
    ) = match thread_id {
        Some(thread_id) => {
            state.prune_finished_turns();
            match state.threads.thread(thread_id) {
                Some(thread) => (
                    thread
                        .additional_working_directories()
                        .iter()
                        .map(|directory| directory.path.clone())
                        .collect(),
                    thread.metadata_writable_directories().to_vec(),
                    thread.active_permission_profile().cloned(),
                    thread.runtime_workspace_roots().to_vec(),
                    thread.network_domain_permissions().clone(),
                ),
                None => {
                    return protocol::write_server_event(
                        writer,
                        &id,
                        ServerEvent::error(format!("unknown thread: {thread_id}")),
                    );
                }
            }
        }
        None => (
            Vec::new(),
            Vec::new(),
            None,
            config
                .run_config
                .runtime_workspace_roots
                .clone()
                .unwrap_or_default(),
            HashMap::new(),
        ),
    };
    let mut effective_sandbox = match command_exec_sandbox_mode(
        &config.run_config,
        options,
        thread_permission_profile.as_ref(),
        &cwd,
        &runtime_workspace_roots,
        std::env::var_os("TMPDIR").map(PathBuf::from).as_deref(),
    ) {
        Ok(sandbox) => sandbox,
        Err(error) => {
            return protocol::write_server_event(writer, &id, ServerEvent::error(error));
        }
    };
    for (domain, access) in thread_network_domain_permissions {
        match access {
            deepanvil_core::config::PermissionProfileNetworkAccess::Deny => {
                effective_sandbox
                    .network_policy_domains
                    .insert(domain, access);
            }
            deepanvil_core::config::PermissionProfileNetworkAccess::Allow => {
                effective_sandbox
                    .network_policy_domains
                    .entry(domain)
                    .or_insert(access);
            }
        }
    }
    additional_working_directories.extend(effective_sandbox.additional_writable_roots.clone());
    metadata_writable_directories.extend(effective_sandbox.metadata_writable_roots.clone());
    if let Some(file_system) =
        approved_permissions.and_then(|permissions| permissions.file_system.as_ref())
    {
        for requested in file_system.write.iter().flatten() {
            for root in materialize_workspace_roots_paths(
                &cwd.display().to_string(),
                &runtime_workspace_roots,
                requested,
            ) {
                if deepanvil_tools::sandbox::is_protected_metadata_root(&root) {
                    if deepanvil_tools::sandbox::is_safe_metadata_writable_root(&root) {
                        push_unique_path(&mut metadata_writable_directories, root);
                    }
                } else {
                    push_unique_path(&mut additional_working_directories, root);
                }
            }
        }
    }
    let denied_writable_directories = effective_sandbox.denied_writable_roots.clone();
    if let protocol::CommandSandboxPolicy::WorkspaceWrite { writable_roots, .. } =
        &options.sandbox_policy
    {
        additional_working_directories.extend(writable_roots.iter().cloned());
    }
    #[cfg(windows)]
    if !effective_sandbox.network_policy_domains.is_empty() {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error(
                "Windows domain-restricted network sandbox is unavailable; refusing to run without an OS-enforced network boundary",
            ),
        );
    }
    let mut retry_block_reporter = None;
    let mut retry_block_receiver = None;
    let command_permission_request = thread_id.map(|thread_id| JsonlCommandExecPermissionRequest {
        thread_id: thread_id.to_string(),
        runtime_workspace_roots: runtime_workspace_roots.clone(),
        command: command.to_vec(),
        command_is_argv,
        process_id: process_id.map(ToString::to_string),
        cwd: Some(cwd.clone()),
        env: env.clone(),
        options: options.clone(),
        terminal,
        event_id: id.clone(),
    });
    if !effective_sandbox.network_policy_domains.is_empty() {
        let (block_sender, block_receiver) = runtime_network_block_channel();
        retry_block_reporter = Some(block_sender);
        retry_block_receiver = Some(block_receiver);
    }
    if let Some(process_id) = process_id {
        if let Err(error) = state.command_exec.insert(
            process_id.to_string(),
            CommandExecProcess {
                shell_id: None,
                command_event_id: id.clone(),
                command: command.to_vec(),
                cwd: cwd.clone(),
                display_cwd: requested_cwd.clone(),
                stream_output: terminal.is_pty() || options.stream_stdout_stderr,
                output_bytes_cap: options
                    .output_bytes_cap
                    .and_then(|cap| usize::try_from(cap).ok()),
                output_offset: 0,
                stdout_len: 0,
                stderr_len: 0,
                stdout_cap_reached: false,
                stderr_cap_reached: false,
                network_permission_blocks: retry_block_receiver.take(),
                permission_request: command_permission_request.clone(),
                _network_proxy: None,
            },
        ) {
            return protocol::write_server_event(writer, &id, ServerEvent::error(error));
        }
    }
    let mut network_proxy = if effective_sandbox.network_policy_domains.is_empty() {
        None
    } else {
        match RuntimeNetworkProxy::start_with_block_reporter(
            RuntimeNetworkPolicy::new(effective_sandbox.network_policy_domains.clone()),
            retry_block_reporter,
        ) {
            Ok(proxy) => Some(proxy),
            Err(error) => {
                if let Some(process_id) = process_id {
                    state.command_exec.remove(process_id);
                }
                return protocol::write_server_event(
                    writer,
                    &id,
                    ServerEvent::error(format!("failed to start network proxy: {error}")),
                );
            }
        }
    };
    let mut command_env = env.clone();
    if let Some(proxy) = network_proxy.as_ref() {
        let proxy_url = proxy.proxy_url().to_string();
        for key in [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
        ] {
            command_env.insert(key.to_string(), Some(proxy_url.clone()));
        }
        for key in ["NO_PROXY", "no_proxy"] {
            command_env.insert(key.to_string(), None);
        }
    }
    let handle = match state.shells.spawn_with_metadata_roots(
        &cwd,
        ShellSessionCommand {
            command: command_text.clone(),
            argv: command_is_argv.then(|| command.to_vec()),
            cwd: cwd.clone(),
            additional_readable_directories: effective_sandbox.additional_readable_roots,
            additional_working_directories,
            denied_working_directories: denied_writable_directories.clone(),
            allowed_unix_socket_roots: effective_sandbox.allowed_unix_socket_roots,
            metadata_read_only_paths: Vec::new(),
            env: command_env,
            description: command_text,
            terminal,
            sandbox: effective_sandbox.mode,
        },
        metadata_writable_directories,
        None,
    ) {
        Ok(handle) => handle,
        Err(error) => {
            if let Some(process_id) = process_id {
                state.command_exec.remove(process_id);
            }
            return protocol::write_server_event(
                writer,
                &id,
                ServerEvent::error(format!("failed to start command: {error}")),
            );
        }
    };
    if let Some(process_id) = process_id {
        if let Some(proxy) = network_proxy.take() {
            state.command_exec.retain_network_proxy(process_id, proxy);
        }
        state.command_exec.activate(process_id, handle.id);
        protocol::write_server_event(
            writer,
            &id,
            ServerEvent::CommandExecStarted {
                process_id: Value::from(process_id.to_string()),
            },
        )?;
        let drain_outcome = if terminal.is_pty() || options.stream_stdout_stderr {
            drain_command_exec_processes_until_output_or_timeout(
                state,
                writer,
                Duration::from_secs(1),
            )?
        } else {
            drain_command_exec_processes_with_timeout(state, writer, Duration::from_millis(250))?
        };
        match drain_outcome {
            CommandExecDrainOutcome::NetworkPermissionRequired { request, block } => {
                return request_command_exec_network_permission(state, request, block, writer);
            }
            CommandExecDrainOutcome::NetworkPermissionDenied {
                command_event_id,
                reason,
            } => {
                return protocol::write_server_event(
                    writer,
                    &command_event_id,
                    ServerEvent::error(reason),
                );
            }
            CommandExecDrainOutcome::Drained => {}
        }
        return Ok(());
    }

    let mut output = match state
        .shells
        .wait(&handle.id, Duration::from_millis(timeout_ms.max(1)))
    {
        Ok(output) => output,
        Err(error) => {
            return protocol::write_server_event(
                writer,
                &id,
                ServerEvent::error(error.to_string()),
            );
        }
    };
    if let Some(blocked_hosts) = retry_block_receiver
        && let Some(block) = CommandExecPermissionPolicy::network_permission_block(blocked_hosts)
    {
        if let Some(denial) = CommandExecPermissionPolicy::network_block_denial(&block) {
            return protocol::write_server_event(writer, &id, ServerEvent::error(denial.reason));
        }
        if let Some(request) = command_permission_request.clone() {
            return request_command_exec_network_permission(state, request, block, writer);
        }
    }
    if let Some(diagnostic) = diagnose_sandbox_denial(&cwd, &output.stdout, &output.stderr) {
        // Parsed process output is explanatory only; only a structured
        // backend receipt may authorize a capability escalation.
        append_sandbox_diagnostic_to_stderr(&mut output.stderr, &diagnostic);
    }
    protocol::write_server_event(
        writer,
        &id,
        ServerEvent::CommandExecCompleted {
            process_id: Value::Null,
            exit_code: output.exit_code.map(Value::from).unwrap_or(Value::Null),
            stdout: Value::from(cap_text(
                &output.stdout,
                options
                    .output_bytes_cap
                    .and_then(|cap| usize::try_from(cap).ok()),
            )),
            stderr: Value::from(cap_text(
                &output.stderr,
                options
                    .output_bytes_cap
                    .and_then(|cap| usize::try_from(cap).ok()),
            )),
        },
    )
}

fn request_command_exec_network_permission<W: Write>(
    state: &mut ServerState,
    request: JsonlCommandExecPermissionRequest,
    block: RuntimeNetworkBlockReport,
    writer: &mut W,
) -> io::Result<()> {
    let prompt = CommandExecPermissionPolicy::network_block_prompt(&block)
        .expect("command/exec network permission prompts require requestable blocks");
    let (_origin, _kind, reason, permissions) = prompt.into_request_parts();
    request_command_exec_permission(state, request, reason, permissions, writer)
}

fn request_command_exec_permission<W: Write>(
    state: &mut ServerState,
    request: JsonlCommandExecPermissionRequest,
    reason: String,
    permissions: protocol::RequestPermissionProfile,
    writer: &mut W,
) -> io::Result<()> {
    let thread_id = request.thread_id.clone();
    let command_value = Value::Array(request.command.iter().cloned().map(Value::String).collect());
    let cwd_value = request
        .cwd
        .as_ref()
        .map(|path| Value::String(path.display().to_string()))
        .unwrap_or(Value::Null);
    let capability = command_capability_receipt(&request);
    let request_id = format!(
        "permission-command-{}",
        request
            .event_id
            .as_str()
            .map(ToString::to_string)
            .unwrap_or_else(|| request.event_id.to_string())
    );
    let request_id = state.permission_routes.register(
        request_id,
        JsonlRetiredRequestOwner::CommandExecPermission,
        JsonlPermissionRoute::CommandExec {
            request: Box::new(request),
        },
    )?;
    let frame_digest = jsonl_response_digest(&json!({
        "id": &request_id,
        "event": "permission_request",
        "requestId": &request_id,
        "threadId": &thread_id,
        "turnId": Value::Null,
        "reason": &reason,
        "permissions": &permissions,
        "command": &command_value,
        "cwd": &cwd_value,
        "capability": &capability,
    }))?;
    state
        .permission_routes
        .mark_writing(&request_id, frame_digest)?;
    protocol::write_server_event(
        writer,
        &Value::from(request_id.clone()),
        ServerEvent::PermissionRequest {
            request_id: json!(request_id.clone()),
            thread_id: json!(thread_id),
            turn_id: Value::Null,
            reason: json!(reason),
            permissions: serde_json::to_value(&permissions).unwrap_or(Value::Null),
            command: command_value,
            cwd: cwd_value,
            capability,
        },
    )?;
    writer.flush()?;
    state
        .permission_routes
        .mark_published(&request_id, frame_digest)
}

fn command_capability_receipt(request: &JsonlCommandExecPermissionRequest) -> Value {
    let (write_roots, network, capabilities) = match &request.options.sandbox_policy {
        protocol::CommandSandboxPolicy::WorkspaceWrite {
            writable_roots,
            network_access,
            ..
        } => (
            writable_roots.clone(),
            *network_access,
            deepanvil_core::capability::CapabilitySet {
                read: true,
                write: true,
                metadata_write: false,
                network: *network_access,
                shell: true,
                agent: false,
            },
        ),
        protocol::CommandSandboxPolicy::ReadOnly { network_access } => (
            Vec::new(),
            *network_access,
            deepanvil_core::capability::CapabilitySet {
                read: true,
                write: false,
                metadata_write: false,
                network: *network_access,
                shell: true,
                agent: false,
            },
        ),
        protocol::CommandSandboxPolicy::ExternalSandbox { network_access } => (
            Vec::new(),
            matches!(network_access, protocol::NetworkAccess::Enabled),
            deepanvil_core::capability::CapabilitySet::read_only(),
        ),
        protocol::CommandSandboxPolicy::DangerFullAccess => (
            Vec::new(),
            true,
            deepanvil_core::capability::CapabilitySet::all(),
        ),
        protocol::CommandSandboxPolicy::Default | protocol::CommandSandboxPolicy::Other => (
            Vec::new(),
            false,
            deepanvil_core::capability::CapabilitySet::workspace_write(),
        ),
    };
    let (enforcement, backend) = command_sandbox_enforcement(&request.options.sandbox_policy);
    let enforcement = match enforcement {
        deepanvil_core::capability::EnforcementState::Enforced => "enforced",
        deepanvil_core::capability::EnforcementState::Advisory => "advisory",
        deepanvil_core::capability::EnforcementState::Unavailable => "unavailable",
    };
    json!({
        "requestId": &request.event_id,
        "processClass": "sandboxed-tool",
        "enforcement": enforcement,
        "backend": backend,
        "capabilities": serde_json::to_value(capabilities).unwrap_or(Value::Null),
        "readRoots": &request.runtime_workspace_roots,
        "writeRoots": write_roots,
        "metadataRoots": [],
        "deniedRoots": [],
        "network": network,
        "networkTargets": [],
    })
}

fn command_sandbox_enforcement(
    policy: &protocol::CommandSandboxPolicy,
) -> (deepanvil_core::capability::EnforcementState, String) {
    match policy {
        protocol::CommandSandboxPolicy::ExternalSandbox { .. } => (
            deepanvil_core::capability::EnforcementState::Unavailable,
            "external-sandbox".to_string(),
        ),
        protocol::CommandSandboxPolicy::DangerFullAccess => (
            deepanvil_core::capability::EnforcementState::Advisory,
            "trusted-host".to_string(),
        ),
        _ => {
            #[cfg(windows)]
            {
                (
                    deepanvil_core::capability::EnforcementState::Enforced,
                    "windows-sandbox".to_string(),
                )
            }
            #[cfg(not(windows))]
            {
                let decision = deepanvil_tools::sandbox::enforcement_decision();
                (decision.state, decision.backend)
            }
        }
    }
}

fn append_sandbox_diagnostic_to_stderr(stderr: &mut String, diagnostic: &SandboxDenialDiagnostic) {
    let message = format!(
        "Sandbox diagnostic (process output, non-authoritative): {}",
        diagnostic.message
    );
    if stderr.trim_end().is_empty() {
        *stderr = message;
    } else {
        stderr.push_str(&format!("\n\n{message}"));
    }
}

fn run_command_exec_list<W: Write>(
    state: &mut ServerState,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    let shell_snapshots = state
        .shells
        .list()
        .into_iter()
        .map(|snapshot| (snapshot.id.clone(), snapshot))
        .collect::<HashMap<_, _>>();
    let observed_exits = shell_snapshots
        .values()
        .filter(|snapshot| !snapshot.status.is_active())
        .map(|snapshot| snapshot.id.as_str())
        .collect::<std::collections::HashSet<_>>();
    if !observed_exits.is_empty() {
        loop {
            let outcome = state.command_exec.drain_observed_exits(
                state.shells.sessions_mut(),
                &observed_exits,
                writer,
            )?;
            if matches!(outcome, CommandExecDrainOutcome::Drained) {
                break;
            }
            write_command_exec_drain_outcome(state, outcome, writer)?;
        }
    }
    let processes = state
        .command_exec
        .list()
        .into_iter()
        .map(|snapshot| {
            let shell_snapshot = snapshot
                .shell_id
                .as_ref()
                .and_then(|shell_id| shell_snapshots.get(shell_id));
            command_exec_snapshot_to_json(snapshot, shell_snapshot)
        })
        .collect::<Vec<_>>();
    protocol::write_server_event(
        writer,
        &id,
        ServerEvent::CommandExecListed {
            processes: Value::from(processes),
        },
    )
}

fn run_command_exec_write<W: Write>(
    state: &mut ServerState,
    process_id: &str,
    delta_base64: Option<&str>,
    close_stdin: bool,
    id: Value,
    writer: &mut W,
) -> io::Result<()> {
    if delta_base64.is_none() && !close_stdin {
        return protocol::write_server_event(
            writer,
            &id,
            ServerEvent::error("command/exec/write requires deltaBase64 or closeStdin"),
        );
    }
    state.command_exec.write_to_process(
        state.shells.sessions_mut(),
        process_id,
        delta_base64,
        close_stdin,
        &id,
        writer,
    )
}

fn run_command_exec_read<W: Write>(
