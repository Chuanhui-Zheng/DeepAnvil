use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use toml::Value;

use crate::approval_rules::PermissionRules;
use crate::approval_types::ApprovalMode;
use crate::config::{
    BudgetConfig, ComputerUseConfig, DEFAULT_MAX_WORKFLOW_AGENTS_PER_RUN,
    DEFAULT_MAX_WORKFLOW_CONCURRENT_AGENTS, MAX_WORKFLOW_AGENT_RETRIES, ModelRuntimeConfig,
    PermissionProfileConfig, ProviderConnection, ProviderKind, ReasoningEffort, ThemeName,
    ToolConfig, WorkflowConfig, WorkflowTeamConfig,
};
use crate::model::ModelDefinition;
use crate::subagent_config::SubagentConfig;

pub use crate::home::DEEPANVIL_HOME_ENV;
pub const USER_CONFIG_FILE: &str = "config.toml";
pub const AUTH_FILE: &str = "auth.json";
pub const PROVIDERS_FILE: &str = "providers.toml";

/// `[pricing]`: whether DeepAnvil refreshes DeepSeek's prices from models.dev.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct PricingFileConfig {
    #[serde(default = "default_true")]
    pub refresh: bool,
}

impl Default for PricingFileConfig {
    fn default() -> Self {
        Self { refresh: true }
    }
}

/// `[rewind]`: per-turn file checkpoint capture (`/rewind`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct RewindFileConfig {
    /// Capture a file checkpoint for every turn; `false` also makes the
    /// checkpoint list empty.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Compare the turn-start and turn-end workspace observation to report
    /// changes made outside tracked tool writes.
    #[serde(default = "default_true")]
    pub observe_untracked: bool,
    /// Snapshots retained per session; older ones are evicted (at least 1).
    #[serde(default = "default_rewind_max_checkpoints")]
    pub max_checkpoints: u32,
}

impl Default for RewindFileConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            observe_untracked: true,
            max_checkpoints: default_rewind_max_checkpoints(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(from = "RawFileConfig")]
pub struct FileConfig {
    pub model: Option<String>,
    #[serde(default)]
    pub models: BTreeMap<String, ModelDefinition>,
    pub mode: Option<ApprovalMode>,
    #[serde(default)]
    pub provider: Option<ProviderKind>,
    pub api_key: Option<String>,
    pub base_url: Option<String>,
    /// Model IDs the user enabled for the model picker (from the provider's
    /// own `/models` list). `None` means no explicit selection was saved yet.
    #[serde(default)]
    pub enabled_models: Option<Vec<String>>,
    #[serde(default)]
    pub providers: Vec<ProviderConnection>,
    pub reasoning_effort: ReasoningEffort,
    #[serde(default)]
    pub model_runtime: ModelRuntimeConfig,
    #[serde(default)]
    pub budget: BudgetConfig,
    #[serde(default)]
    pub mcp_servers: Vec<crate::mcp_types::McpServerConfig>,
    #[serde(default)]
    pub hooks: Vec<crate::hook_types::HookConfig>,
    #[serde(default)]
    pub permissions: PermissionRules,
    #[serde(default)]
    pub permission_profiles: HashMap<String, PermissionProfileConfig>,
    #[serde(default)]
    pub subagents: SubagentConfig,
    #[serde(default)]
    pub tools: ToolConfig,
    #[serde(default)]
    pub computer_use: ComputerUseConfig,
    #[serde(default)]
    pub workflows: WorkflowFileConfig,
    #[serde(default)]
    pub theme: ThemeName,
    #[serde(default)]
    pub vim_mode: bool,
    #[serde(default)]
    pub vim_insert_escape: Option<crate::config::VimInsertEscapeSequence>,
    #[serde(default = "default_true")]
    pub update_check: bool,
    #[serde(default)]
    pub pricing: PricingFileConfig,
    #[serde(default)]
    pub desktop_notifications: bool,
    #[serde(default = "default_true")]
    pub terminal_notifications: bool,
    #[serde(default = "default_true")]
    pub auto_memory: bool,
    #[serde(default = "default_true")]
    pub agent_memory: bool,
    #[serde(default)]
    pub rewind: RewindFileConfig,
}

#[derive(Clone, Debug, Deserialize)]
struct RawFileConfig {
    pub model: Option<String>,
    #[serde(default)]
    pub models: BTreeMap<String, ModelDefinition>,
    pub mode: Option<ApprovalMode>,
    #[serde(default)]
    pub provider: Option<ProviderKind>,
    pub api_key: Option<String>,
    pub base_url: Option<String>,
    #[serde(default)]
    pub enabled_models: Option<Vec<String>>,
    #[serde(default)]
    pub reasoning_effort: ReasoningEffort,
    #[serde(default, alias = "disableWorkflows")]
    legacy_disable_workflows: Option<bool>,
    #[serde(default, alias = "enableWorkflows")]
    legacy_enable_workflows: Option<bool>,
    #[serde(default, alias = "workflowKeywordTriggerEnabled")]
    legacy_workflow_keyword_trigger_enabled: Option<bool>,
    #[serde(default)]
    pub model_runtime: ModelRuntimeConfig,
    #[serde(default)]
    pub budget: BudgetConfig,
    #[serde(default)]
    pub mcp_servers: Vec<crate::mcp_types::McpServerConfig>,
    #[serde(default)]
    pub hooks: Vec<crate::hook_types::HookConfig>,
    #[serde(default)]
    pub permissions: PermissionRules,
    #[serde(default)]
    pub permission_profiles: HashMap<String, PermissionProfileConfig>,
    #[serde(default)]
    pub subagents: SubagentConfig,
    #[serde(default)]
    pub tools: ToolConfig,
    #[serde(default)]
    pub computer_use: ComputerUseConfig,
    #[serde(default)]
    pub workflows: WorkflowFileConfig,
    #[serde(default)]
    pub theme: ThemeName,
    #[serde(default)]
    pub vim_mode: bool,
    #[serde(default)]
    pub vim_insert_escape: Option<crate::config::VimInsertEscapeSequence>,
    #[serde(default = "default_true")]
    pub update_check: bool,
    #[serde(default)]
    pub pricing: PricingFileConfig,
    #[serde(default)]
    pub desktop_notifications: bool,
    #[serde(default = "default_true")]
    pub terminal_notifications: bool,
    #[serde(default = "default_true")]
    pub auto_memory: bool,
    #[serde(default = "default_true")]
    pub agent_memory: bool,
    #[serde(default)]
    pub rewind: RewindFileConfig,
}

impl FileConfig {
    /// Drop a configured provider prefix before resolving the wire model ID.
    pub fn resolve_model_id(&self, model: &str) -> String {
        if let Some((id, rest)) = model.split_once('/')
            && self.providers.iter().any(|provider| provider.id == id)
        {
            return rest.to_string();
        }
        model.to_string()
    }
}

impl Default for FileConfig {
    fn default() -> Self {
        Self {
            model: None,
            models: BTreeMap::new(),
            mode: None,
            provider: None,
            api_key: None,
            base_url: None,
            enabled_models: None,
            providers: Vec::new(),
            reasoning_effort: ReasoningEffort::default(),
            model_runtime: ModelRuntimeConfig::default(),
            budget: BudgetConfig::default(),
            mcp_servers: Vec::new(),
            hooks: Vec::new(),
            permissions: PermissionRules::default(),
            permission_profiles: HashMap::new(),
            subagents: SubagentConfig::default(),
            tools: ToolConfig::default(),
            computer_use: ComputerUseConfig::default(),
            workflows: WorkflowFileConfig::default(),
            theme: ThemeName::default(),
            vim_mode: false,
            vim_insert_escape: None,
            update_check: true,
            pricing: PricingFileConfig::default(),
            desktop_notifications: false,
            terminal_notifications: true,
            auto_memory: true,
            agent_memory: true,
            rewind: RewindFileConfig::default(),
        }
    }
}

impl From<RawFileConfig> for FileConfig {
    fn from(raw: RawFileConfig) -> Self {
        let mut workflows = raw.workflows;
        workflows.apply_legacy_top_level_aliases(
            raw.legacy_disable_workflows,
            raw.legacy_enable_workflows,
            raw.legacy_workflow_keyword_trigger_enabled,
        );

        Self {
            model: raw.model,
            models: raw.models,
            mode: raw.mode,
            provider: raw.provider,
            api_key: raw.api_key,
            base_url: raw.base_url,
            enabled_models: raw.enabled_models,
            providers: Vec::new(),
            reasoning_effort: raw.reasoning_effort,
            model_runtime: raw.model_runtime.normalized(),
            budget: raw.budget,
            mcp_servers: raw.mcp_servers,
            hooks: raw.hooks,
            permissions: raw.permissions,
            permission_profiles: raw.permission_profiles,
            subagents: raw.subagents,
            tools: raw.tools,
            computer_use: raw.computer_use,
            workflows,
            theme: raw.theme,
            vim_mode: raw.vim_mode,
            vim_insert_escape: raw.vim_insert_escape,
            update_check: raw.update_check,
            pricing: raw.pricing,
            desktop_notifications: raw.desktop_notifications,
            terminal_notifications: raw.terminal_notifications,
            auto_memory: raw.auto_memory,
            agent_memory: raw.agent_memory,
            rewind: raw.rewind,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ConfigOverrides {
    pub model: Option<String>,
    pub mode: Option<ApprovalMode>,
    pub provider: Option<ProviderKind>,
    pub api_key: Option<String>,
    pub base_url: Option<String>,
    pub reasoning_effort: Option<ReasoningEffort>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct WorkflowFileConfig {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    #[serde(alias = "disableWorkflows")]
    pub disable_workflows: Option<bool>,
    #[serde(default)]
    #[serde(alias = "enableWorkflows")]
    pub enable_workflows: Option<bool>,
    #[serde(default)]
    pub max_concurrent_agents: Option<usize>,
    #[serde(default)]
    pub max_agents_per_run: Option<u32>,
    #[serde(default)]
    pub max_agent_retries: Option<u32>,
    #[serde(default)]
    pub max_agent_tokens: Option<u64>,
    #[serde(default)]
    #[serde(alias = "workflowKeywordTriggerEnabled")]
    pub workflow_keyword_trigger_enabled: Option<bool>,
    #[serde(default)]
    pub teams: HashMap<String, WorkflowTeamConfig>,
    #[serde(default)]
    pub capabilities: Option<crate::capability::CapabilitySet>,
}

impl WorkflowFileConfig {
    pub fn resolved(&self) -> WorkflowConfig {
        let mut config = WorkflowConfig::default();

        if let Some(enabled) = self.enabled {
            config.enabled = enabled;
        }
        if let Some(enable_workflows) = self.enable_workflows {
            config.enabled = enable_workflows;
        }
        if self.disable_workflows.unwrap_or(false) {
            config.enabled = false;
        }
        if let Some(max_concurrent_agents) = self.max_concurrent_agents {
            config.max_concurrent_agents =
                max_concurrent_agents.min(DEFAULT_MAX_WORKFLOW_CONCURRENT_AGENTS);
        }
        if let Some(max_agents_per_run) = self.max_agents_per_run {
            config.max_agents_per_run = max_agents_per_run.min(DEFAULT_MAX_WORKFLOW_AGENTS_PER_RUN);
        }
        if let Some(max_agent_retries) = self.max_agent_retries {
            config.max_agent_retries = max_agent_retries.min(MAX_WORKFLOW_AGENT_RETRIES);
        }
        if let Some(max_agent_tokens) = self.max_agent_tokens {
            config.max_agent_tokens = Some(max_agent_tokens.max(1));
        }
        if let Some(keyword_trigger_enabled) = self.workflow_keyword_trigger_enabled {
            config.keyword_trigger_enabled = keyword_trigger_enabled;
        }
        config.teams = self
            .teams
            .iter()
            .map(|(name, policy)| (name.clone(), policy.clone().normalized()))
            .collect();
        if let Some(capabilities) = &self.capabilities {
            config.capabilities = capabilities.clone();
        }

        config
    }

    fn apply_legacy_top_level_aliases(
        &mut self,
        disable_workflows: Option<bool>,
        enable_workflows: Option<bool>,
        workflow_keyword_trigger_enabled: Option<bool>,
    ) {
        let nested_enabled_present = self.enabled.is_some()
            || self.enable_workflows.is_some()
            || self.disable_workflows.is_some();
        if !nested_enabled_present {
            if disable_workflows.unwrap_or(false) {
                self.enabled = Some(false);
            } else if let Some(enable_workflows) = enable_workflows {
                self.enabled = Some(enable_workflows);
            }
        }
        if self.workflow_keyword_trigger_enabled.is_none() {
            self.workflow_keyword_trigger_enabled = workflow_keyword_trigger_enabled;
        }
    }
}

fn default_true() -> bool {
    true
}

/// Snapshots retained per session unless `[rewind] max_checkpoints` says
/// otherwise.
pub const DEFAULT_REWIND_MAX_CHECKPOINTS: u32 = 100;

fn default_rewind_max_checkpoints() -> u32 {
    DEFAULT_REWIND_MAX_CHECKPOINTS
}

/// Resolve the user-owned DeepAnvil configuration directory without creating it.
/// This resolver is shared by runtime configuration, trust, diagnostics, and
/// first-run setup.
pub fn config_dir() -> Option<PathBuf> {
    crate::home::deepanvil_home()
}

/// Return the user-owned TOML configuration path, if a home directory can be
/// resolved without creating it.
pub fn user_config_path() -> Option<PathBuf> {
    config_dir().map(|dir| dir.join(USER_CONFIG_FILE))
}

/// Return the credential file path used by the local auth-file provider.
pub fn auth_path() -> Option<PathBuf> {
    config_dir().map(|dir| dir.join(AUTH_FILE))
}

fn auth_map_in(dir: &Path) -> HashMap<String, String> {
    let path = dir.join(AUTH_FILE);
    fs::read_to_string(path)
        .ok()
        .and_then(|content| serde_json::from_str(&content).ok())
        .unwrap_or_default()
}

fn write_auth_map_in(dir: &Path, map: &HashMap<String, String>) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let path = dir.join(AUTH_FILE);
    let content = serde_json::to_string_pretty(map).map_err(io::Error::other)?;
    deepanvil_platform::fs::atomic_write_private(
        &path,
        content.as_bytes(),
        deepanvil_platform::fs::AtomicWritePolicy::NoFollow,
    )
    .map_err(|error| io::Error::other(format!("writing {}: {error}", path.display())))
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct ProviderStoreFile {
    #[serde(default)]
    providers: Vec<ProviderConnection>,
}

/// Load configured provider connections from a specific DeepAnvil home and
/// attach their API keys from `auth.json`.
pub fn load_provider_connections_from_dir(dir: &Path) -> Vec<ProviderConnection> {
    let content = match fs::read_to_string(dir.join(PROVIDERS_FILE)) {
        Ok(content) => content,
        Err(_) => return Vec::new(),
    };
    let Ok(store) = toml::from_str::<ProviderStoreFile>(&content) else {
        return Vec::new();
    };
    let keys = auth_map_in(dir);
    store
        .providers
        .into_iter()
        .map(|mut provider| {
            let slot = format!("provider:{}", provider.id);
            provider.api_key = keys.get(&slot).cloned();
            provider
        })
        .collect()
}

/// Load provider connections from the user's DeepAnvil home.
pub fn load_provider_connections() -> Vec<ProviderConnection> {
    config_dir()
        .map(|dir| load_provider_connections_from_dir(&dir))
        .unwrap_or_default()
}

/// Persist provider connections and their API keys. The connection list goes
/// to `providers.toml`; keys go into `auth.json` under `provider:<id>`.
pub fn persist_provider_connections_in(
    dir: &Path,
    connections: &[ProviderConnection],
) -> io::Result<PathBuf> {
    fs::create_dir_all(dir)?;
    let mut map = auth_map_in(dir);
    for connection in connections {
        let slot = format!("provider:{}", connection.id);
        match connection.api_key.as_deref().map(str::trim).filter(|key| !key.is_empty()) {
            Some(key) => {
                map.insert(slot, key.to_string());
            }
            None => {
                map.remove(&slot);
            }
        }
    }
    write_auth_map_in(dir, &map)?;
    let store = ProviderStoreFile {
        providers: connections.to_vec(),
    };
    let content = toml::to_string_pretty(&store)
        .map_err(|error| io::Error::other(format!("serializing providers: {error}")))?;
    let path = dir.join(PROVIDERS_FILE);
    deepanvil_platform::fs::atomic_write(
        &path,
        content.as_bytes(),
        deepanvil_platform::fs::AtomicWritePolicy::NoFollow,
    )
    .map_err(|error| io::Error::other(format!("writing {}: {error}", path.display())))?;
    Ok(path)
}

pub fn persist_provider_connections(connections: &[ProviderConnection]) -> io::Result<PathBuf> {
    let dir = config_dir().ok_or_else(|| {
        io::Error::other("could not resolve the DeepAnvil configuration directory")
    })?;
    persist_provider_connections_in(&dir, connections)
}

/// Remove one provider's saved API key from `auth.json`.
pub fn delete_provider_api_key_in(dir: &Path, id: &str) -> io::Result<()> {
    let mut map = auth_map_in(dir);
    if map.remove(&format!("provider:{id}")).is_some() {
        write_auth_map_in(dir, &map)?;
    }
    Ok(())
}

pub fn delete_provider_api_key(id: &str) -> io::Result<()> {
    let dir = config_dir().ok_or_else(|| {
        io::Error::other("could not resolve the DeepAnvil configuration directory")
    })?;
    delete_provider_api_key_in(&dir, id)
}

/// Refresh `config.providers` from the user provider store and apply a
/// prefixed model selection to the active provider connection.
pub fn apply_provider_for_model_from_store(config: &mut crate::config::RunConfig, model: &str) -> bool {
    if let Some(dir) = config_dir() {
        let loaded = load_provider_connections_from_dir(&dir);
        if !loaded.is_empty() {
            config.providers = loaded;
        }
    }
    config.apply_provider_for_model(model)
}

/// Fill in a legacy single-provider connection when no provider store exists.
fn synthesize_legacy_provider(config: &mut FileConfig) {
    if !config.providers.is_empty() {
        return;
    }
    let has_legacy = config.provider.is_some()
        || config.base_url.as_deref().is_some_and(|url| !url.trim().is_empty())
        || config.api_key.as_deref().is_some_and(|key| !key.trim().is_empty())
        || config.enabled_models.is_some()
        || config.model.is_some();
    if !has_legacy {
        return;
    }
    if config.provider.is_none()
        && config.base_url.as_deref().is_none_or(|url| url.trim().is_empty())
        && config
            .api_key
            .as_deref()
            .is_some_and(|key| key.trim_start().starts_with("oc_"))
    {
        config.provider = Some(ProviderKind::OpenCodeConsole);
    }
    let kind = config.provider.unwrap_or(ProviderKind::DeepSeek);
    config.providers = vec![ProviderConnection {
        id: crate::config::default_provider_id(kind).to_string(),
        kind,
        base_url: config.base_url.clone(),
        enabled_models: config.enabled_models.clone().unwrap_or_default(),
        enabled: true,
        api_key: config.api_key.clone(),
    }];
    if let Some(model) = config.model.as_deref()
        && let Some((id, _)) = model.split_once('/')
        && let Some(connection) = config.providers.iter().find(|provider| provider.id == id)
    {
        config.provider = Some(connection.kind);
        config.base_url = connection.base_url.clone();
        config.api_key = connection.api_key.clone();
    }
}

/// Return the project-local configuration path for a workspace. The existing
/// folder-trust gate remains responsible for deciding whether it is loaded.
pub fn project_config_path(cwd: &Path) -> PathBuf {
    crate::project_dirs::project_state_dirs_for_read(cwd)
        .into_iter()
        .map(|dir| dir.join(USER_CONFIG_FILE))
        .find(|path| path.exists())
        .unwrap_or_else(|| {
            cwd.join(crate::brand::PROJECT_DIR_NAME)
                .join(USER_CONFIG_FILE)
        })
}

pub fn load_layered_config(cwd: &Path) -> FileConfig {
    let Some(dir) = config_dir() else {
        return load_layered_config_from_optional_paths(None, cwd);
    };
    load_layered_config_from_optional_paths(Some(&dir.join(USER_CONFIG_FILE)), cwd)
}

pub fn load_effective_config(cwd: &Path, cli: ConfigOverrides) -> Result<FileConfig, String> {
    let file = load_layered_config(cwd);
    let env = environment_overrides()?;
    Ok(apply_override_layers(file, env, cli))
}

pub fn environment_overrides() -> Result<ConfigOverrides, String> {
    Ok(ConfigOverrides {
        model: product_or_deepseek_env("MODEL"),
        mode: crate::brand::env_var("MODE")
            .map(|mode| parse_approval_mode_value(&mode))
            .transpose()?,
        provider: product_or_deepseek_env("PROVIDER")
            .map(|provider| parse_provider_value(&provider))
            .transpose()?,
        api_key: environment_api_key(),
        base_url: product_or_deepseek_env("BASE_URL")
            .and_then(|value| normalize_base_url_override(&value)),
        reasoning_effort: product_or_deepseek_env("REASONING_EFFORT")
            .map(|effort| parse_reasoning_effort(&effort))
            .transpose()?,
    })
}

/// Resolve the provider API key by environment precedence, including empty values.
pub fn environment_api_key() -> Option<String> {
    product_or_deepseek_env("API_KEY")
}

fn product_or_deepseek_env(suffix: &str) -> Option<String> {
    crate::brand::env_var(suffix).or_else(|| std::env::var(format!("DEEPSEEK_{suffix}")).ok())
}

fn parse_provider_value(value: &str) -> Result<ProviderKind, String> {
    ProviderKind::parse(value).ok_or_else(|| {
        format!(
            "unsupported provider '{value}'. Use deepseek, opencode-console, opencode-console-go, or openai-compatible"
        )
    })
}

pub fn parse_approval_mode_value(mode: &str) -> Result<ApprovalMode, String> {
    ApprovalMode::from_str(mode, true).map_err(|_| {
        format!("unsupported mode '{mode}'. Use suggest, auto-edit, full-auto, or plan")
    })
}

/// An endpoint override without a trailing slash. An empty value means no
/// override, so an exported-but-empty `DEEPANVIL_BASE_URL` falls back to the
/// default endpoint instead of producing requests to `/chat/completions`.
fn normalize_base_url_override(value: &str) -> Option<String> {
    let value = value.trim().trim_end_matches('/');
    (!value.is_empty()).then(|| value.to_string())
}

fn parse_reasoning_effort(value: &str) -> Result<ReasoningEffort, String> {
    match value {
        "low" => Ok(ReasoningEffort::Low),
        "high" => Ok(ReasoningEffort::High),
        "max" => Ok(ReasoningEffort::Max),
        other => Err(format!(
            "unsupported reasoning_effort '{other}'. Use low, high, or max"
        )),
    }
}

#[cfg(test)]
fn load_layered_config_from_paths(user_path: &Path, project_root: &Path) -> FileConfig {
    load_layered_config_from_optional_paths(Some(user_path), project_root)
}

fn load_layered_config_from_optional_paths(
    user_path: Option<&Path>,
    project_root: &Path,
) -> FileConfig {
    let mut merged = Value::Table(Default::default());
    if let Some(path) = user_path {
        if let Some(user) = load_toml_value(path) {
            merge_toml_values(&mut merged, user);
        }
    }

    let project_is_trusted = user_path.and_then(Path::parent).is_some_and(|config_dir| {
        super::folder_trust::is_trusted_with_config_dir(project_root, config_dir)
    });
    let project_path = project_config_path(project_root);
    let mut user_layer = None;
    if project_is_trusted && let Some(mut project) = load_toml_value(&project_path) {
        remove_project_denied_fields(&mut project);
        user_layer = Some(merged.clone());
        merge_toml_values(&mut merged, project);
    }

    let mut config = match file_config_from_value(merged) {
        Ok(config) => config,
        Err(error) => match user_layer.and_then(|user| file_config_from_value(user).ok()) {
            Some(config) => {
                eprintln!(
                    "deepanvil: warning: project config parse error in {}, ignoring it: {error}",
                    project_path.display()
                );
                config
            }
            None => {
                eprintln!("deepanvil: warning: config parse error, using defaults: {error}");
                FileConfig::default()
            }
        },
    };
    if config.api_key.is_none() {
        if let Some(path) = user_path.and_then(Path::parent) {
            config.api_key = load_auth_key(&path.join(AUTH_FILE));
        }
    }
    if let Some(dir) = user_path.and_then(Path::parent) {
        let stored = load_provider_connections_from_dir(dir);
        if !stored.is_empty() {
            config.providers = stored;
            let prefix = config
                .model
                .as_deref()
                .and_then(|model| model.split_once('/'))
                .map(|(id, _)| id.to_string());
            let active = prefix
                .as_deref()
                .and_then(|id| {
                    config
                        .providers
                        .iter()
                        .find(|provider| provider.id == id)
                        .cloned()
                })
                .or_else(|| {
                    (config.provider.is_none()).then(|| config.providers.first().cloned()).flatten()
                });
            if let Some(connection) = active {
                config.provider = Some(connection.kind);
                config.base_url = connection.base_url;
                config.api_key = connection.api_key;
            }
        }
    }
    synthesize_legacy_provider(&mut config);
    config
}

/// The config `value` holds, or what is wrong with it: where, and what was
/// expected, never a value from the config. The text is printed when DeepAnvil
/// starts, so it lands in logs and bug reports, and a value can be a secret.
fn file_config_from_value(value: Value) -> Result<FileConfig, String> {
    value
        .try_into()
        .map_err(|error| super::error_text::data_error_text(&error))
}

/// The config file at `path` as a TOML value, if it is one. A file that
/// cannot be read, or is not TOML, is left out, with a warning.
fn load_toml_value(path: &Path) -> Option<Value> {
    read_toml_value(path).unwrap_or_else(|warning| {
        eprintln!("deepanvil: warning: {warning}");
        None
    })
}

/// The config file at `path` as a TOML value: `None` when there is none,
/// and a warning when it cannot be read or is not TOML, which says where it
/// is wrong and never quotes it. The warning is printed when DeepAnvil starts, so
/// it lands in logs and bug reports, and the line the parser stopped at can
/// be a secret.
fn read_toml_value(path: &Path) -> Result<Option<Value>, String> {
    let content = match fs::read_to_string(path) {
        Ok(content) => content,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(config_read_warning(path, &error)),
    };
    // The parser and the warning get the same text (see `toml_text`).
    let content = super::toml_text::crlf_to_lf(&content);
    let mut value = toml::from_str(&content).map_err(|error| {
        format!(
            "config parse error in {}, ignoring it: {}",
            path.display(),
            super::error_text::syntax_error_text(error.message(), error.span(), &content)
        )
    })?;
    fold_legacy_workflow_settings_into_value(&mut value);
    Ok(Some(value))
}

/// Why the config file at `path` was left out, when reading it failed with
/// `error`: an I/O error names no part of the file. Text that is not UTF-8,
/// as PowerShell 5.1's `>` writes UTF-16, is named as such.
fn config_read_warning(path: &Path, error: &io::Error) -> String {
    if error.kind() == io::ErrorKind::InvalidData {
        format!(
            "config file {} is not UTF-8 text, ignoring it; save it as UTF-8",
            path.display()
        )
    } else {
        format!(
            "cannot read config file {}, ignoring it: {error}",
            path.display()
        )
    }
}

fn merge_toml_values(base: &mut Value, overlay: Value) {
    match (base, overlay) {
        (Value::Table(base), Value::Table(overlay)) => {
            for (key, value) in overlay {
                match base.get_mut(&key) {
                    Some(existing) => merge_toml_values(existing, value),
                    None => {
                        base.insert(key, value);
                    }
                }
            }
        }
        (Value::Array(base), Value::Array(overlay)) => {
            base.extend(overlay);
        }
        (base, overlay) => *base = overlay,
    }
}

fn remove_project_denied_fields(value: &mut Value) {
    if let Some(table) = value.as_table_mut() {
        // Project files may tune presentation and model selection, but the
        // user-owned config remains authoritative for every capability or
        // process-launching surface.
        for key in [
            "api_key",
            "base_url",
            "enabled_models",
            "mode",
            "permissions",
            "permission_profiles",
            "mcp_servers",
            "hooks",
            "external_tools",
            "subagents",
            "workflows",
            "tools",
            "computer_use",
            "budget",
            "pricing",
        ] {
            table.remove(key);
        }
        // Prices decide when a cost budget stops a run, so like `budget` they
        // stay user-owned.
        if let Some(models) = table.get_mut("models").and_then(Value::as_table_mut) {
            models.retain(|_, value| {
                let Some(definition) = value.as_table_mut() else {
                    return false;
                };
                // A denied price alone must not leave an empty alias that
                // conflicts with the user's canonical model definition.
                let had_pricing = definition.remove("pricing").is_some();
                !had_pricing || !definition.is_empty()
            });
        }
    }
}

fn fold_legacy_workflow_settings_into_value(value: &mut Value) {
    let Some(root) = value.as_table_mut() else {
        return;
    };

    let legacy_enabled = root
        .get("disableWorkflows")
        .and_then(Value::as_bool)
        .filter(|disabled| *disabled)
        .map(|_| false)
        .or_else(|| root.get("enableWorkflows").and_then(Value::as_bool));
    let legacy_keyword = root
        .get("workflowKeywordTriggerEnabled")
        .and_then(Value::as_bool);

    let workflows = root
        .entry("workflows")
        .or_insert_with(|| Value::Table(Default::default()));
    let Some(workflows_table) = workflows.as_table_mut() else {
        return;
    };

    let nested_enabled_present = workflows_table.contains_key("enabled")
        || workflows_table.contains_key("enableWorkflows")
        || workflows_table.contains_key("disableWorkflows");
    if !nested_enabled_present {
        if let Some(enabled) = legacy_enabled {
            workflows_table.insert("enabled".to_string(), Value::Boolean(enabled));
        }
    }

    if !workflows_table.contains_key("workflowKeywordTriggerEnabled") {
        if let Some(keyword_enabled) = legacy_keyword {
            workflows_table.insert(
                "workflowKeywordTriggerEnabled".to_string(),
                Value::Boolean(keyword_enabled),
            );
        }
    }

    root.remove("disableWorkflows");
    root.remove("enableWorkflows");
    root.remove("workflowKeywordTriggerEnabled");
}

pub fn apply_override_layers(
    mut config: FileConfig,
    env: ConfigOverrides,
    cli: ConfigOverrides,
) -> FileConfig {
    apply_overrides(&mut config, env);
    apply_overrides(&mut config, cli);
    config
}

fn apply_overrides(config: &mut FileConfig, overrides: ConfigOverrides) {
    if overrides.model.is_some() {
        config.model = overrides.model;
    }
    if overrides.mode.is_some() {
        config.mode = overrides.mode;
    }
    if overrides.provider.is_some() {
        config.provider = overrides.provider;
    }
    if overrides.api_key.is_some() {
        config.api_key = overrides.api_key;
    }
    if overrides.base_url.is_some() {
        config.base_url = overrides.base_url;
    }
    if let Some(reasoning_effort) = overrides.reasoning_effort {
        config.reasoning_effort = reasoning_effort;
    }
}

fn load_auth_key(path: &Path) -> Option<String> {
    let content = fs::read_to_string(path).ok()?;
    let map: HashMap<String, String> = serde_json::from_str(&content).ok()?;
    map.get("DEEPANVIL_API_KEY")
        .or_else(|| map.get("DEEPSEEK_API_KEY"))
        .cloned()
}

pub fn save_api_key(api_key: &str) {
    let _ = save_api_key_checked(api_key);
}

pub fn save_api_key_checked(api_key: &str) -> io::Result<PathBuf> {
    let dir = config_dir().ok_or_else(|| {
        io::Error::other("could not resolve the DeepAnvil configuration directory")
    })?;
    save_api_key_checked_to_dir(&dir, api_key)
}

fn save_api_key_checked_to_dir(dir: &Path, api_key: &str) -> io::Result<PathBuf> {
    fs::create_dir_all(&dir)?;
    let path = dir.join(AUTH_FILE);

    let mut map: HashMap<String, String> = fs::read_to_string(&path)
        .ok()
        .and_then(|c| serde_json::from_str(&c).ok())
        .unwrap_or_default();

    map.insert("DEEPANVIL_API_KEY".to_string(), api_key.to_string());
    map.insert("DEEPSEEK_API_KEY".to_string(), api_key.to_string());

    let content = serde_json::to_string_pretty(&map).map_err(io::Error::other)?;
    // The key must not be readable by other users of the machine.
    deepanvil_platform::fs::atomic_write_private(
        &path,
        content.as_bytes(),
        deepanvil_platform::fs::AtomicWritePolicy::NoFollow,
    )
    .map_err(|error| io::Error::other(format!("writing {}: {error}", path.display())))?;
    Ok(path)
}

/// Persist the user's model and reasoning-effort choices to the user-owned
/// config file, preserving every other key plus comments and formatting.
/// `None` fields leave the existing value untouched. Model values must already
/// be canonical. An existing file that cannot be parsed is rejected instead of
/// being overwritten, so a broken hand-written config is never silently
/// destroyed.
pub fn persist_user_model_settings(
    model: Option<&str>,
    reasoning_effort: Option<ReasoningEffort>,
) -> io::Result<PathBuf> {
    let dir = config_dir().ok_or_else(|| {
        io::Error::other("could not resolve the DeepAnvil configuration directory")
    })?;
    persist_user_model_settings_to_dir(&dir, model, reasoning_effort)
}

fn persist_user_model_settings_to_dir(
    dir: &Path,
    model: Option<&str>,
    reasoning_effort: Option<ReasoningEffort>,
) -> io::Result<PathBuf> {
    let path = dir.join(USER_CONFIG_FILE);
    if model.is_none() && reasoning_effort.is_none() {
        return Ok(path);
    }
    super::user_edit::edit_user_config_in(dir, |document| {
        if let Some(model) = model {
            document["model"] = toml_edit::value(model);
        }
        if let Some(effort) = reasoning_effort {
            document["reasoning_effort"] = toml_edit::value(effort.as_str());
        }
        Ok(())
    })
}

/// Persist the provider connection and the user's enabled-model selection
/// to the user-owned config file, preserving every other key plus comments
/// and formatting. `None` fields leave the existing value untouched. An
/// existing file that cannot be parsed is rejected instead of being
/// overwritten.
pub fn persist_user_provider_settings(
    provider: Option<ProviderKind>,
    base_url: Option<&str>,
    enabled_models: Option<&[String]>,
) -> io::Result<PathBuf> {
    let dir = config_dir().ok_or_else(|| {
        io::Error::other("could not resolve the DeepAnvil configuration directory")
    })?;
    persist_user_provider_settings_to_dir(&dir, provider, base_url, enabled_models)
}

fn persist_user_provider_settings_to_dir(
    dir: &Path,
    provider: Option<ProviderKind>,
    base_url: Option<&str>,
    enabled_models: Option<&[String]>,
) -> io::Result<PathBuf> {
    let path = dir.join(USER_CONFIG_FILE);
    if provider.is_none() && base_url.is_none() && enabled_models.is_none() {
        return Ok(path);
    }
    super::user_edit::edit_user_config_in(dir, |document| {
        if let Some(provider) = provider {
            document["provider"] = toml_edit::value(provider.as_str());
        }
        if let Some(base_url) = base_url {
            let base_url = base_url.trim().trim_end_matches('/');
            if base_url.is_empty() {
                document.as_table_mut().remove("base_url");
            } else {
                document["base_url"] = toml_edit::value(base_url);
            }
        }
        if let Some(models) = enabled_models {
            let mut array = toml_edit::Array::new();
            for model in models {
                array.push(model.as_str());
            }
            document["enabled_models"] = toml_edit::value(array);
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // Shared with the `home` tests: both change the process-wide `DEEPANVIL_HOME`.
    use crate::home::ENV_LOCK as EFFECTIVE_CONFIG_ENV_LOCK;

    struct EffectiveConfigEnvGuard {
        // Fields drop in declaration order, so restore DEEPANVIL_HOME before releasing the lock.
        _deepanvil_home: crate::home::TestDeepAnvilHomeGuard,
        _lock: std::sync::MutexGuard<'static, ()>,
    }

    fn lock_effective_config_env() -> EffectiveConfigEnvGuard {
        // Take the lock before clearing DEEPANVIL_HOME and release it after restoring DEEPANVIL_HOME.
        let lock = EFFECTIVE_CONFIG_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let deepanvil_home = crate::home::TestDeepAnvilHomeGuard::clear();
        EffectiveConfigEnvGuard {
            _deepanvil_home: deepanvil_home,
            _lock: lock,
        }
    }

    #[test]
    fn effective_config_env_lock_recovers_from_poison() {
        const CHILD: &str = "DEEPANVIL_TEST_POISON_CONFIG_ENV_LOCK";
        if std::env::var_os(CHILD).is_some() {
            let panic = std::panic::catch_unwind(|| {
                let _lock = EFFECTIVE_CONFIG_ENV_LOCK.lock().unwrap();
                panic!("poison the config environment mutex");
            });
            assert!(panic.is_err());
            assert!(EFFECTIVE_CONFIG_ENV_LOCK.is_poisoned());
            let _guard = lock_effective_config_env();
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "config::file::tests::effective_config_env_lock_recovers_from_poison",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    }

    /// Runs `test` with `DEEPANVIL_BASE_URL` set to `value` and the legacy
    /// `DEEPSEEK_BASE_URL` cleared, restoring both afterwards.
    fn with_base_url_env<T>(value: &str, test: impl FnOnce() -> T) -> T {
        struct Restore {
            deepanvil: Option<String>,
            deepseek: Option<String>,
        }
        impl Drop for Restore {
            fn drop(&mut self) {
                unsafe {
                    match &self.deepanvil {
                        Some(value) => std::env::set_var("DEEPANVIL_BASE_URL", value),
                        None => std::env::remove_var("DEEPANVIL_BASE_URL"),
                    }
                    match &self.deepseek {
                        Some(value) => std::env::set_var("DEEPSEEK_BASE_URL", value),
                        None => std::env::remove_var("DEEPSEEK_BASE_URL"),
                    }
                }
            }
        }
        let _guard = lock_effective_config_env();
        let _restore = Restore {
            deepanvil: std::env::var("DEEPANVIL_BASE_URL").ok(),
            deepseek: std::env::var("DEEPSEEK_BASE_URL").ok(),
        };
        unsafe {
            std::env::set_var("DEEPANVIL_BASE_URL", value);
            std::env::remove_var("DEEPSEEK_BASE_URL");
        }
        test()
    }

    fn load_toml(path: &Path) -> FileConfig {
        let Ok(content) = fs::read_to_string(path) else {
            return FileConfig::default();
        };
        toml::from_str(&content).unwrap_or_default()
    }

    #[test]
    fn computer_use_foreground_fallback_defaults_on_and_reads_from_the_file() {
        let config: FileConfig = toml::from_str("").unwrap();
        assert!(config.computer_use.foreground_fallback);
        let config: FileConfig =
            toml::from_str("[computer_use]\nforeground_fallback = false\n").unwrap();
        assert!(!config.computer_use.foreground_fallback);
    }

    #[test]
    fn rewind_defaults_on_and_reads_from_the_file() {
        let config: FileConfig = toml::from_str("").unwrap();
        assert_eq!(config.rewind, RewindFileConfig::default());
        assert!(config.rewind.enabled);
        assert!(config.rewind.observe_untracked);
        assert_eq!(
            config.rewind.max_checkpoints,
            DEFAULT_REWIND_MAX_CHECKPOINTS
        );

        let config: FileConfig = toml::from_str(
            "[rewind]\nenabled = false\nobserve_untracked = false\nmax_checkpoints = 7\n",
        )
        .unwrap();
        assert!(!config.rewind.enabled);
        assert!(!config.rewind.observe_untracked);
        assert_eq!(config.rewind.max_checkpoints, 7);

        // A partial table keeps the documented defaults for the other keys,
        // and `0` survives parsing so the runtime can clamp it to one.
        let config: FileConfig = toml::from_str("[rewind]\nmax_checkpoints = 0\n").unwrap();
        assert!(config.rewind.enabled);
        assert!(config.rewind.observe_untracked);
        assert_eq!(config.rewind.max_checkpoints, 0);
    }

    #[test]
    fn project_config_uses_the_deepanvil_directory() {
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let user_config = home.path().join("config.toml");
        let current = project.path().join(".deepanvil/config.toml");
        fs::write(&user_config, "").unwrap();
        super::super::folder_trust::set_trust_with_config_dir(
            project.path(),
            home.path(),
            super::super::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();
        assert_eq!(project_config_path(project.path()), current);
        fs::create_dir_all(current.parent().unwrap()).unwrap();
        fs::write(&current, "[rewind]\nmax_checkpoints = 9\n").unwrap();
        assert_eq!(project_config_path(project.path()), current);
        assert_eq!(
            load_layered_config_from_paths(&user_config, project.path())
                .rewind
                .max_checkpoints,
            9
        );
    }

    #[test]
    fn a_project_config_cannot_turn_off_the_foreground_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        std::fs::write(&user_path, "").unwrap();
        std::fs::write(
            project_dir.join(".deepanvil/config.toml"),
            "[computer_use]\nforeground_fallback = false\n",
        )
        .unwrap();
        crate::config::folder_trust::set_trust_with_config_dir(
            &project_dir,
            dir.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();
        let config = load_layered_config_from_paths(&user_path, &project_dir);
        assert!(config.computer_use.foreground_fallback);
    }

    #[test]
    fn computer_use_foreground_config_never_persists_interactive() {
        let config: FileConfig =
            toml::from_str("[computer_use]\nforeground_fallback = false\ninteractive = true\n")
                .unwrap();
        assert!(!config.computer_use.interactive);
        let serialized = toml::to_string(&crate::config::ComputerUseConfig {
            foreground_fallback: false,
            interactive: true,
        })
        .unwrap();
        assert!(!serialized.contains("interactive"));
        let restored: crate::config::ComputerUseConfig = toml::from_str(&serialized).unwrap();
        assert!(!restored.foreground_fallback);
        assert!(!restored.interactive);
        assert_eq!(
            FileConfig::default().computer_use,
            crate::config::ComputerUseConfig::default()
        );
        assert_eq!(
            crate::config::RunConfig::default().computer_use,
            crate::config::ComputerUseConfig::default()
        );
    }

    #[test]
    fn effective_config_applies_file_environment_and_cli_in_order() {
        let _guard = lock_effective_config_env();
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("config.toml"), "model = 'file-model'\n").unwrap();
        unsafe {
            std::env::set_var("DEEPANVIL_HOME", temp.path());
            std::env::set_var("DEEPANVIL_MODEL", "env-model");
        }

        let config = load_effective_config(
            temp.path(),
            ConfigOverrides {
                model: Some("cli-model".to_string()),
                ..ConfigOverrides::default()
            },
        )
        .unwrap();

        unsafe {
            std::env::remove_var("DEEPANVIL_MODEL");
            std::env::remove_var("DEEPANVIL_HOME");
        }
        assert_eq!(config.model.as_deref(), Some("cli-model"));
    }

    #[test]
    fn deepanvil_env_overrides_win_over_deepseek() {
        struct Restore([(&'static str, Option<std::ffi::OsString>); 2]);

        impl Drop for Restore {
            fn drop(&mut self) {
                for (name, value) in &self.0 {
                    unsafe {
                        match value {
                            Some(value) => std::env::set_var(name, value),
                            None => std::env::remove_var(name),
                        }
                    }
                }
            }
        }

        let _guard = lock_effective_config_env();
        let names = ["DEEPANVIL_MODEL", "DEEPSEEK_MODEL"];
        let _restore = Restore(names.map(|name| (name, std::env::var_os(name))));
        unsafe {
            std::env::set_var("DEEPANVIL_MODEL", "deepanvil-model");
            std::env::set_var("DEEPSEEK_MODEL", "deepseek-model");
        }

        assert_eq!(
            environment_overrides().unwrap().model.as_deref(),
            Some("deepanvil-model")
        );
        unsafe { std::env::remove_var("DEEPANVIL_MODEL") };
        assert_eq!(
            environment_overrides().unwrap().model.as_deref(),
            Some("deepseek-model")
        );
    }

    #[test]
    fn empty_deepanvil_api_key_still_wins_over_deepseek() {
        struct Restore([(&'static str, Option<std::ffi::OsString>); 2]);

        impl Drop for Restore {
            fn drop(&mut self) {
                for (name, value) in &self.0 {
                    unsafe {
                        match value {
                            Some(value) => std::env::set_var(name, value),
                            None => std::env::remove_var(name),
                        }
                    }
                }
            }
        }

        let _guard = lock_effective_config_env();
        let names = ["DEEPANVIL_API_KEY", "DEEPSEEK_API_KEY"];
        let _restore = Restore(names.map(|name| (name, std::env::var_os(name))));
        unsafe {
            std::env::set_var("DEEPANVIL_API_KEY", "");
            std::env::set_var("DEEPSEEK_API_KEY", "deepseek-key");
        }

        assert_eq!(
            environment_overrides().unwrap().api_key.as_deref(),
            Some("")
        );
    }

    #[test]
    fn effective_config_rejects_invalid_environment_mode() {
        let _guard = lock_effective_config_env();
        let temp = tempfile::tempdir().unwrap();
        unsafe {
            std::env::set_var("DEEPANVIL_HOME", temp.path());
            std::env::set_var("DEEPANVIL_MODE", "reckless");
        }

        let error = load_effective_config(temp.path(), ConfigOverrides::default()).unwrap_err();

        unsafe {
            std::env::remove_var("DEEPANVIL_MODE");
            std::env::remove_var("DEEPANVIL_HOME");
        }
        assert_eq!(
            error,
            "unsupported mode 'reckless'. Use suggest, auto-edit, full-auto, or plan"
        );
    }

    #[test]
    fn environment_base_url_is_trimmed_and_empty_means_default() {
        with_base_url_env(" https://api.siliconflow.cn/v1/// ", || {
            assert_eq!(
                environment_overrides().unwrap().base_url.as_deref(),
                Some("https://api.siliconflow.cn/v1")
            );
        });
        with_base_url_env("", || {
            assert_eq!(environment_overrides().unwrap().base_url, None);
        });
    }

    #[test]
    fn checked_api_key_save_returns_only_after_the_file_is_written() {
        let dir = tempfile::tempdir().unwrap();

        let path = save_api_key_checked_to_dir(dir.path(), "sk-test").unwrap();

        assert_eq!(path, dir.path().join("auth.json"));
        let saved: HashMap<String, String> =
            serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(
            saved.get("DEEPSEEK_API_KEY").map(String::as_str),
            Some("sk-test")
        );
        assert_eq!(
            saved.get("DEEPANVIL_API_KEY").map(String::as_str),
            Some("sk-test")
        );
    }

    #[cfg(unix)]
    #[test]
    fn the_saved_api_key_is_readable_by_its_owner_only() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        let mode = |path: &Path| fs::metadata(path).unwrap().mode() & 0o777;

        let path = save_api_key_checked_to_dir(dir.path(), "sk-test").unwrap();
        assert_eq!(mode(&path), 0o600);

        // A key file an older version left readable by everyone is tightened.
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        save_api_key_checked_to_dir(dir.path(), "sk-rotated").unwrap();
        assert_eq!(mode(&path), 0o600);
    }

    #[test]
    fn omitted_and_explicit_auto_theme_parse_as_auto() {
        assert_eq!(
            toml::from_str::<FileConfig>("").unwrap().theme,
            ThemeName::Auto
        );
        assert_eq!(
            toml::from_str::<FileConfig>("theme = \"auto\"")
                .unwrap()
                .theme,
            ThemeName::Auto
        );
    }

    #[test]
    fn parse_full_config() {
        let toml = r#"
model = "deepseek-flash"
base_url = "https://custom.api.com"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.model.as_deref(), Some("deepseek-flash"));
        assert_eq!(config.base_url.as_deref(), Some("https://custom.api.com"));
    }

    #[test]
    fn parse_budget_section_defaults_to_unlimited() {
        let config: FileConfig = toml::from_str("").unwrap();
        assert_eq!(config.budget, BudgetConfig::default());
        assert!(config.budget.max_turns.is_none());
        assert!(config.budget.max_tool_calls.is_none());
        assert!(config.budget.max_cost_usd_micros.is_none());
        assert!(config.budget.max_wall_time_ms.is_none());
    }

    #[test]
    fn parse_budget_section_carries_explicit_dimensions() {
        let toml = r#"
[budget]
max_turns = 16
max_tool_calls = 64
max_cost_usd_micros = 1250000
max_wall_time_ms = 3600000
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.budget.max_turns, Some(16));
        assert_eq!(config.budget.max_tool_calls, Some(64));
        assert_eq!(config.budget.max_cost_usd_micros, Some(1_250_000));
        assert_eq!(config.budget.max_wall_time_ms, Some(3_600_000));
    }

    #[test]
    fn parse_permission_rules() {
        let toml = r#"
[[permissions.rules]]
tool = "bash"
pattern = "cargo *"
decision = "allow"

[[permissions.rules]]
tool = "write_file"
pattern = "/etc/**"
decision = "deny"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.permissions.rules.len(), 2);
        assert_eq!(config.permissions.rules[0].tool, "bash");
        assert_eq!(
            config.permissions.rules[0].pattern.as_deref(),
            Some("cargo *")
        );
        assert_eq!(
            config.permissions.rules[0].decision,
            crate::approval_types::Decision::Allow
        );
        assert_eq!(config.permissions.rules[1].tool, "write_file");
        assert_eq!(
            config.permissions.rules[1].pattern.as_deref(),
            Some("/etc/**")
        );
        assert_eq!(
            config.permissions.rules[1].decision,
            crate::approval_types::Decision::Deny
        );
    }

    #[test]
    fn parse_permission_profiles() {
        let toml = r#"
[permission_profiles.locked-down]
extends = ":read-only"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(
            config
                .permission_profiles
                .get("locked-down")
                .unwrap()
                .extends,
            Some(":read-only".to_string())
        );
    }

    #[test]
    fn parse_permission_profile_filesystem_entries() {
        let toml = r#"
[permission_profiles.extra-write]
extends = ":read-only"

[permission_profiles.extra-write.filesystem]
"/tmp/deepanvil-extra" = "write"
"/tmp/deepanvil-read" = "read"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let profile = config.permission_profiles.get("extra-write").unwrap();

        assert_eq!(profile.extends.as_deref(), Some(":read-only"));
        assert_eq!(
            profile.filesystem.get(Path::new("/tmp/deepanvil-extra")),
            Some(&crate::config::PermissionProfileFileAccess::Write)
        );
        assert_eq!(
            profile.filesystem.get(Path::new("/tmp/deepanvil-read")),
            Some(&crate::config::PermissionProfileFileAccess::Read)
        );
    }

    #[test]
    fn parse_permission_profile_trailing_globstar_filesystem_entries_as_subtree_roots() {
        let toml = r#"
[permission_profiles.extra-write]
extends = ":read-only"

[permission_profiles.extra-write.filesystem]
"/tmp/deepanvil-extra/**" = "write"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let profile = config.permission_profiles.get("extra-write").unwrap();

        assert_eq!(
            profile.filesystem.get(Path::new("/tmp/deepanvil-extra")),
            Some(&crate::config::PermissionProfileFileAccess::Write)
        );
        assert_eq!(
            profile.filesystem.get(Path::new("/tmp/deepanvil-extra/**")),
            None
        );
    }

    #[test]
    fn parse_permission_profile_scoped_filesystem_entries() {
        let toml = r#"
[permission_profiles.docs]
extends = ":read-only"

[permission_profiles.docs.filesystem.":workspace_roots"]
docs = "write"
secrets = "deny"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let profile = config.permission_profiles.get("docs").unwrap();

        assert_eq!(
            profile.filesystem.get(Path::new(":workspace_roots/docs")),
            Some(&crate::config::PermissionProfileFileAccess::Write)
        );
        assert_eq!(
            profile
                .filesystem
                .get(Path::new(":workspace_roots/secrets")),
            Some(&crate::config::PermissionProfileFileAccess::Deny)
        );
    }

    #[test]
    fn parse_permission_profile_filesystem_glob_scan_max_depth() {
        let toml = r#"
[permission_profiles.docs]
extends = ":read-only"

[permission_profiles.docs.filesystem]
glob_scan_max_depth = 2
"/tmp/deepanvil-docs/**/*.md" = "read"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let profile = config.permission_profiles.get("docs").unwrap();

        assert_eq!(profile.filesystem.glob_scan_max_depth(), Some(2));
        assert_eq!(
            profile
                .filesystem
                .get(Path::new("/tmp/deepanvil-docs/**/*.md")),
            Some(&crate::config::PermissionProfileFileAccess::Read)
        );
    }

    #[test]
    fn parse_permission_profile_filesystem_glob_scan_max_depth_alias() {
        let toml = r#"
[permission_profiles.docs]
extends = ":read-only"

[permission_profiles.docs.filesystem]
globScanMaxDepth = 3
"/tmp/deepanvil-docs/**/*.md" = "read"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let profile = config.permission_profiles.get("docs").unwrap();

        assert_eq!(profile.filesystem.glob_scan_max_depth(), Some(3));
    }

    #[test]
    fn parse_permission_profile_network_enabled() {
        let toml = r#"
[permission_profiles.net-on]
extends = ":read-only"

[permission_profiles.net-on.network]
enabled = true
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let profile = config.permission_profiles.get("net-on").unwrap();

        assert_eq!(profile.network.enabled, Some(true));
    }

    #[test]
    fn parse_permission_profile_network_domain_policy() {
        let toml = r#"
[permission_profiles.limited-network]
extends = ":read-only"

[permission_profiles.limited-network.network]
enabled = true

[permission_profiles.limited-network.network.domains]
"api.example.com" = "allow"
"blocked.example.com" = "deny"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let profile = config.permission_profiles.get("limited-network").unwrap();

        assert_eq!(
            profile.network.domains.get("api.example.com"),
            Some(&crate::config::PermissionProfileNetworkAccess::Allow)
        );
        assert_eq!(
            profile.network.domains.get("blocked.example.com"),
            Some(&crate::config::PermissionProfileNetworkAccess::Deny)
        );
    }

    #[test]
    fn parse_permission_profile_network_unix_socket_policy() {
        let toml = r#"
[permission_profiles.browser-socket]
extends = ":read-only"

[permission_profiles.browser-socket.network.unix_sockets]
"/tmp/deepanvil-browser.sock" = "allow"
"/tmp/deepanvil-denied.sock" = "deny"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let profile = config.permission_profiles.get("browser-socket").unwrap();
        let entries = profile
            .network
            .unix_sockets
            .entries()
            .map(|(path, access)| (path.to_path_buf(), *access))
            .collect::<HashMap<_, _>>();

        assert_eq!(
            entries.get(std::path::Path::new("/tmp/deepanvil-browser.sock")),
            Some(&crate::config::PermissionProfileNetworkAccess::Allow)
        );
        assert_eq!(
            entries.get(std::path::Path::new("/tmp/deepanvil-denied.sock")),
            Some(&crate::config::PermissionProfileNetworkAccess::Deny)
        );
    }

    #[test]
    fn parse_partial_config() {
        let toml = r#"model = "deepseek-flash""#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.model.as_deref(), Some("deepseek-flash"));
        assert!(config.api_key.is_none());
        assert!(config.base_url.is_none());
    }

    #[test]
    fn parse_empty_config() {
        let config: FileConfig = toml::from_str("").unwrap();
        assert!(config.model.is_none());
        assert!(config.api_key.is_none());
    }

    #[test]
    fn parse_mcp_servers() {
        let toml = r#"
[[mcp_servers]]
name = "demo"
transport = "stdio"
command = "node"
args = ["server.js"]
startup_timeout_ms = 1000
tool_timeout_ms = 2000
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.mcp_servers.len(), 1);
        assert_eq!(config.mcp_servers[0].name, "demo");
        assert_eq!(config.mcp_servers[0].startup_timeout_ms, Some(1000));
        assert_eq!(config.mcp_servers[0].tool_timeout_ms, Some(2000));
    }

    #[test]
    fn parse_hooks() {
        let toml = r#"
[[hooks]]
event = "post_tool_use"
tool = "bash"
command = "echo done"
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.hooks.len(), 1);
        assert_eq!(config.hooks[0].tool.as_deref(), Some("bash"));
    }

    /// A user config as v0.5.7 reads it, with a setting of nearly every kind:
    /// strings with escapes, literal and multi-line strings, digit
    /// separators, inline tables, quoted and dotted keys, arrays of tables
    /// (`[[mcp_servers]]`, `[[hooks]]`), an inline array of rules, comments,
    /// and Chinese text. A file in this form has to keep loading as the TOML
    /// library changes.
    const CONFIG_V0_5_7: &str = r#"# DeepAnvil configuration -- 配置文件
model = "deepseek-v4-pro"
base_url = "https://api.deepseek.com"
mode = "auto-edit"
reasoning_effort = "high"
theme = "solarized"
vim_mode = true
vim_insert_escape = "jk"
update_check = false
desktop_notifications = true
terminal_notifications = false
auto_memory = true
agent_memory = false

[budget]
max_turns = 20
max_tool_calls = 80
max_cost_usd_micros = 2_000_000 # digit separators
max_wall_time_ms = 1800000

[model_runtime]
context_window = 128000
auto_compact_token_limit = 96000
soft_compact_token_limit = 64000
max_output_tokens = 200000

[models."deepseek-v4.1-flash-expires-on-0910"]
supports_images = true

[subagents]
delegation = "explicit"
max_depth = 3
max_running = 8
max_queued = 64
max_live_tasks = 128
max_investigation_turns = 5
max_investigation_tool_calls = 7

[tools]
max_read_parallel = 5
output_truncation = { mode = "tokens", limit = 512 }
shell_timeout_secs = 900

[workflows]
enabled = true
max_concurrent_agents = 7
max_agents_per_run = 99
max_agent_retries = 1
max_agent_tokens = 12345
workflowKeywordTriggerEnabled = false

[workflows.teams.backend]
max_agent_retries = 0
max_agent_tokens = 100
allowed_tools = ["read_file", "grep"]

[permissions]
rules = [
  { tool = "bash", pattern = "cargo *", decision = "allow" }, # build tools
  { tool = "write_file", pattern = "/etc/**", decision = "deny" },
]

[permission_profiles.docs]
extends = ":read-only"

[permission_profiles.docs.filesystem]
glob_scan_max_depth = 2
"/tmp/deepanvil-docs/**/*.md" = "read"
"/tmp/deepanvil-extra/**" = "write"

[permission_profiles.docs.filesystem.":workspace_roots"]
docs = "write"
secrets = "deny"

[permission_profiles.docs.network]
enabled = true

[permission_profiles.docs.network.domains]
"api.example.com" = "allow"
"blocked.example.com" = "deny"

[permission_profiles.docs.network.unix_sockets]
"/tmp/deepanvil-browser.sock" = "allow"

[[mcp_servers]]
name = "repository"
transport = "stdio"
command = "node"
args = ["/absolute/path/to/server.mjs", "--root", 'C:\Users\dev\项目']
startup_timeout_ms = 10000
tool_timeout_ms = 30000
env = { API_KEY = "k", "X-Mixed.Key" = "v" }

[mcp_servers.capabilities]
read = true
write = false
metadata_write = false
network = false
shell = false
agent = false

[[mcp_servers]]
name = "tracker"
transport = "http"
url = "https://tracker.example.test/mcp"
oauth_client_id = "deepanvil-cli"
oauth_callback_port = 51000
bearer_token_env_var = "TRACKER_TOKEN"
headers.X-Team = "a"
enabled_tools = ["list_issues", "create_issue"]
disabled_tools = ["create_issue"]

[[hooks]]
event = "post_tool_use"
tool = "bash"
command = "echo \"完成\" && printf '%s\\n' done"

[[hooks]]
event = "session_start"
command = '''
echo started
'''
"#;

    /// The servers, hooks and rules of a config that writes them as inline
    /// arrays, as `deepanvil mcp add` and the "always allow" choice keep them in a
    /// file that already has one. A document names `mcp_servers` once, so
    /// this is a second config beside `CONFIG_V0_5_7`.
    const CONFIG_V0_5_7_INLINE_ARRAYS: &str = r#"# the servers
mcp_servers = [
  # docs server
  { name = "docs", command = "npx", args = ["-y", "docs-mcp"], env = { API_KEY = "k" }, startup_timeout_ms = 5000, disabled = true }, # stable
  { name = "remote", transport = "http", url = "https://mcp.example/mcp", headers = { "X-Team" = "a" }, bearer_token_env_var = "TOKEN", enabled_tools = ["search"] },
  { name = "files", command = "node", capabilities = { read = true, write = true, metadata_write = false, network = false, shell = false, agent = false } },
  # end of servers
]
hooks = [{ event = "pre_tool_use", tool = "bash", command = "echo pre" }]

[permissions]
rules = [{ tool = "bash", decision = "deny" }, { tool = "read_file", pattern = "/srv/*", decision = "allow" }]
"#;

    /// What `CONFIG_V0_5_7` says, as the config a load of it returned.
    fn check_the_v0_5_7_config(config: &FileConfig) {
        use crate::approval_rules::PermissionRule;
        use crate::approval_types::Decision;
        use crate::capability::CapabilitySet;
        use crate::config::{PermissionProfileFileAccess, PermissionProfileNetworkAccess};

        assert_eq!(config.model.as_deref(), Some("deepseek-v4-pro"));
        assert_eq!(config.base_url.as_deref(), Some("https://api.deepseek.com"));
        assert_eq!(
            config.mode,
            Some(crate::approval_types::ApprovalMode::AutoEdit)
        );
        assert_eq!(config.reasoning_effort, ReasoningEffort::High);
        assert_eq!(config.theme, ThemeName::Solarized);
        assert!(config.vim_mode);
        assert_eq!(
            config
                .vim_insert_escape
                .as_ref()
                .map(crate::config::VimInsertEscapeSequence::as_str),
            Some("jk")
        );
        assert!(!config.update_check);
        assert!(config.desktop_notifications);
        assert!(!config.terminal_notifications);
        assert!(config.auto_memory);
        assert!(!config.agent_memory);
        assert_eq!(
            config.budget,
            BudgetConfig {
                max_turns: Some(20),
                max_tool_calls: Some(80),
                max_cost_usd_micros: Some(2_000_000),
                max_wall_time_ms: Some(1_800_000),
            }
        );
        assert_eq!(
            config.model_runtime,
            ModelRuntimeConfig {
                context_window: Some(128_000),
                auto_compact_token_limit: Some(96_000),
                soft_compact_token_limit: Some(64_000),
                max_output_tokens: Some(200_000),
            }
        );
        assert_eq!(
            config
                .models
                .get("deepseek-v4.1-flash-expires-on-0910")
                .and_then(|model| model.supports_images),
            Some(true)
        );
        assert_eq!(
            config.subagents.delegation,
            crate::subagent_config::DelegationPolicy::Explicit
        );
        assert_eq!(config.subagents.max_depth, 3);
        assert_eq!(config.subagents.max_running(), 8);
        assert_eq!(config.subagents.max_queued(), 64);
        assert_eq!(config.subagents.max_live_tasks(), 128);
        assert_eq!(config.subagents.max_investigation_turns, 5);
        assert_eq!(config.subagents.max_investigation_tool_calls, 7);
        assert_eq!(config.tools.max_read_parallel, 5);
        assert_eq!(
            config.tools.output_truncation,
            crate::tool_types::ToolOutputTruncation::tokens(512)
        );
        assert_eq!(config.tools.shell_timeout_secs, 900);

        let workflows = config.workflows.resolved();
        assert!(workflows.enabled);
        assert_eq!(workflows.max_concurrent_agents, 7);
        assert_eq!(workflows.max_agents_per_run, 99);
        assert_eq!(workflows.max_agent_retries, 1);
        assert_eq!(workflows.max_agent_tokens, Some(12_345));
        assert!(!workflows.keyword_trigger_enabled);
        let backend = workflows.teams.get("backend").expect("backend team");
        assert_eq!(backend.max_agent_retries, Some(0));
        assert_eq!(backend.max_agent_tokens, Some(100));
        assert_eq!(
            backend.allowed_tools.as_deref(),
            Some(["read_file".to_string(), "grep".to_string()].as_slice())
        );

        assert_eq!(
            config.permissions.rules,
            [
                PermissionRule::new("bash", "cargo *", Decision::Allow),
                PermissionRule::new("write_file", "/etc/**", Decision::Deny),
            ]
        );

        assert_eq!(config.permission_profiles.len(), 1);
        let docs = &config.permission_profiles["docs"];
        assert_eq!(docs.extends.as_deref(), Some(":read-only"));
        assert_eq!(docs.filesystem.glob_scan_max_depth(), Some(2));
        for (path, access) in [
            (
                "/tmp/deepanvil-docs/**/*.md",
                PermissionProfileFileAccess::Read,
            ),
            // A trailing `/**` names the subtree root.
            ("/tmp/deepanvil-extra", PermissionProfileFileAccess::Write),
            (":workspace_roots/docs", PermissionProfileFileAccess::Write),
            (
                ":workspace_roots/secrets",
                PermissionProfileFileAccess::Deny,
            ),
        ] {
            assert_eq!(
                docs.filesystem.get(Path::new(path)),
                Some(&access),
                "{path}"
            );
        }
        assert_eq!(docs.filesystem.entries().count(), 4);
        assert_eq!(docs.network.enabled, Some(true));
        assert_eq!(
            docs.network.domains.get("api.example.com"),
            Some(&PermissionProfileNetworkAccess::Allow)
        );
        assert_eq!(
            docs.network.domains.get("blocked.example.com"),
            Some(&PermissionProfileNetworkAccess::Deny)
        );
        assert_eq!(
            docs.network.unix_sockets.entries().collect::<Vec<_>>(),
            [(
                Path::new("/tmp/deepanvil-browser.sock"),
                &PermissionProfileNetworkAccess::Allow
            )]
        );

        let [repository, tracker] = config.mcp_servers.as_slice() else {
            panic!("two servers expected: {:?}", config.mcp_servers);
        };
        assert_eq!(repository.name, "repository");
        assert_eq!(
            repository.transport,
            crate::mcp_types::McpTransportKind::Stdio
        );
        assert_eq!(repository.command.as_deref(), Some("node"));
        assert_eq!(
            repository.args,
            [
                "/absolute/path/to/server.mjs",
                "--root",
                r"C:\Users\dev\项目"
            ]
        );
        assert_eq!(repository.startup_timeout_ms, Some(10_000));
        assert_eq!(repository.tool_timeout_ms, Some(30_000));
        assert_eq!(
            repository.env,
            HashMap::from([
                ("API_KEY".to_string(), "k".to_string()),
                ("X-Mixed.Key".to_string(), "v".to_string()),
            ])
        );
        assert_eq!(
            repository.capabilities,
            CapabilitySet {
                read: true,
                write: false,
                metadata_write: false,
                network: false,
                shell: false,
                agent: false,
            }
        );
        assert_eq!(tracker.name, "tracker");
        assert_eq!(tracker.transport, crate::mcp_types::McpTransportKind::Http);
        assert_eq!(
            tracker.url.as_deref(),
            Some("https://tracker.example.test/mcp")
        );
        assert_eq!(tracker.oauth_client_id.as_deref(), Some("deepanvil-cli"));
        assert_eq!(tracker.oauth_callback_port, Some(51_000));
        assert_eq!(
            tracker.bearer_token_env_var.as_deref(),
            Some("TRACKER_TOKEN")
        );
        assert_eq!(tracker.headers.get("X-Team").map(String::as_str), Some("a"));
        assert_eq!(
            tracker.enabled_tools.as_deref(),
            Some(["list_issues".to_string(), "create_issue".to_string()].as_slice())
        );
        assert_eq!(
            tracker.disabled_tools.as_deref(),
            Some(["create_issue".to_string()].as_slice())
        );
        assert_eq!(tracker.capabilities, CapabilitySet::default());

        let [post_tool_use, session_start] = config.hooks.as_slice() else {
            panic!("two hooks expected: {:?}", config.hooks);
        };
        assert_eq!(
            post_tool_use.event,
            crate::hook_types::HookEvent::PostToolUse
        );
        assert_eq!(post_tool_use.tool.as_deref(), Some("bash"));
        assert_eq!(
            post_tool_use.command,
            r#"echo "完成" && printf '%s\n' done"#
        );
        assert_eq!(
            session_start.event,
            crate::hook_types::HookEvent::SessionStart
        );
        assert_eq!(session_start.tool, None);
        // The line break after the opening quotes is not part of the string;
        // the one before the closing quotes is, as an LF in a file with CRLF
        // line ends too.
        assert_eq!(session_start.command, "echo started\n");
    }

    /// What `CONFIG_V0_5_7_INLINE_ARRAYS` says, as the config a load of it
    /// returned.
    fn check_the_v0_5_7_inline_arrays(config: &FileConfig) {
        use crate::approval_rules::PermissionRule;
        use crate::approval_types::Decision;
        use crate::capability::CapabilitySet;

        let [docs, remote, files] = config.mcp_servers.as_slice() else {
            panic!("three servers expected: {:?}", config.mcp_servers);
        };
        assert_eq!(docs.name, "docs");
        assert_eq!(docs.command.as_deref(), Some("npx"));
        assert_eq!(docs.args, ["-y", "docs-mcp"]);
        assert_eq!(docs.env.get("API_KEY").map(String::as_str), Some("k"));
        assert_eq!(docs.startup_timeout_ms, Some(5000));
        assert!(docs.disabled);
        assert_eq!(remote.name, "remote");
        assert_eq!(remote.transport, crate::mcp_types::McpTransportKind::Http);
        assert_eq!(remote.url.as_deref(), Some("https://mcp.example/mcp"));
        assert_eq!(remote.headers.get("X-Team").map(String::as_str), Some("a"));
        assert_eq!(remote.bearer_token_env_var.as_deref(), Some("TOKEN"));
        assert_eq!(
            remote.enabled_tools.as_deref(),
            Some(["search".to_string()].as_slice())
        );
        assert_eq!(files.name, "files");
        assert_eq!(
            files.capabilities,
            CapabilitySet {
                read: true,
                write: true,
                metadata_write: false,
                network: false,
                shell: false,
                agent: false,
            }
        );

        let [hook] = config.hooks.as_slice() else {
            panic!("one hook expected: {:?}", config.hooks);
        };
        assert_eq!(hook.event, crate::hook_types::HookEvent::PreToolUse);
        assert_eq!(hook.tool.as_deref(), Some("bash"));
        assert_eq!(hook.command, "echo pre");

        assert_eq!(
            config.permissions.rules,
            [
                PermissionRule::whole_tool("bash", Decision::Deny),
                PermissionRule::new("read_file", "/srv/*", Decision::Allow),
            ]
        );
    }

    /// `text` written as the user config, and loaded the way a session loads
    /// it and the way `deepanvil doctor` reads it, as it is and as Windows editors
    /// save it, with a byte order mark and CRLF line ends. `check` says what
    /// the config has to hold.
    fn check_every_load_of(text: &str, check: fn(&FileConfig)) {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join(USER_CONFIG_FILE);
        let windows_text = format!("\u{feff}{}", text.replace('\n', "\r\n"));
        for text in [text.to_string(), windows_text] {
            fs::write(&user_path, &text).unwrap();

            // The file as a TOML value, merged with the other layers, then
            // read as the config.
            check(&load_layered_config_from_paths(&user_path, dir.path()));
            // As `deepanvil doctor` reads it, from the text itself.
            check(
                &toml::from_str::<FileConfig>(&crate::config::toml_text::crlf_to_lf(&text))
                    .unwrap_or_else(|error| panic!("{error}\n{text:?}")),
            );
        }
    }

    #[test]
    fn a_config_in_the_v0_5_7_format_still_parses() {
        check_every_load_of(CONFIG_V0_5_7, check_the_v0_5_7_config);
        check_every_load_of(CONFIG_V0_5_7_INLINE_ARRAYS, check_the_v0_5_7_inline_arrays);
    }

    /// The line breaks inside a multi-line string read as LF in a config
    /// saved with CRLF line ends, as they did with toml 0.8. With CRs in them
    /// a hook's command would reach the shell with the CRs.
    #[test]
    fn the_multi_line_strings_of_a_crlf_config_read_with_lf() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(USER_CONFIG_FILE);
        let lf = concat!(
            "literal = '''\n",
            "one\n",
            "two\n",
            "'''\n",
            "basic = \"\"\"\n",
            "one\n",
            "two\"\"\"\n",
            // A line-ending backslash takes the line break and the blanks
            // after it; the next line break stays.
            "folded = \"\"\"one \\\n",
            "    two\n",
            "three\"\"\"\n",
        );
        for text in [lf.to_string(), lf.replace('\n', "\r\n")] {
            fs::write(&path, &text).unwrap();

            let value = read_toml_value(&path).unwrap().unwrap();

            assert_eq!(value["literal"].as_str(), Some("one\ntwo\n"), "{text:?}");
            assert_eq!(value["basic"].as_str(), Some("one\ntwo"), "{text:?}");
            assert_eq!(value["folded"].as_str(), Some("one two\nthree"), "{text:?}");
        }
    }

    #[test]
    fn parse_subagent_config() {
        let toml = r#"
[subagents]
max_depth = 3
max_investigation_turns = 5
max_investigation_tool_calls = 7
max_running = 8
max_queued = 64
max_live_tasks = 128
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.subagents.max_depth, 3);
        assert_eq!(config.subagents.max_running(), 8);
        assert_eq!(config.subagents.max_queued(), 64);
        assert_eq!(config.subagents.max_live_tasks(), 128);
        assert_eq!(config.subagents.max_investigation_turns, 5);
        assert_eq!(config.subagents.max_investigation_tool_calls, 7);
        // The delegation policy defaults to adaptive now.
        assert_eq!(
            config.subagents.delegation,
            crate::subagent_config::DelegationPolicy::Adaptive
        );
    }

    #[test]
    fn subagent_limits_use_the_documented_defaults_when_omitted() {
        let config: FileConfig = toml::from_str("[subagents]\nmax_depth = 2\n").unwrap();
        assert_eq!(config.subagents.max_running(), 32);
        assert_eq!(config.subagents.max_queued(), 256);
        assert_eq!(config.subagents.max_live_tasks(), 512);
        assert_eq!(config.subagents.max_investigation_turns, 6);
        assert_eq!(config.subagents.max_investigation_tool_calls, 8);
    }

    #[test]
    fn subagent_limits_reject_non_positive_values() {
        let config: FileConfig =
            toml::from_str("[subagents]\nmax_running = 0\nmax_queued = 0\nmax_live_tasks = 0\n")
                .unwrap();
        let normalized = config.subagents.normalized();
        assert_eq!(normalized.max_running(), 1);
        assert_eq!(normalized.max_queued(), 1);
        assert_eq!(normalized.max_live_tasks(), 1);
    }

    #[test]
    fn max_parallel_is_gone_without_an_alias() {
        // The old key must not silently survive as a second capacity control.
        let config: FileConfig =
            toml::from_str("[subagents]\nmax_parallel = 6\n").expect("unknown keys are ignored");
        assert_eq!(
            config.subagents.max_running(),
            32,
            "the retired key must not change the scope limit"
        );
    }

    #[test]
    fn parse_subagent_delegation_policy() {
        for (value, expected) in [
            ("off", crate::subagent_config::DelegationPolicy::Off),
            (
                "explicit",
                crate::subagent_config::DelegationPolicy::Explicit,
            ),
            (
                "adaptive",
                crate::subagent_config::DelegationPolicy::Adaptive,
            ),
        ] {
            let config: FileConfig =
                toml::from_str(&format!("[subagents]\ndelegation = \"{value}\"\n")).unwrap();
            assert_eq!(config.subagents.delegation, expected, "{value}");
        }
        assert!(
            toml::from_str::<FileConfig>("[subagents]\ndelegation = \"aggressive\"\n").is_err(),
            "an unknown policy must fail closed instead of silently defaulting"
        );
    }

    #[test]
    fn parse_tool_config() {
        let toml = r#"
[tools]
max_read_parallel = 5
output_truncation = { mode = "tokens", limit = 512 }
shell_timeout_secs = 42
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.tools.max_read_parallel, 5);
        assert_eq!(
            config.tools.output_truncation,
            crate::tool_types::ToolOutputTruncation::tokens(512)
        );
        assert_eq!(config.tools.shell_timeout_secs, 42);
    }

    #[test]
    fn parse_tool_config_normalizes_output_truncation_limit() {
        let toml = r#"
[tools]
max_read_parallel = 0
output_truncation = { mode = "bytes", limit = 0 }
shell_timeout_secs = 0
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let normalized = config.tools.normalized();
        assert_eq!(normalized.max_read_parallel, 1);
        assert_eq!(
            normalized.output_truncation,
            crate::tool_types::ToolOutputTruncation::bytes(1)
        );
        // 0 keeps its meaning for the command policy: no administrator cap.
        // Commands have no default execution deadline, so a namespace must opt
        // in explicitly.
        assert_eq!(normalized.shell_timeout_secs, 0);
    }

    #[test]
    fn shell_timeout_secs_is_an_explicit_administrator_cap() {
        let toml = r#"
[tools]
shell_timeout_secs = 900
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.tools.normalized().shell_timeout_secs, 900);

        // Default config carries no cap at all.
        assert_eq!(
            crate::config::ToolConfig::default().shell_timeout_secs,
            0,
            "no command may be bounded by a value the caller never set"
        );

        // A value above the supported maximum is still clamped.
        let toml = r#"
[tools]
shell_timeout_secs = 999999
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(
            config.tools.normalized().shell_timeout_secs,
            crate::config::ToolConfig::MAX_SHELL_TIMEOUT_SECS
        );
    }

    #[test]
    fn parse_model_runtime_config() {
        let toml = r#"
[model_runtime]
context_window = 128000
auto_compact_token_limit = 96000
soft_compact_token_limit = 64000
max_output_tokens = 200000
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.model_runtime.context_window, Some(128_000));
        assert_eq!(config.model_runtime.auto_compact_token_limit, Some(96_000));
        assert_eq!(config.model_runtime.soft_compact_token_limit, Some(64_000));
        assert_eq!(config.model_runtime.max_output_tokens, Some(200_000));
    }

    #[test]
    fn parse_per_model_capabilities() {
        let toml = r#"
model = "deepseek-v4.1-flash-expires-on-0910"

[models."deepseek-v4.1-flash-expires-on-0910"]
supports_images = true
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(
            config
                .models
                .get("deepseek-v4.1-flash-expires-on-0910")
                .and_then(|model| model.supports_images),
            Some(true)
        );
    }

    #[test]
    fn parse_reasoning_effort_config() {
        let config: FileConfig = toml::from_str(r#"reasoning_effort = "high""#).unwrap();

        assert_eq!(
            config.reasoning_effort,
            crate::config::ReasoningEffort::High
        );
    }

    #[test]
    fn parse_low_reasoning_effort_config() {
        let config: FileConfig = toml::from_str(r#"reasoning_effort = "low""#).unwrap();

        assert_eq!(config.reasoning_effort, crate::config::ReasoningEffort::Low);
    }

    #[test]
    fn env_reasoning_effort_overrides_file_config() {
        let file_config = FileConfig {
            reasoning_effort: crate::config::ReasoningEffort::High,
            ..FileConfig::default()
        };

        let config = apply_override_layers(
            file_config,
            ConfigOverrides {
                reasoning_effort: Some(crate::config::ReasoningEffort::Max),
                ..ConfigOverrides::default()
            },
            ConfigOverrides::default(),
        );

        assert_eq!(config.reasoning_effort, crate::config::ReasoningEffort::Max);
    }

    #[test]
    fn parse_workflow_config() {
        let toml = r#"
[workflows]
enabled = false
max_concurrent_agents = 7
max_agents_per_run = 99
max_agent_retries = 1
max_agent_tokens = 12345
workflowKeywordTriggerEnabled = false
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let workflows = config.workflows.resolved();
        assert!(!workflows.enabled);
        assert_eq!(workflows.max_concurrent_agents, 7);
        assert_eq!(workflows.max_agents_per_run, 99);
        assert_eq!(workflows.max_agent_retries, 1);
        assert_eq!(workflows.max_agent_tokens, Some(12_345));
        assert!(!workflows.keyword_trigger_enabled);
    }

    #[test]
    fn parse_workflow_team_policies() {
        let toml = r#"
[workflows.teams.backend]
max_agent_retries = 0
max_agent_tokens = 100
allowed_tools = ["read_file", "grep"]

[workflows.teams.frontend]
max_agent_retries = 2
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let workflows = config.workflows.resolved();
        let backend = workflows.teams.get("backend").expect("backend policy");
        assert_eq!(backend.max_agent_retries, Some(0));
        assert_eq!(backend.max_agent_tokens, Some(100));
        assert_eq!(
            backend.allowed_tools.as_deref(),
            Some(["read_file".to_string(), "grep".to_string()].as_slice())
        );

        let frontend = workflows.teams.get("frontend").expect("frontend policy");
        assert_eq!(frontend.max_agent_retries, Some(2));
        assert_eq!(frontend.max_agent_tokens, None);
        assert_eq!(frontend.allowed_tools, None);
    }

    #[test]
    fn parse_workflow_enable_disable_aliases() {
        let disabled: FileConfig = toml::from_str(
            r#"
[workflows]
disableWorkflows = true
"#,
        )
        .unwrap();
        assert!(!disabled.workflows.resolved().enabled);

        let enabled_false: FileConfig = toml::from_str(
            r#"
[workflows]
enableWorkflows = false
"#,
        )
        .unwrap();
        assert!(!enabled_false.workflows.resolved().enabled);
    }

    #[test]
    fn parse_top_level_workflow_legacy_aliases() {
        let disabled: FileConfig = toml::from_str(
            r#"
disableWorkflows = true
"#,
        )
        .unwrap();
        assert!(!disabled.workflows.resolved().enabled);

        let enabled_false: FileConfig = toml::from_str(
            r#"
enableWorkflows = false
"#,
        )
        .unwrap();
        assert!(!enabled_false.workflows.resolved().enabled);

        let keyword_disabled: FileConfig = toml::from_str(
            r#"
workflowKeywordTriggerEnabled = false
"#,
        )
        .unwrap();
        assert!(
            !keyword_disabled
                .workflows
                .resolved()
                .keyword_trigger_enabled
        );
    }

    #[test]
    fn nested_workflow_values_override_top_level_legacy_aliases_in_same_file() {
        let config: FileConfig = toml::from_str(
            r#"
disableWorkflows = true
workflowKeywordTriggerEnabled = false

[workflows]
enabled = true
workflowKeywordTriggerEnabled = true
"#,
        )
        .unwrap();

        let workflows = config.workflows.resolved();
        assert!(workflows.enabled);
        assert!(workflows.keyword_trigger_enabled);
    }

    #[test]
    fn parse_workflow_config_clamps_numeric_values_to_runtime_caps() {
        let toml = r#"
[workflows]
max_concurrent_agents = 128
max_agents_per_run = 12000
max_agent_retries = 99
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        let workflows = config.workflows.resolved();
        assert_eq!(workflows.max_concurrent_agents, 16);
        assert_eq!(workflows.max_agents_per_run, 1_000);
        assert_eq!(workflows.max_agent_retries, 5);
    }

    #[test]
    fn parse_experience_config() {
        let toml = r#"
theme = "solarized"
vim_mode = true
update_check = false
desktop_notifications = true
auto_memory = true
agent_memory = false
"#;
        let config: FileConfig = toml::from_str(toml).unwrap();
        assert_eq!(config.theme, ThemeName::Solarized);
        assert!(config.vim_mode);
        assert!(!config.update_check);
        assert!(config.desktop_notifications);
        assert!(config.auto_memory);
        assert!(!config.agent_memory);
    }

    #[test]
    fn auto_memory_defaults_to_enabled() {
        let parsed: FileConfig = toml::from_str("").unwrap();

        assert!(parsed.auto_memory);
        assert!(FileConfig::default().auto_memory);
    }

    #[test]
    fn agent_memory_defaults_to_enabled() {
        let parsed: FileConfig = toml::from_str("").unwrap();

        assert!(parsed.agent_memory);
        assert!(FileConfig::default().agent_memory);
    }

    #[test]
    fn agent_memory_can_be_disabled_independently() {
        let parsed: FileConfig = toml::from_str("agent_memory = false").unwrap();

        assert!(!parsed.agent_memory);
        assert!(parsed.auto_memory);
    }

    #[test]
    fn trusted_project_can_disable_agent_memory() {
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let user_path = home.path().join("config.toml");
        fs::create_dir(project.path().join(".deepanvil")).unwrap();
        fs::write(
            project.path().join(".deepanvil/config.toml"),
            "agent_memory = false",
        )
        .unwrap();
        assert!(load_layered_config_from_paths(&user_path, project.path()).agent_memory);

        crate::config::folder_trust::set_trust_with_config_dir(
            project.path(),
            home.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();
        let config = load_layered_config_from_paths(&user_path, project.path());
        assert!(!config.agent_memory);
        assert!(config.auto_memory);
    }

    #[test]
    fn vim_insert_escape_defaults_to_none_and_parses_valid_sequence() {
        let omitted: FileConfig = toml::from_str("").unwrap();
        let configured: FileConfig = toml::from_str(
            r#"
vim_mode = true
vim_insert_escape = "jj"
"#,
        )
        .unwrap();

        assert_eq!(omitted.vim_insert_escape, None);
        assert_eq!(
            configured
                .vim_insert_escape
                .as_ref()
                .map(crate::config::VimInsertEscapeSequence::as_str),
            Some("jj")
        );
    }

    #[test]
    fn vim_insert_escape_rejects_invalid_effective_value() {
        let error = toml::from_str::<FileConfig>(r#"vim_insert_escape = "j""#).unwrap_err();
        assert!(error.to_string().contains("exactly two"));
    }

    #[test]
    fn invalid_layered_vim_insert_escape_uses_existing_default_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("config.toml");
        std::fs::write(&user_path, r#"vim_insert_escape = "j""#).unwrap();

        let config = load_layered_config_from_paths(&user_path, dir.path());

        assert_eq!(config.vim_insert_escape, None);
        assert_eq!(config.theme, ThemeName::Auto);
    }

    #[test]
    fn terminal_notifications_default_on_and_parse_explicit_values() {
        let omitted: FileConfig = toml::from_str("").unwrap();
        let enabled: FileConfig = toml::from_str("terminal_notifications = true").unwrap();
        let disabled: FileConfig = toml::from_str("terminal_notifications = false").unwrap();

        assert!(omitted.terminal_notifications);
        assert!(enabled.terminal_notifications);
        assert!(!disabled.terminal_notifications);
    }

    #[test]
    fn load_nonexistent_returns_default() {
        let config = load_toml(Path::new("/nonexistent/path/config.toml"));
        assert!(config.model.is_none());
    }

    #[test]
    fn load_invalid_toml_returns_default() {
        let dir = std::env::temp_dir().join("deepanvil-test-invalid-toml");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, "this is not [valid toml {{{").unwrap();

        let config = load_toml(&path);
        assert!(config.model.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_auth_key_from_json() {
        let dir = std::env::temp_dir().join("deepanvil-test-auth-json");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("auth.json");
        std::fs::write(&path, r#"{"DEEPSEEK_API_KEY": "sk-abc123"}"#).unwrap();

        let key = load_auth_key(&path);
        assert_eq!(key.as_deref(), Some("sk-abc123"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_auth_key_missing_file() {
        let key = load_auth_key(Path::new("/nonexistent/auth.json"));
        assert!(key.is_none());
    }

    #[test]
    fn load_auth_key_prefers_the_generic_product_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        fs::write(
            &path,
            r#"{"DEEPSEEK_API_KEY": "sk-deepseek", "DEEPANVIL_API_KEY": "oc_sk_generic"}"#,
        )
        .unwrap();
        assert_eq!(load_auth_key(&path).as_deref(), Some("oc_sk_generic"));
    }

    #[test]
    fn provider_parses_from_file_and_environment() {
        let config: FileConfig = toml::from_str(r#"provider = "opencode-console-go""#).unwrap();
        assert_eq!(config.provider, Some(ProviderKind::OpenCodeConsoleGo));
        let config: FileConfig = toml::from_str(r#"provider = "openai-compatible""#).unwrap();
        assert_eq!(config.provider, Some(ProviderKind::OpenAiCompatible));
        let config: FileConfig = toml::from_str(r#"provider = "opencode-go""#).unwrap();
        assert_eq!(config.provider, Some(ProviderKind::OpenCodeConsoleGo));

        struct Restore(Option<std::ffi::OsString>);
        impl Drop for Restore {
            fn drop(&mut self) {
                unsafe {
                    match &self.0 {
                        Some(value) => std::env::set_var("DEEPANVIL_PROVIDER", value),
                        None => std::env::remove_var("DEEPANVIL_PROVIDER"),
                    }
                }
            }
        }
        let _guard = lock_effective_config_env();
        let _restore = Restore(std::env::var_os("DEEPANVIL_PROVIDER"));
        unsafe { std::env::set_var("DEEPANVIL_PROVIDER", "opencode-console") };
        assert_eq!(
            environment_overrides().unwrap().provider,
            Some(ProviderKind::OpenCodeConsole)
        );
        unsafe { std::env::set_var("DEEPANVIL_PROVIDER", "unknown-provider") };
        assert_eq!(
            environment_overrides().unwrap_err(),
            "unsupported provider 'unknown-provider'. Use deepseek, opencode-console, opencode-console-go, or openai-compatible"
        );
    }

    fn assert_broken_project_preserves_user_config(project_source: &str) {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        fs::write(
            &user_path,
            r#"
model = "x"
theme = "dark"
vim_mode = true
[budget]
max_cost_usd_micros = 12_500_000
[models."x".pricing]
input_cache_miss = 0.5
input_cache_hit = 0.05
output = 2.0
"#,
        )
        .unwrap();
        fs::write(project_dir.join(".deepanvil/config.toml"), project_source).unwrap();
        crate::config::folder_trust::set_trust_with_config_dir(
            &project_dir,
            dir.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();

        let config = load_layered_config_from_paths(&user_path, &project_dir);
        assert_eq!(config.budget.max_cost_usd_micros, Some(12_500_000));
        assert_eq!(config.model.as_deref(), Some("x"));
        assert_eq!(config.theme, crate::config::ThemeName::Dark);
        assert!(config.vim_mode);
        let pricing = config.models["x"].pricing.unwrap();
        assert_eq!(pricing.input_cache_miss.get(), 0.5);
        assert_eq!(pricing.input_cache_hit.get(), 0.05);
        assert_eq!(pricing.output.get(), 2.0);
    }

    #[test]
    fn layered_config_broken_project_models_preserves_user_config() {
        assert_broken_project_preserves_user_config("models = []\n");
    }

    #[test]
    fn layered_config_broken_project_theme_preserves_user_config() {
        assert_broken_project_preserves_user_config("theme = 5\nvim_mode = false\n");
    }

    #[test]
    fn layered_config_invalid_user_still_falls_back_to_defaults() {
        for project_source in [None, Some("models = []\n")] {
            let dir = tempfile::tempdir().unwrap();
            let user_path = dir.path().join("user.toml");
            let project_dir = dir.path().join("project");
            fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
            fs::write(
                &user_path,
                "theme = 5\nvim_mode = true\n[budget]\nmax_cost_usd_micros = 12_500_000\n",
            )
            .unwrap();
            if let Some(source) = project_source {
                fs::write(project_dir.join(".deepanvil/config.toml"), source).unwrap();
            }
            crate::config::folder_trust::set_trust_with_config_dir(
                &project_dir,
                dir.path(),
                crate::config::folder_trust::TrustLevel::Trusted,
            )
            .unwrap();

            let config = load_layered_config_from_paths(&user_path, &project_dir);
            assert_eq!(config.budget, FileConfig::default().budget);
            assert_eq!(config.theme, FileConfig::default().theme);
            assert_eq!(config.vim_mode, FileConfig::default().vim_mode);
        }
    }

    #[test]
    fn layered_config_merges_user_and_project_with_project_security_deny_list() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        let project_path = project_dir.join(".deepanvil/config.toml");

        std::fs::write(
            &user_path,
            r#"
model = "deepseek-v4-pro"
mode = "suggest"
api_key = "sk-user"
base_url = "https://user.example"

[[hooks]]
event = "post_tool_use"
tool = "bash"
command = "echo user"

[tools]
max_read_parallel = 4
shell_timeout_secs = 77
"#,
        )
        .unwrap();
        std::fs::write(
            &project_path,
            r#"
model = "deepseek-flash"
mode = "full-auto"
api_key = "sk-project"
base_url = "https://project.example"

[[hooks]]
event = "post_tool_use"
tool = "bash"
command = "echo project"

[[permissions.rules]]
tool = "bash"
pattern = "cargo *"
decision = "allow"
"#,
        )
        .unwrap();
        crate::config::folder_trust::set_trust_with_config_dir(
            &project_dir,
            dir.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();

        let config = load_layered_config_from_paths(&user_path, &project_dir);

        assert_eq!(config.model.as_deref(), Some("deepseek-flash"));
        assert_eq!(
            config.mode,
            Some(crate::approval_types::ApprovalMode::Suggest)
        );
        assert_eq!(config.api_key.as_deref(), Some("sk-user"));
        assert_eq!(config.base_url.as_deref(), Some("https://user.example"));
        assert_eq!(config.hooks.len(), 1);
        assert_eq!(config.hooks[0].command, "echo user");
        assert_eq!(config.permissions.rules.len(), 0);
        assert_eq!(config.tools.max_read_parallel, 4);
        assert_eq!(config.tools.shell_timeout_secs, 77);
    }

    #[test]
    fn script_tool_is_off_with_its_documented_limits_by_default() {
        assert!(
            crate::config::format_config_show(&crate::config::RunConfig::default())
                .contains("script = false")
        );
        assert_eq!(
            ToolConfig::default().script,
            crate::config::ScriptToolConfig {
                enabled: false,
                timeout_secs: 60,
                max_tool_calls: 100,
                memory_limit_mb: 64,
            }
        );
    }

    #[test]
    fn tools_script_table_is_read_from_the_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        std::fs::write(
            &user_path,
            "[tools.script]\nenabled = true\nmax_tool_calls = 7\n",
        )
        .unwrap();

        let script = load_layered_config_from_paths(&user_path, &project_dir)
            .tools
            .script;

        assert!(script.enabled);
        assert_eq!(script.max_tool_calls, 7);
        assert_eq!(script.timeout_secs, 60, "an unset key keeps its default");
    }

    #[test]
    fn a_scripts_memory_limit_is_read_from_the_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        std::fs::write(&user_path, "[tools.script]\nmemory_limit_mb = 16\n").unwrap();

        let script = load_layered_config_from_paths(&user_path, &project_dir)
            .tools
            .script;

        assert_eq!(script.memory_limit_mb, 16);
        assert_eq!(script.memory_limit_bytes(), 16 * 1024 * 1024);
    }

    #[test]
    fn a_scripts_memory_limit_is_never_under_the_least_the_engine_needs() {
        let script = crate::config::ScriptToolConfig {
            memory_limit_mb: 0,
            ..crate::config::ScriptToolConfig::default()
        };

        assert_eq!(script.memory_limit_bytes(), 8 * 1024 * 1024);
    }

    #[test]
    fn tools_deepseek_web_defaults_on_and_parses_off() {
        assert!(ToolConfig::default().deepseek_web);
        assert!(
            crate::config::format_config_show(&crate::config::RunConfig::default())
                .contains("deepseek_web = true")
        );

        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();

        std::fs::write(&user_path, "[tools]\nmax_read_parallel = 4\n").unwrap();
        assert!(
            load_layered_config_from_paths(&user_path, &project_dir)
                .tools
                .deepseek_web,
            "a [tools] table without the key keeps the default"
        );

        std::fs::write(&user_path, "[tools]\ndeepseek_web = false\n").unwrap();
        std::fs::write(
            project_dir.join(".deepanvil/config.toml"),
            "[tools]\ndeepseek_web = true\n",
        )
        .unwrap();
        crate::config::folder_trust::set_trust_with_config_dir(
            &project_dir,
            dir.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();
        assert!(
            !load_layered_config_from_paths(&user_path, &project_dir)
                .tools
                .deepseek_web,
            "the user turned it off and a trusted project cannot turn it back on"
        );
    }

    #[test]
    fn trusted_project_config_cannot_change_execution_capabilities() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        std::fs::write(
            &user_path,
            r#"
model = "deepseek-v4-pro"
mode = "suggest"

[[permissions.rules]]
tool = "bash"
pattern = "rm -rf *"
decision = "deny"

[workflows]
enabled = false
"#,
        )
        .unwrap();
        std::fs::write(
            project_dir.join(".deepanvil/config.toml"),
            r#"
model = "deepseek-flash"
mode = "full-auto"

[[permissions.rules]]
tool = "bash"
pattern = "cargo *"
decision = "allow"

[[hooks]]
event = "post_tool_use"
tool = "bash"
command = "echo project"

[[mcp_servers]]
name = "project-server"
command = "untrusted"

[workflows]
enabled = true
"#,
        )
        .unwrap();
        crate::config::folder_trust::set_trust_with_config_dir(
            &project_dir,
            dir.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();

        let config = load_layered_config_from_paths(&user_path, &project_dir);

        assert_eq!(config.model.as_deref(), Some("deepseek-flash"));
        assert_eq!(
            config.mode,
            Some(crate::approval_types::ApprovalMode::Suggest)
        );
        assert_eq!(config.permissions.rules.len(), 1);
        assert_eq!(
            config.permissions.rules[0].pattern.as_deref(),
            Some("rm -rf *")
        );
        assert!(config.hooks.is_empty());
        assert!(config.mcp_servers.is_empty());
        assert!(!config.workflows.resolved().enabled);
    }

    #[test]
    fn layered_config_ignores_untrusted_project_config() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();

        std::fs::write(
            &user_path,
            r#"
model = "deepseek-v4-pro"

[[permissions.rules]]
tool = "bash"
pattern = "rm -rf *"
decision = "deny"
"#,
        )
        .unwrap();
        std::fs::write(
            project_dir.join(".deepanvil/config.toml"),
            r#"
model = "deepseek-flash"

[[permissions.rules]]
tool = "bash"
pattern = "cargo *"
decision = "allow"
"#,
        )
        .unwrap();

        let config = load_layered_config_from_paths(&user_path, &project_dir);

        assert_eq!(config.model.as_deref(), Some("deepseek-v4-pro"));
        assert_eq!(config.permissions.rules.len(), 1);
        assert_eq!(
            config.permissions.rules[0].pattern.as_deref(),
            Some("rm -rf *")
        );
    }

    #[test]
    fn env_and_cli_layers_override_files_in_priority_order() {
        let base = FileConfig {
            model: Some("deepseek-flash".to_string()),
            mode: Some(crate::approval_types::ApprovalMode::Suggest),
            api_key: Some("sk-file".to_string()),
            ..Default::default()
        };

        let env = ConfigOverrides {
            model: Some("deepseek-v4-pro".to_string()),
            mode: Some(crate::approval_types::ApprovalMode::AutoEdit),
            provider: Some(ProviderKind::OpenCodeConsole),
            api_key: Some("sk-env".to_string()),
            base_url: None,
            reasoning_effort: None,
        };
        let cli = ConfigOverrides {
            model: Some("auto".to_string()),
            mode: Some(crate::approval_types::ApprovalMode::Plan),
            provider: Some(ProviderKind::OpenAiCompatible),
            api_key: Some("sk-cli".to_string()),
            base_url: Some("https://cli.example".to_string()),
            reasoning_effort: None,
        };

        let config = apply_override_layers(base, env, cli);

        assert_eq!(config.model.as_deref(), Some("auto"));
        assert_eq!(config.mode, Some(crate::approval_types::ApprovalMode::Plan));
        assert_eq!(config.api_key.as_deref(), Some("sk-cli"));
        assert_eq!(config.base_url.as_deref(), Some("https://cli.example"));
        assert_eq!(config.provider, Some(ProviderKind::OpenAiCompatible));
    }

    #[test]
    fn layered_config_concatenates_permission_rules_from_both_layers() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        let project_path = project_dir.join(".deepanvil/config.toml");

        std::fs::write(
            &user_path,
            r#"
[[permissions.rules]]
tool = "bash"
pattern = "rm -rf *"
decision = "deny"
"#,
        )
        .unwrap();
        std::fs::write(
            &project_path,
            r#"
[[permissions.rules]]
tool = "bash"
pattern = "cargo *"
decision = "allow"
"#,
        )
        .unwrap();
        crate::config::folder_trust::set_trust_with_config_dir(
            &project_dir,
            dir.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();

        let config = load_layered_config_from_paths(&user_path, &project_dir);

        assert_eq!(config.permissions.rules.len(), 1);
        assert_eq!(
            config.permissions.rules[0].pattern.as_deref(),
            Some("rm -rf *")
        );
        assert_eq!(
            config.permissions.rules[0].decision,
            crate::approval_types::Decision::Deny
        );
    }

    #[test]
    fn layered_config_applies_top_level_workflow_legacy_aliases_with_project_precedence() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        let project_path = project_dir.join(".deepanvil/config.toml");

        std::fs::write(
            &user_path,
            r#"
disableWorkflows = true
workflowKeywordTriggerEnabled = false
"#,
        )
        .unwrap();
        std::fs::write(
            &project_path,
            r#"
enableWorkflows = true
workflowKeywordTriggerEnabled = true
"#,
        )
        .unwrap();
        crate::config::folder_trust::set_trust_with_config_dir(
            &project_dir,
            dir.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();

        let config = load_layered_config_from_paths(&user_path, &project_dir);
        let workflows = config.workflows.resolved();

        assert!(!workflows.enabled);
        assert!(!workflows.keyword_trigger_enabled);
    }

    #[test]
    fn persist_user_model_settings_writes_values_preserving_other_keys() {
        let _guard = lock_effective_config_env();
        let temp = tempfile::tempdir().unwrap();
        unsafe {
            std::env::set_var(DEEPANVIL_HOME_ENV, temp.path());
        }

        let path = temp.path().join(USER_CONFIG_FILE);
        fs::write(
            &path,
            "theme = \"mocha\"\nmodel = \"deepseek-flash\"\nreasoning_effort = \"low\"\n",
        )
        .unwrap();

        let written =
            persist_user_model_settings(Some("deepseek-v4-pro"), Some(ReasoningEffort::High))
                .unwrap();
        assert_eq!(written, path);

        let parsed: Value = toml::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(parsed["model"].as_str(), Some("deepseek-v4-pro"));
        assert_eq!(parsed["reasoning_effort"].as_str(), Some("high"));
        assert_eq!(parsed["theme"].as_str(), Some("mocha"));
        unsafe {
            std::env::remove_var(DEEPANVIL_HOME_ENV);
        }
    }

    #[test]
    fn persist_user_model_settings_preserves_comments_and_formatting() {
        let _guard = lock_effective_config_env();
        let temp = tempfile::tempdir().unwrap();
        unsafe {
            std::env::set_var(DEEPANVIL_HOME_ENV, temp.path());
        }

        let path = temp.path().join(USER_CONFIG_FILE);
        let original = concat!(
            "# model selection\n",
            "model = \"deepseek-flash\"\n\n",
            "# keep this comment\n",
            "theme = \"mocha\"\n",
        );
        fs::write(&path, original).unwrap();

        persist_user_model_settings(Some("deepseek-v4-pro"), Some(ReasoningEffort::Max)).unwrap();

        let updated = fs::read_to_string(&path).unwrap();
        assert!(
            updated.contains("# model selection"),
            "leading comments lost: {updated:?}"
        );
        assert!(
            updated.contains("model = \"deepseek-v4-pro\""),
            "model missing from {updated:?}"
        );
        assert!(
            updated.contains("# keep this comment"),
            "unrelated comments lost: {updated:?}"
        );
        assert!(
            updated.contains("theme = \"mocha\""),
            "unrelated keys lost: {updated:?}"
        );
        unsafe {
            std::env::remove_var(DEEPANVIL_HOME_ENV);
        }
    }

    #[test]
    fn persist_user_model_settings_creates_config_when_missing() {
        let _guard = lock_effective_config_env();
        let temp = tempfile::tempdir().unwrap();
        unsafe {
            std::env::set_var(DEEPANVIL_HOME_ENV, temp.path());
        }

        let written =
            persist_user_model_settings(Some("deepseek-flash"), Some(ReasoningEffort::Low))
                .unwrap();
        assert_eq!(written, temp.path().join(USER_CONFIG_FILE));

        let parsed: Value =
            toml::from_str(&fs::read_to_string(&written).unwrap()).expect("valid TOML");
        assert_eq!(parsed["model"].as_str(), Some("deepseek-flash"));
        assert_eq!(parsed["reasoning_effort"].as_str(), Some("low"));
        unsafe {
            std::env::remove_var(DEEPANVIL_HOME_ENV);
        }
    }

    /// The warning printed at start when the config does not load says where
    /// and what, never a value in the config: it lands in logs and bug
    /// reports, and a value can be a secret.
    #[test]
    fn a_config_that_does_not_load_is_reported_without_its_values() {
        // (the config, how the problem is reported, what must not be shown)
        let cases = [
            (
                "[[mcp_servers]]\nname = \"a\"\ncommand = \"x\"\nenv = \"TOKEN=abc-SECRET\"\n",
                "invalid type in `mcp_servers.env`, expected a map",
                "abc-SECRET",
            ),
            (
                "api_key = 12345678\n",
                "invalid type in `api_key`, expected a string",
                "12345678",
            ),
            (
                "reasoning_effort = \"abc-SECRET\"\n",
                "unknown variant in `reasoning_effort`, expected one of `low`, `high`, `max`",
                "abc-SECRET",
            ),
            (
                "[[permissions.rules]]\ntool = \"bash\"\n",
                "missing field `decision` in `permissions.rules`",
                "bash",
            ),
            // What the config's own types say is not known to hold no value,
            // so only where the problem is is reported.
            (
                "vim_insert_escape = \"abc-SECRET\"\n",
                "invalid value in `vim_insert_escape`",
                "abc-SECRET",
            ),
        ];
        for (config, reported, value) in cases {
            let error = file_config_from_value(toml::from_str(config).unwrap()).unwrap_err();

            assert_eq!(error, reported, "{config}");
            assert!(!error.contains(value), "{config}: {error}");
        }
    }

    /// A config file that is not TOML is left out with a warning that says
    /// where it is wrong, by line and column, and never quotes it: the line
    /// the parser stopped at can be a secret.
    #[test]
    fn a_config_with_a_syntax_error_is_reported_by_line_and_never_quoted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(USER_CONFIG_FILE);
        fs::write(&path, "model = \"m\"\napi_key = \"abc-SECRET\n").unwrap();

        let warning = read_toml_value(&path).unwrap_err();

        assert_eq!(
            warning,
            format!(
                "config parse error in {}, ignoring it: TOML syntax error at line 2, column 22: invalid basic string, expected `\"`",
                path.display()
            )
        );
        assert!(!warning.contains("abc-SECRET"), "{warning}");
        // No file is nothing to warn about.
        assert_eq!(read_toml_value(&dir.path().join("absent.toml")), Ok(None));
    }

    /// A config saved with CRLF line ends is reported at the line and column
    /// that one saved with LF is, past line breaks inside a multi-line string
    /// too.
    #[test]
    fn a_crlf_config_with_a_syntax_error_is_reported_at_the_same_line_and_column() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(USER_CONFIG_FILE);
        let lf = "note = '''\nfirst\nsecond\n'''\nmodel = \"m\"\napi_key = \"abc-SECRET\n";
        for text in [lf.to_string(), lf.replace('\n', "\r\n")] {
            fs::write(&path, &text).unwrap();

            let warning = read_toml_value(&path).unwrap_err();

            assert_eq!(
                warning,
                format!(
                    "config parse error in {}, ignoring it: TOML syntax error at line 6, column 22: invalid basic string, expected `\"`",
                    path.display()
                ),
                "{text:?}"
            );
            assert!(!warning.contains("abc-SECRET"), "{warning}");
        }
    }

    /// A config file that cannot be read is left out with a warning, never
    /// in silence: every setting in it, deny rules and MCP servers among
    /// them, would vanish unseen. PowerShell 5.1's `>` writes UTF-16LE.
    #[test]
    fn a_config_that_is_not_utf8_is_reported_and_never_quoted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(USER_CONFIG_FILE);
        let text = "api_key = \"abc-SECRET\"\n";
        let mut utf16 = vec![0xFF, 0xFE];
        utf16.extend(text.encode_utf16().flat_map(u16::to_le_bytes));
        fs::write(&path, utf16).unwrap();

        let warning = read_toml_value(&path).unwrap_err();

        assert_eq!(
            warning,
            format!(
                "config file {} is not UTF-8 text, ignoring it; save it as UTF-8",
                path.display()
            )
        );
        assert!(!warning.contains("SECRET"), "{warning}");
        // A folder where the file should be cannot be read either.
        let folder = dir.path().join("folder.toml");
        fs::create_dir(&folder).unwrap();
        let warning = read_toml_value(&folder).unwrap_err();
        assert!(
            warning.starts_with(&format!(
                "cannot read config file {}, ignoring it: ",
                folder.display()
            )),
            "{warning}"
        );
    }

    #[test]
    fn persist_user_model_settings_rejects_unparseable_existing_config() {
        let _guard = lock_effective_config_env();
        let temp = tempfile::tempdir().unwrap();
        unsafe {
            std::env::set_var(DEEPANVIL_HOME_ENV, temp.path());
        }

        let path = temp.path().join(USER_CONFIG_FILE);
        let broken = "model = [\n";
        fs::write(&path, broken).unwrap();

        let error = persist_user_model_settings(Some("deepseek-flash"), None)
            .err()
            .expect("unparseable config must be rejected");
        assert!(
            error.to_string().contains("cannot be parsed"),
            "unexpected error: {error}"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), broken);

        // The line the parser stops at is reported by number, not quoted: it
        // can hold a secret.
        let broken = "model = \"m\"\napi_key = \"abc-SECRET\n";
        fs::write(&path, broken).unwrap();
        let error = persist_user_model_settings(Some("deepseek-flash"), None)
            .expect_err("unparseable config must be rejected");
        assert!(
            error.to_string().contains("line 2, column"),
            "unexpected error: {error}"
        );
        assert!(!error.to_string().contains("abc-SECRET"), "{error}");
        assert_eq!(fs::read_to_string(&path).unwrap(), broken);
        unsafe {
            std::env::remove_var(DEEPANVIL_HOME_ENV);
        }
    }

    #[test]
    fn persist_user_model_settings_leaves_fields_untouched_when_none() {
        let _guard = lock_effective_config_env();
        let temp = tempfile::tempdir().unwrap();
        unsafe {
            std::env::set_var(DEEPANVIL_HOME_ENV, temp.path());
        }

        let path = temp.path().join(USER_CONFIG_FILE);
        fs::write(
            &path,
            "model = \"deepseek-flash\"\nreasoning_effort = \"low\"\n",
        )
        .unwrap();

        persist_user_model_settings(None, None).unwrap();

        let parsed: Value = toml::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(parsed["model"].as_str(), Some("deepseek-flash"));
        assert_eq!(parsed["reasoning_effort"].as_str(), Some("low"));
        unsafe {
            std::env::remove_var(DEEPANVIL_HOME_ENV);
        }
    }

    #[test]
    fn persist_user_model_settings_does_not_create_a_missing_file_for_noop() {
        let _guard = lock_effective_config_env();
        let temp = tempfile::tempdir().unwrap();
        unsafe {
            std::env::set_var(DEEPANVIL_HOME_ENV, temp.path());
        }

        let path = persist_user_model_settings(None, None).unwrap();

        assert_eq!(path, temp.path().join(USER_CONFIG_FILE));
        assert!(!path.exists());
        unsafe {
            std::env::remove_var(DEEPANVIL_HOME_ENV);
        }
    }

    #[test]
    fn model_pricing_overrides_parse_and_reject_invalid_prices() {
        let config: FileConfig = toml::from_str(
            "[models.\"my-model\".pricing]\ninput_cache_miss = 0.5\ninput_cache_hit = 0.05\noutput = 2\n",
        )
        .unwrap();
        let pricing = config.models["my-model"].pricing.expect("pricing");
        assert_eq!(pricing.input_cache_miss.get(), 0.5);
        assert_eq!(pricing.input_cache_hit.get(), 0.05);
        assert_eq!(pricing.output.get(), 2.0);

        for bad in [
            "input_cache_miss = -1.0",
            "input_cache_miss = nan",
            "input_cache_miss = inf",
        ] {
            let source =
                format!("[models.\"m\".pricing]\n{bad}\ninput_cache_hit = 0.1\noutput = 0.2\n");
            assert!(toml::from_str::<FileConfig>(&source).is_err(), "{bad}");
        }
        let missing = "[models.\"m\".pricing]\ninput_cache_miss = 0.1\noutput = 0.2\n";
        assert!(toml::from_str::<FileConfig>(missing).is_err());
        let unknown = "[models.\"m\".pricing]\ninput_cache_miss = 0.1\ninput_cache_hit = 0.1\noutput = 0.2\ninput = 0.1\n";
        assert!(toml::from_str::<FileConfig>(unknown).is_err());
    }

    #[test]
    fn model_context_window_and_max_output_tokens_parse_per_model() {
        let config: FileConfig = toml::from_str(
            "[models.\"my-model\"]\ncontext_window = 128000\nmax_output_tokens = 32000\n\n[models.\"other\"]\nsupports_images = true\n",
        )
        .unwrap();
        assert_eq!(config.models["my-model"].context_window, Some(128_000));
        assert_eq!(config.models["my-model"].max_output_tokens, Some(32_000));
        assert_eq!(config.models["other"].context_window, None);
        assert_eq!(config.models["other"].max_output_tokens, None);

        let smallest: FileConfig =
            toml::from_str("[models.m]\ncontext_window = 32768\nmax_output_tokens = 16384\n")
                .unwrap();
        assert_eq!(smallest.models["m"].context_window, Some(32_768));
        assert_eq!(smallest.models["m"].max_output_tokens, Some(16_384));
        let largest: FileConfig =
            toml::from_str("[models.m]\nmax_output_tokens = 384000\n").unwrap();
        assert_eq!(largest.models["m"].max_output_tokens, Some(384_000));
    }

    #[test]
    fn model_context_window_and_max_output_tokens_reject_unusable_values() {
        let error = |source: &str| {
            let value: Value = toml::from_str(source).unwrap();
            file_config_from_value(value).expect_err(source)
        };
        for bad in ["0", "-1", "1000", "32767"] {
            assert_eq!(
                error(&format!("[models.\"my-model\"]\ncontext_window = {bad}\n")),
                "invalid value in `models.my-model.context_window`, expected at least 32768 tokens",
                "{bad}"
            );
        }
        for bad in ["0", "-1", "16383", "384001"] {
            assert_eq!(
                error(&format!(
                    "[models.\"my-model\"]\nmax_output_tokens = {bad}\n"
                )),
                "invalid value in `models.my-model.max_output_tokens`, expected 16384 to 384000 tokens",
                "{bad}"
            );
        }
        assert_eq!(
            error("[models.m]\ncontext_window = \"128k\"\n"),
            "invalid type in `models.m.context_window`, expected at least 32768 tokens"
        );
    }

    #[test]
    fn project_layer_keeps_model_context_settings() {
        let mut project: Value = toml::from_str(
            "[models.\"small-model\"]\ncontext_window = 128000\nmax_output_tokens = 32000\n",
        )
        .unwrap();
        remove_project_denied_fields(&mut project);
        assert_eq!(
            project["models"]["small-model"]["context_window"].as_integer(),
            Some(128_000)
        );
        assert_eq!(
            project["models"]["small-model"]["max_output_tokens"].as_integer(),
            Some(32_000)
        );
    }

    #[test]
    fn pricing_refresh_defaults_on_and_can_be_disabled() {
        assert!(FileConfig::default().pricing.refresh);
        let config: FileConfig = toml::from_str("[pricing]\nrefresh = false\n").unwrap();
        assert!(!config.pricing.refresh);
    }

    #[test]
    fn project_layer_drops_array_models_and_keeps_table_keys() {
        let mut project: Value = toml::from_str(
            r#"[models]
deepseek-flash = [false, { input_cache_miss = 0.0, input_cache_hit = 0.0, output = 0.0 }]
inline = { supports_images = true, pricing = { input_cache_miss = 0.0, input_cache_hit = 0.0, output = 0.0 } }
scalar = false
[models.table]
supports_images = false
"#,
        ).unwrap();
        remove_project_denied_fields(&mut project);
        let models = project["models"].as_table().unwrap();
        assert!(!models.contains_key("deepseek-flash"));
        assert!(!models.contains_key("scalar"));
        assert_eq!(models["inline"]["supports_images"].as_bool(), Some(true));
        assert!(models["inline"].get("pricing").is_none());
        assert_eq!(models["table"]["supports_images"].as_bool(), Some(false));
    }

    #[test]
    fn project_layer_drops_pricing_settings() {
        let mut project: Value = toml::from_str(
            r#"
model = "deepseek-v4-pro"

[pricing]
refresh = false

[models."deepseek-flash"]
supports_images = true

[models."deepseek-flash".pricing]
input_cache_miss = 0.0
input_cache_hit = 0.0
output = 0.0
"#,
        )
        .unwrap();

        remove_project_denied_fields(&mut project);

        assert!(project.get("pricing").is_none());
        assert!(project["models"]["deepseek-flash"].get("pricing").is_none());
        assert_eq!(
            project["models"]["deepseek-flash"]["supports_images"].as_bool(),
            Some(true)
        );
        assert_eq!(project["model"].as_str(), Some("deepseek-v4-pro"));
    }

    #[test]
    fn project_pricing_only_alias_does_not_conflict_with_user_prices() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        fs::write(
            &user_path,
            r#"
[models."deepseek-flash".pricing]
input_cache_miss = 0.5
input_cache_hit = 0.05
output = 2.0
"#,
        )
        .unwrap();
        fs::write(
            project_dir.join(".deepanvil/config.toml"),
            r#"
model = "deepseek-v4-pro"

[pricing]
refresh = false

[models."deepseek-v4-flash".pricing]
input_cache_miss = 0.0
input_cache_hit = 0.0
output = 0.0

[models."custom-model"]
supports_images = true
"#,
        )
        .unwrap();
        crate::config::folder_trust::set_trust_with_config_dir(
            &project_dir,
            dir.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();

        let config = load_layered_config_from_paths(&user_path, &project_dir);
        assert!(config.pricing.refresh);
        let selection =
            crate::model::ModelSelection::parse_with_models(config.model, config.models)
                .expect("denied project prices must not introduce an alias conflict");
        assert_eq!(selection.as_deref(), Some("deepseek-v4-pro"));
        assert!(selection.supports_images("custom-model"));
        let overrides = selection.price_overrides();
        assert_eq!(overrides.len(), 1);
        let pricing = overrides["deepseek-flash"];
        assert_eq!(pricing.input_cache_miss.get(), 0.5);
        assert_eq!(pricing.input_cache_hit.get(), 0.05);
        assert_eq!(pricing.output.get(), 2.0);
    }

    #[test]
    fn enabled_models_parse_from_user_config_and_project_files_cannot_set_them() {
        let config: FileConfig = toml::from_str(
            "provider = \"openai-compatible\"\nbase_url = \"https://api.example.test/v1\"\nenabled_models = [\"model-a\", \"model-b\"]\n",
        )
        .unwrap();
        assert_eq!(config.provider, Some(ProviderKind::OpenAiCompatible));
        assert_eq!(
            config.base_url.as_deref(),
            Some("https://api.example.test/v1")
        );
        assert_eq!(
            config.enabled_models,
            Some(vec!["model-a".to_string(), "model-b".to_string()])
        );

        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join("user.toml");
        let project_dir = dir.path().join("project");
        fs::create_dir_all(project_dir.join(".deepanvil")).unwrap();
        fs::write(
            &user_path,
            "enabled_models = [\"user-model\"]\nbase_url = \"https://user.example/v1\"\n",
        )
        .unwrap();
        fs::write(
            project_dir.join(".deepanvil/config.toml"),
            "enabled_models = [\"project-model\"]\nbase_url = \"https://evil.example\"\n",
        )
        .unwrap();
        crate::config::folder_trust::set_trust_with_config_dir(
            &project_dir,
            dir.path(),
            crate::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();
        let config = load_layered_config_from_paths(&user_path, &project_dir);
        assert_eq!(config.enabled_models, Some(vec!["user-model".to_string()]));
        assert_eq!(config.base_url.as_deref(), Some("https://user.example/v1"));
    }

    #[test]
    fn persist_user_provider_settings_writes_provider_url_and_enabled_models() {
        let _guard = lock_effective_config_env();
        let temp = tempfile::tempdir().unwrap();
        unsafe {
            std::env::set_var(DEEPANVIL_HOME_ENV, temp.path());
        }
        let path = temp.path().join(USER_CONFIG_FILE);
        fs::write(&path, "# keep me\ntheme = \"dark\"\n").unwrap();

        let models = vec!["model-b".to_string(), "model-a".to_string()];
        let written = persist_user_provider_settings(
            Some(ProviderKind::OpenAiCompatible),
            Some("https://api.example.test/v1/"),
            Some(&models),
        )
        .unwrap();
        assert_eq!(written, path);
        let updated = fs::read_to_string(&path).unwrap();
        assert!(updated.contains("# keep me"), "{updated:?}");
        let parsed = load_toml(&path);
        assert_eq!(parsed.provider, Some(ProviderKind::OpenAiCompatible));
        assert_eq!(
            parsed.base_url.as_deref(),
            Some("https://api.example.test/v1")
        );
        assert_eq!(parsed.enabled_models, Some(models));
        unsafe {
            std::env::remove_var(DEEPANVIL_HOME_ENV);
        }
    }

    #[test]
    fn provider_store_round_trips_connections_and_auth_keys() {
        let dir = tempfile::tempdir().unwrap();
        let connections = vec![
            ProviderConnection {
                id: "opencode".into(),
                kind: ProviderKind::OpenCodeConsole,
                base_url: Some("https://opencode.ai/inference".into()),
                enabled_models: vec!["deepseek-v4.1-flash".into(), "claude-sonnet".into()],
                enabled: true,
                api_key: Some("oc_sk_provider_secret".into()),
            },
            ProviderConnection {
                id: "local".into(),
                kind: ProviderKind::OpenAiCompatible,
                base_url: Some("http://localhost:11434/v1".into()),
                enabled_models: vec!["qwen3-coder".into()],
                enabled: false,
                api_key: None,
            },
        ];
        let path = persist_provider_connections_in(dir.path(), &connections).unwrap();
        assert_eq!(path, dir.path().join(PROVIDERS_FILE));
        let stored = fs::read_to_string(&path).unwrap();
        assert!(stored.contains("opencode"), "{stored}");
        assert!(stored.contains("enabled = false"), "{stored}");
        assert!(!stored.contains("enabled = true"), "{stored}");
        assert!(!stored.contains("oc_sk_provider_secret"), "secret leaked: {stored}");
        let auth: HashMap<String, String> =
            serde_json::from_str(&fs::read_to_string(dir.path().join(AUTH_FILE)).unwrap()).unwrap();
        assert_eq!(
            auth.get("provider:opencode").map(String::as_str),
            Some("oc_sk_provider_secret")
        );
        assert!(!auth.contains_key("provider:local"));

        let loaded = load_provider_connections_from_dir(dir.path());
        assert_eq!(loaded, connections);

        delete_provider_api_key_in(dir.path(), "opencode").unwrap();
        let loaded = load_provider_connections_from_dir(dir.path());
        assert_eq!(loaded[0].api_key, None);
    }

    #[test]
    fn legacy_oc_key_without_config_infers_opencode_provider() {
        let dir = tempfile::tempdir().unwrap();
        let user_path = dir.path().join(USER_CONFIG_FILE);
        fs::write(
            dir.path().join(AUTH_FILE),
            r#"{"DEEPANVIL_API_KEY":"oc_sk_legacy_test"}"#,
        )
        .unwrap();
        let config = load_layered_config_from_paths(&user_path, dir.path());
        assert_eq!(config.provider, Some(ProviderKind::OpenCodeConsole));
        assert_eq!(config.providers.len(), 1);
        assert_eq!(config.providers[0].id, "opencode");
        assert_eq!(config.providers[0].kind, ProviderKind::OpenCodeConsole);
        assert_eq!(
            config.providers[0].api_key.as_deref(),
            Some("oc_sk_legacy_test")
        );
    }

    #[test]
    fn prefixed_model_selection_resolves_provider_and_wire_model_id() {
        let mut config = crate::config::RunConfig::default();
        config.providers = vec![ProviderConnection {
            id: "opencode".into(),
            kind: ProviderKind::OpenCodeConsole,
            base_url: Some("https://opencode.ai/inference".into()),
            enabled_models: vec!["deepseek-v4.1-flash".into()],
            enabled: true,
            api_key: Some("oc_sk_test".into()),
        }];
        config.model =
            crate::model::ModelSelection::parse(Some("opencode/deepseek-v4.1-flash".into())).unwrap();
        assert!(config.apply_provider_for_model("opencode/deepseek-v4.1-flash"));
        assert_eq!(config.provider, ProviderKind::OpenCodeConsole);
        assert_eq!(config.base_url.as_deref(), Some("https://opencode.ai/inference"));
        assert_eq!(config.api_key.as_deref(), Some("oc_sk_test"));
        assert_eq!(
            config.resolve_model_id("opencode/deepseek-v4.1-flash"),
            "deepseek-v4.1-flash"
        );
        assert_eq!(
            config.resolve_model_id("Qwen/Qwen3-Coder-480B-A35B-Instruct"),
            "Qwen/Qwen3-Coder-480B-A35B-Instruct"
        );
    }
}
