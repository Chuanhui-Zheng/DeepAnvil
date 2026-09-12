use std::collections::HashMap;
use std::path::PathBuf;

use clap::ValueEnum;
use serde::{Deserialize, Deserializer, Serialize};

use crate::approval_rules::PermissionRules;
use crate::approval_types::ApprovalMode;
use crate::external_config::ExternalToolConfig;
use crate::hook_types::HookConfig;
use crate::mcp_types::McpServerConfig;
use crate::model::ModelSelection;
use crate::subagent_config::SubagentConfig;
use crate::tool_types::ToolOutputTruncation;

pub mod error_text;
pub mod file;
pub mod folder_trust;
pub mod mcp_credentials;
pub mod mcp_tool_definitions;
pub mod toml_text;
pub mod user_edit;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ComputerUseConfig {
    #[serde(default = "default_true")]
    pub foreground_fallback: bool,
    /// Set only by the interactive TUI launch; never read from or written to a file.
    #[serde(skip)]
    pub interactive: bool,
}

impl Default for ComputerUseConfig {
    fn default() -> Self {
        Self {
            foreground_fallback: true,
            interactive: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct AlarmsConfig {
    /// Set by the terminal UI launch for the main conversation.
    #[serde(skip)]
    pub interactive: bool,
    /// Set only for a recurring task run.
    #[serde(skip)]
    pub scheduled_run: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VimInsertEscapeSequence {
    value: String,
    first: char,
    second: char,
}

impl VimInsertEscapeSequence {
    pub fn parse(value: &str) -> Result<Self, String> {
        const ERROR: &str =
            "vim_insert_escape must contain exactly two non-whitespace, non-control characters";

        let mut characters = value.chars();
        let Some(first) = characters.next() else {
            return Err(ERROR.to_string());
        };
        let Some(second) = characters.next() else {
            return Err(ERROR.to_string());
        };
        if characters.next().is_some()
            || [first, second]
                .into_iter()
                .any(|character| character.is_whitespace() || character.is_control())
        {
            return Err(ERROR.to_string());
        }
        Ok(Self {
            value: value.to_string(),
            first,
            second,
        })
    }

    pub fn first(&self) -> char {
        self.first
    }

    pub fn second(&self) -> char {
        self.second
    }

    pub fn as_str(&self) -> &str {
        &self.value
    }
}

impl<'de> Deserialize<'de> for VimInsertEscapeSequence {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ThemeName {
    #[default]
    Auto,
    Dark,
    Light,
    Solarized,
    Catppuccin,
}

impl ThemeName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Dark => "dark",
            Self::Light => "light",
            Self::Solarized => "solarized",
            Self::Catppuccin => "catppuccin",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OutputFormat {
    Jsonl,
    Text,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderKind {
    #[default]
    Mock,
    #[value(name = "deepseek-fixture")]
    DeepSeekFixture,
    #[value(name = "deepseek")]
    DeepSeek,
}

impl ProviderKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Mock => "mock",
            Self::DeepSeekFixture => "deepseek-fixture",
            Self::DeepSeek => "deepseek",
        }
    }
}

#[derive(Clone, Debug)]
pub enum HistoryMode {
    Record,
    Disabled,
    Resume(String),
    /// Continue a saved conversation but restore only the message log up to a
    /// durable message boundary (`resume_at` is a persisted conversation item
    /// id). Messages after the boundary are not replayed to the model.
    ResumeAt {
        selector: String,
        resume_at: String,
    },
    Fork(String),
}

pub const DEFAULT_MAX_READ_PARALLEL_TOOLS: usize = 8;
pub const DEFAULT_MAX_WORKFLOW_CONCURRENT_AGENTS: usize = 16;
pub const DEFAULT_MAX_WORKFLOW_AGENTS_PER_RUN: u32 = 1000;
pub const DEFAULT_MAX_WORKFLOW_AGENT_RETRIES: u32 = 1;
pub const MAX_WORKFLOW_AGENT_RETRIES: u32 = 5;
pub const DEFAULT_PERMISSION_PROFILE_GLOB_SCAN_MAX_DEPTH: usize = 32;
pub const MAX_PERMISSION_PROFILE_GLOB_SCAN_MAX_DEPTH: usize = 256;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelRuntimeConfig {
    #[serde(default)]
    pub context_window: Option<usize>,
    #[serde(default)]
    pub auto_compact_token_limit: Option<usize>,
    #[serde(default)]
    pub soft_compact_token_limit: Option<usize>,
    /// Reply tokens each request reserves, replacing the reasoning-effort
    /// default.
    #[serde(default)]
    pub max_output_tokens: Option<usize>,
}

impl ModelRuntimeConfig {
    /// The smallest reply a request may reserve; below this a request has to
    /// shed context first.
    pub const MIN_OUTPUT_TOKENS: usize = 16_384;
    /// DeepSeek V4's documented output ceiling.
    pub const MAX_OUTPUT_TOKENS: usize = 384_000;

    pub fn normalized(self) -> Self {
        Self {
            context_window: self.context_window.map(|value| value.max(1)),
            auto_compact_token_limit: self.auto_compact_token_limit.map(|value| value.max(1)),
            soft_compact_token_limit: self.soft_compact_token_limit.map(|value| value.max(1)),
            max_output_tokens: self
                .max_output_tokens
                .map(|value| value.clamp(Self::MIN_OUTPUT_TOKENS, Self::MAX_OUTPUT_TOKENS)),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    Low,
    High,
    #[default]
    Max,
}

impl ReasoningEffort {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::High => "high",
            Self::Max => "max",
        }
    }
}

/// Explicit execution budget from `[budget]` configuration or CLI options.
/// Every dimension is independently optional; all default to `None` (unlimited).
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct BudgetConfig {
    pub max_turns: Option<u32>,
    pub max_tool_calls: Option<u32>,
    pub max_cost_usd_micros: Option<u64>,
    pub max_wall_time_ms: Option<u64>,
}

impl BudgetConfig {
    pub fn to_spec(self) -> crate::budget::BudgetSpec {
        crate::budget::BudgetSpec {
            max_turns: self.max_turns,
            max_tool_calls: self.max_tool_calls,
            max_cost_usd_micros: self.max_cost_usd_micros,
            max_wall_time_ms: self.max_wall_time_ms,
        }
    }

    pub fn from_spec(spec: crate::budget::BudgetSpec) -> Self {
        Self {
            max_turns: spec.max_turns,
            max_tool_calls: spec.max_tool_calls,
            max_cost_usd_micros: spec.max_cost_usd_micros,
            max_wall_time_ms: spec.max_wall_time_ms,
        }
    }

    /// Validates every present dimension is a positive value. Called after
    /// CLI/file decoding so an explicit `0` (or a negative/NaN cost) is
    /// rejected with a clear error instead of being silently dropped or
    /// panicking in the runtime worker.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(max_turns) = self.max_turns
            && max_turns == 0
        {
            return Err("max_turns must be a positive integer".to_string());
        }
        if let Some(max_tool_calls) = self.max_tool_calls
            && max_tool_calls == 0
        {
            return Err("max_tool_calls must be a positive integer".to_string());
        }
        if let Some(max_cost_usd_micros) = self.max_cost_usd_micros
            && max_cost_usd_micros == 0
        {
            return Err("max_cost_usd must be a positive amount".to_string());
        }
        if let Some(max_wall_time_ms) = self.max_wall_time_ms
            && max_wall_time_ms == 0
        {
            return Err("max_wall_time_secs must be a positive amount".to_string());
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct ToolConfig {
    #[serde(default = "default_max_read_parallel")]
    pub max_read_parallel: usize,
    #[serde(default)]
    pub output_truncation: ToolOutputTruncation,
    /// Administrator cap on how long a shell command may run, in seconds.
    ///
    /// `0` means no administrator cap. It is not a general command lifetime:
    /// a model that needs a deadline passes `timeout_ms` to `bash`, and a
    /// namespace that needs an operational cap sets this value explicitly.
    #[serde(default = "default_shell_timeout_secs")]
    pub shell_timeout_secs: u64,
    /// Whether `web_search` and `web_fetch` may use DeepSeek's Search and
    /// Fetch APIs, billed per request, and `read_document` its OCR API,
    /// billed per page, when the session runs against the official DeepSeek
    /// endpoint. Off restores Brave/Exa search and local-only fetching, and
    /// `read_document` explains that it needs the setting.
    #[serde(default = "default_deepseek_web")]
    pub deepseek_web: bool,
    /// Whether the multi-file `apply_patch` tool is available.
    #[serde(default)]
    pub apply_patch: bool,
    /// The experimental `run_script` tool.
    #[serde(default)]
    pub script: ScriptToolConfig,
    /// Runtime-captured host evidence. It is never loaded from or persisted to
    /// user configuration.
    #[serde(skip)]
    pub shell_enforcement_decision: Option<crate::capability::SandboxEnforcementDecision>,
    /// Advertisement only: nobody can answer `ask_user_question` in this
    /// session. Set for an exec run without an interactive input transport,
    /// for a non-daemon ACP client that did not declare the user-input
    /// extension, and on a single turn when no attached client can answer as
    /// it starts.
    #[serde(skip)]
    pub headless_exec: bool,
    /// Canonical workspace path selected by the runtime.
    #[serde(skip)]
    pub workspace_read_root: Option<PathBuf>,
}

// Cold recovery compares the debug representation of the durable settings.
// Keep the captured workspace path out of that representation.
impl std::fmt::Debug for ToolConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ToolConfig")
            .field("max_read_parallel", &self.max_read_parallel)
            .field("output_truncation", &self.output_truncation)
            .field("shell_timeout_secs", &self.shell_timeout_secs)
            .field("deepseek_web", &self.deepseek_web)
            .field("apply_patch", &self.apply_patch)
            .field("script", &self.script)
            .field(
                "shell_enforcement_decision",
                &self.shell_enforcement_decision,
            )
            .field("headless_exec", &self.headless_exec)
            .finish()
    }
}

/// `run_script`: JavaScript the model writes that calls read-only tools
/// directly and returns only what it computes. Off unless turned on.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct ScriptToolConfig {
    /// Whether `run_script` is offered to the model and may run.
    pub enabled: bool,
    /// How long one script may run, in seconds, before it is stopped.
    pub timeout_secs: u64,
    /// How many tool calls one script may make.
    pub max_tool_calls: u32,
    /// How much memory one script may hold, in MiB.
    pub memory_limit_mb: u64,
}

impl ScriptToolConfig {
    /// The least a script is given whatever the setting says: under this the
    /// engine cannot hold its own functions and one tool result.
    pub const MIN_MEMORY_LIMIT_MB: u64 = 8;

    /// The memory limit in bytes, never under the least the engine needs.
    pub fn memory_limit_bytes(&self) -> usize {
        let mib = self.memory_limit_mb.max(Self::MIN_MEMORY_LIMIT_MB);
        usize::try_from(mib.saturating_mul(1024 * 1024)).unwrap_or(usize::MAX)
    }
}

impl Default for ScriptToolConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            timeout_secs: 60,
            max_tool_calls: 100,
            memory_limit_mb: 64,
        }
    }
}

fn default_deepseek_web() -> bool {
    true
}

impl Default for ToolConfig {
    fn default() -> Self {
        Self {
            max_read_parallel: DEFAULT_MAX_READ_PARALLEL_TOOLS,
            output_truncation: ToolOutputTruncation::default(),
            shell_timeout_secs: default_shell_timeout_secs(),
            deepseek_web: default_deepseek_web(),
            apply_patch: false,
            script: ScriptToolConfig::default(),
            shell_enforcement_decision: None,
            headless_exec: false,
            workspace_read_root: None,
        }
    }
}

impl ToolConfig {
    const MAX_READ_PARALLEL_UPPER: usize = 32;
    const MAX_SHELL_TIMEOUT_SECS: u64 = 3600;

    pub fn normalized(mut self) -> Self {
        if self.max_read_parallel == 0 {
            self.max_read_parallel = 1;
        } else if self.max_read_parallel > Self::MAX_READ_PARALLEL_UPPER {
            self.max_read_parallel = Self::MAX_READ_PARALLEL_UPPER;
        }
        // 0 keeps its meaning: the administrator set no cap. Any positive
        // value is still clamped to the supported maximum.
        if self.shell_timeout_secs > Self::MAX_SHELL_TIMEOUT_SECS {
            self.shell_timeout_secs = Self::MAX_SHELL_TIMEOUT_SECS;
        }
        self.output_truncation = self.output_truncation.normalized();
        self
    }
}

fn default_max_read_parallel() -> usize {
    DEFAULT_MAX_READ_PARALLEL_TOOLS
}

/// Commands have no default execution deadline.
///
/// The previous 120-second default silently killed long builds, CI watches,
/// and interactive sessions. Wait time is now a per-call choice on `bash`
/// (`yield_time_ms`) and an execution limit is an explicit `timeout_ms`.
fn default_shell_timeout_secs() -> u64 {
    0
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct WorkflowTeamConfig {
    #[serde(default)]
    pub max_agent_retries: Option<u32>,
    #[serde(default)]
    pub max_agent_tokens: Option<u64>,
    #[serde(default)]
    pub allowed_tools: Option<Vec<String>>,
}

impl WorkflowTeamConfig {
    pub fn normalized(mut self) -> Self {
        if let Some(max_agent_retries) = self.max_agent_retries {
            self.max_agent_retries = Some(max_agent_retries.min(MAX_WORKFLOW_AGENT_RETRIES));
        }
        if let Some(max_agent_tokens) = self.max_agent_tokens {
            self.max_agent_tokens = Some(max_agent_tokens.max(1));
        }
        self.allowed_tools = self.allowed_tools.map(|tools| {
            tools
                .into_iter()
                .map(|tool| tool.trim().to_string())
                .filter(|tool| !tool.is_empty())
                .collect::<Vec<_>>()
        });
        if self
            .allowed_tools
            .as_ref()
            .is_some_and(|tools| tools.is_empty())
        {
            self.allowed_tools = Some(Vec::new());
        }
        self
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct WorkflowConfig {
    #[serde(default = "default_workflows_enabled")]
    pub enabled: bool,
    #[serde(default = "default_max_workflow_concurrent_agents")]
    pub max_concurrent_agents: usize,
    #[serde(default = "default_max_workflow_agents_per_run")]
    pub max_agents_per_run: u32,
    #[serde(default = "default_max_workflow_agent_retries")]
    pub max_agent_retries: u32,
    #[serde(default)]
    pub max_agent_tokens: Option<u64>,
    #[serde(default = "default_workflow_keyword_trigger_enabled")]
    pub keyword_trigger_enabled: bool,
    #[serde(default)]
    pub teams: HashMap<String, WorkflowTeamConfig>,
    #[serde(default)]
    pub capabilities: crate::capability::CapabilitySet,
    /// User workflow directory resolved when loading configuration.
    #[serde(skip)]
    pub user_directory: Option<PathBuf>,
}

impl std::fmt::Debug for WorkflowConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WorkflowConfig")
            .field("enabled", &self.enabled)
            .field("max_concurrent_agents", &self.max_concurrent_agents)
            .field("max_agents_per_run", &self.max_agents_per_run)
            .field("max_agent_retries", &self.max_agent_retries)
            .field("max_agent_tokens", &self.max_agent_tokens)
            .field("keyword_trigger_enabled", &self.keyword_trigger_enabled)
            .field("teams", &self.teams)
            .field("capabilities", &self.capabilities)
            .finish()
    }
}

impl Default for WorkflowConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_concurrent_agents: DEFAULT_MAX_WORKFLOW_CONCURRENT_AGENTS,
            max_agents_per_run: DEFAULT_MAX_WORKFLOW_AGENTS_PER_RUN,
            max_agent_retries: DEFAULT_MAX_WORKFLOW_AGENT_RETRIES,
            max_agent_tokens: None,
            keyword_trigger_enabled: true,
            teams: HashMap::new(),
            capabilities: crate::capability::CapabilitySet::read_only(),
            user_directory: None,
        }
    }
}

fn default_workflows_enabled() -> bool {
    true
}

fn default_max_workflow_concurrent_agents() -> usize {
    DEFAULT_MAX_WORKFLOW_CONCURRENT_AGENTS
}

fn default_max_workflow_agents_per_run() -> u32 {
    DEFAULT_MAX_WORKFLOW_AGENTS_PER_RUN
}

fn default_max_workflow_agent_retries() -> u32 {
    DEFAULT_MAX_WORKFLOW_AGENT_RETRIES
}

fn default_workflow_keyword_trigger_enabled() -> bool {
    true
}

#[derive(Clone, Debug)]
pub struct RunConfig {
    pub app_version: String,
    pub prompt: String,
    pub cwd: Option<PathBuf>,
    pub output_format: OutputFormat,
    pub approval_mode: ApprovalMode,
    /// Explicit launch selection, consumed after restoring session settings.
    /// It must not follow later session switches or delegated work.
    pub startup_approval_mode: Option<ApprovalMode>,
    pub execution_profile: crate::capability::ExecutionProfile,
    pub provider: ProviderKind,
    pub verifier: Option<String>,
    pub model: ModelSelection,
    pub model_runtime: ModelRuntimeConfig,
    pub reasoning_effort: ReasoningEffort,
    pub api_key: Option<String>,
    pub base_url: Option<String>,
    pub mcp_servers: Vec<McpServerConfig>,
    /// Where the logins of remote MCP servers are stored
    /// (`$DEEPANVIL_HOME/mcp-credentials.json`), set when the config is loaded.
    /// Without one, no MCP server finds a stored login.
    pub mcp_credentials_path: Option<PathBuf>,
    pub hooks: Vec<HookConfig>,
    pub external_tools: Vec<ExternalToolConfig>,
    pub history_mode: HistoryMode,
    pub show_session_picker: bool,
    pub active_permission_profile: Option<ActivePermissionProfile>,
    pub permission_profiles: HashMap<String, PermissionProfileConfig>,
    pub runtime_workspace_roots: Option<Vec<PathBuf>>,
    pub permission_rules: PermissionRules,
    pub additional_working_directories: Vec<AdditionalWorkingDirectory>,
    pub budget: BudgetConfig,
    pub subagents: SubagentConfig,
    pub tools: ToolConfig,
    pub computer_use: ComputerUseConfig,
    pub alarms: AlarmsConfig,
    pub workflows: WorkflowConfig,
    pub theme: ThemeName,
    pub vim_mode: bool,
    pub vim_insert_escape: Option<VimInsertEscapeSequence>,
    pub update_check: bool,
    pub pricing_refresh: bool,
    pub desktop_notifications: bool,
    pub terminal_notifications: bool,
    pub auto_memory: bool,
    pub agent_memory: bool,
}

/// A config that does only what it is told to: the mock provider, no
/// history, no MCP servers, hooks or notifications, and no MCP credentials
/// path, so no MCP connection made with it reads or writes a stored login.
impl Default for RunConfig {
    fn default() -> Self {
        let approval_mode = ApprovalMode::default();
        Self {
            app_version: String::new(),
            prompt: String::new(),
            cwd: None,
            output_format: OutputFormat::Text,
            approval_mode,
            startup_approval_mode: None,
            execution_profile: crate::capability::ExecutionProfile::for_approval_mode(
                approval_mode,
            ),
            provider: ProviderKind::default(),
            verifier: None,
            model: ModelSelection::from_unchecked(None),
            model_runtime: ModelRuntimeConfig::default(),
            reasoning_effort: ReasoningEffort::default(),
            api_key: None,
            base_url: None,
            mcp_servers: Vec::new(),
            mcp_credentials_path: None,
            hooks: Vec::new(),
            external_tools: Vec::new(),
            history_mode: HistoryMode::Disabled,
            show_session_picker: false,
            active_permission_profile: None,
            permission_profiles: HashMap::new(),
            runtime_workspace_roots: None,
            permission_rules: PermissionRules::default(),
            additional_working_directories: Vec::new(),
            budget: BudgetConfig::default(),
            subagents: SubagentConfig::default(),
            tools: ToolConfig::default(),
            computer_use: ComputerUseConfig::default(),
            alarms: Default::default(),
            workflows: WorkflowConfig::default(),
            theme: ThemeName::default(),
            vim_mode: false,
            vim_insert_escape: None,
            update_check: false,
            pricing_refresh: false,
            desktop_notifications: false,
            terminal_notifications: false,
            auto_memory: false,
            agent_memory: false,
        }
    }
}

/// Immutable execution policy captured when work is delegated to another
/// runtime owner. The snapshot keeps child execution stable even if the
/// parent process later changes its interactive settings.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DelegationSnapshot {
    pub approval_mode: ApprovalMode,
    pub execution_profile: crate::capability::ExecutionProfile,
    pub active_permission_profile: Option<ActivePermissionProfile>,
    #[serde(default)]
    pub permission_profiles: HashMap<String, PermissionProfileConfig>,
    pub runtime_workspace_roots: Option<Vec<PathBuf>>,
    pub permission_rules: PermissionRules,
    #[serde(default)]
    pub additional_working_directories: Vec<AdditionalWorkingDirectory>,
    pub model: Option<String>,
    /// How proactively this owner may start child agents. Snapshotted so a
    /// detached child sees the policy in force when it was admitted.
    #[serde(default)]
    pub delegation: crate::subagent_config::DelegationPolicy,
}

impl DelegationSnapshot {
    pub fn from_config(config: &RunConfig) -> Self {
        Self {
            approval_mode: config.approval_mode,
            execution_profile: config.execution_profile,
            active_permission_profile: config.active_permission_profile.clone(),
            permission_profiles: config.permission_profiles.clone(),
            runtime_workspace_roots: config.runtime_workspace_roots.clone(),
            permission_rules: config.permission_rules.clone(),
            additional_working_directories: config.additional_working_directories.clone(),
            model: config.model.as_option(),
            delegation: config.subagents.delegation,
        }
    }

    pub fn apply_to(&self, config: &mut RunConfig, child_model_override: Option<String>) {
        config.approval_mode = self.approval_mode;
        config.startup_approval_mode = None;
        config.execution_profile = self.execution_profile;
        config.active_permission_profile = self.active_permission_profile.clone();
        config.permission_profiles = self.permission_profiles.clone();
        config.runtime_workspace_roots = self.runtime_workspace_roots.clone();
        config.permission_rules = self.permission_rules.clone();
        config.additional_working_directories = self.additional_working_directories.clone();
        config.subagents.delegation = self.delegation;

        let model = child_model_override.or_else(|| self.model.clone());
        if let Ok(model) = config.model.with_value(model) {
            config.model = model;
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AdditionalWorkingDirectory {
    pub path: PathBuf,
    pub source: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActivePermissionProfile {
    pub id: String,
    pub extends: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct PermissionProfileConfig {
    #[serde(default)]
    pub extends: Option<String>,
    #[serde(default)]
    pub filesystem: PermissionProfileFilesystemConfig,
    #[serde(default)]
    pub network: PermissionProfileNetworkConfig,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct PermissionProfileFilesystemConfig {
    #[serde(default, alias = "globScanMaxDepth")]
    glob_scan_max_depth: Option<usize>,
    entries: HashMap<PathBuf, PermissionProfileFileAccess>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
enum PermissionProfileFilesystemEntry {
    Access(PermissionProfileFileAccess),
    Scoped(HashMap<PathBuf, PermissionProfileFileAccess>),
}

impl<'de> Deserialize<'de> for PermissionProfileFilesystemConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct RawPermissionProfileFilesystemConfig {
            #[serde(default, alias = "globScanMaxDepth")]
            glob_scan_max_depth: Option<usize>,
            #[serde(flatten)]
            entries: HashMap<PathBuf, PermissionProfileFilesystemEntry>,
        }

        let raw = RawPermissionProfileFilesystemConfig::deserialize(deserializer)?;
        let mut entries = HashMap::new();
        for (path, entry) in raw.entries {
            let path = normalize_permission_profile_filesystem_path(path);
            match entry {
                PermissionProfileFilesystemEntry::Access(access) => {
                    entries.insert(path, access);
