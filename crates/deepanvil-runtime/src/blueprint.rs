//! The DeepAnvil Blueprint: a local, read-only statement of the DeepSeek contract
//! for one workspace.
//!
//! `deepanvil blueprint` is deliberately not another config dump. It projects the
//! kernel decisions that shape a request and an execution before a single
//! token is spent: the routed DeepSeek model, the context watermarks that
//! drive compaction, the cache contract, the effective tool catalog, and the
//! OS sandbox enforcement state. The report is stable machine-readable JSON or
//! a compact human-readable text block, and it never contacts the network or
//! mutates trust/config/session state.

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::capability::{EnforcementState, SandboxEnforcementDecision};
use deepanvil_core::config::ProviderKind;
use deepanvil_core::config::file::{self, ConfigOverrides};
use deepanvil_core::config::folder_trust;
use deepanvil_core::model::ModelSelection;
use deepanvil_provider::context::ContextConfig;
use deepanvil_provider::profile;
use serde::Serialize;

pub const BLUEPRINT_SCHEMA_VERSION: u32 = 1;
pub const BLUEPRINT_PRODUCT: &str = "DeepAnvil Agent";

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Blueprint {
    pub schema_version: u32,
    pub product: &'static str,
    pub version: String,
    pub cwd: String,
    pub workspace: WorkspaceBlueprint,
    pub model: ModelBlueprint,
    pub context: ContextBlueprint,
    pub tools: ToolsBlueprint,
    pub sandbox: SandboxBlueprint,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceBlueprint {
    pub trusted: bool,
    pub approval_mode: ApprovalMode,
    pub execution_profile: &'static str,
    pub project_config_loaded: bool,
    pub shell_tools_require_os_sandbox: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelBlueprint {
    pub provider: &'static str,
    pub endpoint: String,
    pub requested: String,
    pub routed: String,
    pub reasoning_effort: &'static str,
    pub context_window_tokens: usize,
    pub reply_reserve_tokens: usize,
    pub transport: &'static str,
    pub reasoning_replay: &'static str,
    pub prompt_cache: &'static str,
    pub summary_cache: &'static str,
    pub image_routing: &'static str,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextBlueprint {
    pub soft_compaction_limit_tokens: usize,
    pub hard_compaction_limit_tokens: usize,
    pub target_after_compaction_tokens: usize,
    pub compaction_threshold: f64,
    pub protected_segments: [&'static str; 3],
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolBlueprint {
    pub name: String,
    pub action: &'static str,
    pub read_only: bool,
    pub concurrent_safe: bool,
    pub model_visible: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolsBlueprint {
    pub catalog_size: usize,
    pub read_only: usize,
    pub side_effecting: usize,
    pub tools: Vec<ToolBlueprint>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxBlueprint {
    pub enabled: bool,
    pub enforcement: EnforcementState,
    pub backend: String,
    pub probes: Vec<deepanvil_core::capability::SandboxProbeEvidence>,
    pub no_silent_host_fallback: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlueprintOutputFormat {
    Text,
    Json,
}

#[derive(Clone, Debug)]
pub struct BlueprintRequest {
    pub cwd: Option<PathBuf>,
    pub format: BlueprintOutputFormat,
    pub app_version: String,
}

/// Render one blueprint to stdout. Like `deepanvil doctor`, the report is emitted
/// as a single stream so scripts can parse it without filtering progress noise.
pub fn run(request: BlueprintRequest) -> i32 {
    let blueprint = match collect(request.cwd.as_deref(), request.app_version) {
        Ok(blueprint) => blueprint,
        Err(error) => {
            eprintln!("deepanvil: blueprint: {error}");
            return 1;
        }
    };
    let output = match request.format {
        BlueprintOutputFormat::Json => match serde_json::to_string_pretty(&blueprint) {
            Ok(json) => format!("{json}\n"),
            Err(error) => {
                eprintln!("deepanvil: blueprint: {error}");
                return 1;
            }
        },
        BlueprintOutputFormat::Text => blueprint.to_text(),
    };
    let mut stdout = std::io::stdout().lock();
    if stdout.write_all(output.as_bytes()).is_err() || stdout.flush().is_err() {
        return 1;
    }
    0
}

pub fn collect(cwd: Option<&Path>, app_version: impl Into<String>) -> Result<Blueprint, String> {
    let requested = cwd
        .map(Path::to_path_buf)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
    let canonical = requested
        .canonicalize()
        .unwrap_or_else(|_| requested.clone());
    let config = file::load_effective_config(&canonical, ConfigOverrides::default())
        .map_err(|error| format!("cannot resolve effective configuration: {error}"))?;

    let selection = ModelSelection::from_unchecked(config.model.clone());
    let provider = config.provider.unwrap_or(ProviderKind::DeepSeek);
    let raw_model = config
        .model
        .as_deref()
        .map(|model| config.resolve_model_id(model));
    let routed = profile::effective_model(provider, raw_model.as_deref())
        .unwrap_or_else(|_| "<unset>".to_string());
    let endpoint = profile::chat_completions_url(provider, config.base_url.as_deref())
        .unwrap_or_else(|_| "<unset>".to_string());
    let approval_mode = config.mode.unwrap_or_default();
    let trusted = folder_trust::is_trusted(&canonical);
    let project_config_loaded = trusted && file::project_config_path(&canonical).exists();
    let decision = sandbox_decision();

    let context_config = ContextConfig::for_provider_selection(
        provider,
        &selection,
        &config.model_runtime,
        config.reasoning_effort,
    );
    let (transport, reasoning_replay, prompt_cache, summary_cache, image_routing) = match provider {
        ProviderKind::OpenCodeConsole | ProviderKind::OpenCodeConsoleGo => (
            "OpenCode Console Chat Completions over SSE",
            "reasoning_content is streamed when returned; DeepSeek replay fields are not sent",
            "append-only prefix with x-opencode-session cache affinity",
            "hierarchical compaction summaries",
            "configured model sees images directly when it supports them",
        ),
        ProviderKind::OpenAiCompatible => (
            "OpenAI-compatible Chat Completions over SSE",
            "reasoning_content is streamed when returned by the endpoint",
            "provider-managed prefix cache",
            "hierarchical compaction summaries",
            "configured model sees images directly when it supports them",
        ),
        _ => (
            "DeepSeek Chat Completions over SSE",
            "reasoning_content is replayed on every tool turn",
            "append-only system + tools + history prefix",
            "content-addressed compaction summaries",
            "deepseek-flash direct; pro routes through flash",
        ),
    };
    let registry =
        deepanvil_tools::registry::tool_registry_for_session(None, &[], true, Default::default());
    let mut tools: Vec<ToolBlueprint> = registry
        .iter()
        .map(|tool| {
            let spec = tool.spec();
            ToolBlueprint {
                name: spec.name.as_str().to_string(),
                action: spec.capabilities.action_kind().as_str(),
                read_only: spec.capabilities.is_read_only(),
                concurrent_safe: spec.concurrent_safe,
                model_visible: spec.exposure.is_model_visible(),
            }
        })
        .collect();
    tools.sort_by(|left, right| left.name.cmp(&right.name));
    let read_only = tools.iter().filter(|tool| tool.read_only).count();

    Ok(Blueprint {
        schema_version: BLUEPRINT_SCHEMA_VERSION,
        product: BLUEPRINT_PRODUCT,
        version: app_version.into(),
        cwd: canonical.to_string_lossy().into_owned(),
        workspace: WorkspaceBlueprint {
            trusted,
            approval_mode,
            execution_profile: execution_profile_label(approval_mode),
            project_config_loaded,
            shell_tools_require_os_sandbox: true,
        },
        model: ModelBlueprint {
            provider: provider.as_str(),
            endpoint,
            requested: config.model.clone().unwrap_or_else(|| "auto".to_string()),
            routed,
            reasoning_effort: config.reasoning_effort.as_str(),
            context_window_tokens: context_config.max_tokens,
            reply_reserve_tokens: context_config.reserved_for_response,
            transport,
            reasoning_replay,
            prompt_cache,
            summary_cache,
            image_routing,
        },
        context: ContextBlueprint {
            soft_compaction_limit_tokens: context_config.soft_limit(),
            hard_compaction_limit_tokens: context_config.effective_limit(),
            target_after_compaction_tokens: context_config.target_compaction_limit(),
            compaction_threshold: context_config.compaction_threshold,
            protected_segments: ["system prompt", "tool catalog", "recent turns"],
        },
        tools: ToolsBlueprint {
            catalog_size: tools.len(),
            read_only,
            side_effecting: tools.len().saturating_sub(read_only),
            tools,
        },
        sandbox: SandboxBlueprint {
            enabled: approval_mode != ApprovalMode::FullAuto,
            enforcement: decision.state,
            backend: decision.backend,
            probes: decision.probes,
            no_silent_host_fallback: true,
        },
    })
}

impl Blueprint {
    pub fn to_text(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "DeepAnvil Blueprint {}  ({})",
            self.version, self.product
        );
        let _ = writeln!(out, "Workspace: {}", self.cwd);
        let _ = writeln!(out);
        let _ = writeln!(out, "WORKSPACE");
        let _ = writeln!(
            out,
            "  trust              {}",
            if self.workspace.trusted {
                "trusted"
            } else {
                "untrusted (read-only baseline)"
            }
        );
        let _ = writeln!(
            out,
            "  approval mode      {}",
            self.workspace.approval_mode.as_str()
        );
        let _ = writeln!(
            out,
            "  execution profile  {}",
            self.workspace.execution_profile
        );
        let _ = writeln!(
            out,
            "  project config     {}",
            if self.workspace.project_config_loaded {
                "loaded from .deepanvil/"
            } else {
                "not loaded"
            }
        );
        let _ = writeln!(out);
        let _ = writeln!(out, "PROVIDER");
        let _ = writeln!(out, "  provider           {}", self.model.provider);
        let _ = writeln!(out, "  endpoint           {}", self.model.endpoint);
        let _ = writeln!(out, "  requested model    {}", self.model.requested);
        let _ = writeln!(out, "  routed model       {}", self.model.routed);
        let _ = writeln!(out, "  reasoning effort   {}", self.model.reasoning_effort);
        let _ = writeln!(out, "  transport          {}", self.model.transport);
        let _ = writeln!(out, "  reasoning replay   {}", self.model.reasoning_replay);
        let _ = writeln!(out, "  prompt cache       {}", self.model.prompt_cache);
        let _ = writeln!(out, "  summary cache      {}", self.model.summary_cache);
        let _ = writeln!(out, "  image routing      {}", self.model.image_routing);
        let _ = writeln!(out);
        let _ = writeln!(out, "CONTEXT");
        let _ = writeln!(
            out,
            "  window             {} tokens",
            self.model.context_window_tokens
        );
        let _ = writeln!(
            out,
            "  reply reserve      {} tokens",
            self.model.reply_reserve_tokens
        );
        let _ = writeln!(
            out,
            "  soft compaction    {} tokens",
            self.context.soft_compaction_limit_tokens
        );
        let _ = writeln!(
            out,
            "  hard compaction    {} tokens",
            self.context.hard_compaction_limit_tokens
        );
        let _ = writeln!(
            out,
            "  post-compact target {} tokens",
            self.context.target_after_compaction_tokens
        );
        let _ = writeln!(
            out,
            "  protected          {}",
            self.context.protected_segments.join(", ")
        );
        let _ = writeln!(out);
        let _ = writeln!(out, "TOOLS");
        let _ = writeln!(
            out,
            "  catalog            {} tools ({} read-only, {} side-effecting)",
            self.tools.catalog_size, self.tools.read_only, self.tools.side_effecting
        );
        for chunk in self.tools.tools.chunks(3) {
            let names: Vec<String> = chunk
                .iter()
                .map(|tool| format!("{} [{}]", tool.name, tool.action))
                .collect();
            let _ = writeln!(out, "    {}", names.join("  ·  "));
        }
        let _ = writeln!(out);
        let _ = writeln!(out, "SANDBOX");
        let _ = writeln!(
            out,
            "  restricted shells  {}",
            if self.sandbox.enabled {
                "enabled"
            } else {
                "bypassed by explicit full-auto mode"
            }
        );
        let _ = writeln!(
            out,
            "  enforcement        {:?} via {}",
            self.sandbox.enforcement, self.sandbox.backend
        );
        let _ = writeln!(
            out,
            "  fallback           {}",
            if self.sandbox.no_silent_host_fallback {
                "none: unavailable shells are blocked"
            } else {
                "enabled"
            }
        );
        out
    }
}

fn execution_profile_label(mode: ApprovalMode) -> &'static str {
    match deepanvil_core::capability::ExecutionProfile::for_approval_mode(mode) {
        deepanvil_core::capability::ExecutionProfile::ReadOnly => "read-only",
        deepanvil_core::capability::ExecutionProfile::Workspace => "workspace",
        deepanvil_core::capability::ExecutionProfile::TrustedHost => "trusted-host",
        deepanvil_core::capability::ExecutionProfile::RemoteSandbox => "remote-sandbox",
    }
}

fn sandbox_decision() -> SandboxEnforcementDecision {
    #[cfg(not(windows))]
    {
        deepanvil_tools::sandbox::enforcement_decision()
    }
    #[cfg(windows)]
    {
        SandboxEnforcementDecision::new(
            EnforcementState::Enforced,
            "Windows AppContainer + ConPTY",
            Vec::new(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blueprint_reports_the_default_deepseek_contract() {
        let workspace = tempfile::tempdir().unwrap();
        let blueprint = collect(Some(workspace.path()), "9.9.9-test").unwrap();
        assert_eq!(blueprint.schema_version, BLUEPRINT_SCHEMA_VERSION);
        assert_eq!(blueprint.version, "9.9.9-test");
        assert_eq!(blueprint.model.provider, "deepseek");
        assert_eq!(
            blueprint.model.endpoint,
            "https://api.deepseek.com/chat/completions"
        );
        assert_eq!(blueprint.model.routed, "deepseek-flash");
        assert_eq!(blueprint.model.reasoning_effort, "max");
        assert_eq!(blueprint.model.context_window_tokens, 1_000_000);
        assert_eq!(
            blueprint.model.transport,
            "DeepSeek Chat Completions over SSE"
        );
        assert!(blueprint.context.soft_compaction_limit_tokens > 0);
        assert!(
            blueprint.context.hard_compaction_limit_tokens
                >= blueprint.context.soft_compaction_limit_tokens
        );
        assert!(
            blueprint.context.target_after_compaction_tokens
                <= blueprint.context.soft_compaction_limit_tokens
        );
        assert!(blueprint.tools.catalog_size >= 20);
        assert!(
            blueprint
                .tools
                .tools
                .iter()
                .any(|tool| tool.name == "read_file")
        );
        assert!(blueprint.tools.tools.iter().any(|tool| tool.name == "bash"));
        assert!(
            blueprint
                .tools
                .tools
                .windows(2)
                .all(|pair| pair[0].name <= pair[1].name)
        );
        assert!(blueprint.sandbox.no_silent_host_fallback);
    }

    #[test]
    fn text_report_is_structured_for_operators() {
        let workspace = tempfile::tempdir().unwrap();
        let blueprint = collect(Some(workspace.path()), "9.9.9-test").unwrap();
        let text = blueprint.to_text();
        for expected in [
            "DeepAnvil Blueprint 9.9.9-test",
            "PROVIDER",
            "CONTEXT",
            "soft compaction",
            "TOOLS",
            "SANDBOX",
            "none: unavailable shells are blocked",
        ] {
            assert!(text.contains(expected), "missing {expected:?} in:\n{text}");
        }
    }

    #[test]
    fn json_report_round_trips_with_camel_case_fields() {
        let workspace = tempfile::tempdir().unwrap();
        let blueprint = collect(Some(workspace.path()), "9.9.9-test").unwrap();
        let json = serde_json::to_value(&blueprint).unwrap();
        assert_eq!(json["schemaVersion"], BLUEPRINT_SCHEMA_VERSION);
        assert_eq!(json["model"]["provider"], "deepseek");
        assert_eq!(
            json["model"]["endpoint"],
            "https://api.deepseek.com/chat/completions"
        );
        assert_eq!(json["model"]["routed"], "deepseek-flash");
        assert_eq!(json["context"]["protectedSegments"][0], "system prompt");
        assert!(json["tools"]["tools"].is_array());
        assert!(json["sandbox"]["backend"].is_string());
    }
}
