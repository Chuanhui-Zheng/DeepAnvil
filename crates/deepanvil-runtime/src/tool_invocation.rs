use std::collections::HashSet;

use deepanvil_core::approval_types::{ActionKind, ApprovalRequest};
use deepanvil_core::config::RunConfig;
use deepanvil_core::external_config::ExternalToolConfig;
use deepanvil_core::provider_types::ProviderStep;
use deepanvil_core::subagent_config::DelegationPolicy;
use deepanvil_core::subagent_types::SubagentType;
use deepanvil_core::tool_types::{ToolName, ToolRequest, ToolResult};
use deepanvil_mcp::McpRegistry;
use deepanvil_provider::ProviderConfig;
use deepanvil_provider::tool_schema::{
    DEEPSEEK_MAX_TOOLS, ProviderToolDefinition, limit_tool_definitions_with_loaders,
};
use deepanvil_tools::schema::{ToolPolicy, canonical_tool_definitions, normalize_tool_request};

use crate::hooks::{HookOutcome, tool_request_with_hook_outcome};

#[derive(Clone, Debug)]
pub struct ToolInvocation {
    pub requested: ToolRequest,
    pub effective: ToolRequest,
    pub action: Option<ActionKind>,
    pub approval_preview: Option<String>,
}

#[derive(Clone, Copy)]
pub(crate) struct AgentToolPolicyContext<'a> {
    allowed_tools: Option<&'a [String]>,
    label: Option<&'a str>,
    goal_mode: bool,
    headless: bool,
    workflow_child: bool,
    delegation: DelegationPolicy,
}

#[derive(Clone, Debug)]
pub struct ToolExecutionFailure {
    pub request: ToolRequest,
    pub message: String,
}

impl<'a> AgentToolPolicyContext<'a> {
    pub(crate) fn new(allowed_tools: Option<&'a [String]>, label: Option<&'a str>) -> Self {
        Self {
            allowed_tools,
            label,
            goal_mode: false,
            headless: false,
            workflow_child: false,
            delegation: DelegationPolicy::default(),
        }
    }

    pub(crate) fn unrestricted() -> Self {
        Self::new(None, None)
    }

    pub(crate) fn headless() -> Self {
        Self {
            headless: true,
            ..Self::unrestricted()
        }
    }

    pub(crate) fn with_headless(mut self, headless: bool) -> Self {
        self.headless = headless;
        self
    }

    pub(crate) fn is_headless(&self) -> bool {
        self.headless
    }

    pub(crate) fn goal_mode() -> Self {
        Self {
            allowed_tools: None,
            label: None,
            goal_mode: true,
            headless: false,
            workflow_child: false,
            delegation: DelegationPolicy::default(),
        }
    }

    /// Attaches the delegation policy that governs this turn.
    pub(crate) fn with_delegation(mut self, delegation: DelegationPolicy) -> Self {
        self.delegation = delegation;
        self
    }

    pub(crate) fn with_workflow_ipc(mut self, available: bool) -> Self {
        self.workflow_child = available;
        self
    }

    pub(crate) fn replace_allowed_tools(
        self,
        allowed_tools: Option<&'a [String]>,
        label: &'a str,
    ) -> Self {
        if let Some(allowed_tools) = allowed_tools {
            Self {
                headless: self.headless,
                ..Self::new(Some(allowed_tools), Some(label))
            }
            .with_delegation(self.delegation)
            .with_workflow_ipc(self.workflow_child)
        } else {
            self
        }
    }

    pub(crate) fn allowed_tools(&self) -> Option<&'a [String]> {
        self.allowed_tools
    }

    pub(crate) fn label(&self) -> Option<&'a str> {
        self.label
    }

    pub(crate) fn is_goal_mode(&self) -> bool {
        self.goal_mode
    }

    pub(crate) fn delegation(&self) -> DelegationPolicy {
        self.delegation
    }
}

impl ToolExecutionFailure {
    pub fn into_result(self) -> ToolResult {
        ToolResult::invalid_input(&self.request, self.message)
    }
}

#[cfg(test)]
fn provider_tool_schema_override(
    subagent_depth: u32,
    subagent_type: &SubagentType,
    tool_policy: AgentToolPolicyContext<'_>,
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
) -> Option<Vec<ProviderToolDefinition>> {
    let registry = deepanvil_tools::registry::tool_registry_with_mcp_and_external(
        Some(mcp_registry),
        external_tools,
    );
    provider_tool_definitions(subagent_depth, subagent_type, tool_policy, &registry)
}

fn provider_tool_definitions(
    subagent_depth: u32,
    subagent_type: &SubagentType,
    tool_policy: AgentToolPolicyContext<'_>,
    registry: &deepanvil_tools::registry::ToolRegistry,
) -> Option<Vec<ProviderToolDefinition>> {
    let mut policy = if let Some(allowed_tools) = tool_policy.allowed_tools() {
        ToolPolicy::allowed(allowed_tools)
    } else if subagent_depth > 0 {
        ToolPolicy::for_subagent(subagent_type)
    } else if tool_policy.is_goal_mode() {
        ToolPolicy::goal()
    } else {
        ToolPolicy::base()
    };
    if subagent_depth > 0
        && !matches!(subagent_type, SubagentType::Custom(_))
        && tool_policy.is_headless()
        && !tool_policy.is_goal_mode()
    {
        policy = policy.with_report_blocker();
    }
    Some(
        canonical_tool_definitions(&policy, registry)
            .into_iter()
            .filter(|definition| {
                // A policy the model cannot act on must not be advertised.
                (definition.name != "report_blocker"
                    || (tool_policy.is_headless() && !tool_policy.is_goal_mode()))
                    && (definition.name != "subagent"
                        || tool_policy.delegation().allows_new_children())
                    && (definition.name != "computer"
                        || (subagent_depth == 0 && tool_policy.allowed_tools().is_none()))
            })
            .map(|definition| ProviderToolDefinition {
                name: definition.name,
                description: definition.description,
                input_schema: definition.input_schema,
                strict_capable: definition.strict_capable,
            })
            .collect(),
    )
}

pub(crate) const SCHEDULED_RUN_TOOLS: &[&str] = &[
    "bash",
    "edit",
    "git_status",
    "glob",
    "grep",
    "history_search",
    "memory_read",
    "read_file",
    "schedule_notes_write",
    "schedule_nothing_to_report",
    "task_list",
    "task_read_output",
    "task_send_input",
    "task_stop",
    "task_wait",
    "web_search",
    "write_file",
];

pub(crate) fn provider_config_for_agent_loop(
    config: &RunConfig,
    cwd: &std::path::Path,
    subagent_depth: u32,
    subagent_type: &SubagentType,
    tool_policy: AgentToolPolicyContext<'_>,
    mcp_registry: &McpRegistry,
    session_tools: &crate::extension::ExtensionData,
) -> ProviderConfig {
    let shell_readiness = crate::shell_readiness::ShellReadiness::for_config(config);
    let registry = deepanvil_tools::registry::tool_registry_with_memory(
        Some(mcp_registry),
        &config.external_tools,
        config.tools.apply_patch,
        config.alarms,
        config.agent_memory,
    );
    let scheduled_tools = config.alarms.scheduled_run.then(|| {
        SCHEDULED_RUN_TOOLS
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>()
    });
    let tool_policy = if let Some(allowed) = &scheduled_tools {
        tool_policy.replace_allowed_tools(Some(allowed), "recurring task run")
    } else {
        tool_policy
    };
    let mut tools_override =
        provider_tool_definitions(subagent_depth, subagent_type, tool_policy, &registry);
    if let Some(tools) = tools_override.as_mut() {
        omit_unavailable_session_tools(tools, config, tool_policy.workflow_child);
        omit_unavailable_shell_launch_tools(tools, &shell_readiness);
        // A child's question reaches nobody: child loops have no user-input
        // handler and a kept child is told it asks nobody.
        if subagent_depth > 0 {
            tools.retain(|tool| tool.name != "ask_user_question");
        }
        if !crate::workspace_git::is_git_work_tree(cwd) {
            tools.retain(|tool| tool.name != "git_status");
        }
        if !crate::computer_use::visibility::session_visible(config, subagent_depth)
            || tool_policy.allowed_tools().is_some()
        {
            tools.retain(|tool| tool.name != "computer");
        }
        if !config.alarms.interactive || subagent_depth > 0 || tool_policy.allowed_tools().is_some()
        {
            tools.retain(|tool| tool.name != "memory_write");
        }
        if !config.agent_memory {
            tools.retain(|tool| {
                !matches!(
                    tool.name.as_str(),
                    "memory_read" | "memory_write" | "history_search"
                )
            });
        }
        if config.alarms.interactive
            && (subagent_depth > 0 || tool_policy.allowed_tools().is_some())
        {
            tools.retain(|tool| !matches!(tool.name.as_str(), "alarm" | "schedule"));
        }
        let is_mcp = |name: &str| {
            registry
                .get(name)
                .map(|tool| matches!(tool.spec().name, ToolName::Mcp(_)))
        };
        let loaders: HashSet<_> = mcp_registry
            .on_demand_loaders()
            .into_iter()
            .map(|(_, name)| name)
            .collect();
        if config.provider == deepanvil_core::config::ProviderKind::DeepSeek {
            let priority_count = tools
                .iter()
                .filter(|tool| is_mcp(&tool.name) != Some(true) || loaders.contains(&tool.name))
                .count();
            if !loaders.is_empty() {
                let allowed = if let Some(names) = tool_policy.allowed_tools() {
                    Some(
                        names
                            .iter()
                            .filter_map(|name| {
                                registry
                                    .resolve(name)
                                    .map(|tool| tool.tool.name().to_string())
                            })
                            .collect(),
                    )
                } else if subagent_depth > 0 {
                    Some(
                        subagent_type
                            .allowed_tools()
                            .iter()
                            .filter_map(|name| {
                                registry
                                    .resolve(name)
                                    .map(|tool| tool.tool.name().to_string())
                            })
                            .collect(),
                    )
                } else {
                    None
                };
                mcp_registry
                    .set_tool_budget(DEEPSEEK_MAX_TOOLS.saturating_sub(priority_count), allowed);
            }
            let dropped =
                limit_tool_definitions_with_loaders(tools, DEEPSEEK_MAX_TOOLS, is_mcp, |name| {
                    loaders.contains(name)
                });
            if let Some(warnings) =
                session_tools.get::<std::sync::Arc<crate::mcp_startup::McpStartupWarnings>>()
            {
                warnings.report_tool_limit(dropped);
            }
        }
    }
    let mut provider_config = ProviderConfig {
        api_key: config.api_key.clone(),
        base_url: config.base_url.clone(),
        model: config.model.as_option(),
        reasoning_effort: config.reasoning_effort,
        tools_override,
        mcp_registry: Some(mcp_registry.clone()),
        external_tools: config.external_tools.clone(),
        max_output_tokens: None,
    };
    if let Some(tool) = provider_config
        .tools_override
        .as_mut()
        .and_then(|tools| tools.iter_mut().find(|tool| tool.name == "subagent"))
    {
        // A thread owns this store across turns; the first advertised subagent
        // tool freezes its catalog. MCP reconnects still rebuild their own tools.
        let catalog =
            crate::subagent::session_agent_catalog(config, cwd, mcp_registry, session_tools);
        deepanvil_tools::schema::apply_subagent_catalog(
            &mut tool.description,
            &mut tool.input_schema,
            &catalog,
        );
    }
    provider_config
}

/// Only the advertised schema changes; hidden tools remain registered and executable.
pub(crate) fn omit_unavailable_session_tools(
    tools: &mut Vec<ProviderToolDefinition>,
    config: &RunConfig,
    workflow_child: bool,
) {
    tools.retain(|tool| match tool.name.as_str() {
        "run_script" => config.tools.script.enabled,
        "workflow_send_message"
        | "workflow_read_messages"
        | "workflow_clear_messages"
        | "workflow_create_task_list"
        | "workflow_claim_task"
        | "workflow_complete_task"
        | "workflow_list_tasks" => workflow_child,
        "list_mcp_resources" | "list_mcp_resource_templates" | "read_mcp_resource" => {
            config.mcp_servers.iter().any(|server| !server.disabled)
        }
        "ask_user_question" => !config.tools.headless_exec,
        _ => true,
    });
}

fn omit_unavailable_shell_launch_tools(
    tools: &mut Vec<ProviderToolDefinition>,
    readiness: &crate::shell_readiness::ShellReadiness,
) {
    tools.retain(|tool| !readiness.blocks_tool_name(&tool.name));
}

pub(crate) fn tool_requests_from_provider_steps(steps: &[ProviderStep]) -> Vec<ToolRequest> {
    steps
        .iter()
        .filter_map(|step| match step {
            ProviderStep::ToolCall(tool_request) => Some(tool_request.clone()),
            _ => None,
        })
        .collect()
}

pub(crate) fn reject_disallowed_child_tool(
    tool_request: &ToolRequest,
    policy: AgentToolPolicyContext<'_>,
    subagent_type: &SubagentType,
    mcp_registry: &McpRegistry,
    config: &RunConfig,
) -> Option<ToolResult> {
    if config.alarms.scheduled_run {
        let name = tool_request.name.as_str();
        let canonical = if name == "list_files" { "glob" } else { name };
        return (!SCHEDULED_RUN_TOOLS.contains(&canonical)).then(|| {
            ToolResult::invalid_input(
                tool_request,
                format!("recurring task run disallows tool '{name}'"),
            )
        });
    }
    if tool_request.name == ToolName::ReportBlocker
        && !matches!(subagent_type, SubagentType::Custom(_))
        && policy.is_headless()
        && !policy.is_goal_mode()
    {
        return None;
    }
    child_tool_policy_failure(
        tool_request,
        policy.allowed_tools(),
        policy.label(),
        mcp_registry,
        config,
    )
}

fn child_tool_policy_failure(
    tool_request: &ToolRequest,
    allowed_tools: Option<&[String]>,
    policy_label: Option<&str>,
    mcp_registry: &McpRegistry,
    config: &RunConfig,
) -> Option<ToolResult> {
    let allowed_tools = allowed_tools?;
    let registry = deepanvil_tools::registry::tool_registry_with_memory(
        Some(mcp_registry),
        &config.external_tools,
        config.tools.apply_patch,
        config.alarms,
        config.agent_memory,
    );
    let allowed_canonical_names = allowed_tools
        .iter()
        .filter_map(|tool| {
            registry
                .resolve(tool)
                .map(|resolved| resolved.tool.name().to_string())
        })
        .collect::<HashSet<_>>();
    let requested_name = tool_request.name.as_str();
    let requested_canonical_name = registry
        .resolve(requested_name)
        .map(|resolved| resolved.tool.name().to_string())
        .unwrap_or_else(|| requested_name.to_string());

    if allowed_canonical_names.contains(&requested_canonical_name) {
        return None;
    }

    if tool_request.name == ToolName::MemoryWrite {
        return Some(ToolResult::invalid_input(
            tool_request,
            crate::memory::agent_tools::MAIN_CONVERSATION_ONLY,
        ));
    }
    let label = policy_label.unwrap_or("child agent tool policy");
    Some(ToolResult::invalid_input(
        tool_request,
        format!("{label} disallows tool '{requested_name}'"),
    ))
}

pub fn prepare_tool_invocation(
    tool_request: &ToolRequest,
    subagent_depth: u32,
    mcp_registry: &McpRegistry,
    config: &RunConfig,
) -> ToolInvocation {
    let registry = deepanvil_tools::registry::tool_registry_with_memory(
        Some(mcp_registry),
        &config.external_tools,
        config.tools.apply_patch,
        config.alarms,
        config.agent_memory,
    );
    let effective =
        normalize_tool_request(&registry, tool_request).unwrap_or_else(|_| tool_request.clone());
    let action =
        if effective.name == ToolName::Subagent && subagent_depth >= config.subagents.max_depth {
            None
        } else {
            Some(
                registry
                    .resolve(effective.name.as_str())
                    .map_or(effective.action, |tool| {
                        tool.spec.capabilities.action_kind()
                    }),
            )
        };

    ToolInvocation {
        requested: tool_request.clone(),
        effective,
        action,
        approval_preview: None,
    }
}

pub fn prepare_tool_invocation_with_external(
    tool_request: &ToolRequest,
    subagent_depth: u32,
    max_subagent_depth: u32,
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
) -> ToolInvocation {
    let registry = deepanvil_tools::registry::tool_registry_with_mcp_and_external(
        Some(mcp_registry),
        external_tools,
    );
    prepare_tool_invocation_in(&registry, tool_request, subagent_depth, max_subagent_depth)
}

/// [`prepare_tool_invocation_with_external`] with the tool registry it
/// builds, `registry`, built already, for a caller that prepares several
/// calls.
pub(crate) fn prepare_tool_invocation_in(
    registry: &deepanvil_tools::registry::ToolRegistry,
    tool_request: &ToolRequest,
    subagent_depth: u32,
    max_subagent_depth: u32,
) -> ToolInvocation {
    let effective =
        normalize_tool_request(registry, tool_request).unwrap_or_else(|_| tool_request.clone());
    let action = if effective.name == ToolName::Subagent && subagent_depth >= max_subagent_depth {
        None
    } else {
        Some(
            registry
                .resolve(effective.name.as_str())
                .map_or(effective.action, |resolved| {
                    resolved.spec.capabilities.action_kind()
                }),
        )
    };

    ToolInvocation {
        requested: tool_request.clone(),
        effective,
        action,
        approval_preview: None,
    }
}

pub fn validate_tool_invocation(
    invocation: &ToolInvocation,
    mcp_registry: &McpRegistry,
    config: &RunConfig,
) -> Result<(), ToolExecutionFailure> {
    if let Some(definition) = &config.subagents.effective_definition
        && let Some(failure) = child_tool_policy_failure(
            &invocation.effective,
            Some(&definition.allowed_tools),
            Some("frozen custom agent policy"),
            mcp_registry,
            config,
        )
    {
        return Err(ToolExecutionFailure {
            request: invocation.effective.clone(),
            message: failure
                .error
                .clone()
                .unwrap_or_else(|| "custom agent tool is not allowed".into()),
        });
    }
    validate_shell_readiness(invocation, config)?;
    let registry = deepanvil_tools::registry::tool_registry_with_memory(
        Some(mcp_registry),
        &config.external_tools,
        config.tools.apply_patch,
        config.alarms,
        config.agent_memory,
    );
    deepanvil_tools::registry::validate_tool_request(&registry, &invocation.effective).map_err(|error| {
        ToolExecutionFailure {
            request: invocation.effective.clone(),
            message: if invocation.effective.name == ToolName::MemoryWrite
                && (error.starts_with("$.type:") || error.starts_with("$.project:"))
            {
                crate::memory::agent_tools::WRITE_VALUES.to_owned()
            } else {
                format!("tool arguments failed schema validation: {error}")
            },
        }
    })
}

pub(crate) fn validate_shell_readiness(
    invocation: &ToolInvocation,
    config: &RunConfig,
) -> Result<(), ToolExecutionFailure> {
    let readiness = crate::shell_readiness::ShellReadiness::for_config(config);
    unavailable_shell_tool_failure(invocation, &readiness).map_or(Ok(()), Err)
}

fn unavailable_shell_tool_failure(
    invocation: &ToolInvocation,
    readiness: &crate::shell_readiness::ShellReadiness,
) -> Option<ToolExecutionFailure> {
    readiness
        .blocks_tool(&invocation.effective.name)
        .then(|| ToolExecutionFailure {
            request: invocation.effective.clone(),
            message: readiness
                .failure_message()
                .expect("blocked shell readiness has a failure message"),
        })
}

pub fn validate_tool_invocation_with_external(
    invocation: &ToolInvocation,
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
) -> Result<(), ToolExecutionFailure> {
    deepanvil_tools::validate_with_mcp_and_external(
        &invocation.effective,
        Some(mcp_registry),
        external_tools,
    )
    .map_err(|error| ToolExecutionFailure {
        request: invocation.effective.clone(),
        message: format!("tool arguments failed schema validation: {error}"),
    })
}

pub fn apply_pre_tool_outcome(
    invocation: ToolInvocation,
    outcome: &HookOutcome,
    mcp_registry: &McpRegistry,
    config: &RunConfig,
) -> Result<ToolInvocation, ToolExecutionFailure> {
    let effective = tool_request_with_hook_outcome(&invocation.effective, outcome);
    let updated = ToolInvocation {
        effective,
        ..invocation
    };
    validate_tool_invocation(&updated, mcp_registry, config)?;
    Ok(updated)
}

pub fn apply_pre_tool_outcome_with_external(
    invocation: ToolInvocation,
    outcome: &HookOutcome,
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
) -> Result<ToolInvocation, ToolExecutionFailure> {
    let effective = tool_request_with_hook_outcome(&invocation.effective, outcome);
    let updated = ToolInvocation {
        effective,
        ..invocation
    };
    validate_tool_invocation_with_external(&updated, mcp_registry, external_tools)?;
    Ok(updated)
}

pub fn approval_request_for_invocation(invocation: &ToolInvocation) -> Option<ApprovalRequest> {
    let action = invocation.action?;
    Some(ApprovalRequest {
        id: format!("approval-{}", invocation.requested.id),
        action,
        description: format!(
            "{} requested {}",
            invocation.effective.name.as_str(),
            action.as_str()
        ),
        tool: Some(invocation.effective.name.as_str().to_string()),
        target: invocation.effective.target.clone(),
        preview: invocation.approval_preview.clone(),
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn provider_tools_omit_computer_outside_the_tui() {
        let registry = deepanvil_mcp::McpRegistry::default();
        let policy = super::AgentToolPolicyContext::unrestricted();
        let raw = super::provider_tool_schema_override(
            0,
            &deepanvil_core::subagent_types::SubagentType::General,
            policy,
            &registry,
            &[],
        )
        .unwrap();
        assert!(
            raw.iter().any(|tool| tool.name == "computer"),
            "computer must be registered before testing its visibility"
        );
        let config = deepanvil_core::config::RunConfig::default();
        let provider = super::provider_config_for_agent_loop(
            &config,
            &std::env::current_dir().expect("cwd"),
            0,
            &deepanvil_core::subagent_types::SubagentType::General,
            policy,
            &registry,
            &crate::extension::ExtensionData::new("schema-test"),
        );
        assert!(
            !provider
                .tools_override
                .unwrap()
                .iter()
                .any(|tool| tool.name == "computer")
        );
    }

    #[test]
    fn provider_keeps_computer_for_an_interactive_root() {
        let home = tempfile::tempdir().unwrap();
        let _home = crate::history::redirect_test_deepanvil_home(home.path());
        let mut config = deepanvil_core::config::RunConfig {
            cwd: Some(home.path().to_path_buf()),
            ..Default::default()
        };
        config.computer_use.interactive = true;
        let provider = super::provider_config_for_agent_loop(
            &config,
            home.path(),
            0,
            &deepanvil_core::subagent_types::SubagentType::General,
            super::AgentToolPolicyContext::unrestricted(),
            &deepanvil_mcp::McpRegistry::default(),
            &crate::extension::ExtensionData::new("schema-test"),
        );
        assert_eq!(
            provider
                .tools_override
                .unwrap()
                .iter()
                .any(|tool| tool.name == "computer"),
            deepanvil_computer_use::apps::host_supported()
        );
    }

    #[test]
    fn invalid_memory_values_use_the_memory_write_error_at_admission() {
        let mut config = config_with_external(Vec::new());
        config.agent_memory = true;
        config.alarms.interactive = true;
        let mcp = McpRegistry::default();
        for (kind, project) in [("User", "none"), ("feedback", "elsewhere")] {
            let raw = serde_json::json!({"action":"create","name":"example","description":"note","type":kind,"project":project,"body":"example"}).to_string();
            let requested = request(
                ToolName::plain("memory_write"),
                ActionKind::Read,
                None,
                Some(&raw),
            );
            let invocation = prepare_tool_invocation(&requested, 0, &mcp, &config);
            assert_eq!(
                validate_tool_invocation(&invocation, &mcp, &config)
                    .unwrap_err()
                    .message,
