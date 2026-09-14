use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;

use crate::approval_types::ActionKind;
use crate::conversation::ImageInput;

const SPILL_NOTICE_PREFIX: &str = " bytes omitted. The full result is saved at ";
const SPILL_NOTICE_SUFFIX: &str =
    "; read it with read_file using unit=bytes, offset and limit, or search it with grep.]";

pub fn tool_output_spill_notice(omitted: usize, path: &str) -> String {
    format!("[{omitted}{SPILL_NOTICE_PREFIX}{path}{SPILL_NOTICE_SUFFIX}")
}

/// A saved result belongs to one session directory and one invocation.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ToolOutputSpill {
    directory: PathBuf,
    tool_call_id: String,
    omitted_bytes: usize,
}

impl ToolOutputSpill {
    pub fn new(directory: PathBuf, tool_call_id: String, omitted_bytes: usize) -> Option<Self> {
        directory.is_absolute().then_some(Self {
            directory,
            tool_call_id,
            omitted_bytes,
        })
    }

    pub fn belongs_to(&self, directory: &std::path::Path, tool_call_id: &str) -> bool {
        self.belongs_to_directory(directory) && self.matches_call(tool_call_id)
    }

    pub fn belongs_to_directory(&self, directory: &std::path::Path) -> bool {
        self.directory == directory
    }

    pub fn matches_call(&self, tool_call_id: &str) -> bool {
        self.tool_call_id == tool_call_id
    }

    pub fn path(&self) -> PathBuf {
        use sha2::{Digest, Sha256};
        let id = &self.tool_call_id;
        let name = if !id.is_empty()
            && id.len() <= 120
            && id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
            && deepanvil_platform::fs::PathIdentity::windows(&format!("C:\\{id}.txt")).is_ok()
        {
            id.clone()
        } else {
            crate::hex::lower(&Sha256::digest(id.as_bytes()))
        };
        self.directory.join(format!("{name}.txt"))
    }

    pub fn notice(&self) -> String {
        tool_output_spill_notice(self.omitted_bytes, &self.path().display().to_string())
    }

    /// Remove only the exact notice rendered from this structured reference.
    pub fn preview<'a>(&self, content: &'a str) -> &'a str {
        content
            .strip_suffix(&format!("\n\n{}", self.notice()))
            .unwrap_or(content)
    }

    pub fn render(&self, preview: &str) -> String {
        format!("{preview}\n\n{}", self.notice())
    }

    pub fn unavailable(&self, preview: &str, reason: &str) -> String {
        format!(
            "{preview}\n\n[{} bytes omitted. {reason}]",
            self.omitted_bytes
        )
    }

    pub fn in_directory(&self, directory: PathBuf) -> Self {
        Self {
            directory,
            ..self.clone()
        }
    }
}

pub const MAX_TOOL_OUTPUT_BYTES: usize = 8 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolName {
    ReadFile,
    ListFiles,
    Glob,
    Grep,
    Bash,
    Computer,
    Alarm,
    MemoryRead,
    MemoryWrite,
    HistorySearch,
    Schedule,
    ScheduleNotesWrite,
    ScheduleNothingToReport,
    TaskReadOutput,
    SubagentMessage,
    TaskSendInput,
    TaskWait,
    Edit,
    ApplyPatch,
    WriteFile,
    GitStatus,
    RunScript,
    Subagent,
    TaskList,
    TaskStop,
    WorkflowDraft,
    WorkflowDraftAction,
    Workflow,
    WorkflowSendMessage,
    WorkflowReadMessages,
    WorkflowClearMessages,
    WorkflowCreateTaskList,
    WorkflowClaimTask,
    WorkflowCompleteTask,
    WorkflowListTasks,
    WebSearch,
    WebFetch,
    ReadDocument,
    GetGoal,
    CreateGoal,
    UpdateGoal,
    UpdatePlan,
    AskUserQuestion,
    RequestUserInput,
    RequestPermissions,
    ListMcpResources,
    ListMcpResourceTemplates,
    ReadMcpResource,
    ListSkills,
    ReadSkill,
    ReportBlocker,
    Namespaced {
        namespace: String,
        name: String,
        serialized: String,
    },
    Mcp(String),
    External(String),
}

impl ToolName {
    pub fn plain(name: impl Into<String>) -> Self {
        let name = name.into();
        match name.as_str() {
            "read_file" => Self::ReadFile,
            "list_files" => Self::ListFiles,
            "glob" => Self::Glob,
            "grep" => Self::Grep,
            "bash" => Self::Bash,
            "computer" => Self::Computer,
            "memory_read" => Self::MemoryRead,
            "memory_write" => Self::MemoryWrite,
            "history_search" => Self::HistorySearch,
            "task_read_output" => Self::TaskReadOutput,
            "subagent_message" => Self::SubagentMessage,
            "task_send_input" => Self::TaskSendInput,
            "task_wait" => Self::TaskWait,
            "edit" => Self::Edit,
            "write_file" => Self::WriteFile,
            "git_status" => Self::GitStatus,
            "run_script" => Self::RunScript,
            "subagent" => Self::Subagent,
            "task_list" => Self::TaskList,
            "task_stop" => Self::TaskStop,
            "WorkflowDraft" | "workflow_draft" => Self::WorkflowDraft,
            "WorkflowDraftAction" | "workflow_draft_action" => Self::WorkflowDraftAction,
            "Workflow" | "workflow" => Self::Workflow,
            "workflow_send_message" => Self::WorkflowSendMessage,
            "workflow_read_messages" => Self::WorkflowReadMessages,
            "workflow_clear_messages" => Self::WorkflowClearMessages,
            "workflow_create_task_list" => Self::WorkflowCreateTaskList,
            "workflow_claim_task" => Self::WorkflowClaimTask,
            "workflow_complete_task" => Self::WorkflowCompleteTask,
            "workflow_list_tasks" => Self::WorkflowListTasks,
            "web_search" => Self::WebSearch,
            "web_fetch" => Self::WebFetch,
            "read_document" => Self::ReadDocument,
            "get_goal" => Self::GetGoal,
            "create_goal" => Self::CreateGoal,
            "update_goal" => Self::UpdateGoal,
            "update_plan" => Self::UpdatePlan,
            "ask_user_question" => Self::AskUserQuestion,
            "request_user_input" => Self::RequestUserInput,
            "request_permissions" => Self::RequestPermissions,
            "list_mcp_resources" => Self::ListMcpResources,
            "list_mcp_resource_templates" => Self::ListMcpResourceTemplates,
            "read_mcp_resource" => Self::ReadMcpResource,
            "list_skills" => Self::ListSkills,
            "read_skill" => Self::ReadSkill,
            "report_blocker" => Self::ReportBlocker,
            other => Self::External(other.to_string()),
        }
    }

    pub fn namespaced(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        let namespace = namespace.into();
        let name = name.into();
        let serialized = format!("{namespace}__{name}");
        Self::Namespaced {
            namespace,
            name,
            serialized,
        }
    }

    pub fn namespace(&self) -> Option<&str> {
        match self {
            Self::Namespaced { namespace, .. } => Some(namespace),
            Self::Mcp(name) => name.rsplit_once("__").map(|(namespace, _)| namespace),
            _ => None,
        }
    }

    pub fn local_name(&self) -> &str {
        match self {
            Self::ReadFile => "read_file",
            Self::ListFiles => "list_files",
            Self::Glob => "glob",
            Self::Grep => "grep",
            Self::Bash => "bash",
            Self::Computer => "computer",
            Self::MemoryRead => "memory_read",
            Self::MemoryWrite => "memory_write",
            Self::HistorySearch => "history_search",
            Self::Alarm => "alarm",
            Self::Schedule => "schedule",
            Self::ScheduleNotesWrite => "schedule_notes_write",
            Self::ScheduleNothingToReport => "schedule_nothing_to_report",
            Self::TaskReadOutput => "task_read_output",
            Self::SubagentMessage => "subagent_message",
            Self::TaskSendInput => "task_send_input",
            Self::TaskWait => "task_wait",
            Self::Edit => "edit",
            Self::ApplyPatch => "apply_patch",
            Self::WriteFile => "write_file",
            Self::GitStatus => "git_status",
            Self::RunScript => "run_script",
            Self::Subagent => "subagent",
            Self::TaskList => "task_list",
            Self::TaskStop => "task_stop",
            Self::WorkflowDraft => "WorkflowDraft",
            Self::WorkflowDraftAction => "WorkflowDraftAction",
            Self::Workflow => "Workflow",
            Self::WorkflowSendMessage => "workflow_send_message",
            Self::WorkflowReadMessages => "workflow_read_messages",
            Self::WorkflowClearMessages => "workflow_clear_messages",
            Self::WorkflowCreateTaskList => "workflow_create_task_list",
            Self::WorkflowClaimTask => "workflow_claim_task",
            Self::WorkflowCompleteTask => "workflow_complete_task",
            Self::WorkflowListTasks => "workflow_list_tasks",
            Self::WebSearch => "web_search",
            Self::WebFetch => "web_fetch",
            Self::ReadDocument => "read_document",
            Self::GetGoal => "get_goal",
            Self::CreateGoal => "create_goal",
            Self::UpdateGoal => "update_goal",
            Self::UpdatePlan => "update_plan",
            Self::AskUserQuestion => "ask_user_question",
            Self::RequestUserInput => "request_user_input",
            Self::RequestPermissions => "request_permissions",
            Self::ListMcpResources => "list_mcp_resources",
            Self::ListMcpResourceTemplates => "list_mcp_resource_templates",
            Self::ReadMcpResource => "read_mcp_resource",
            Self::ListSkills => "list_skills",
            Self::ReadSkill => "read_skill",
            Self::ReportBlocker => "report_blocker",
            Self::Namespaced { name, .. } => name,
            Self::Mcp(name) => name
                .rsplit_once("__")
                .map(|(_, local)| local)
                .unwrap_or(name),
            Self::External(name) => name,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::ReadFile => "read_file",
            Self::ListFiles => "list_files",
            Self::Glob => "glob",
            Self::Grep => "grep",
            Self::Bash => "bash",
            Self::Computer => "computer",
            Self::MemoryRead => "memory_read",
            Self::MemoryWrite => "memory_write",
            Self::HistorySearch => "history_search",
            Self::Alarm => "alarm",
            Self::Schedule => "schedule",
            Self::ScheduleNotesWrite => "schedule_notes_write",
            Self::ScheduleNothingToReport => "schedule_nothing_to_report",
            Self::TaskReadOutput => "task_read_output",
            Self::SubagentMessage => "subagent_message",
            Self::TaskSendInput => "task_send_input",
            Self::TaskWait => "task_wait",
            Self::Edit => "edit",
            Self::ApplyPatch => "apply_patch",
            Self::WriteFile => "write_file",
            Self::GitStatus => "git_status",
            Self::RunScript => "run_script",
            Self::Subagent => "subagent",
            Self::TaskList => "task_list",
            Self::TaskStop => "task_stop",
            Self::WorkflowDraft => "WorkflowDraft",
            Self::WorkflowDraftAction => "WorkflowDraftAction",
            Self::Workflow => "Workflow",
            Self::WorkflowSendMessage => "workflow_send_message",
            Self::WorkflowReadMessages => "workflow_read_messages",
            Self::WorkflowClearMessages => "workflow_clear_messages",
            Self::WorkflowCreateTaskList => "workflow_create_task_list",
            Self::WorkflowClaimTask => "workflow_claim_task",
            Self::WorkflowCompleteTask => "workflow_complete_task",
            Self::WorkflowListTasks => "workflow_list_tasks",
            Self::WebSearch => "web_search",
            Self::WebFetch => "web_fetch",
            Self::ReadDocument => "read_document",
            Self::GetGoal => "get_goal",
            Self::CreateGoal => "create_goal",
            Self::UpdateGoal => "update_goal",
            Self::UpdatePlan => "update_plan",
            Self::AskUserQuestion => "ask_user_question",
            Self::RequestUserInput => "request_user_input",
            Self::RequestPermissions => "request_permissions",
            Self::ListMcpResources => "list_mcp_resources",
            Self::ListMcpResourceTemplates => "list_mcp_resource_templates",
            Self::ReadMcpResource => "read_mcp_resource",
            Self::ListSkills => "list_skills",
            Self::ReadSkill => "read_skill",
            Self::ReportBlocker => "report_blocker",
            Self::Namespaced { serialized, .. } => serialized,
            Self::Mcp(name) | Self::External(name) => name,
        }
    }

    #[expect(
        clippy::should_implement_trait,
        reason = "Preserve the optional tool-name parser API"
    )]
    pub fn from_str(value: &str) -> Option<Self> {
        if value.starts_with("mcp__") {
            return Some(Self::Mcp(value.to_string()));
        }
        if let Some((namespace, name)) = parse_namespaced_tool(value) {
            return Some(Self::namespaced(namespace, name));
        }
        Some(match value {
            "read_file" => Self::ReadFile,
            "list_files" => Self::ListFiles,
            "glob" => Self::Glob,
            "grep" => Self::Grep,
            "bash" => Self::Bash,
            "computer" => Self::Computer,
            "memory_read" => Self::MemoryRead,
            "memory_write" => Self::MemoryWrite,
            "history_search" => Self::HistorySearch,
            "task_read_output" => Self::TaskReadOutput,
            "subagent_message" => Self::SubagentMessage,
            "task_send_input" => Self::TaskSendInput,
            "task_wait" => Self::TaskWait,
            "edit" => Self::Edit,
            "write_file" => Self::WriteFile,
            "git_status" => Self::GitStatus,
            "run_script" => Self::RunScript,
            "subagent" => Self::Subagent,
            "task_list" => Self::TaskList,
            "task_stop" => Self::TaskStop,
            "WorkflowDraft" | "workflow_draft" => Self::WorkflowDraft,
            "WorkflowDraftAction" | "workflow_draft_action" => Self::WorkflowDraftAction,
            "Workflow" | "workflow" => Self::Workflow,
            "workflow_send_message" => Self::WorkflowSendMessage,
            "workflow_read_messages" => Self::WorkflowReadMessages,
            "workflow_clear_messages" => Self::WorkflowClearMessages,
            "workflow_create_task_list" => Self::WorkflowCreateTaskList,
            "workflow_claim_task" => Self::WorkflowClaimTask,
            "workflow_complete_task" => Self::WorkflowCompleteTask,
            "workflow_list_tasks" => Self::WorkflowListTasks,
            "web_search" => Self::WebSearch,
            "web_fetch" => Self::WebFetch,
            "read_document" => Self::ReadDocument,
            "get_goal" => Self::GetGoal,
            "create_goal" => Self::CreateGoal,
            "update_goal" => Self::UpdateGoal,
            "update_plan" => Self::UpdatePlan,
            "ask_user_question" => Self::AskUserQuestion,
            "request_user_input" => Self::RequestUserInput,
            "request_permissions" => Self::RequestPermissions,
            "list_mcp_resources" => Self::ListMcpResources,
            "list_mcp_resource_templates" => Self::ListMcpResourceTemplates,
            "read_mcp_resource" => Self::ReadMcpResource,
            "list_skills" => Self::ListSkills,
            "read_skill" => Self::ReadSkill,
            "report_blocker" => Self::ReportBlocker,
            other => Self::External(other.to_string()),
        })
    }

    pub fn is_builtin(&self, builtin: &str) -> bool {
        self.namespace().is_none() && self.as_str() == builtin
    }

    pub fn is_read_only(&self) -> bool {
        matches!(
            self,
            Self::ReadFile
                | Self::ListFiles
                | Self::Glob
                | Self::Grep
                | Self::GitStatus
                | Self::RunScript
                | Self::TaskList
                | Self::WorkflowReadMessages
                | Self::WorkflowListTasks
                | Self::GetGoal
                | Self::AskUserQuestion
                | Self::RequestUserInput
                | Self::ListMcpResources
                | Self::ListMcpResourceTemplates
                | Self::ReadMcpResource
                | Self::ListSkills
                | Self::ReadSkill
                | Self::MemoryRead
                | Self::MemoryWrite
                | Self::HistorySearch
                | Self::Alarm
                | Self::Schedule
                | Self::ScheduleNotesWrite
                | Self::ScheduleNothingToReport
        )
    }
}

fn parse_namespaced_tool(value: &str) -> Option<(&str, &str)> {
    let (namespace, name) = value.rsplit_once("__")?;
    if !namespace.is_empty() && !name.is_empty() {
        Some((namespace, name))
    } else {
        None
    }
}

impl Serialize for ToolName {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ToolName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::from_str(&value)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown tool name: {value}")))
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ToolCapability {
    FsRead,
    FsList,
    FsSearch,
    FsWrite,
    ShellExecute,
    ComputerUse,
    GitInspect,
    NetworkSearch,
    AgentDelegate,
    WorkflowRun,
    TaskRead,
    TaskControl,
    PlanUpdate,
    Alarm,
    Memory,
    ScheduleRunState,
    GoalUpdate,
    UserInputRequest,
    PermissionRequest,
    McpResourceRead,
    SkillRead,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapabilitySet {
    capabilities: Vec<ToolCapability>,
}

impl CapabilitySet {
    pub fn new(capabilities: Vec<ToolCapability>) -> Self {
        Self { capabilities }
    }

    pub fn read_only_fs() -> Self {
        Self::new(vec![ToolCapability::FsRead])
    }

    pub fn filesystem_write() -> Self {
        Self::new(vec![ToolCapability::FsWrite])
    }

    pub fn shell_execute() -> Self {
        Self::new(vec![ToolCapability::ShellExecute])
    }

    pub fn network_search() -> Self {
        Self::new(vec![ToolCapability::NetworkSearch])
    }

    pub fn agent_delegate() -> Self {
        Self::new(vec![ToolCapability::AgentDelegate])
    }

    pub fn contains(&self, capability: ToolCapability) -> bool {
        self.capabilities.contains(&capability)
    }

    pub fn is_read_only(&self) -> bool {
        self.is_read_only_with_network(false)
    }

    pub fn is_read_only_or_network_search(&self) -> bool {
        self.is_read_only_with_network(true)
    }

    fn is_read_only_with_network(&self, allow_network: bool) -> bool {
        !self.capabilities.is_empty()
            && self.capabilities.iter().all(|capability| {
                (allow_network && *capability == ToolCapability::NetworkSearch)
                    || matches!(
                        capability,
                        ToolCapability::FsRead
                            | ToolCapability::FsList
                            | ToolCapability::FsSearch
                            | ToolCapability::GitInspect
                            | ToolCapability::TaskRead
                            | ToolCapability::PlanUpdate
                            | ToolCapability::Memory
                            | ToolCapability::Alarm
                            | ToolCapability::ScheduleRunState
                            | ToolCapability::GoalUpdate
                            | ToolCapability::UserInputRequest
                            | ToolCapability::McpResourceRead
                            | ToolCapability::SkillRead
                    )
            })
    }

    pub fn action_kind(&self) -> ActionKind {
        if self.contains(ToolCapability::ComputerUse) {
            ActionKind::Computer
        } else if self.contains(ToolCapability::ShellExecute) {
            ActionKind::Shell
        } else if self.contains(ToolCapability::FsWrite)
            || self.contains(ToolCapability::TaskControl)
            || self.contains(ToolCapability::PermissionRequest)
        {
            ActionKind::Write
        } else if self.contains(ToolCapability::NetworkSearch) {
            ActionKind::Network
        } else if self.contains(ToolCapability::AgentDelegate)
            || self.contains(ToolCapability::WorkflowRun)
        {
            ActionKind::Agent
        } else {
            ActionKind::Read
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ToolExposure {
    Direct,
    Deferred,
    ModelOnly,
    Hidden,
}

impl ToolExposure {
    pub fn is_model_visible(self) -> bool {
        matches!(self, Self::Direct | Self::ModelOnly)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RendererHint {
    FileRead,
    FileList,
    FileSearch,
    Shell,
    Write,
    Network,
    Agent,
    State,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultSemantics {
    Standard,
    EmptyIsSuccess,
    NoMatchesIsSuccess,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InterruptSemantics {
    CooperativeCancel,
    WaitForTerminal,
    DetachAndObserve,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplaySemantics {
    SafeToRetry,
    IdempotentWithKey,
    IndeterminateAfterStart,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ToolControlSemantics {
    pub interrupt: InterruptSemantics,
    pub replay: ReplaySemantics,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolResultKind {
    #[default]
    Success,
    /// Started but not terminated; distinct from both success and failure.
    Running,
    Empty,
    NoMatches,
    Truncated,
    PermissionDenied,
    InvalidInput,
    RuntimeError,
    Cancelled,
    Indeterminate,
}

impl ToolResultKind {
    pub fn success() -> Self {
        Self::Success
    }

    pub fn is_success(&self) -> bool {
        *self == Self::Success
    }

    pub fn status(self) -> ToolStatus {
        match self {
            Self::Success | Self::Empty | Self::NoMatches | Self::Truncated => {
                ToolStatus::Completed
            }
            Self::Running => ToolStatus::Running,
            Self::PermissionDenied => ToolStatus::Denied,
            Self::InvalidInput | Self::RuntimeError => ToolStatus::Failed,
            Self::Cancelled => ToolStatus::Cancelled,
            Self::Indeterminate => ToolStatus::Indeterminate,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ToolSpec {
    pub name: ToolName,
    pub aliases: Vec<ToolName>,
    pub description: String,
    pub input_schema: serde_json::Value,
    pub output_schema: Option<serde_json::Value>,
    pub capabilities: CapabilitySet,
    pub exposure: ToolExposure,
    pub result_semantics: ResultSemantics,
    pub interrupt_semantics: InterruptSemantics,
    pub replay_semantics: ReplaySemantics,
    pub renderer: RendererHint,
    pub concurrent_safe: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ToolRequest {
    pub id: String,
    pub name: ToolName,
    pub action: ActionKind,
    pub target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_arguments: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStatus {
    /// The side effect started and has not terminated yet.
    ///
    /// A command that is still executing must never be reported as completed or
    /// successful: `exit_code` stays empty and the caller keeps observing it.
    Running,
    Completed,
    Failed,
    Denied,
    NotImplemented,
    Cancelled,
    Indeterminate,
}

impl ToolStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Denied => "denied",
            Self::NotImplemented => "not_implemented",
            Self::Cancelled => "cancelled",
            Self::Indeterminate => "indeterminate",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FileChangePreview {
    Patch {
        text: String,
    },
    UnifiedDiff {
        text: String,
        truncated: bool,
    },
    Omitted {
        path: String,
        max_input_bytes: usize,
    },
}

impl FileChangePreview {
    pub fn patch_diff(&self) -> Option<&str> {
        match self {
            Self::Patch { text } => Some(text),
            _ => None,
        }
    }

    pub fn display_text(&self) -> String {
        match self {
            Self::UnifiedDiff { text, .. } | Self::Patch { text } => text.clone(),
            Self::Omitted {
                path,
                max_input_bytes,
            } => {
                format!("[Diff preview omitted for {path}: input exceeds {max_input_bytes} bytes]")
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolTerminalSource {
    #[default]
    Observed,
    CompatibilityRepair,
}

impl ToolTerminalSource {
    fn is_observed(&self) -> bool {
        *self == Self::Observed
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolInvocationStarted {
    Yes,
    No,
    #[default]
    Unknown,
}

impl ToolInvocationStarted {
    fn is_unknown(&self) -> bool {
        *self == Self::Unknown
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct McpToolLoad {
    pub server: String,
    pub names: std::collections::BTreeSet<String>,
}

#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ToolTerminal {
    pub status: ToolStatus,
    pub error: Option<String>,
    pub exit_code: Option<i32>,
    pub truncated: bool,
    #[serde(
        default = "ToolResultKind::success",
        skip_serializing_if = "ToolResultKind::is_success"
    )]
    pub kind: ToolResultKind,
    #[serde(
        default,
        rename = "terminal_source",
        skip_serializing_if = "ToolTerminalSource::is_observed"
    )]
    pub source: ToolTerminalSource,
    #[serde(
        default,
        rename = "invocation_started",
        skip_serializing_if = "ToolInvocationStarted::is_unknown"
    )]
    pub started: ToolInvocationStarted,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spill: Option<Box<ToolOutputSpill>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp_tool_load: Option<McpToolLoad>,
}

impl ToolTerminal {
    pub fn try_from_parts(
        status: ToolStatus,
        error: Option<String>,
        exit_code: Option<i32>,
        truncated: bool,
        kind: Option<ToolResultKind>,
        source: ToolTerminalSource,
        started: ToolInvocationStarted,
    ) -> Result<Self, String> {
        let kind = kind.unwrap_or_else(|| default_kind_for_status(status));
        if !terminal_status_matches_kind(status, kind) {
            return Err(format!(
                "tool terminal status '{}' conflicts with result kind '{kind:?}'",
                status.as_str()
            ));
        }
        Ok(Self {
            status,
            error,
            exit_code,
            truncated,
            kind,
            source,
            started,
            spill: None,
            mcp_tool_load: None,
        })
    }

    fn new(
        status: ToolStatus,
        error: Option<String>,
        exit_code: Option<i32>,
        truncated: bool,
        kind: ToolResultKind,
        source: ToolTerminalSource,
        started: ToolInvocationStarted,
    ) -> Self {
        Self::try_from_parts(
            status,
            error,
            exit_code,
            truncated,
            Some(kind),
            source,
            started,
        )
        .expect("tool terminal constructors use matching status and result kind")
    }
}

#[derive(Deserialize)]
struct ToolTerminalWire {
    status: ToolStatus,
    error: Option<String>,
    exit_code: Option<i32>,
    truncated: bool,
    #[serde(default)]
    kind: Option<ToolResultKind>,
    #[serde(default, rename = "terminal_source")]
    source: ToolTerminalSource,
    #[serde(default, rename = "invocation_started")]
    started: ToolInvocationStarted,
    #[serde(default)]
    spill: Option<Box<ToolOutputSpill>>,
    mcp_tool_load: Option<McpToolLoad>,
}

impl<'de> Deserialize<'de> for ToolTerminal {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = ToolTerminalWire::deserialize(deserializer)?;
        Self::try_from_parts(
            wire.status,
            wire.error,
            wire.exit_code,
            wire.truncated,
            wire.kind,
            wire.source,
            wire.started,
        )
        .map(|mut terminal| {
            terminal.spill = wire.spill;
            terminal.mcp_tool_load = wire.mcp_tool_load;
            terminal
        })
        .map_err(serde::de::Error::custom)
    }
}

fn default_kind_for_status(status: ToolStatus) -> ToolResultKind {
    match status {
        ToolStatus::Running => ToolResultKind::Running,
        ToolStatus::Completed => ToolResultKind::Success,
        ToolStatus::Failed | ToolStatus::NotImplemented => ToolResultKind::RuntimeError,
        ToolStatus::Denied => ToolResultKind::PermissionDenied,
        ToolStatus::Cancelled => ToolResultKind::Cancelled,
        ToolStatus::Indeterminate => ToolResultKind::Indeterminate,
    }
}

fn terminal_status_matches_kind(status: ToolStatus, kind: ToolResultKind) -> bool {
    status == kind.status()
        || matches!(
            (status, kind),
            (ToolStatus::NotImplemented, ToolResultKind::RuntimeError)
        )
}

/// Paid calls a tool made to a service that bills them apart from tokens. A
/// tool reports what it was billed for; the runtime prices it into the cost
/// estimate and the cost budget when the call returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ToolServiceUsage {
    /// DeepSeek Search API requests that returned results.
    pub deepseek_searches: u32,
    /// DeepSeek Fetch API requests that returned a page.
    pub deepseek_fetches: u32,
    /// Pages DeepSeek OCR recognized for this call.
    pub deepseek_ocr_pages: u32,
}

impl ToolServiceUsage {
