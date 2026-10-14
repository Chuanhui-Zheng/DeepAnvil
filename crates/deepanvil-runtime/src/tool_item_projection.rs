pub(crate) use deepanvil_core::thread_item_projection::{
    ProjectedPersistedMessageThreadItem, ProjectedUserMessageThreadItem,
};
use serde::Serialize;
use serde_json::{Value, json};

pub(crate) fn mcp_tool_parts(tool: &str) -> Option<(String, String)> {
    let rest = tool.strip_prefix("mcp__")?;
    let (server, local_tool) = rest.rsplit_once("__")?;
    Some((server.to_string(), local_tool.to_string()))
}

pub(crate) fn parse_json_or_null(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap_or(Value::Null)
}

pub(crate) fn mcp_result_from_content(content: &str) -> Value {
    match serde_json::from_str::<Value>(content) {
        Ok(value) if value.is_object() => json!({
            "content": value.get("content").cloned().unwrap_or_else(|| {
                json!([{ "type": "text", "text": content }])
            }),
            "structuredContent": value.get("structuredContent").cloned().unwrap_or(Value::Null),
            "_meta": value.get("_meta").cloned().unwrap_or(Value::Null),
        }),
        _ => json!({
            "content": [{ "type": "text", "text": content }],
            "structuredContent": Value::Null,
            "_meta": Value::Null,
        }),
    }
}

pub(crate) fn mcp_tool_started_item(
    id: impl Into<String>,
    server: impl Into<String>,
    tool: impl Into<String>,
    arguments: Value,
) -> Value {
    ProjectedThreadItem::from(ProjectedMcpToolThreadItem::started(
        id, server, tool, arguments,
    ))
    .into_value()
}

pub(crate) fn dynamic_tool_started_item(
    id: impl Into<String>,
    tool: impl Into<String>,
    arguments: Value,
) -> Value {
    ProjectedThreadItem::from(ProjectedDynamicToolThreadItem::started(id, tool, arguments))
        .into_value()
}

pub(crate) fn mcp_tool_completed_item(
    id: impl Into<String>,
    server: impl Into<String>,
    tool: impl Into<String>,
    status: impl Into<String>,
    arguments: Value,
    result: Value,
    error: Value,
) -> Value {
    ProjectedThreadItem::from(ProjectedMcpToolThreadItem::completed(
        ProjectedMcpToolCompletion {
            id: id.into(),
            server: server.into(),
            tool: tool.into(),
            status: status.into(),
            arguments,
            result,
            error,
        },
    ))
    .into_value()
}

pub(crate) fn dynamic_tool_completed_item(
    id: impl Into<String>,
    tool: impl Into<String>,
    status: impl Into<String>,
    arguments: Value,
    content_items: Value,
    success: bool,
    error: Value,
) -> Value {
    ProjectedThreadItem::from(ProjectedDynamicToolThreadItem::completed(
        ProjectedDynamicToolCompletion {
            id: id.into(),
            tool: tool.into(),
            status: status.into(),
            arguments,
            content_items,
            success,
            error,
        },
    ))
    .into_value()
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub(crate) enum ProjectedThreadItem {
    UserMessage(ProjectedUserMessageThreadItem),
    PersistedMessage(ProjectedPersistedMessageThreadItem),
    CommandExecution(ProjectedCommandExecutionThreadItem),
    McpTool(ProjectedMcpToolThreadItem),
    DynamicTool(ProjectedDynamicToolThreadItem),
    FileChange(ProjectedFileChangeThreadItem),
    Workflow(ProjectedWorkflowThreadItem),
}

impl ProjectedThreadItem {
    pub(crate) fn into_value(self) -> Value {
        serde_json::to_value(self).expect("projected thread item serializes")
    }
}

impl From<ProjectedUserMessageThreadItem> for ProjectedThreadItem {
    fn from(item: ProjectedUserMessageThreadItem) -> Self {
        Self::UserMessage(item)
    }
}

impl From<ProjectedPersistedMessageThreadItem> for ProjectedThreadItem {
    fn from(item: ProjectedPersistedMessageThreadItem) -> Self {
        Self::PersistedMessage(item)
    }
}

impl From<ProjectedCommandExecutionThreadItem> for ProjectedThreadItem {
    fn from(item: ProjectedCommandExecutionThreadItem) -> Self {
        Self::CommandExecution(item)
    }
}

impl From<ProjectedMcpToolThreadItem> for ProjectedThreadItem {
    fn from(item: ProjectedMcpToolThreadItem) -> Self {
        Self::McpTool(item)
    }
}

impl From<ProjectedDynamicToolThreadItem> for ProjectedThreadItem {
    fn from(item: ProjectedDynamicToolThreadItem) -> Self {
        Self::DynamicTool(item)
    }
}

impl From<ProjectedFileChangeThreadItem> for ProjectedThreadItem {
    fn from(item: ProjectedFileChangeThreadItem) -> Self {
        Self::FileChange(item)
    }
}

impl From<ProjectedWorkflowThreadItem> for ProjectedThreadItem {
    fn from(item: ProjectedWorkflowThreadItem) -> Self {
        Self::Workflow(item)
    }
}

pub(crate) fn persisted_message_thread_item(item: ProjectedPersistedMessageThreadItem) -> Value {
    ProjectedThreadItem::from(item).into_value()
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectedToolCallCompletion {
    pub(crate) status: String,
    pub(crate) command_status: Value,
    pub(crate) arguments: Value,
    pub(crate) result: Value,
    pub(crate) command_error: Value,
    pub(crate) mcp_error: Value,
    pub(crate) dynamic_error: Value,
    pub(crate) content_items: Value,
    pub(crate) success: bool,
    pub(crate) aggregated_output: Value,
    pub(crate) exit_code: Value,
    pub(crate) truncated: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ProjectedToolCallItem {
    CommandExecution {
        id: String,
        tool: String,
        command: Option<String>,
    },
    McpTool {
        id: String,
        server: String,
        tool: String,
    },
    DynamicTool {
        id: String,
        tool: String,
    },
}

impl ProjectedToolCallItem {
    pub(crate) fn command_execution(
        id: impl Into<String>,
        tool: impl Into<String>,
        command: Option<impl Into<String>>,
    ) -> Self {
        Self::CommandExecution {
            id: id.into(),
            tool: tool.into(),
            command: command.map(Into::into),
        }
    }

    pub(crate) fn mcp_tool(
        id: impl Into<String>,
        server: impl Into<String>,
        tool: impl Into<String>,
    ) -> Self {
        Self::McpTool {
            id: id.into(),
            server: server.into(),
            tool: tool.into(),
        }
    }

    pub(crate) fn dynamic_tool(id: impl Into<String>, tool: impl Into<String>) -> Self {
        Self::DynamicTool {
            id: id.into(),
            tool: tool.into(),
        }
    }

    pub(crate) fn started_item(&self, arguments: Value) -> Value {
        match self {
            Self::CommandExecution { id, tool, command } => {
                command_execution_started_item(id.clone(), tool.clone(), command.clone())
            }
            Self::McpTool { id, server, tool } => {
                mcp_tool_started_item(id.clone(), server.clone(), tool.clone(), arguments)
            }
            Self::DynamicTool { id, tool } => {
                dynamic_tool_started_item(id.clone(), tool.clone(), arguments)
            }
        }
    }

    pub(crate) fn completed_item(self, completion: ProjectedToolCallCompletion) -> Value {
        match self {
            Self::CommandExecution { id, tool, command } => command_execution_completed_item(
                id,
                tool,
                command,
                completion.command_status,
                completion.aggregated_output,
                completion.command_error,
                completion.exit_code,
                completion.truncated,
            ),
            Self::McpTool { id, server, tool } => mcp_tool_completed_item(
                id,
                server,
                tool,
                completion.status,
                completion.arguments,
                completion.result,
                completion.mcp_error,
            ),
            Self::DynamicTool { id, tool } => dynamic_tool_completed_item(
                id,
                tool,
                completion.status,
                completion.arguments,
                completion.content_items,
                completion.success,
                completion.dynamic_error,
            ),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectedMcpToolCompletion {
    id: String,
    server: String,
    tool: String,
    status: String,
    arguments: Value,
    result: Value,
    error: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type")]
pub(crate) enum ProjectedMcpToolThreadItem {
    #[serde(rename = "mcpToolCall")]
    Started {
        id: String,
        server: String,
        tool: String,
        status: String,
        arguments: Value,
        result: Value,
        error: Value,
    },
    #[serde(rename = "mcpToolCall")]
    Completed {
        id: String,
        server: String,
        tool: String,
        status: String,
        arguments: Value,
        result: Value,
        error: Value,
    },
}

impl ProjectedMcpToolThreadItem {
    pub(crate) fn started(
        id: impl Into<String>,
        server: impl Into<String>,
        tool: impl Into<String>,
        arguments: Value,
    ) -> Self {
        Self::Started {
            id: id.into(),
            server: server.into(),
            tool: tool.into(),
            status: "in_progress".to_string(),
            arguments,
            result: Value::Null,
            error: Value::Null,
        }
    }

    pub(crate) fn completed(completion: ProjectedMcpToolCompletion) -> Self {
        Self::Completed {
            id: completion.id,
            server: completion.server,
            tool: completion.tool,
            status: completion.status,
            arguments: completion.arguments,
            result: completion.result,
            error: completion.error,
        }
    }

    #[cfg(test)]
    pub(crate) fn into_value(self) -> Value {
        serde_json::to_value(self).expect("projected mcp tool thread item serializes")
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectedDynamicToolCompletion {
    id: String,
    tool: String,
    status: String,
    arguments: Value,
    content_items: Value,
    success: bool,
    error: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type")]
pub(crate) enum ProjectedDynamicToolThreadItem {
    #[serde(rename = "dynamicToolCall")]
    Started {
        id: String,
        namespace: Value,
        tool: String,
        status: String,
        arguments: Value,
        #[serde(rename = "contentItems")]
        content_items: Value,
        success: Value,
        error: Value,
    },
    #[serde(rename = "dynamicToolCall")]
    Completed {
        id: String,
        namespace: Value,
        tool: String,
        status: String,
        arguments: Value,
        #[serde(rename = "contentItems")]
        content_items: Value,
        success: bool,
        error: Value,
    },
}

impl ProjectedDynamicToolThreadItem {
    pub(crate) fn started(
        id: impl Into<String>,
        tool: impl Into<String>,
        arguments: Value,
    ) -> Self {
        Self::Started {
            id: id.into(),
            namespace: Value::Null,
            tool: tool.into(),
            status: "in_progress".to_string(),
            arguments,
            content_items: Value::Null,
            success: Value::Null,
            error: Value::Null,
        }
    }

    pub(crate) fn completed(completion: ProjectedDynamicToolCompletion) -> Self {
        Self::Completed {
            id: completion.id,
            namespace: Value::Null,
            tool: completion.tool,
            status: completion.status,
            arguments: completion.arguments,
            content_items: completion.content_items,
            success: completion.success,
            error: completion.error,
        }
    }

    #[cfg(test)]
    pub(crate) fn into_value(self) -> Value {
        serde_json::to_value(self).expect("projected dynamic tool thread item serializes")
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectedFileChangeCompletion {
    id: String,
    path: Option<String>,
    kind: String,
    status: Value,
    diff: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectedFileChangeItem {
    id: String,
    path: Option<String>,
    kind: String,
}

impl ProjectedFileChangeItem {
    pub(crate) fn new(
        id: impl Into<String>,
        path: Option<impl Into<String>>,
        kind: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            path: path.map(Into::into),
            kind: kind.into(),
        }
    }

    pub(crate) fn started_item(&self, diff: Value) -> Value {
        file_change_started_item(self.id.clone(), self.path.clone(), self.kind.clone(), diff)
    }

    pub(crate) fn completed_item(self, status: Value, diff: Value) -> Value {
        file_change_completed_item(self.id, self.path, self.kind, status, diff)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct ProjectedFileChange {
    path: Option<String>,
    kind: String,
    diff: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type")]
pub(crate) enum ProjectedFileChangeThreadItem {
    #[serde(rename = "fileChange")]
    Started {
        id: String,
        status: Value,
        changes: Vec<ProjectedFileChange>,
    },
    #[serde(rename = "fileChange")]
    Completed {
        id: String,
        status: Value,
        changes: Vec<ProjectedFileChange>,
    },
}

impl ProjectedFileChangeThreadItem {
    pub(crate) fn started(
        id: impl Into<String>,
        path: Option<impl Into<String>>,
        kind: impl Into<String>,
        diff: Value,
    ) -> Self {
        Self::Started {
            id: id.into(),
            status: Value::from("inProgress"),
            changes: vec![ProjectedFileChange {
                path: path.map(Into::into),
                kind: kind.into(),
                diff,
            }],
        }
    }

    pub(crate) fn completed(completion: ProjectedFileChangeCompletion) -> Self {
        Self::Completed {
            id: completion.id,
            status: completion.status,
            changes: vec![ProjectedFileChange {
                path: completion.path,
                kind: completion.kind,
                diff: completion.diff,
            }],
        }
    }

    #[cfg(test)]
    pub(crate) fn into_value(self) -> Value {
        serde_json::to_value(self).expect("projected file change thread item serializes")
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectedWorkflowCompletion {
    id: String,
    task_id: String,
    workflow_name: String,
    status: String,
    result: Value,
    error: Value,
    task: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectedWorkflowItem {
    id: String,
    task_id: String,
    workflow_name: String,
    task: Value,
    status: String,
    result: Value,
}

impl ProjectedWorkflowItem {
    pub(crate) fn started(
        id: impl Into<String>,
        task_id: impl Into<String>,
        workflow_name: impl Into<String>,
        task: Value,
    ) -> Self {
        Self {
            id: id.into(),
            task_id: task_id.into(),
            workflow_name: workflow_name.into(),
            task,
            status: "running".to_string(),
            result: Value::Null,
        }
    }

    pub(crate) fn started_item(&self) -> Value {
        workflow_started_item(
            self.id.clone(),
            self.task_id.clone(),
            self.workflow_name.clone(),
            self.task.clone(),
        )
    }

    pub(crate) fn record_result(&mut self, result: Value, task: Value) {
        self.result = result;
        self.task = task;
        self.status = "completed".to_string();
    }

    pub(crate) fn record_completed(&mut self, task: Value) {
        self.task = task;
        self.status = "completed".to_string();
    }

    pub(crate) fn fill_task_if_missing(&mut self, task: Value) {
        if self.task.is_null() {
            self.task = task;
        }
    }

    pub(crate) fn completed_item(self, status: impl Into<String>, error: Value) -> Value {
        workflow_completed_item(
            self.id,
            self.task_id,
            self.workflow_name,
            status,
            self.result,
            error,
            self.task,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "type")]
pub(crate) enum ProjectedWorkflowThreadItem {
    #[serde(rename = "workflow")]
    Started {
        id: String,
        #[serde(rename = "workflowName")]
        workflow_name: String,
        #[serde(rename = "taskId")]
        task_id: String,
        status: String,
        task: Value,
    },
    #[serde(rename = "workflow")]
    Completed {
        id: String,
        #[serde(rename = "workflowName")]
        workflow_name: String,
        #[serde(rename = "taskId")]
        task_id: String,
        status: String,
        result: Value,
        error: Value,
        task: Value,
    },
}

impl ProjectedWorkflowThreadItem {
    pub(crate) fn started(
        id: impl Into<String>,
        task_id: impl Into<String>,
        workflow_name: impl Into<String>,
        task: Value,
    ) -> Self {
        Self::Started {
            id: id.into(),
            workflow_name: workflow_name.into(),
            task_id: task_id.into(),
            status: "running".to_string(),
            task,
        }
    }

    pub(crate) fn completed(completion: ProjectedWorkflowCompletion) -> Self {
        Self::Completed {
            id: completion.id,
            workflow_name: completion.workflow_name,
            task_id: completion.task_id,
            status: completion.status,
            result: completion.result,
            error: completion.error,
            task: completion.task,
        }
    }

    #[cfg(test)]
    pub(crate) fn into_value(self) -> Value {
        serde_json::to_value(self).expect("projected workflow thread item serializes")
    }
}

pub(crate) fn user_message_item(content: impl Into<String>) -> Value {
    ProjectedThreadItem::from(ProjectedUserMessageThreadItem::new(content)).into_value()
}

pub(crate) fn command_execution_started_item(
    id: impl Into<String>,
    tool: impl Into<String>,
    command: Option<impl Into<String>>,
) -> Value {
    ProjectedThreadItem::from(ProjectedCommandExecutionThreadItem::started(
        id, tool, command,
    ))
    .into_value()
}

pub(crate) fn command_execution_completed_item(
    id: impl Into<String>,
    tool: impl Into<String>,
    command: Option<impl Into<String>>,
    status: Value,
    aggregated_output: Value,
    error: Value,
    exit_code: Value,
    truncated: Value,
) -> Value {
    ProjectedThreadItem::from(ProjectedCommandExecutionThreadItem::completed(
        ProjectedCommandExecutionCompletion {
            id: id.into(),
            tool: tool.into(),
            command: command.map(Into::into),
            status,
            aggregated_output,
            error,
            exit_code,
            truncated,
        },
    ))
    .into_value()
}

#[derive(Clone, Debug, PartialEq)]
