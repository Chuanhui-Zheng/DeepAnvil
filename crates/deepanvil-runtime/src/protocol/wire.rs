use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::server::{
    ActivePermissionProfile, AdditionalWorkingDirectory, PermissionProfileOverride,
    PermissionRuleValue, PermissionUpdate,
};
use crate::shell_session::ShellTerminalMode;
use crate::thread_store::{SortDirection, ThreadListFilters, ThreadSortKey, TurnItemsView};

use super::command_exec::{
    CommandEnvOverrides, CommandExecOptions, command_args_from_wire, command_cwd_from_wire,
    command_exec_options_from_params, command_is_argv_from_wire, command_text_from_wire,
};
use super::permissions::{
    PermissionGrantScope, PermissionResponseDecision, RequestPermissionProfile,
};
use super::shell::shell_terminal_mode_from_params;
use super::thread::{
    parse_items_view, parse_sort_direction_asc_default, parse_sort_direction_desc_default,
    parse_thread_list_filters, parse_thread_sort_key,
};
use super::turn::{prompt_from_turn_start_params, turn_start_input_from_params};

#[derive(Clone, Debug, PartialEq)]
pub struct Submission {
    pub id: Value,
    pub op: ClientOp,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
/// A response accepted by the JSONL `user_input/respond` method.
pub enum UserInputResponse {
    /// Cancel the pending request.
    Cancel,
    /// Answer the legacy single-question request.
    Answer(String),
    /// Submit answers keyed by questionnaire question ID.
    Submitted {
        answers: Vec<UserInputQuestionAnswer>,
    },
    /// Return a conversational clarification instead of questionnaire answers.
    Chat(String),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// One JSONL questionnaire answer bound to its stable question ID.
pub struct UserInputQuestionAnswer {
    /// The question ID from the emitted `questions` array.
    pub question_id: String,
    /// One answer for single-select/free-text, or multiple selected labels.
    pub answers: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientOp {
    Submit {
        thread_id: Option<String>,
        prompt: String,
        permissions: PermissionProfileOverride,
    },
    SubmitWithMentions {
        thread_id: Option<String>,
        prompt: String,
        bindings: crate::mentions::MentionBindings,
        permissions: PermissionProfileOverride,
    },
    ThreadStart {
        runtime_workspace_roots: Option<Vec<PathBuf>>,
    },
    ThreadResume {
        thread_id: String,
        permissions: PermissionProfileOverride,
    },
    ThreadFork {
        thread_id: String,
        permissions: PermissionProfileOverride,
    },
    ThreadRead {
        thread_id: String,
        include_messages: bool,
        include_turns: bool,
    },
    ThreadList {
        cursor: Option<String>,
        sort_key: ThreadSortKey,
        sort_direction: SortDirection,
        search_term: Option<String>,
        limit: usize,
        filters: ThreadListFilters,
    },
    ThreadSearch {
        query: String,
        cursor: Option<String>,
        sort_key: ThreadSortKey,
        sort_direction: SortDirection,
        include_archived: bool,
        limit: usize,
    },
    ThreadTurnsList {
        thread_id: String,
        cursor: Option<String>,
        sort_direction: SortDirection,
        items_view: TurnItemsView,
        limit: usize,
    },
    ThreadItemsList {
        thread_id: String,
        turn_id: Option<String>,
        cursor: Option<String>,
        sort_direction: SortDirection,
        limit: usize,
    },
    ThreadMetadataUpdate {
        thread_id: String,
        title: Option<String>,
    },
    ThreadQueue {
        thread_id: String,
        action: crate::prompt_queue::PromptQueueAction,
    },
    TurnInterrupt {
        thread_id: Option<String>,
        turn_id: String,
    },
    TurnResume {
        thread_id: Option<String>,
        turn_id: String,
    },
    TurnSteer {
        thread_id: Option<String>,
        turn_id: String,
        input: String,
    },
    PermissionRespond {
        request_id: String,
        decision: PermissionResponseDecision,
        scope: PermissionGrantScope,
        permissions: RequestPermissionProfile,
        strict_auto_review: bool,
    },
    UserInputRespond {
        request_id: String,
        response: UserInputResponse,
    },
    McpElicitationRespond {
        request_id: String,
        accepted: bool,
        content_json: Option<Value>,
    },
    ShellStart {
        thread_id: Option<String>,
        command: String,
        description: Option<String>,
        terminal: crate::shell_session::ShellTerminalMode,
    },
    ShellCapabilities,
    ShellWrite {
        shell_id: String,
        input: String,
    },
    ShellUpdate {
        shell_id: String,
        description: Option<String>,
    },
    ShellClose {
        shell_id: String,
    },
    ShellResize {
        shell_id: String,
        cols: u16,
        rows: u16,
    },
    ShellList,
    ShellRead {
        shell_id: String,
        timeout_ms: u64,
        output_bytes_cap: Option<usize>,
    },
    ShellKill {
        shell_id: String,
    },
    CommandExec {
        thread_id: Option<String>,
        command: Vec<String>,
        command_is_argv: bool,
        process_id: Option<String>,
        cwd: Option<PathBuf>,
        env: CommandEnvOverrides,
        options: CommandExecOptions,
        terminal: crate::shell_session::ShellTerminalMode,
    },
    CommandExecList,
    CommandExecWrite {
        process_id: String,
        delta_base64: Option<String>,
        close_stdin: bool,
    },
    CommandExecRead {
        process_id: String,
        timeout_ms: u64,
        output_bytes_cap: Option<usize>,
    },
    CommandExecResize {
        process_id: String,
        cols: u16,
        rows: u16,
    },
    CommandExecTerminate {
        process_id: String,
    },
    FuzzyFileSearchSessionStart {
        session_id: String,
        roots: Vec<PathBuf>,
        exclude: Vec<String>,
        respect_gitignore: bool,
        result_limit: usize,
    },
    FuzzyFileSearchSessionUpdate {
        session_id: String,
        query: String,
    },
    FuzzyFileSearchSessionStop {
        session_id: String,
    },
    MentionSearchSessionStart {
        session_id: String,
        thread_id: String,
        exclude: Vec<String>,
        respect_gitignore: bool,
        result_limit: usize,
    },
    MentionSearchSessionUpdate {
        session_id: String,
        query: String,
    },
    MentionSearchSessionStop {
        session_id: String,
    },
}

#[derive(Debug, PartialEq)]
pub struct DecodeError {
    pub id: Value,
    pub message: String,
}

#[derive(Debug, Deserialize)]
struct WireSubmission {
    id: Value,
    op: Option<String>,
    method: Option<String>,
    prompt: Option<String>,
    params: Option<WireParams>,
}

#[derive(Debug, Deserialize)]
pub(super) struct WireParams {
    #[serde(rename = "threadId")]
    pub(super) thread_id: Option<String>,
    #[serde(rename = "turnId", default)]
    pub(super) turn_id: Option<String>,
    #[serde(rename = "requestId", default)]
    pub(super) request_id: Option<String>,
    #[serde(default)]
    pub(super) decision: Option<PermissionResponseDecision>,
    #[serde(default)]
    pub(super) scope: Option<PermissionGrantScope>,
    #[serde(default)]
    pub(super) permissions: Option<RequestPermissionProfile>,
    #[serde(rename = "strictAutoReview", default)]
    pub(super) strict_auto_review: bool,
    #[serde(default)]
    pub(super) cursor: Option<String>,
    #[serde(rename = "includeMessages", default)]
    pub(super) include_messages: bool,
    #[serde(rename = "includeTurns", default)]
    pub(super) include_turns: bool,
    #[serde(default)]
    pub(super) limit: Option<usize>,
    #[serde(rename = "sortDirection", default)]
    pub(super) sort_direction: Option<String>,
    #[serde(rename = "sortKey", default)]
    pub(super) sort_key: Option<String>,
    #[serde(rename = "itemsView", default)]
    pub(super) items_view: Option<String>,
    #[serde(default)]
    pub(super) archived: Option<bool>,
    #[serde(rename = "modelProviders", default)]
    pub(super) model_providers: Option<Vec<String>>,
    #[serde(default)]
    pub(super) model: Option<CwdOrModelFilter>,
    #[serde(default)]
    pub(super) cwd: Option<CwdOrModelFilter>,
    #[serde(default)]
    pub(super) env: Option<CommandEnvOverrides>,
    #[serde(rename = "parentThreadId", default)]
    pub(super) parent_thread_id: Option<String>,
    #[serde(rename = "ancestorThreadId", default)]
    pub(super) ancestor_thread_id: Option<String>,
    #[serde(rename = "searchTerm", default)]
    pub(super) search_term: Option<String>,
    #[serde(default)]
    pub(super) title: Option<String>,
    #[serde(rename = "expectedRevision", default)]
    pub(super) expected_revision: Option<u64>,
    #[serde(rename = "queueId", default)]
    pub(super) queue_id: Option<String>,
    #[serde(rename = "orderedIds", default)]
    pub(super) ordered_ids: Vec<String>,
    #[serde(rename = "shellId", default)]
    pub(super) shell_id: Option<String>,
    #[serde(default)]
    pub(super) command: Option<WireCommandParam>,
    #[serde(rename = "processId", default)]
    pub(super) process_id: Option<String>,
    #[serde(rename = "deltaBase64", default)]
    pub(super) delta_base64: Option<String>,
    #[serde(rename = "closeStdin", default)]
    pub(super) close_stdin: bool,
    #[serde(default)]
    pub(super) size: Option<WireTerminalSize>,
    #[serde(default)]
    pub(super) description: Option<String>,
    #[serde(default)]
    pub(super) pty: bool,
    #[serde(default)]
    pub(super) tty: bool,
    #[serde(rename = "terminalMode", default)]
    pub(super) terminal_mode: Option<String>,
    #[serde(default)]
    pub(super) cols: Option<u16>,
    #[serde(default)]
    pub(super) rows: Option<u16>,
    #[serde(default)]
    pub(super) input: Option<WireInputParam>,
    #[serde(default)]
    pub(super) answer: Option<String>,
    #[serde(default)]
    pub(super) answers: Option<Vec<UserInputQuestionAnswer>>,
    #[serde(default)]
    pub(super) chat: Option<String>,
    #[serde(default)]
    pub(super) accepted: bool,
    #[serde(rename = "contentJson", default)]
    pub(super) content_json: Option<Value>,
    #[serde(rename = "timeoutMs", default)]
    pub(super) timeout_ms: Option<i64>,
    #[serde(rename = "streamStdin", default)]
    pub(super) stream_stdin: bool,
    #[serde(rename = "streamStdoutStderr", default)]
    pub(super) stream_stdout_stderr: bool,
    #[serde(rename = "outputBytesCap", default)]
    pub(super) output_bytes_cap: Option<u64>,
    #[serde(rename = "disableOutputCap", default)]
    pub(super) disable_output_cap: bool,
    #[serde(rename = "disableTimeout", default)]
    pub(super) disable_timeout: bool,
    #[serde(rename = "sandboxPolicy", default)]
    pub(super) sandbox_policy: Option<Value>,
    #[serde(rename = "permissionProfile", default)]
    pub(super) permission_profile: Option<String>,
    #[serde(rename = "approvalMode", default)]
    approval_mode: Option<deepanvil_core::approval_types::ApprovalMode>,
    #[serde(rename = "approvalPolicy", default)]
    approval_policy: Option<AppServerApprovalPolicy>,
    #[serde(rename = "activePermissionProfile", default)]
    active_permission_profile: Option<ActivePermissionProfile>,
    #[serde(rename = "permissionRules", default)]
    permission_rules: Option<deepanvil_core::approval_rules::PermissionRules>,
    #[serde(rename = "permissionUpdates", default)]
    permission_updates: Vec<WirePermissionUpdate>,
    #[serde(rename = "runtimeWorkspaceRoots", default)]
    runtime_workspace_roots: Option<Vec<PathBuf>>,
    #[serde(rename = "sessionId", default)]
    session_id: Option<String>,
    #[serde(default)]
    roots: Option<Vec<PathBuf>>,
    #[serde(default)]
    query: Option<String>,
    #[serde(default)]
    exclude: Vec<String>,
    #[serde(rename = "respectGitignore", default = "default_true")]
    respect_gitignore: bool,
    #[serde(rename = "resultLimit", default)]
    result_limit: Option<usize>,
}

impl Default for WireParams {
    fn default() -> Self {
        serde_json::from_value(Value::Object(Default::default()))
            .expect("empty JSON object is valid wire params")
    }
}

fn default_true() -> bool {
    true
}

fn required_queue_revision(
    id: &Value,
    value: Option<u64>,
) -> Result<crate::prompt_queue::QueueRevision, DecodeError> {
    value
        .map(crate::prompt_queue::QueueRevision::from_u64)
        .ok_or_else(|| DecodeError {
            id: id.clone(),
            message: "thread/queue mutation params.expectedRevision is required".to_string(),
        })
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub(super) enum CwdOrModelFilter {
    One(String),
    Many(Vec<String>),
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(super) enum WireUserInput {
    Text {
        text: String,
    },
    Image {},
    LocalImage {},
    Skill {
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        path: Option<PathBuf>,
    },
    Mention {
        name: String,
        target: crate::mentions::MentionTarget,
        #[serde(default)]
        start: Option<usize>,
        #[serde(default)]
        end: Option<usize>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(super) enum WireInputParam {
    Items(Vec<WireUserInput>),
    Text(String),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub(super) enum WireCommandParam {
    Text(String),
    Args(Vec<String>),
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct WireTerminalSize {
    pub(super) cols: u16,
    pub(super) rows: u16,
}

impl Submission {
    pub fn decode(line: &str) -> Result<Self, DecodeError> {
        // Read the id from the raw value first: a type error in one params field must not
        // swallow the caller's request id, because clients correlate replies by it and would
        // otherwise wait for an answer that has already been sent under `id: null`.
        let raw = serde_json::from_str::<Value>(line).map_err(|error| DecodeError {
            id: Value::Null,
            message: format!("invalid request: {error}"),
        })?;
        let request_id = raw.get("id").cloned().unwrap_or(Value::Null);
        // Second parse (rather than `from_value`) so serde keeps reporting line/column.
        let wire = serde_json::from_str::<WireSubmission>(line).map_err(|error| DecodeError {
            id: request_id,
            message: format!("invalid request: {error}"),
        })?;
        match (wire.op.as_deref(), wire.method.as_deref()) {
            (Some("submit"), _) => Ok(Self {
                id: wire.id,
                op: ClientOp::Submit {
                    thread_id: None,
                    prompt: wire.prompt.unwrap_or_default(),
                    permissions: PermissionProfileOverride::default(),
                },
            }),
            (_, Some("thread/start")) => {
                let runtime_workspace_roots = wire
                    .params
                    .as_ref()
                    .and_then(|params| params.runtime_workspace_roots.clone())
                    .map(normalize_runtime_workspace_roots);
                Ok(Self {
                    id: wire.id,
                    op: ClientOp::ThreadStart {
                        runtime_workspace_roots,
                    },
                })
            }
            (_, Some("fuzzyFileSearch/sessionStart")) => Ok(Self {
                id: wire.id,
                op: ClientOp::FuzzyFileSearchSessionStart {
                    session_id: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.session_id.clone())
                        .unwrap_or_default(),
                    roots: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.roots.clone())
                        .map(normalize_runtime_workspace_roots)
                        .unwrap_or_default(),
                    exclude: wire
                        .params
                        .as_ref()
                        .map(|params| params.exclude.clone())
                        .unwrap_or_default(),
                    respect_gitignore: wire
                        .params
                        .as_ref()
                        .is_none_or(|params| params.respect_gitignore),
                    result_limit: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.result_limit)
                        .unwrap_or(12),
                },
            }),
            (_, Some("fuzzyFileSearch/sessionUpdate")) => Ok(Self {
                id: wire.id,
                op: ClientOp::FuzzyFileSearchSessionUpdate {
                    session_id: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.session_id.clone())
                        .unwrap_or_default(),
                    query: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.query.clone())
                        .unwrap_or_default(),
                },
            }),
            (_, Some("fuzzyFileSearch/sessionStop")) => Ok(Self {
                id: wire.id,
                op: ClientOp::FuzzyFileSearchSessionStop {
                    session_id: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.session_id.clone())
                        .unwrap_or_default(),
                },
            }),
            (_, Some("mention/search/start")) => Ok(Self {
                id: wire.id,
                op: ClientOp::MentionSearchSessionStart {
                    session_id: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.session_id.clone())
                        .unwrap_or_default(),
                    thread_id: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.thread_id.clone())
                        .unwrap_or_default(),
                    exclude: wire
                        .params
                        .as_ref()
                        .map(|params| params.exclude.clone())
                        .unwrap_or_default(),
                    respect_gitignore: wire
                        .params
                        .as_ref()
                        .is_none_or(|params| params.respect_gitignore),
                    result_limit: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.result_limit)
                        .unwrap_or(12),
                },
            }),
            (_, Some("mention/search/update")) => Ok(Self {
                id: wire.id,
                op: ClientOp::MentionSearchSessionUpdate {
                    session_id: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.session_id.clone())
                        .unwrap_or_default(),
                    query: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.query.clone())
                        .unwrap_or_default(),
                },
            }),
            (_, Some("mention/search/stop")) => Ok(Self {
                id: wire.id,
                op: ClientOp::MentionSearchSessionStop {
                    session_id: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.session_id.clone())
                        .unwrap_or_default(),
                },
            }),
            (_, Some("thread/resume")) => {
                let thread_id = wire
                    .params
                    .as_ref()
                    .and_then(|params| params.thread_id.clone())
                    .unwrap_or_default();
                let permissions = wire
                    .params
                    .as_ref()
                    .map(permission_profile_override)
                    .unwrap_or_default();
                Ok(Self {
                    id: wire.id,
                    op: ClientOp::ThreadResume {
                        thread_id,
                        permissions,
                    },
                })
            }
            (_, Some("thread/fork")) => {
                let thread_id = wire
                    .params
                    .as_ref()
                    .and_then(|params| params.thread_id.clone())
                    .unwrap_or_default();
                let permissions = wire
                    .params
                    .as_ref()
                    .map(permission_profile_override)
                    .unwrap_or_default();
                Ok(Self {
                    id: wire.id,
                    op: ClientOp::ThreadFork {
                        thread_id,
                        permissions,
                    },
                })
            }
            (_, Some("thread/read")) => {
                let thread_id = wire
                    .params
                    .as_ref()
                    .and_then(|params| params.thread_id.clone())
                    .unwrap_or_default();
                Ok(Self {
                    id: wire.id,
                    op: ClientOp::ThreadRead {
                        thread_id,
                        include_messages: wire
                            .params
                            .as_ref()
                            .map(|params| params.include_messages)
                            .unwrap_or(false),
                        include_turns: wire
                            .params
                            .as_ref()
                            .map(|params| params.include_turns)
                            .unwrap_or(false),
                    },
                })
            }
            (_, Some("thread/list")) => Ok(Self {
                id: wire.id,
                op: ClientOp::ThreadList {
                    cursor: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.cursor.clone()),
                    sort_direction: wire
                        .params
                        .as_ref()
                        .map(parse_sort_direction_desc_default)
                        .unwrap_or(SortDirection::Desc),
                    sort_key: wire
                        .params
                        .as_ref()
                        .map(parse_thread_sort_key)
                        .unwrap_or(ThreadSortKey::UpdatedAt),
                    search_term: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.search_term.clone()),
                    limit: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.limit)
                        .unwrap_or(50),
                    filters: wire
                        .params
                        .as_ref()
                        .map(parse_thread_list_filters)
                        .unwrap_or_default(),
                },
            }),
            (_, Some("thread/search")) => Ok(Self {
                id: wire.id,
                op: ClientOp::ThreadSearch {
                    query: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.search_term.clone())
                        .unwrap_or_default(),
                    cursor: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.cursor.clone()),
                    sort_key: wire
                        .params
                        .as_ref()
                        .map(parse_thread_sort_key)
                        .unwrap_or(ThreadSortKey::UpdatedAt),
                    sort_direction: wire
                        .params
                        .as_ref()
                        .map(parse_sort_direction_desc_default)
                        .unwrap_or(SortDirection::Desc),
                    include_archived: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.archived)
                        .unwrap_or(false),
                    limit: wire
                        .params
                        .as_ref()
                        .and_then(|params| params.limit)
                        .unwrap_or(50),
                },
            }),
            (_, Some("thread/turns/list")) => {
                let thread_id = wire
                    .params
                    .as_ref()
                    .and_then(|params| params.thread_id.clone())
                    .unwrap_or_default();
                Ok(Self {
                    id: wire.id,
                    op: ClientOp::ThreadTurnsList {
                        thread_id,
                        cursor: wire
                            .params
                            .as_ref()
                            .and_then(|params| params.cursor.clone()),
                        sort_direction: wire
                            .params
                            .as_ref()
                            .map(parse_sort_direction_asc_default)
                            .unwrap_or(SortDirection::Asc),
                        items_view: wire
                            .params
                            .as_ref()
                            .map(parse_items_view)
                            .unwrap_or(TurnItemsView::Full),
                        limit: wire
                            .params
                            .as_ref()
                            .and_then(|params| params.limit)
                            .unwrap_or(50),
                    },
                })
            }
            (_, Some("thread/items/list")) => {
                let thread_id = wire
                    .params
                    .as_ref()
                    .and_then(|params| params.thread_id.clone())
                    .unwrap_or_default();
                Ok(Self {
                    id: wire.id,
                    op: ClientOp::ThreadItemsList {
                        thread_id,
                        turn_id: wire
                            .params
                            .as_ref()
                            .and_then(|params| params.turn_id.clone()),
                        cursor: wire
                            .params
                            .as_ref()
                            .and_then(|params| params.cursor.clone()),
                        sort_direction: wire
                            .params
                            .as_ref()
                            .map(parse_sort_direction_asc_default)
                            .unwrap_or(SortDirection::Asc),
                        limit: wire
                            .params
                            .as_ref()
                            .and_then(|params| params.limit)
                            .unwrap_or(50),
                    },
                })
            }
            (_, Some("thread/metadata/update")) => {
                let thread_id = wire
                    .params
                    .as_ref()
                    .and_then(|params| params.thread_id.clone())
                    .unwrap_or_default();
                Ok(Self {
                    id: wire.id,
                    op: ClientOp::ThreadMetadataUpdate {
                        thread_id,
                        title: wire.params.and_then(|params| params.title),
                    },
                })
            }
            (
                _,
                Some(
                    method @ ("thread/queue/list"
                    | "thread/queue/add"
                    | "thread/queue/update"
                    | "thread/queue/delete"
                    | "thread/queue/reorder"
                    | "thread/queue/pause"
                    | "thread/queue/start"),
                ),
            ) => {
                let params = wire.params.unwrap_or_default();
                let parse_id = |value: Option<String>| {
                    crate::prompt_queue::QueuedSubmissionId::parse(value.unwrap_or_default())
                        .map_err(|message| DecodeError {
                            id: wire.id.clone(),
