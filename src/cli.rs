use std::path::PathBuf;

use clap::{ArgGroup, Parser, Subcommand, ValueEnum};
use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::config::{OutputFormat, ProviderKind};

#[derive(Debug, Parser)]
#[command(name = "deepanvil")]
#[command(version)]
#[command(about = "DeepAnvil: a DeepSeek-native terminal coding agent.")]
pub struct Cli {
    /// Resume a saved conversation in TUI mode; omit the selector to open the picker.
    #[arg(long, num_args = 0..=1, default_missing_value = "")]
    resume: Option<String>,

    /// Fork a saved conversation in TUI mode by ID, prefix, or 'latest'.
    #[arg(long, alias = "fork-session")]
    fork: Option<String>,

    /// Continue the latest saved conversation in TUI mode.
    #[arg(long = "continue", alias = "last")]
    continue_latest: bool,

    /// Show the TUI session picker at startup.
    #[arg(long, hide = true)]
    session_picker: bool,

    /// Model to use (overrides config file and DEEPANVIL_MODEL (or DEEPANVIL_MODEL) env).
    #[arg(short = 'm', long)]
    model: Option<String>,

    /// Approval mode (new TUI default: full-auto), 'server' for JSON-RPC, or 'acp' for Agent Client Protocol.
    #[arg(long = "mode", alias = "approval-mode")]
    mode: Option<String>,

    /// Enable Full Access (full-auto), including host shell execution, for this session.
    #[arg(long, conflicts_with_all = ["mode", "plan"])]
    yolo: bool,

    /// Use read-only plan mode for this session.
    #[arg(long, conflicts_with_all = ["mode", "yolo"])]
    plan: bool,

    /// API key to use (overrides config file and DEEPANVIL_API_KEY (or DEEPANVIL_API_KEY) env).
    #[arg(long)]
    api_key: Option<String>,

    /// API base URL (overrides config file and DEEPANVIL_BASE_URL (or DEEPANVIL_BASE_URL) env).
    #[arg(long)]
    base_url: Option<String>,

    /// Workspace directory.
    #[arg(short = 'C', long, visible_alias = "cd")]
    cwd: Option<PathBuf>,

    /// Provider implementation (internal, for testing).
    #[arg(long, value_enum, hide = true)]
    provider: Option<ProviderKind>,

    #[command(subcommand)]
    command: Option<Command>,

    /// Prompt to run in the interactive TUI.
    prompt: Vec<String>,
}

#[derive(Debug, Subcommand)]
enum Command {
    #[command(hide = true)]
    ComputerUseDriver,
    /// Inspect local configuration, trust, home migration, and sandbox readiness without network access.
    Doctor(DoctorArgs),
    /// Move the default DeepAnvil home to DeepAnvil, repair it, or roll back the move.
    Migrate(MigrateArgs),
    /// Inspect disk usage and optionally prune archived sessions.
    Storage(StorageArgs),
    /// Restore files and/or the conversation of a saved session to an earlier turn.
    Rewind(RewindArgs),
    /// Run a task and emit events.
    Exec(ExecArgs),
    /// Serve the JSON-RPC app protocol over standard input and output.
    AppServer(ProtocolArgs),
    /// Serve Agent Client Protocol over standard input and output.
    Acp(ProtocolArgs),
    /// Run and inspect local workflows.
    Workflow(WorkflowArgs),
    /// Inspect or update folder trust.
    Trust(TrustArgs),
    /// Add, list, show, remove, log in to, or log out of MCP servers in the user config.
    Mcp(McpArgs),
    /// Serve shared ACP sessions on a restricted local socket (Unix).
    Daemon(DaemonArgs),
    /// Bridge standard ACP stdio to a running local daemon (Unix).
    AcpBridge(AcpBridgeArgs),
    /// Attach the TUI or a headless prompt to a daemon-owned session (Unix).
    Attach(AttachArgs),
    /// Execute a persisted async subagent task.
    #[command(hide = true)]
    SubagentWorker(SubagentWorkerArgs),
}

#[derive(Debug, Parser)]
struct ProtocolArgs {
    /// Workspace directory.
    #[arg(short = 'C', long, visible_alias = "cd")]
    cwd: Option<PathBuf>,
    /// Model to use (overrides config file and DEEPANVIL_MODEL (or DEEPANVIL_MODEL) env).
    #[arg(short = 'm', long)]
    model: Option<String>,
    /// API key to use (overrides config file and DEEPANVIL_API_KEY (or DEEPANVIL_API_KEY) env).
    #[arg(long)]
    api_key: Option<String>,
    /// API base URL (overrides config file and DEEPANVIL_BASE_URL (or DEEPANVIL_BASE_URL) env).
    #[arg(long)]
    base_url: Option<String>,
    /// Provider implementation (internal, for testing).
    #[arg(long, value_enum, hide = true)]
    provider: Option<ProviderKind>,
}

#[derive(Debug, Parser)]
struct DaemonArgs {
    /// Local Unix socket; defaults to ~/.deepanvil/acp/daemon.sock.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// The only workspace accepted by this daemon.
    #[arg(short = 'C', long, visible_alias = "cd")]
    cwd: Option<PathBuf>,
}

#[derive(Debug, Parser)]
struct AcpBridgeArgs {
    /// Local Unix socket; defaults to ~/.deepanvil/acp/daemon.sock.
    #[arg(long)]
    socket: Option<PathBuf>,
}

#[derive(Debug, Parser)]
struct AttachArgs {
    /// Exact session ID, or 'new' to create a daemon-owned session.
    session: String,
    /// Local Unix socket; defaults to ~/.deepanvil/acp/daemon.sock.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Workspace, which must match the daemon.
    #[arg(short = 'C', long, visible_alias = "cd")]
    cwd: Option<PathBuf>,
    /// Run a non-interactive prompt instead of opening the TUI; permission requests are denied.
    #[arg(long = "exec", value_name = "PROMPT")]
    prompt: Option<String>,
}

#[derive(Debug, Parser)]
struct StorageArgs {
    /// Target bytes across session transcripts and image assets.
    #[arg(long)]
    max_bytes: Option<u64>,
    /// Remove archived sessions older than this many days.
    #[arg(long)]
    older_than_days: Option<u64>,
    /// Include the conversations of recurring tasks' runs
    #[arg(long)]
    include_scheduled_runs: bool,
    /// Apply the explicit policy. Without this flag, only preview candidates.
    #[arg(long)]
    apply: bool,
}

fn kept_scheduled_runs_line(count: usize) -> String {
    let suffix = if count == 1 { "" } else { "s" };
    format!(
        "Kept {count} conversation{suffix} of recurring tasks' runs (--include-scheduled-runs to include them)."
    )
}

#[derive(Debug, Parser)]
struct RewindArgs {
    /// Session id, prefix, or 'latest'. Defaults to the most recent session.
    #[arg(value_name = "SESSION_ID")]
    session: Option<String>,

    /// Use the most recent saved session (explicit alias of the default).
    #[arg(long)]
    last: bool,

    /// Restore the state at this persisted message id (default: the latest user message).
    #[arg(long = "at", value_name = "MESSAGE_ID")]
    at: Option<String>,

    /// What to restore: files, conversation, or both.
    #[arg(long, value_enum, default_value_t = RewindModeArg::Both)]
    mode: RewindModeArg,

    /// Show the restore plan without changing any file or the transcript.
    #[arg(long)]
    dry_run: bool,

    /// Print the stable JSON report.
    #[arg(long)]
    json: bool,

    /// Overwrite files that changed outside tracked tool writes.
    #[arg(long)]
    force: bool,

    /// Roll back an interrupted restore journal by operation id.
    #[arg(long, value_name = "OP_ID")]
    rollback: Option<String>,

    /// Remove checkpoint blobs that no retained snapshot references.
    #[arg(long)]
    prune: bool,
}

impl RewindArgs {
    fn into_request(self) -> deepanvil_runtime::command::rewind::RewindCommandRequest {
        deepanvil_runtime::command::rewind::RewindCommandRequest {
            session: self.session,
            last: self.last,
            at: self.at,
            mode: self.mode.into(),
            dry_run: self.dry_run,
            json: self.json,
            force: self.force,
            rollback: self.rollback,
            prune: self.prune,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum RewindModeArg {
    /// Restore files and truncate the conversation.
    Both,
    /// Restore files only.
    Code,
    /// Truncate the conversation only.
    Conversation,
    /// Summarize the conversation from the target onward (not implemented yet).
    SummarizeFrom,
    /// Summarize the conversation up to the target (not implemented yet).
    SummarizeUpTo,
}

impl From<RewindModeArg> for deepanvil_core::rewind::RewindMode {
    fn from(value: RewindModeArg) -> Self {
        match value {
            RewindModeArg::Both => Self::Both,
            RewindModeArg::Code => Self::Code,
            RewindModeArg::Conversation => Self::Conversation,
            RewindModeArg::SummarizeFrom => Self::SummarizeFrom,
            RewindModeArg::SummarizeUpTo => Self::SummarizeUpTo,
        }
    }
}

#[derive(Debug, Parser)]
struct DoctorArgs {
    /// Workspace directory to inspect.
    #[arg(short = 'C', long, visible_alias = "cd")]
    cwd: Option<PathBuf>,

    /// Output format: text (human-readable) or json (stable machine-readable report).
    #[arg(long, value_enum, default_value_t = DoctorFormatArg::Text)]
    format: DoctorFormatArg,

    /// Output the stable JSON report (shorthand for --format json).
    #[arg(long, conflicts_with = "format")]
    json: bool,

    /// Also check the API key with the provider (one GET /models request; not billed).
    #[arg(long)]
    online: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum DoctorFormatArg {
    Json,
    Text,
}

#[derive(Debug, Parser)]
struct MigrateArgs {
    /// Proceed without asking for confirmation.
    #[arg(long)]
    yes: bool,

    /// Preview the plan without changing either home.
    #[arg(long)]
    dry_run: bool,

    /// Move the home back to ~/.deepanvil.
    #[arg(long)]
    rollback: bool,
}

impl From<MigrateArgs> for deepanvil_runtime::command::migrate::MigrateRequest {
    fn from(args: MigrateArgs) -> Self {
        Self {
            yes: args.yes,
            dry_run: args.dry_run,
            rollback: args.rollback,
        }
    }
}

#[derive(Debug, Parser)]
// Keep the nested usage canonical because clap's static override cannot inherit the launch name.
#[command(
    override_usage = "deepanvil exec [OPTIONS] [PROMPT]...\n       deepanvil exec [OPTIONS] <COMMAND> [ARGS]"
)]
struct ExecArgs {
    /// Resume a saved conversation as a non-interactive session.
    #[command(subcommand)]
    command: Option<ExecCommand>,

    #[command(flatten)]
    options: ExecOptions,

    /// Resume a saved conversation by ID, prefix, or 'latest'.
    #[arg(long)]
    resume: Option<String>,

    /// Restore the resumed conversation only up to this persisted message id.
    #[arg(long = "resume-at", value_name = "MESSAGE_ID")]
    resume_at: Option<String>,

    /// Fork a saved conversation by ID, prefix, or 'latest'.
    #[arg(long, alias = "fork-session")]
    fork: Option<String>,

    /// Continue from the latest saved conversation.
    #[arg(long = "continue", alias = "last")]
    continue_latest: bool,

    /// Do not write this run to local history.
    #[arg(long)]
    no_history: bool,

    /// Write local history even when using machine-readable jsonl output.
    #[arg(long)]
    save_history: bool,

    /// Prompt to execute.
    prompt: Vec<String>,
}

// Keep values from exec and exec resume separate until they can be checked.
// Clap global arguments overwrite their parent values during propagation.
#[derive(Debug, Default, Parser)]
struct ExecOptions {
    /// Output format: text (default, human-readable) or jsonl (machine-readable).
    #[arg(long, value_enum)]
    output_format: Option<OutputFormatArg>,

    /// Output one JSON object per event (shorthand for --output-format jsonl).
    #[arg(long, conflicts_with = "output_format")]
    json: bool,

    /// Workspace directory.
    #[arg(id = "exec_cwd", short = 'C', long = "cwd", visible_alias = "cd")]
    cwd: Option<PathBuf>,

    /// Approval policy for tool actions.
    #[arg(long = "mode", alias = "approval-mode", value_enum)]
    approval_mode: Option<ApprovalMode>,

    /// Enable Full Access (full-auto), including host shell execution, for this run.
    #[arg(id = "exec_yolo", long = "yolo", conflicts_with_all = ["approval_mode", "exec_plan"])]
    yolo: bool,

    /// Use read-only plan mode for this run.
    #[arg(id = "exec_plan", long = "plan", conflicts_with_all = ["approval_mode", "exec_yolo"])]
    plan: bool,

    /// Model to use (overrides config file and DEEPANVIL_MODEL (or DEEPANVIL_MODEL) env).
    #[arg(id = "exec_model", short = 'm', long = "model")]
    model: Option<String>,

    /// API key to use (overrides config file and DEEPANVIL_API_KEY (or DEEPANVIL_API_KEY) env).
    #[arg(id = "exec_api_key", long = "api-key")]
    api_key: Option<String>,

    /// API base URL (overrides config file and DEEPANVIL_BASE_URL (or DEEPANVIL_BASE_URL) env).
    #[arg(id = "exec_base_url", long = "base-url")]
    base_url: Option<String>,

    /// Optional verifier command to run after completion.
    #[arg(long)]
    verifier: Option<String>,

    /// Maximum number of model turns for this run (unlimited by default).
    #[arg(long)]
    max_turns: Option<u32>,

    /// Maximum number of tool calls for this run (unlimited by default).
    #[arg(long)]
    max_tool_calls: Option<u32>,

    /// Maximum estimated cost in USD for this run (unlimited by default).
    #[arg(long)]
    max_cost_usd: Option<f64>,

    /// Maximum wall-clock time in seconds for this run (unlimited by default).
    #[arg(long)]
    max_wall_time_secs: Option<u64>,

    /// Maximum estimated USD budget for this run (legacy alias of
    /// --max-cost-usd).
    #[arg(long, hide = true)]
    max_budget: Option<f64>,

    /// Provider implementation (internal, for testing).
    #[arg(id = "exec_provider", long = "provider", value_enum, hide = true)]
    provider: Option<ProviderKind>,
}

#[derive(Debug, Subcommand)]
enum ExecCommand {
    /// Resume a saved conversation by ID, prefix, or 'latest'.
    Resume(ExecResumeArgs),
}

#[derive(Debug, Parser)]
struct ExecResumeArgs {
    #[command(flatten)]
    options: ExecOptions,

    /// Session id, prefix, or 'latest' to resume. Omit with --last to pick the most recent.
    #[arg(value_name = "SESSION_ID", required_unless_present = "last")]
    session_id: Option<String>,

    /// Continue the most recent recorded session.
    #[arg(long)]
    last: bool,

    /// Restore the resumed conversation only up to this persisted message id.
    #[arg(long = "resume-at", value_name = "MESSAGE_ID")]
    resume_at: Option<String>,

    /// Prompt to execute.
    prompt: Vec<String>,
}

#[derive(Debug, Parser)]
struct WorkflowArgs {
    #[command(subcommand)]
    command: WorkflowCommand,
}

#[derive(Debug, Parser)]
struct TrustArgs {
    /// Trust action.
    #[arg(value_enum, default_value_t = TrustAction::Show)]
    action: TrustAction,

    /// Folder to inspect or update.
    #[arg(short = 'C', long, visible_alias = "cd")]
    cwd: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum TrustAction {
    Show,
    Add,
    Remove,
}

#[derive(Debug, Parser)]
#[command(subcommand_required = true, arg_required_else_help = true)]
struct McpArgs {
    #[command(subcommand)]
    command: McpCommand,
}

#[derive(Debug, Subcommand)]
enum McpCommand {
    /// Add an MCP server to the user config.
    Add(McpAddArgs),
    /// List MCP servers in the user config.
    List(McpListArgs),
    /// Show one MCP server's configuration.
    Get(McpGetArgs),
    /// Remove an MCP server from the user config.
    Remove(McpRemoveArgs),
    /// Log in to a remote MCP server with OAuth.
    Login(McpLoginArgs),
    /// Log out of a remote MCP server, deleting its saved login.
    Logout(McpLogoutArgs),
}

// `--header`, `--bearer-token-env-var`, `--client-id`, and `--callback-port`
// are documented as requiring `--url` but cannot use clap's `requires`
// attribute for it: clap does not evaluate `requires` for an argument that
// is itself a member of an `ArgGroup` (here, `url`), so it would silently
// never fire. `deepanvil_runtime::command::mcp::build_server` is the real
// enforcement point.
#[derive(Debug, Parser)]
#[command(group(
    ArgGroup::new("mcp_add_target")
        .required(true)
        .args(["url", "command"]),
))]
struct McpAddArgs {
    /// MCP server name.
    name: String,

    /// Environment variable to set for a stdio server, as KEY=VALUE (repeatable).
    #[arg(short = 'e', long = "env", conflicts_with = "url")]
    env: Vec<String>,

    /// Remote server URL.
    #[arg(long)]
    url: Option<String>,

    /// Remote transport: http or sse (default http).
    #[arg(long)]
    transport: Option<String>,

    /// HTTP header to send to a remote server, as 'Name: value' (repeatable).
    /// Requires --url.
    #[arg(long = "header")]
    header: Vec<String>,

    /// Environment variable holding a bearer token for a remote server.
    /// Requires --url.
    #[arg(long)]
    bearer_token_env_var: Option<String>,

    /// OAuth client id for a remote server. Requires --url.
    #[arg(long)]
    client_id: Option<String>,

    /// Local OAuth redirect callback port for a remote server. Requires
    /// --url.
    #[arg(long)]
    callback_port: Option<u16>,

    /// Stdio server command and its arguments.
    #[arg(last = true)]
    command: Vec<String>,
}

#[derive(Debug, Parser)]
struct McpListArgs {
    /// Output a JSON array instead of text.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Parser)]
struct McpGetArgs {
    /// MCP server name.
    name: String,

    /// Output a JSON object instead of text.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Parser)]
struct McpRemoveArgs {
    /// MCP server name.
    name: String,
}

#[derive(Debug, Parser)]
struct McpLoginArgs {
    /// MCP server name.
    name: String,
}

#[derive(Debug, Parser)]
struct McpLogoutArgs {
    /// MCP server name.
    name: String,
}

impl McpArgs {
    fn into_request(self) -> deepanvil_runtime::command::mcp::McpCommandRequest {
        use deepanvil_runtime::command::mcp::McpCommandRequest;

        match self.command {
            McpCommand::Add(args) => McpCommandRequest::Add(args.into()),
            McpCommand::List(args) => McpCommandRequest::List { json: args.json },
            McpCommand::Get(args) => McpCommandRequest::Get {
                name: args.name,
                json: args.json,
            },
            McpCommand::Remove(args) => McpCommandRequest::Remove { name: args.name },
            McpCommand::Login(args) => McpCommandRequest::Login { name: args.name },
            McpCommand::Logout(args) => McpCommandRequest::Logout { name: args.name },
        }
    }
}

impl From<McpAddArgs> for deepanvil_runtime::command::mcp::McpAddRequest {
    fn from(args: McpAddArgs) -> Self {
        Self {
            name: args.name,
            transport: args.transport,
            env: args.env,
            url: args.url,
            headers: args.header,
            bearer_token_env_var: args.bearer_token_env_var,
            client_id: args.client_id,
            callback_port: args.callback_port,
            command: args.command,
        }
    }
}

#[derive(Debug, Subcommand)]
enum WorkflowCommand {
    /// Launch a workflow script or named workflow.
    Run(WorkflowRunArgs),
    /// List persisted workflow runs for the current project.
    List(WorkflowListArgs),
    /// Show a persisted workflow run by task id.
    Show { task_id: String },
    /// Show a saved workflow source by name.
    Source { name: String },
    /// Request stop for a workflow task.
    Stop { task_id: String },
    /// Request pause for a workflow task.
    Pause { task_id: String },
    /// Resume a paused workflow run.
    Resume { run_id: String },
    /// Clone a persisted workflow run as an editable draft.
    Clone { run_id: String },
    /// Restart failed agents from a persisted workflow run.
    RestartFailed { run_id: String },
    /// Restart one workflow phase while reusing cached results from other phases.
    RestartPhase { run_id: String, phase: String },
    #[command(hide = true)]
    Worker(WorkflowWorkerArgs),
}

#[derive(Debug, Default, Parser)]
struct WorkflowListArgs {
    /// Filter by workflow name.
    #[arg(long)]
    name: Option<String>,

    /// Filter by workflow run id.
    #[arg(long = "run-id")]
    run_id: Option<String>,

    /// Filter by workflow status, such as running, failed, or completed.
    #[arg(long)]
    status: Option<String>,
}

#[derive(Debug, Parser)]
struct WorkflowRunArgs {
    /// Workspace directory.
    #[arg(short = 'C', long, visible_alias = "cd")]
    cwd: Option<PathBuf>,

    /// Provider implementation (internal, for testing).
    #[arg(long, value_enum, default_value_t = ProviderKind::DeepSeek, hide = true)]
    provider: ProviderKind,

    /// Model to use (overrides config file and DEEPANVIL_MODEL (or DEEPANVIL_MODEL) env).
    #[arg(short = 'm', long)]
    model: Option<String>,

    /// API key to use (overrides config file and DEEPANVIL_API_KEY (or DEEPANVIL_API_KEY) env).
    #[arg(long)]
    api_key: Option<String>,

    /// API base URL (overrides config file and DEEPANVIL_BASE_URL (or DEEPANVIL_BASE_URL) env).
    #[arg(long)]
    base_url: Option<String>,

    /// Workflow arguments as JSON.
    #[arg(long)]
    args: Option<String>,

    /// Resume cached agent calls from a prior workflow run id.
    #[arg(long = "resume-from-run-id")]
    resume_from_run_id: Option<String>,

    /// Workflow script path or named workflow.
    script_or_name: String,
}

#[derive(Debug, Parser)]
struct WorkflowWorkerArgs {
    /// Product version inherited from the parent executable.
    #[arg(long, hide = true, default_value = env!("CARGO_PKG_VERSION"))]
    app_version: String,

    /// Workspace directory.
    #[arg(long)]
    cwd: PathBuf,

    /// Provider implementation (internal, for testing).
    #[arg(long, value_enum, default_value_t = ProviderKind::DeepSeek, hide = true)]
    provider: ProviderKind,

    /// Model to use (overrides config file and DEEPANVIL_MODEL (or DEEPANVIL_MODEL) env).
    #[arg(short = 'm', long)]
    model: Option<String>,

    /// API key to use (overrides config file and DEEPANVIL_API_KEY (or DEEPANVIL_API_KEY) env).
    #[arg(long)]
    api_key: Option<String>,

    /// Read the API key once from stdin (internal worker handoff).
    #[arg(long, hide = true)]
    api_key_stdin: bool,

    /// API base URL (overrides config file and DEEPANVIL_BASE_URL (or DEEPANVIL_BASE_URL) env).
    #[arg(long)]
    base_url: Option<String>,

    /// Persisted workflow session identifier.
    #[arg(long)]
    session_id: String,

    /// Session directory selected by the workflow launcher.
    #[arg(long, hide = true)]
    session_dir: Option<PathBuf>,

    /// Full workflow input payload as JSON.
    #[arg(long)]
    input_json: String,
}

impl WorkflowArgs {
    /// Build the workflow request, folding in the global `--cwd` so every workflow
    /// subcommand resolves against the workspace the user asked for.
    fn into_request(
        self,
        global_cwd: Option<PathBuf>,
    ) -> deepanvil_runtime::workflow::command::WorkflowCommandRequest {
        let args = self;
        let global_cwd = global_cwd;
        use deepanvil_runtime::workflow::command::{
            WorkflowCommandRequest, WorkflowListRequest, WorkflowRunRequest, WorkflowWorkerRequest,
        };

        match args.command {
            WorkflowCommand::Run(args) => WorkflowCommandRequest::Run(WorkflowRunRequest {
                app_version: env!("CARGO_PKG_VERSION").to_string(),
                cwd: args.cwd.or(global_cwd.clone()),
                provider: args.provider,
                model: args.model,
                api_key: args.api_key,
                base_url: args.base_url,
                args: args.args,
                resume_from_run_id: args.resume_from_run_id,
                script_or_name: args.script_or_name,
            }),
            WorkflowCommand::List(args) => WorkflowCommandRequest::List(WorkflowListRequest {
                name: args.name,
                run_id: args.run_id,
                status: args.status,
            }),
            WorkflowCommand::Show { task_id } => WorkflowCommandRequest::Show { task_id },
            WorkflowCommand::Source { name } => WorkflowCommandRequest::Source {
                name,
                cwd: global_cwd.clone(),
            },
            WorkflowCommand::Stop { task_id } => WorkflowCommandRequest::Stop { task_id },
            WorkflowCommand::Pause { task_id } => WorkflowCommandRequest::Pause { task_id },
            WorkflowCommand::Resume { run_id } => WorkflowCommandRequest::Resume { run_id },
            WorkflowCommand::Clone { run_id } => WorkflowCommandRequest::Clone { run_id },
            WorkflowCommand::RestartFailed { run_id } => WorkflowCommandRequest::Restart {
                run_id,
                phase: None,
                app_version: env!("CARGO_PKG_VERSION").to_string(),
            },
            WorkflowCommand::RestartPhase { run_id, phase } => WorkflowCommandRequest::Restart {
                run_id,
                phase: Some(phase),
                app_version: env!("CARGO_PKG_VERSION").to_string(),
            },
            WorkflowCommand::Worker(args) => {
                WorkflowCommandRequest::Worker(WorkflowWorkerRequest {
                    app_version: args.app_version,
                    cwd: args.cwd,
                    provider: args.provider,
                    model: args.model,
                    api_key: args.api_key,
                    api_key_stdin: args.api_key_stdin,
                    base_url: args.base_url,
                    session_id: args.session_id,
                    session_dir: args.session_dir,
                    input_json: args.input_json,
                })
            }
        }
    }
}

#[derive(Debug, Parser)]
struct SubagentWorkerArgs {
    /// Product version inherited from the parent executable.
    #[arg(long, hide = true, default_value = env!("CARGO_PKG_VERSION"))]
    app_version: String,

    /// Workspace directory where the parent async task was launched.
    #[arg(long)]
    cwd: PathBuf,

    /// Workspace directory where the child agent should execute.
    #[arg(long)]
    child_cwd: PathBuf,

