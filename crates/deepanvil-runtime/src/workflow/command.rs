use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;
#[cfg(not(windows))]
use std::process::Stdio;
use std::time::SystemTime;

use deepanvil_core::capability::CapabilitySet;
use deepanvil_core::config::file::ConfigOverrides;
use deepanvil_core::config::{HistoryMode, OutputFormat, ProviderKind};
use deepanvil_core::execution_broker::{ExecutionBroker, LaunchError};
use deepanvil_core::workflow_types::{WorkflowInput, WorkflowRunState};
use deepanvil_platform::fs::{AtomicWritePolicy, atomic_write};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::command::config::{DesktopNotifications, RunConfigRequest, build_run_config};
use crate::tasks::TaskRegistry;
use crate::workflow::script::{find_saved_workflow, parse_workflow_meta};
use crate::workflow::state::{WorkflowStateStore, read_workflow_run_state};
use crate::workflow::{WorkflowDraftStore, WorkflowLaunchRequest, WorkflowRunner};

const MAX_WORKER_API_KEY_BYTES: u64 = 64 * 1024;
const MAX_WORKFLOW_LAUNCH_RECORD_BYTES: u64 = 1024 * 1024;

#[derive(Clone, Debug)]
pub struct WorkflowRunRequest {
    pub app_version: String,
    pub cwd: Option<PathBuf>,
    pub provider: ProviderKind,
    pub model: Option<String>,
    pub api_key: Option<String>,
    pub base_url: Option<String>,
    pub args: Option<String>,
    pub resume_from_run_id: Option<String>,
    pub script_or_name: String,
}

#[derive(Clone, Debug, Default)]
pub struct WorkflowListRequest {
    pub name: Option<String>,
    pub run_id: Option<String>,
    pub status: Option<String>,
}

#[derive(Clone, Debug)]
pub struct WorkflowWorkerRequest {
    pub app_version: String,
    pub cwd: PathBuf,
    pub provider: ProviderKind,
    pub model: Option<String>,
    pub api_key: Option<String>,
    pub api_key_stdin: bool,
    pub base_url: Option<String>,
    pub session_id: String,
    pub session_dir: Option<PathBuf>,
    pub input_json: String,
}

#[derive(Clone, Debug)]
pub enum WorkflowCommandRequest {
    Run(WorkflowRunRequest),
    List(WorkflowListRequest),
    Show {
        task_id: String,
    },
    Source {
        name: String,
        cwd: Option<PathBuf>,
    },
    Stop {
        task_id: String,
    },
    Pause {
        task_id: String,
    },
    Resume {
        run_id: String,
    },
    Clone {
        run_id: String,
    },
    Restart {
        run_id: String,
        phase: Option<String>,
        app_version: String,
    },
    Worker(WorkflowWorkerRequest),
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowListEntry {
    task_id: String,
    run_id: String,
    session_id: String,
    workflow_name: String,
    status: deepanvil_core::workflow_types::WorkflowRunStatus,
    cwd: String,
    total_agent_count: u32,
    final_summary: Option<String>,
    error: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowShowEntry {
    #[serde(flatten)]
    state: WorkflowRunState,
    session_id: String,
    run_dir: String,
    transcript_dir: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowSourceEntry {
    name: String,
    path: String,
    meta: deepanvil_core::workflow_types::WorkflowMeta,
    script: String,
}

struct PersistedWorkflowRun {
    session_id: String,
    state: WorkflowRunState,
    run_dir: PathBuf,
    state_mtime: Option<SystemTime>,
    legacy_api_key: Option<String>,
}

impl PersistedWorkflowRun {
    fn session_dir(&self) -> &Path {
        self.run_dir.parent().unwrap().parent().unwrap()
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowCliLaunchRecord {
    cwd: String,
    provider: ProviderKind,
    model: Option<String>,
    base_url: Option<String>,
    capabilities: CapabilitySet,
    input: WorkflowInput,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowControlResponse {
    status: &'static str,
    task_id: String,
    run_id: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowCloneResponse {
    status: &'static str,
    run_id: String,
    draft_id: String,
    workflow_name: String,
    script_path: String,
}

pub fn run(request: WorkflowCommandRequest) -> i32 {
    match request {
        WorkflowCommandRequest::Run(request) => run_workflow_command(request),
        WorkflowCommandRequest::List(request) => workflow_list_command(request),
        WorkflowCommandRequest::Show { task_id } => workflow_show_command(&task_id),
        WorkflowCommandRequest::Source { name, cwd } => workflow_source_command(&name, cwd),
        WorkflowCommandRequest::Stop { task_id } => workflow_stop_command(&task_id),
        WorkflowCommandRequest::Pause { task_id } => workflow_pause_command(&task_id),
        WorkflowCommandRequest::Resume { run_id } => workflow_resume_command(&run_id),
        WorkflowCommandRequest::Clone { run_id } => workflow_clone_command(&run_id),
        WorkflowCommandRequest::Restart {
            run_id,
            phase,
            app_version,
        } => workflow_restart_command(&run_id, phase, app_version),
        WorkflowCommandRequest::Worker(request) => run_workflow_worker(request),
    }
}

fn run_workflow_command(args: WorkflowRunRequest) -> i32 {
    let cwd = args
        .cwd
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
    let cwd = match std::path::absolute(cwd) {
        Ok(cwd) => cwd,
        Err(error) => {
            eprintln!("deepanvil: failed to resolve workflow workspace: {error}");
            return 1;
        }
    };
    let run_config = match build_workflow_run_config(
        &args.app_version,
        &cwd,
        args.provider,
        args.model.clone(),
        args.api_key.clone(),
        args.base_url.clone(),
    ) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("deepanvil: {error}");
            return 1;
        }
    };
    let workflow_args = match parse_optional_json_arg(args.args.as_deref()) {
        Ok(value) => value,
        Err(error) => {
            eprintln!("deepanvil: {error}");
            return 1;
        }
    };

    let input = workflow_input_for_launch(
        &cwd,
        &args.script_or_name,
        workflow_args,
        args.resume_from_run_id,
    );
    if let Some(run_id) = input.resume_from_run_id.as_deref() {
        eprintln!(
            "deepanvil: workflow resume from run '{run_id}' is only available inside the active DeepAnvil session that owns the workflow run"
        );
        return 1;
    }
    let session_id = format!("workflow-cli-{}", uuid::Uuid::new_v4());
    let session_dir = workflow_session_root(&cwd).join(&session_id);

    spawn_workflow_worker(
        &cwd,
        &session_dir,
        &session_id,
        &args.app_version,
        run_config.api_key,
        &WorkflowCliLaunchRecord {
            cwd: cwd.display().to_string(),
            provider: args.provider,
            model: args.model,
            base_url: args.base_url,
            capabilities: run_config.workflows.capabilities,
            input,
        },
    )
}

fn workflow_list_command(args: WorkflowListRequest) -> i32 {
    let cwd = std::env::current_dir().unwrap_or_default();
    let mut runs = match load_persisted_workflow_runs(&cwd) {
        Ok(runs) => runs,
        Err(error) => {
            eprintln!("deepanvil: failed to list workflows: {error}");
            return 1;
        }
    };
    runs.retain(|run| {
        args.name
            .as_ref()
            .is_none_or(|name| run.state.workflow_name.contains(name))
            && args
                .run_id
                .as_ref()
                .is_none_or(|run_id| run.state.run_id.contains(run_id))
            && args
                .status
                .as_ref()
                .is_none_or(|status| workflow_status_matches(run.state.status, status))
    });
    runs.sort_by(|left, right| {
        right
            .state_mtime
            .cmp(&left.state_mtime)
            .then_with(|| right.state.run_id.cmp(&left.state.run_id))
    });

    let entries = runs
        .into_iter()
        .map(|run| WorkflowListEntry {
            task_id: run.state.task_id,
            run_id: run.state.run_id,
            session_id: run.session_id,
            workflow_name: run.state.workflow_name,
            status: run.state.status,
            cwd: run.state.cwd,
            total_agent_count: run.state.total_agent_count,
            final_summary: run.state.final_summary,
            error: run.state.error,
        })
        .collect::<Vec<_>>();

    match print_json_stdout(&entries) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("deepanvil: failed to print workflow list: {error}");
            1
        }
    }
}

fn workflow_show_command(task_id: &str) -> i32 {
    let cwd = std::env::current_dir().unwrap_or_default();
    let run = match find_workflow_by_task_id(&cwd, task_id) {
        Ok(Some(run)) => run,
        Ok(None) => {
            eprintln!("deepanvil: workflow task '{task_id}' not found");
            return 1;
        }
        Err(error) => {
            eprintln!("deepanvil: failed to show workflow: {error}");
            return 1;
        }
    };

    let response = WorkflowShowEntry {
        session_id: run.session_id,
        transcript_dir: run.run_dir.join("transcripts").display().to_string(),
        run_dir: run.run_dir.display().to_string(),
        state: run.state,
    };

    match print_json_stdout(&response) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("deepanvil: failed to print workflow details: {error}");
            1
        }
    }
}

fn workflow_source_command(name: &str, cwd: Option<PathBuf>) -> i32 {
    // `--cwd` is the workspace; the process directory is only a fallback. The user workflow
    // directory comes from the active account home, the same place
    // the workflow worker resolves it from — otherwise `source` cannot show what `run` executes.
    let cwd = cwd
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_default();
    let config_dir = deepanvil_core::config::folder_trust::config_dir()
        .unwrap_or_else(|| deepanvil_core::project_dirs::project_state_dir(Path::new("")));
    let user_workflow_dir = config_dir.join("workflows");
    let path = match find_saved_workflow(&cwd, name, &user_workflow_dir) {
        Ok(path) => path,
        Err(error) => {
            eprintln!("deepanvil: workflow source '{name}': {error}");
            return 1;
        }
    };
    let script = match fs::read_to_string(&path) {
        Ok(script) => script,
        Err(error) => {
            eprintln!(
                "deepanvil: failed to read workflow source '{}': {error}",
                path.display()
            );
            return 1;
        }
    };
    let meta = match parse_workflow_meta(&script) {
        Ok(meta) => meta,
        Err(error) => {
            eprintln!(
                "deepanvil: failed to parse workflow source '{}': {error}",
                path.display()
            );
            return 1;
        }
    };

    match print_json_stdout(&WorkflowSourceEntry {
        name: name.to_string(),
        path: path.display().to_string(),
        meta,
        script,
    }) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("deepanvil: failed to print workflow source: {error}");
            1
        }
    }
}

fn workflow_stop_command(task_id: &str) -> i32 {
    let cwd = std::env::current_dir().unwrap_or_default();
    match find_workflow_by_task_id(&cwd, task_id) {
        Ok(Some(run)) => {
            if !matches!(
                run.state.status,
                deepanvil_core::workflow_types::WorkflowRunStatus::Queued
                    | deepanvil_core::workflow_types::WorkflowRunStatus::Running
                    | deepanvil_core::workflow_types::WorkflowRunStatus::Stopping
            ) {
                eprintln!(
                    "deepanvil: workflow task '{}' is not active (current status: {:?})",
                    task_id, run.state.status
                );
                return 1;
            }
            let store = WorkflowStateStore::new(run.run_dir.parent().unwrap().to_path_buf());
            if let Err(error) = store.request_stop(&run.state.run_id) {
                eprintln!("deepanvil: failed to request workflow stop: {error}");
                return 1;
            }
            match print_json_stdout(&WorkflowControlResponse {
                status: "stop_requested",
                task_id: run.state.task_id,
                run_id: run.state.run_id,
            }) {
                Ok(()) => 0,
                Err(error) => {
                    eprintln!("deepanvil: failed to print workflow stop response: {error}");
                    1
                }
            }
        }
        Ok(None) => {
            eprintln!("deepanvil: workflow task '{task_id}' not found");
            1
        }
        Err(error) => {
            eprintln!("deepanvil: failed to inspect workflow state: {error}");
            1
        }
    }
}

fn workflow_pause_command(task_id: &str) -> i32 {
    let cwd = std::env::current_dir().unwrap_or_default();
    match find_workflow_by_task_id(&cwd, task_id) {
        Ok(Some(run)) => {
            if !matches!(
                run.state.status,
                deepanvil_core::workflow_types::WorkflowRunStatus::Queued
                    | deepanvil_core::workflow_types::WorkflowRunStatus::Running
                    | deepanvil_core::workflow_types::WorkflowRunStatus::Paused
            ) {
                eprintln!(
                    "deepanvil: workflow task '{}' is not pausable (current status: {:?})",
                    task_id, run.state.status
                );
                return 1;
            }
            let store = WorkflowStateStore::new(run.run_dir.parent().unwrap().to_path_buf());
            if let Err(error) = store.request_pause(&run.state.run_id) {
                eprintln!("deepanvil: failed to request workflow pause: {error}");
                return 1;
            }
            match print_json_stdout(&WorkflowControlResponse {
                status: "pause_requested",
                task_id: run.state.task_id,
                run_id: run.state.run_id,
            }) {
                Ok(()) => 0,
                Err(error) => {
                    eprintln!("deepanvil: failed to print workflow pause response: {error}");
                    1
                }
            }
        }
        Ok(None) => {
            eprintln!("deepanvil: workflow task '{task_id}' not found");
            1
        }
        Err(error) => {
            eprintln!("deepanvil: failed to inspect workflow state: {error}");
            1
        }
    }
}

fn workflow_resume_command(run_id: &str) -> i32 {
    let cwd = std::env::current_dir().unwrap_or_default();
    match find_workflow_by_run_id(&cwd, run_id) {
        Ok(Some(run)) => {
            let store = WorkflowStateStore::new(run.run_dir.parent().unwrap().to_path_buf());
            if let Err(error) = store.request_resume(&run.state.run_id) {
                eprintln!("deepanvil: failed to request workflow resume: {error}");
                return 1;
            }
            match print_json_stdout(&WorkflowControlResponse {
                status: "resume_requested",
                task_id: run.state.task_id,
                run_id: run.state.run_id,
            }) {
                Ok(()) => 0,
                Err(error) => {
                    eprintln!("deepanvil: failed to print workflow resume response: {error}");
                    1
                }
            }
        }
        Ok(None) => {
            eprintln!("deepanvil: workflow run '{run_id}' not found");
            1
        }
        Err(error) => {
            eprintln!("deepanvil: failed to inspect workflow state: {error}");
            1
        }
    }
}

fn workflow_clone_command(run_id: &str) -> i32 {
    let cwd = std::env::current_dir().unwrap_or_default();
    match find_workflow_by_run_id(&cwd, run_id) {
        Ok(Some(run)) => {
            let runs_root = run.run_dir.parent().unwrap().to_path_buf();
            let session_dir = runs_root.parent().unwrap().to_path_buf();
            let store = WorkflowStateStore::new(runs_root);
            let draft_store = WorkflowDraftStore::new(session_dir.join("workflow-drafts"));
            match draft_store.clone_from_run(&store, &run.state.run_id, 1) {
                Ok(draft) => match print_json_stdout(&WorkflowCloneResponse {
                    status: "draft_created",
                    run_id: run.state.run_id,
                    draft_id: draft.draft_id,
                    workflow_name: draft.name,
                    script_path: draft.script_path,
                }) {
                    Ok(()) => 0,
                    Err(error) => {
                        eprintln!("deepanvil: failed to print workflow clone response: {error}");
                        1
                    }
                },
                Err(error) => {
                    eprintln!("deepanvil: failed to clone workflow run: {error}");
                    1
                }
            }
        }
        Ok(None) => {
            eprintln!("deepanvil: workflow run '{run_id}' not found");
            1
        }
        Err(error) => {
            eprintln!("deepanvil: failed to inspect workflow state: {error}");
            1
        }
    }
}

fn workflow_restart_command(
    run_id: &str,
    restart_phase: Option<String>,
    app_version: String,
) -> i32 {
    let cwd = std::env::current_dir().unwrap_or_default();
    match find_workflow_by_run_id_for_restart(&cwd, run_id) {
        Ok(Some(run)) => {
            let mut record = match read_workflow_cli_launch_record(&run.run_dir) {
                Ok(record) => record,
                Err(error) => {
                    eprintln!("deepanvil: failed to read workflow launch record: {error}");
                    return 1;
                }
            };
            let launch_cwd = PathBuf::from(&record.cwd);
            // Resolve credentials the way the launch path does. The run record deliberately
            // stores no key (the legacy field is only populated for pre-sanitised records), so
            // passing `run.legacy_api_key` alone started a worker whose every agent failed with
            // "DEEPSEEK_API_KEY is required" — while the same environment could launch a run.
            let api_key = match build_workflow_run_config(
                &app_version,
                &launch_cwd,
                record.provider,
                record.model.clone(),
                None,
                record.base_url.clone(),
            ) {
                Ok(config) => config.api_key.or(run.legacy_api_key.clone()),
                Err(error) => {
                    eprintln!("deepanvil: {error}");
                    return 1;
                }
            };
            record.input.resume_from_run_id = Some(run.state.run_id.clone());
            record.input.restart_phase = restart_phase;
            spawn_workflow_worker(
                &launch_cwd,
                run.session_dir(),
                &run.session_id,
                &app_version,
                api_key,
                &record,
            )
        }
        Ok(None) => {
            eprintln!("deepanvil: workflow run '{run_id}' not found");
            1
        }
        Err(error) => {
            eprintln!("deepanvil: failed to inspect workflow state: {error}");
            1
        }
    }
}

fn run_workflow_worker(mut args: WorkflowWorkerRequest) -> i32 {
    let worker_api_key = match resolve_worker_api_key(args.api_key.take(), args.api_key_stdin) {
        Ok(api_key) => api_key,
        Err(error) => {
            eprintln!("deepanvil: {error}");
            return 1;
        }
    };
    let input: WorkflowInput = match serde_json::from_str(&args.input_json) {
        Ok(input) => input,
        Err(error) => {
            eprintln!("deepanvil: invalid workflow worker input JSON: {error}");
            return 1;
        }
    };
    let session_dir = match workflow_worker_session_dir(&args, &input) {
        Ok(path) => path,
        Err(error) => {
            eprintln!("deepanvil: {error}");
            return 1;
        }
    };
    let config = match build_workflow_run_config(
        &args.app_version,
        &args.cwd,
        args.provider,
        args.model.clone(),
        worker_api_key,
        args.base_url.clone(),
    ) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("deepanvil: {error}");
            return 1;
        }
    };

    let workflow_capabilities = config.workflows.capabilities.clone();
    let tasks = TaskRegistry::new(args.session_id.clone());
    let runner = WorkflowRunner::new(config, tasks, session_dir.clone());
    let launch = match runner.launch_background(WorkflowLaunchRequest::from(input.clone())) {
        Ok(launch) => launch,
        Err(error) => {
            eprintln!("deepanvil: failed to launch workflow: {error}");
            return 1;
        }
    };

    let run_dir = session_dir.join("workflow-runs").join(&launch.run_id);
    if let Err(error) = write_workflow_cli_launch_record(
        &run_dir,
        &WorkflowCliLaunchRecord {
            cwd: args.cwd.display().to_string(),
            provider: args.provider,
            model: args.model,
            base_url: args.base_url,
            capabilities: workflow_capabilities,
            input,
        },
    ) {
        eprintln!("deepanvil: failed to persist workflow launch record: {error}");
        return 1;
    }

    if let Err(error) = print_json_stdout(&launch.output) {
        eprintln!("deepanvil: failed to write workflow output: {error}");
        return 1;
    }

    // The launcher reads exactly one JSON line from this worker. Close that
    // handshake pipe before entering the long-running workflow so callers do
    // not wait for the worker's eventual terminal state.
    if let Err(error) = deepanvil_platform::process::detach_current_process_stdout() {
        eprintln!("deepanvil: failed to detach workflow worker stdout: {error}");
        return 1;
    }

    match launch.join() {
        Ok(Ok(_)) => 0,
        Ok(Err(_)) => 1,
        Err(_) => 1,
    }
}

fn build_workflow_run_config(
    app_version: &str,
    cwd: &Path,
    provider: ProviderKind,
    model_override: Option<String>,
    api_key_override: Option<String>,
    base_url_override: Option<String>,
) -> Result<deepanvil_core::config::RunConfig, String> {
    let mut request = RunConfigRequest::new(app_version, cwd.to_path_buf());
    request.runtime_cwd = Some(cwd.to_path_buf());
    request.output_format = OutputFormat::Jsonl;
    request.provider = provider;
    request.history_mode = HistoryMode::Disabled;
    request.desktop_notifications = DesktopNotifications::Disabled;
    request.overrides = ConfigOverrides {
        model: model_override,
        mode: None,
        api_key: api_key_override,
        base_url: base_url_override,
        reasoning_effort: None,
    };
    let config = build_run_config(request)?;
    if !config.workflows.enabled {
        return Err("workflows are disabled".to_string());
    }
    Ok(config)
}

fn parse_optional_json_arg(raw: Option<&str>) -> Result<Option<Value>, String> {
    match raw {
        Some(raw) => serde_json::from_str(raw)
            .map(Some)
            .map_err(|error| format!("invalid JSON for --args: {error}")),
        None => Ok(None),
    }
}

fn spawn_workflow_worker(
    cwd: &Path,
    session_dir: &Path,
    session_id: &str,
    app_version: &str,
    api_key: Option<String>,
    record: &WorkflowCliLaunchRecord,
) -> i32 {
    let current_exe = match std::env::current_exe() {
        Ok(path) => path,
        Err(error) => {
            eprintln!("deepanvil: failed to resolve current executable: {error}");
            return 1;
        }
    };
    let input_json = match serde_json::to_string(&record.input) {
        Ok(json) => json,
        Err(error) => {
            eprintln!("deepanvil: failed to encode workflow input: {error}");
            return 1;
        }
    };

    // The worker is long-lived and detached, so its stderr cannot be a pipe the launcher
    // closes: send it to a per-session log the launcher can quote when startup fails.
    let worker_log = session_dir.join("worker.log");
    let worker_stderr = worker_log
        .parent()
        .map(|parent| std::fs::create_dir_all(parent))
        .transpose()
        .ok()
        .flatten()
        .and_then(|()| std::fs::File::create(&worker_log).ok());

    let mut command = ProcessCommand::new(current_exe);
    let has_api_key = api_key.is_some();
    #[cfg(not(windows))]
    command
        .stdin(if has_api_key {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(worker_stderr.map(Stdio::from).unwrap_or_else(Stdio::null));
    #[cfg(windows)]
    let streams = {
        use deepanvil_platform::process::ProcessStdio;
        [
            if has_api_key {
                ProcessStdio::Pipe
            } else {
                ProcessStdio::Null
            },
            ProcessStdio::Pipe,
            worker_stderr.map_or(ProcessStdio::Null, ProcessStdio::File),
        ]
    };
    command
        .current_dir(cwd)
        .arg("workflow")
        .arg("worker")
        .arg("--cwd")
        .arg(cwd)
        .arg("--app-version")
        .arg(app_version)
        .arg("--provider")
        .arg(record.provider.as_str())
        .arg("--session-id")
        .arg(session_id)
        .arg("--session-dir")
        .arg(session_dir)
        .arg("--input-json")
        .arg(input_json)
        .env_remove("DEEPANVIL_API_KEY")
        .env_remove("DEEPANVIL_API_KEY")
        .env_remove("DEEPSEEK_API_KEY");
    if let Some(model) = &record.model {
        command.arg("--model").arg(model);
    }
    if has_api_key {
        command.arg("--api-key-stdin");
    }
    if let Some(base_url) = &record.base_url {
        command.arg("--base-url").arg(base_url);
    }
    let cwd_for_broker = cwd.to_path_buf();
    let broker = ExecutionBroker::with_backend(
        deepanvil_core::capability::EnforcementState::Advisory,
        "workflow-worker-user-trusted",
    );
    let launched = match broker.launch_user_trusted_detached(
        command,
        format!("workflow-worker:{session_id}"),
        cwd_for_broker,
        record.capabilities.clone(),
        #[cfg(windows)]
        streams,
    ) {
        Ok(launched) => launched,
        Err(LaunchError::Spawn(error)) => {
            eprintln!("deepanvil: failed to start workflow worker: {error}");
            return 1;
        }
        Err(error) => {
