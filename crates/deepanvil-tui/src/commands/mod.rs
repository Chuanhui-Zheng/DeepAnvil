#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlashCommand {
    New,
    Console,
    Model(Option<String>),
    BaseUrl(Option<String>),
    Compact,
    Recap,
    Resume(String),
    Rewind,
    Fork(Option<String>),
    Side(Option<String>),
    Rename(Option<String>),
    Status,
    Scripts,
    Copy(Option<String>),
    CancelOperation,
    Cost,
    Config,
    Mcp,
    Mode(Option<String>),
    Plan(Option<String>),
    Goal(GoalSlashCommand),
    Queue(QueueSlashCommand),
    WorkflowList,
    WorkflowRun {
        name: String,
        args: Option<String>,
    },
    AgentDashboard,
    TaskWorkspace,
    Schedule,
    Memory,
    Worktree,
    Branch,
    TaskFollowUp {
        task_id: String,
        prompt: String,
    },
    Remember(String),
    SkillList,
    SkillRun {
        id: String,
        args: Option<String>,
    },
    /// `/mcp__{server}__{prompt} args…`, a prompt in the MCP catalog, with
    /// the text after its name.
    McpPrompt {
        server: String,
        prompt: String,
        args: String,
    },
    Trust(TrustSlashCommand),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrustSlashCommand {
    Show,
    Add,
    Remove,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GoalSlashCommand {
    Show,
    Set(String),
    Edit(String),
    Clear,
    Pause,
    Resume,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueSlashCommand {
    List,
    Pause,
    Start,
}

pub fn parse(input: &str) -> Option<SlashCommand> {
    parse_static(input)
}

pub(crate) fn parse_with_cwd(
    input: &str,
    cwd: &Path,
    mcp_prompts: &[McpPromptView],
) -> Option<SlashCommand> {
    if let Some(command) = parse_static(input) {
        return Some(command);
    }

    let trimmed = input.trim();
    let rest = trimmed.strip_prefix('/')?;
    let mut parts = rest.split_whitespace();
    let command = parts.next()?;
    if builtin_command_names().contains(command) {
        return None;
    }
    // A prompt's last argument takes the rest of the text as typed.
    if let Some(prompt) = find_mcp_prompt(mcp_prompts, command) {
        return Some(SlashCommand::McpPrompt {
            server: prompt.server.clone(),
            prompt: prompt.name.clone(),
            args: rest.trim_start()[command.len()..].trim().to_string(),
        });
    }
    let args = parts.collect::<Vec<_>>().join(" ");
    let args_opt = if args.is_empty() { None } else { Some(args) };

    // saved workflow takes priority over skill
    if let Some(saved_workflow) = discover_saved_workflows(cwd)
        .into_iter()
        .map(|(name, _)| name)
        .find(|name| name == command)
    {
        return Some(SlashCommand::WorkflowRun {
            name: saved_workflow,
            args: args_opt,
        });
    }

    // skill alias: /skill-id [args]
    if let Ok(skills) = deepanvil_tools::skills::discover_from_env(cwd) {
        if skills.iter().any(|s| s.id == command) {
            return Some(SlashCommand::SkillRun {
                id: command.to_string(),
                args: args_opt,
            });
        }
    }

    None
}

/// Why `input`, a slash command that did not parse, was not run: how to
/// write a built-in command given the wrong arguments, or that there is no
/// such command.
pub fn invalid_slash_command_message(input: &str) -> String {
    let command = input.trim().split_whitespace().next().unwrap_or("/");
    let usage = match command {
        "/stop" => {
            return format!(
                "unknown slash command `{command}`. Type / to view available commands."
            );
        }
        "/workflow" => "/workflow:<name> [args]",
        "/model" => "/model or /model <name>",
        "/base-url" => "/base-url, /base-url <url>, or /base-url reset",
        "/mode" => "/mode or /mode suggest|auto-edit|full-auto|plan",
        "/plan" => "/plan or /plan off",
        "/queue" => "/queue, /queue pause, or /queue start",
        "/trust" => "/trust, /trust add, or /trust remove",
        "/remember" => "/remember <note>",
        "/goal" => "/goal edit <objective>",
        "/task-follow-up" => "/task-follow-up <task-id> <message>",
        _ if builtin_command_names().contains(command.trim_start_matches('/')) => {
            return format!("{command} takes no arguments.");
        }
        _ => {
            return format!(
                "unknown slash command `{command}`. Type / to view available commands."
            );
        }
    };
    format!("Use {usage}.")
}

fn parse_static(input: &str) -> Option<SlashCommand> {
    let trimmed = input.trim();
    let rest = trimmed.strip_prefix('/')?;
    let mut parts = rest.split_whitespace();
    let command = parts.next()?;
    match command {
        "new" | "clear" => no_arguments(parts).then_some(SlashCommand::New),
        "console" => no_arguments(parts).then_some(SlashCommand::Console),
        "model" => optional_single_argument(parts)
            .map(|model| SlashCommand::Model(model.map(str::to_string))),
        "base-url" => optional_single_argument(parts)
            .map(|url| SlashCommand::BaseUrl(url.map(str::to_string))),
        "compact" => no_arguments(parts).then_some(SlashCommand::Compact),
        "recap" => no_arguments(parts).then_some(SlashCommand::Recap),
        "resume" => Some(SlashCommand::Resume(
            optional_argument(parts).unwrap_or_default(),
        )),
        "rewind" | "checkpoint" => no_arguments(parts).then_some(SlashCommand::Rewind),
        "fork" => Some(SlashCommand::Fork(optional_argument(parts))),
        "side" => Some(SlashCommand::Side(optional_argument(parts))),
        "rename" => Some(SlashCommand::Rename(optional_argument(parts))),
        "status" => no_arguments(parts).then_some(SlashCommand::Status),
        "scripts" => no_arguments(parts).then_some(SlashCommand::Scripts),
        "copy" => Some(SlashCommand::Copy(optional_argument(parts))),
        "cancel-operation" => no_arguments(parts).then_some(SlashCommand::CancelOperation),
        "cost" => no_arguments(parts).then_some(SlashCommand::Cost),
        "config" => no_arguments(parts).then_some(SlashCommand::Config),
        "mcp" => no_arguments(parts).then_some(SlashCommand::Mcp),
        "mode" => {
            optional_single_argument(parts).map(|mode| SlashCommand::Mode(mode.map(str::to_string)))
        }
        "plan" => {
            optional_single_argument(parts).map(|arg| SlashCommand::Plan(arg.map(str::to_string)))
        }
        "goal" => parse_goal(parts.collect::<Vec<_>>().join(" ")).map(SlashCommand::Goal),
        "queue" => match optional_single_argument(parts)? {
            None | Some("list") => Some(SlashCommand::Queue(QueueSlashCommand::List)),
            Some("pause") => Some(SlashCommand::Queue(QueueSlashCommand::Pause)),
            Some("start") => Some(SlashCommand::Queue(QueueSlashCommand::Start)),
            Some(_) => None,
        },
        command if command.starts_with("workflow:") => {
            let name = command.trim_start_matches("workflow:").trim();
            if name.is_empty() {
                None
            } else {
                let args = parts.collect::<Vec<_>>().join(" ");
                Some(SlashCommand::WorkflowRun {
                    name: name.to_string(),
                    args: if args.is_empty() { None } else { Some(args) },
                })
            }
        }
        "workflows" => no_arguments(parts).then_some(SlashCommand::WorkflowList),
        "agents" => no_arguments(parts).then_some(SlashCommand::AgentDashboard),
        "tasks" => no_arguments(parts).then_some(SlashCommand::TaskWorkspace),
        "memory" => no_arguments(parts).then_some(SlashCommand::Memory),
        "schedule" => no_arguments(parts).then_some(SlashCommand::Schedule),
        "worktree" => no_arguments(parts).then_some(SlashCommand::Worktree),
        "branch" => no_arguments(parts).then_some(SlashCommand::Branch),
        "task-follow-up" => {
            let task_id = parts.next()?.to_string();
            let prompt = parts.collect::<Vec<_>>().join(" ");
            (!prompt.trim().is_empty()).then_some(SlashCommand::TaskFollowUp { task_id, prompt })
        }
        "skills" => no_arguments(parts).then_some(SlashCommand::SkillList),
        "remember" => {
            let note = parts.collect::<Vec<_>>().join(" ");
            if note.is_empty() {
                None
            } else {
                Some(SlashCommand::Remember(note))
            }
        }
        "trust" => Some(SlashCommand::Trust(
            match optional_single_argument(parts)? {
                None | Some("show") => TrustSlashCommand::Show,
                Some("add") => TrustSlashCommand::Add,
                Some("remove") => TrustSlashCommand::Remove,
                Some(_) => return None,
            },
        )),
        _ => None,
    }
}

pub fn all_commands() -> &'static [(&'static str, &'static str)] {
    &[
        ("/new", "Start a new conversation"),
        ("/worktree", "Choose where the next conversation works"),
        ("/branch", "Switch or create a local git branch"),
        ("/model", "Switch model and reasoning effort"),
        ("/base-url", "Show or change the provider base URL"),
        ("/compact", "Compress conversation context"),
        ("/recap", "Recap what this conversation has done so far"),
        ("/resume", "Resume a saved conversation"),
        ("/console", "Open or close the console"),
        ("/rewind", "List checkpoints and restore code/conversation"),
        ("/fork", "Fork this conversation"),
        ("/side", "Ask without disrupting the main conversation"),
        ("/rename", "Rename this conversation"),
        ("/status", "Show session status"),
        ("/scripts", "Show what the model is told about run_script"),
        ("/copy", "Copy an assistant response"),
        ("/cancel-operation", "Cancel a recoverable operation"),
        ("/cost", "Show session cost"),
        ("/config", "Configure runtime settings"),
        ("/mcp", "Manage MCP servers"),
        ("/mode", "Switch approval mode"),
        ("/plan", "Plan first, then approve implementation"),
        ("/goal", "Manage a persistent goal"),
        ("/queue", "List, pause, or start queued prompts"),
        ("/workflow:<name>", "Run a saved workflow"),
        ("/workflows", "Show workflow tasks"),
        ("/agents", "Open Agent Workspace"),
        (
            "/tasks",
            "Toggle tasks dock or show tasks in console Overview",
        ),
        (
            "/schedule",
            "Show this conversation's alarms and recurring tasks",
        ),
        ("/skills", "Browse and insert a skill"),
        ("/memory", "Open the agent's memory"),
        ("/remember", "Save a note to memory"),
        ("/trust", "Manage folder trust for the OS sandbox"),
    ]
}

pub(crate) const STOP_COMMAND: (&str, &str) = ("/stop", "Stop this agent");

pub(crate) fn stop_available(state: &crate::types::AppState) -> bool {
    matches!(
        state.submission_target(false).destination,
        crate::protocol::MessageTarget::Agent { .. }
    )
}

pub(crate) fn command_group(name: &str) -> &'static str {
    match name.strip_prefix('/').unwrap_or(name) {
        "new" | "resume" | "console" | "fork" | "rename" | "rewind" | "compact" | "recap"
        | "clear" | "worktree" | "branch" => "Session",
        "model" | "mode" | "config" | "base-url" | "plan" => "Model",
        "agents" | "stop" | "tasks" | "schedule" | "queue" | "side" | "cancel-operation" => "Tasks",
        "status" | "cost" | "copy" | "memory" | "remember" | "trust" => "Info",
        _ => "Tools",
    }
}

fn optional_argument<'a>(parts: impl Iterator<Item = &'a str>) -> Option<String> {
    let argument = parts.collect::<Vec<_>>().join(" ");
    (!argument.is_empty()).then_some(argument)
}

fn optional_single_argument<'a>(
    mut parts: impl Iterator<Item = &'a str>,
) -> Option<Option<&'a str>> {
    let argument = parts.next();
    parts.next().is_none().then_some(argument)
}

fn no_arguments<'a>(mut parts: impl Iterator<Item = &'a str>) -> bool {
    parts.next().is_none()
}

pub(crate) fn available_commands(
    cwd: &Path,
    mcp_prompts: &[McpPromptView],
) -> Vec<(String, String)> {
    let mut commands = all_commands()
        .iter()
        .map(|(command, description)| ((*command).to_string(), (*description).to_string()))
        .collect::<Vec<_>>();
    for (name, scope) in discover_saved_workflows(cwd) {
        commands.push((
            format!("/workflow:{name}"),
            format!("Run saved {scope} workflow"),
        ));
        if !builtin_command_names().contains(name.as_str()) {
            commands.push((format!("/{name}"), format!("Run saved {scope} workflow")));
        }
    }
    if let Ok(skills) = deepanvil_tools::skills::discover_from_env(cwd) {
        for skill in skills {
            let desc = if skill.description.is_empty() {
                skill.name.clone()
            } else {
                skill.description.clone()
            };
            if !builtin_command_names().contains(skill.id.as_str()) {
                commands.push((format!("/{}", skill.id), format!("Run skill: {desc}")));
            }
        }
    }
    commands.extend(
        mcp_prompts
            .iter()
            .filter(|prompt| can_type_mcp_prompt(prompt))
            .map(|prompt| {
                (
                    mcp_prompt_command(&prompt.server, &prompt.name),
                    mcp_prompt_menu_description(prompt),
                )
            }),
    );
    commands
}

/// The slash command that runs the catalog prompt `prompt` of the MCP
/// server the catalog names `server`: `/mcp__{server}__{prompt}`, named as
/// the server's tools are.
pub(crate) fn mcp_prompt_command(server: &str, prompt: &str) -> String {
    format!("/mcp__{server}__{prompt}")
}

/// The catalog prompt the slash command `/{word}` runs, `word` being
/// `mcp__{server}__{prompt}`.
pub(crate) fn find_mcp_prompt<'a>(
    prompts: &'a [McpPromptView],
    word: &str,
) -> Option<&'a McpPromptView> {
    let rest = word.strip_prefix("mcp__")?;
    prompts.iter().find(|prompt| {
        can_type_mcp_prompt(prompt)
            && rest
                .strip_prefix(prompt.server.as_str())
                .and_then(|name| name.strip_prefix("__"))
                == Some(prompt.name.as_str())
    })
}

/// A prompt whose name holds whitespace cannot be typed as one word, so no
/// slash command runs it.
fn can_type_mcp_prompt(prompt: &McpPromptView) -> bool {
    !prompt.name.contains(char::is_whitespace)
}

/// `prompt`'s arguments as its usage shows them, in order: `<required>`,
/// `[optional]`.
pub(crate) fn mcp_prompt_argument_hint(prompt: &McpPromptView) -> String {
    prompt
        .arguments
        .iter()
        .map(|(name, required)| {
            if *required {
                format!("<{name}>")
            } else {
                format!("[{name}]")
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// How the slash menu describes `prompt`: its description, on one line,
/// then its arguments.
fn mcp_prompt_menu_description(prompt: &McpPromptView) -> String {
    let description = prompt
        .description
        .as_deref()
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let description = if description.is_empty() {
        "Run MCP prompt".to_string()
    } else {
        description
    };
    [description, mcp_prompt_argument_hint(prompt)]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// `usage: /mcp__{server}__{prompt} <required> [optional]`.
fn mcp_prompt_usage(prompt: &McpPromptView) -> String {
    [
        format!(
            "usage: {}",
            mcp_prompt_command(&prompt.server, &prompt.name)
        ),
        mcp_prompt_argument_hint(prompt),
    ]
    .into_iter()
    .filter(|part| !part.is_empty())
    .collect::<Vec<_>>()
    .join(" ")
}

fn builtin_command_names() -> std::collections::BTreeSet<&'static str> {
    let mut names = all_commands()
        .iter()
        .filter_map(|(command, _)| {
            command
                .strip_prefix('/')
                .and_then(|name| name.split([' ', ':']).next())
        })
        .collect::<std::collections::BTreeSet<_>>();
    names.insert("clear");
    names.insert("stop");
    // An alias of `/rewind`.
    names.insert("checkpoint");
    names
}

pub(crate) fn discover_saved_workflows(cwd: &Path) -> Vec<(String, &'static str)> {
    let mut workflows = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for ancestor in cwd.ancestors() {
        for directory in deepanvil_core::project_dirs::project_state_dirs_for_read(ancestor) {
            collect_workflow_dir(
                &directory.join("workflows"),
                "project",
                &mut seen,
                &mut workflows,
            );
        }
    }
    if let Some(home) = deepanvil_core::home::deepanvil_home() {
        collect_workflow_dir(&home.join("workflows"), "user", &mut seen, &mut workflows);
    }
    workflows
}

fn collect_workflow_dir(
    dir: &Path,
    scope: &'static str,
    seen: &mut std::collections::BTreeSet<String>,
    workflows: &mut Vec<(String, &'static str)>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut names = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("js") {
                return None;
            }
            path.file_stem()
                .and_then(|stem| stem.to_str())
                .map(str::to_string)
        })
        .collect::<Vec<_>>();
    names.sort();
    for name in names {
        if seen.insert(name.clone()) {
            workflows.push((name, scope));
        }
    }
}

fn parse_goal(args: String) -> Option<GoalSlashCommand> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return Some(GoalSlashCommand::Show);
    }
    match trimmed {
        "clear" => Some(GoalSlashCommand::Clear),
        "pause" => Some(GoalSlashCommand::Pause),
        "resume" => Some(GoalSlashCommand::Resume),
        "edit" => None,
        _ => {
            if let Some(rest) = trimmed.strip_prefix("edit ") {
                let objective = rest.trim();
                if objective.is_empty() {
                    None
                } else {
                    Some(GoalSlashCommand::Edit(objective.to_string()))
                }
            } else {
                Some(GoalSlashCommand::Set(trimmed.to_string()))
            }
        }
    }
}

/// The arguments (name, value) that `args`, the text after
/// `/mcp__{server}__{prompt}`, gives `prompt`: its words, split at
/// whitespace, go to the declared arguments in order, and the last argument
/// takes all the text that is left. An optional argument with no text is
/// left out. A required argument with no text, or text for a prompt that
/// takes no arguments, is answered with the prompt's usage.
pub(crate) fn map_prompt_arguments(
    prompt: &McpPromptView,
    args: &str,
) -> Result<Vec<(String, String)>, String> {
    let mut rest = args.trim();
    let Some(last) = prompt.arguments.len().checked_sub(1) else {
        return if rest.is_empty() {
            Ok(Vec::new())
        } else {
            Err(mcp_prompt_usage(prompt))
        };
    };
    let mut arguments = Vec::new();
    for (index, (name, required)) in prompt.arguments.iter().enumerate() {
        let value = if index == last {
            std::mem::take(&mut rest)
        } else {
            let (word, tail) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
            rest = tail.trim_start();
            word
        };
        if !value.is_empty() {
            arguments.push((name.clone(), value.to_string()));
        } else if *required {
            return Err(mcp_prompt_usage(prompt));
        }
    }
    Ok(arguments)
}

pub fn available_models() -> &'static [&'static str] {
    deepanvil_core::model::preset_models()
}

pub fn validate_model(model: &str) -> Result<(), String> {
    deepanvil_core::model::validate_model(model)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_model_command() {
        assert_eq!(
            parse("/model deepseek-v4-pro"),
            Some(SlashCommand::Model(Some("deepseek-v4-pro".to_string())))
        );
        assert_eq!(parse("/model"), Some(SlashCommand::Model(None)));
    }

    #[test]
    fn parses_rewind_command_and_its_checkpoint_alias() {
        assert_eq!(parse("/rewind"), Some(SlashCommand::Rewind));
        assert_eq!(parse("/checkpoint"), Some(SlashCommand::Rewind));
        assert_eq!(parse("/rewind now"), None);
        assert_eq!(parse("/checkpoint 1"), None);
        assert!(
            all_commands()
                .iter()
                .any(|(command, _)| *command == "/rewind"),
            "the `/` menu must list /rewind"
        );
        assert_eq!(
            invalid_slash_command_message("/rewind now"),
            "/rewind takes no arguments."
        );
    }
