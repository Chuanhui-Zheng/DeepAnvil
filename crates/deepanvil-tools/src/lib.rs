#![deny(deprecated)]

use std::path::{Path, PathBuf};

use deepanvil_core::approval_types::ActionKind;
use deepanvil_core::external_config::ExternalToolConfig;
use deepanvil_core::tool_types::{ToolName, ToolOutputTruncation, ToolRequest, ToolResult};
use deepanvil_mcp::{McpElicitationHandler, McpRegistry};

pub mod apply_patch;
pub mod bash;
pub mod deepseek_web;
pub mod edit;
pub mod external;
mod external_source;
pub mod file_admission;
pub mod git;
pub mod glob;
pub mod grep;
pub mod list_files;
mod ocr_disk_cache;
pub mod process;
pub mod read_document;
pub mod read_file;
pub mod registry;
pub mod report_blocker;
pub mod sandbox;
pub mod schema;
pub mod skills;
mod spill;
#[cfg(test)]
mod test_http;
pub mod update_goal;
pub mod update_plan;
pub mod web_fetch;
pub mod web_search;
mod workspace_ignore;
mod workspace_read;
mod workspace_write;
pub mod write_file;

pub use workspace_read::{
    open_relative_file, open_root as open_workspace_root, open_workspace_file, read_relative_link,
};
pub(crate) use workspace_write::WriteTarget;

pub use registry::{Tool, ToolContext, ToolRegistry, validate_tool_request};

pub fn execute_with_mcp(
    request: &ToolRequest,
    cwd: &Path,
    mcp_registry: &McpRegistry,
) -> ToolResult {
    execute_with_mcp_and_external(request, cwd, mcp_registry, &[], 120)
}

pub fn execute_with_mcp_and_external(
    request: &ToolRequest,
    cwd: &Path,
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
    shell_timeout_secs: u64,
) -> ToolResult {
    execute_with_mcp_external_and_policy(
        request,
        cwd,
        mcp_registry,
        external_tools,
        ToolOutputTruncation::default(),
        shell_timeout_secs,
    )
}

pub fn execute_with_mcp_external_and_policy(
    request: &ToolRequest,
    cwd: &Path,
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
    output_truncation: ToolOutputTruncation,
    shell_timeout_secs: u64,
) -> ToolResult {
    execute_with_mcp_external_policy_or_cancel(
        request,
        cwd,
        mcp_registry,
        external_tools,
        output_truncation,
        shell_timeout_secs,
        || false,
    )
}

pub fn execute_with_mcp_external_policy_or_cancel(
    request: &ToolRequest,
    cwd: &Path,
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
    output_truncation: ToolOutputTruncation,
    shell_timeout_secs: u64,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_with_mcp_external_roots_policy_or_cancel(
        request,
        cwd,
        &[],
        mcp_registry,
        external_tools,
        output_truncation,
        shell_timeout_secs,
        should_cancel,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_with_mcp_external_roots_policy_or_cancel(
    request: &ToolRequest,
    cwd: &Path,
    additional_roots: &[PathBuf],
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
    output_truncation: ToolOutputTruncation,
    shell_timeout_secs: u64,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_with_mcp_external_roots_policy_or_cancel_and_elicitation(
        request,
        cwd,
        additional_roots,
        mcp_registry,
        external_tools,
        output_truncation,
        shell_timeout_secs,
        None,
        should_cancel,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_with_mcp_external_roots_policy_or_cancel_and_elicitation(
    request: &ToolRequest,
    cwd: &Path,
    additional_roots: &[PathBuf],
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
    output_truncation: ToolOutputTruncation,
    shell_timeout_secs: u64,
    mcp_elicitation_handler: Option<&dyn McpElicitationHandler>,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_with_mcp_external_roots_policy_or_cancel_and_elicitation_with_profile(
        request,
        cwd,
        additional_roots,
        mcp_registry,
        external_tools,
        output_truncation,
        shell_timeout_secs,
        mcp_elicitation_handler,
        deepanvil_core::capability::ExecutionProfile::Workspace,
        None,
        should_cancel,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_with_mcp_external_roots_policy_or_cancel_and_elicitation_with_profile(
    request: &ToolRequest,
    cwd: &Path,
    additional_roots: &[PathBuf],
    mcp_registry: &McpRegistry,
    external_tools: &[ExternalToolConfig],
    output_truncation: ToolOutputTruncation,
    shell_timeout_secs: u64,
    mcp_elicitation_handler: Option<&dyn McpElicitationHandler>,
    execution_profile: deepanvil_core::capability::ExecutionProfile,
    deepseek_web: Option<deepseek_web::DeepSeekWebAccess>,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    // 0 is the default and sets no administrator cap, so an external tool runs
    // until it exits or is cancelled, like a shell command.
    let shell_timeout =
        (shell_timeout_secs > 0).then(|| std::time::Duration::from_secs(shell_timeout_secs));
    let ctx = ToolContext::new(cwd)
        .with_output_truncation(output_truncation)
        .with_shell_timeout(shell_timeout)
        .with_additional_working_directories(additional_roots.iter().cloned())
        .with_execution_profile(execution_profile)
        .with_deepseek_web(deepseek_web)
        .with_cancel(&should_cancel);
    let ctx = match mcp_elicitation_handler {
        Some(handler) => ctx.with_mcp_elicitation_handler(handler),
        None => ctx,
    };
    execute_in_context(request, mcp_registry, external_tools, ctx)
}

pub fn execute_in_context<'a>(
    request: &ToolRequest,
    mcp_registry: &'a McpRegistry,
    external_tools: &[ExternalToolConfig],
    ctx: ToolContext<'a>,
) -> ToolResult {
    let uses_mcp = tool_uses_mcp_registry(&request.name);
    if !uses_mcp && external_tools.is_empty() {
        return registry::default_tool_registry().execute(request, &ctx);
    }
    let mcp = uses_mcp.then_some(mcp_registry);
    let ctx = if uses_mcp {
        ctx.with_mcp(mcp_registry)
    } else {
        ctx
    };
    registry::tool_registry_with_mcp_and_external(mcp, external_tools).execute(request, &ctx)
}

fn tool_uses_mcp_registry(name: &ToolName) -> bool {
    matches!(
        name,
        ToolName::Mcp(_)
            | ToolName::ListMcpResources
            | ToolName::ListMcpResourceTemplates
            | ToolName::ReadMcpResource
    )
}

pub fn validate_with_mcp_and_external(
    request: &ToolRequest,
    mcp_registry: Option<&McpRegistry>,
    external_tools: &[ExternalToolConfig],
) -> Result<(), String> {
    let reg = registry::tool_registry_with_mcp_and_external(mcp_registry, external_tools);
    registry::validate_tool_request(&reg, request)
}

pub fn tool_is_available_readonly_concurrent(request: &ToolRequest) -> bool {
    if runtime_owned_tool_requires_controller(&request.name) {
        return false;
    }
    let reg = registry::default_tool_registry();
    reg.resolve(request.name.as_str())
        .map(|resolved| {
            resolved.spec.capabilities.is_read_only()
                && resolved.spec.concurrent_safe
                && resolved.tool.is_concurrent_safe(request)
        })
        .unwrap_or(false)
}

/// Tools only the runtime can execute.
///
/// These read or steer tasks the runtime owns; the registry entry is the
/// fail-closed fallback for a caller that bypassed the runtime, not an
/// implementation. Sending them through the concurrent read-only batch would
/// dispatch them straight to that fallback, so they are excluded here and
/// reach their runtime handler through the normal tool path instead.
fn runtime_owned_tool_requires_controller(name: &ToolName) -> bool {
    matches!(
        name,
        ToolName::TaskList
            | ToolName::TaskReadOutput
            | ToolName::TaskWait
            | ToolName::TaskStop
            | ToolName::SubagentMessage
            | ToolName::WorkflowReadMessages
            | ToolName::WorkflowListTasks
    )
}

pub fn canonical_action_kind(request: &ToolRequest) -> ActionKind {
    canonical_action_kind_with_mcp_and_external(request, None, &[])
}

pub fn canonical_capabilities(
    request: &ToolRequest,
) -> Option<deepanvil_core::tool_types::CapabilitySet> {
    registry::default_tool_registry()
        .resolve(request.name.as_str())
        .map(|resolved| resolved.spec.capabilities.clone())
}

pub fn canonical_action_kind_with_mcp_and_external(
    request: &ToolRequest,
    mcp_registry: Option<&McpRegistry>,
    external_tools: &[ExternalToolConfig],
) -> ActionKind {
    let reg = registry::tool_registry_with_mcp_and_external(mcp_registry, external_tools);
    reg.resolve(request.name.as_str())
        .map(|resolved| resolved.spec.capabilities.action_kind())
        .unwrap_or(request.action)
}

pub fn should_run_readonly_batch(max_read_parallel: usize, tool_request: &ToolRequest) -> bool {
    tool_is_available_readonly_concurrent(tool_request) && max_read_parallel > 1
}

pub fn collect_readonly_batch(
    max_read_parallel: usize,
    tool_requests: &[ToolRequest],
    start: usize,
) -> usize {
    let max_end = (start + max_read_parallel).min(tool_requests.len());
    let mut end = start;
    while end < max_end && tool_is_available_readonly_concurrent(&tool_requests[end]) {
        end += 1;
    }
    end
}

pub fn resolve_workspace_path(cwd: &Path, target: Option<&str>) -> Result<PathBuf, String> {
    resolve_workspace_read_path(cwd, target).map(|resolved| resolved.path)
}

/// What a permission rule is matched against for a call that reads
/// `target` from the workspace at `root`: the path the tool resolves,
/// relative to the workspace, and the path as the call wrote it, relative
/// to the workspace, where the two differ. So `./secret.txt`, and an
/// absolute path into the workspace, are matched as `secret.txt`; the
/// workspace itself is `.`. Then the same two as absolute paths, for a rule
/// written as one. `None` for a path that does not resolve inside the
/// workspace, which the tool refuses.
pub fn read_rule_targets(root: &Path, target: Option<&str>) -> Option<Vec<String>> {
    let resolved = resolve_workspace_read_path(root, target).ok()?;
    let canonical_root = resolved.root.canonicalize().ok()?;
    let label = |root: &Path, path: &Path| {
        apply_patch::workspace_label(root, path)
            .ok()
            .map(|label| if label.is_empty() { ".".into() } else { label })
    };
    let resolved_label = label(&canonical_root, &resolved.canonical)?;
    let mut targets = vec![resolved_label];
    if let Some(requested) = label(&resolved.root, &resolved.path)
        && requested != targets[0]
    {
        targets.push(requested);
    }
    for path in [&resolved.canonical, &resolved.path] {
        if let Some(absolute) = absolute_rule_target(path)
            && !targets.contains(&absolute)
        {
            targets.push(absolute);
        }
    }
    Some(targets)
}

/// `path`, an absolute path, as a rule written as one names it: with `/`
/// between its parts on Windows too, and without the `\\?\` prefix a
/// resolved Windows path has (`\\?\UNC\` for one on another computer).
pub fn absolute_rule_target(path: &Path) -> Option<String> {
    let path = path.to_str()?;
    if cfg!(windows) {
        let path = match path.strip_prefix(r"\\?\UNC\") {
            Some(share) => format!(r"\\{share}"),
            None => path.strip_prefix(r"\\?\").unwrap_or(path).to_owned(),
        };
        Some(path.replace('\\', "/"))
    } else {
        Some(path.to_owned())
    }
}

/// What a permission rule is matched against for a `write_file` or `edit`
/// call that writes `target` in the workspace at `cwd`, besides the path as
/// the call wrote it: the file the write reaches, with links followed (also
/// a link to a file that does not exist yet) and any folders still missing
/// added as written, and the path as written with `.` and `..` taken out,
/// as both tools take them out, where the two differ. Both are relative to
/// the workspace, which is `.`; a path outside it is left out, and `None`
/// is returned when neither is inside it. Then the file the write reaches as
/// an absolute path, for a rule written as one, and, when a link of the
/// workspace leads out of it, as the way there from the workspace, such as
/// `../keys/id_rsa`, which a rule for `**/id_rsa` matches.
pub fn write_rule_targets(cwd: &Path, target: Option<&str>) -> Option<Vec<String>> {
    let target = target.filter(|target| !target.is_empty())?;
    let root = cwd.canonicalize().ok()?;
    let written = lexically_normalized(&root.join(target));
    let label = |path: &Path| {
        path.strip_prefix(&root)
            .ok()
            .and_then(Path::to_str)
            .map(|label| {
                let label = if cfg!(windows) {
                    label.replace('\\', "/")
                } else {
                    label.to_owned()
                };
                if label.is_empty() { ".".into() } else { label }
            })
    };
    // An absolute path may name the workspace as the session has it, not
    // as it resolves.
    let written_label = label(&written)
        .or_else(|| {
            let relative = lexically_normalized(&cwd.join(target));
            let relative = relative.strip_prefix(cwd).ok()?;
            label(&root.join(relative))
        })
        .or_else(|| {
            // Nor as either: on Windows with another case, or without the
            // prefix of a resolved path. The tools find the file all the
            // same, so its place in the workspace is the one they find.
            let path = resolve_workspace_write_path(cwd, target).ok()?;
            label(&root.join(path.strip_prefix(cwd).ok()?))
        });
    let reached = written_label
        .as_deref()
        .and_then(|written| reached_path(&root.join(written), 0));
    let mut targets: Vec<String> = reached.as_deref().and_then(label).into_iter().collect();
    if let Some(written) = written_label
        && targets.first() != Some(&written)
    {
        targets.push(written);
    }
    if targets.is_empty() {
        return None;
    }
    if let Some(reached) = reached.as_deref() {
        if label(reached).is_none() {
            targets.push(path_from(&root, reached));
        }
        targets.extend(absolute_rule_target(reached));
    }
    Some(targets)
}

/// The way from the folder `from` to `path`, both absolute and resolved,
/// which is not inside it: one `..` for each folder to go up, and then the
/// way down, with `/` between them. The folders both are in are not named.
/// Between two drives of Windows the way goes up to the top of the one, and
/// down from the top of the other.
fn path_from(from: &Path, path: &Path) -> String {
    let shared = from
        .components()
        .zip(path.components())
        .take_while(|(from, path)| from == path)
        .count();
    let names = |path: &Path| {
        path.components()
            .skip(shared)
            .filter_map(|component| match component {
                std::path::Component::Normal(name) => Some(name.to_string_lossy().into_owned()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let mut way = vec!["..".to_owned(); names(from).len()];
    way.extend(names(path));
    way.join("/")
}

/// `path` with `.` left out and each `..` taking out the part before it,
/// without looking at the file system, as `write_file` and `edit` resolve
/// the path they write.
fn lexically_normalized(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => {
                normalized.pop();
            }
            std::path::Component::CurDir => {}
            component => normalized.push(component),
        }
    }
    normalized
}

/// The file the system reaches when it opens `path` to write it: each link
/// followed, a link to something that does not exist yet included, and the
/// parts that do not exist yet added as they are. `None` for a loop of
/// links or a part that cannot be read.
fn reached_path(path: &Path, links: usize) -> Option<PathBuf> {
    const MOST_LINKS: usize = 40;
    match path.canonicalize() {
        Ok(path) => return Some(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return None,
    }
    let parent = reached_path(path.parent()?, links)?;
    let candidate = parent.join(path.file_name()?);
    match std::fs::read_link(&candidate) {
        Ok(link) if links < MOST_LINKS => reached_path(&parent.join(link), links + 1),
        Ok(_) => None,
        Err(_) => Some(candidate),
    }
}

pub(crate) struct ResolvedWorkspacePath {
    pub path: PathBuf,
    pub root: PathBuf,
    pub canonical: PathBuf,
}

pub(crate) fn resolve_workspace_read_path(
    cwd: &Path,
    target: Option<&str>,
) -> Result<ResolvedWorkspacePath, String> {
    resolve_workspace_path_inner(cwd, target, false)
}

/// The resolved workspace that a `write_file` or `edit` call in `cwd` checks
/// its target against and writes below.
pub(crate) fn workspace_write_root(cwd: &Path) -> Result<PathBuf, String> {
    cwd.canonicalize()
        .map_err(|error| format!("cannot resolve cwd: {error}"))
}

/// The file a write to `path` lands on, after `path` passed
/// [`resolve_workspace_write_path`]: `path` with each link followed, a link
/// whose target does not exist yet included (writing through it creates that
/// target), and the folders and file still missing added as written. It must
/// be inside `root`, the resolved workspace: a link that leads out of it,
/// as the file or as a folder above it, is refused.
pub(crate) fn admitted_write_target(
    root: &Path,
    path: &Path,
    requested: &str,
) -> Result<WriteTarget, String> {
    let escape = || format!("path escapes workspace via symlink: {requested}");
    let reached = match canonical_through_missing(path) {
        Ok(reached) => reached,
        Err(Unresolved::DanglingLink) => reached_path(path, 0).ok_or_else(escape)?,
        Err(Unresolved::Io(error)) => {
            return Err(format!("cannot resolve path {requested}: {error}"));
        }
    };
    if reached.starts_with(root) {
        Ok(WriteTarget {
            root: root.to_path_buf(),
            path: reached,
        })
    } else {
        Err(escape())
    }
}

/// Why [`canonical_through_missing`] gave no path.
enum Unresolved {
    /// The path, or a folder above it, is a link whose target does not exist.
    DanglingLink,
    Io(std::io::Error),
}

/// `path` canonical or, when it does not exist, its deepest existing folder
/// canonical with the missing parts after it as written. It stops at a link
/// whose target does not exist, which [`reached_path`] follows.
fn canonical_through_missing(path: &Path) -> Result<PathBuf, Unresolved> {
    let mut missing = Vec::new();
    let mut existing = path;
    loop {
        match existing.canonicalize() {
            Ok(mut canonical) => {
                canonical.extend(missing.iter().rev());
                return Ok(canonical);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if std::fs::symlink_metadata(existing)
                    .is_ok_and(|metadata| metadata.file_type().is_symlink())
                {
                    return Err(Unresolved::DanglingLink);
                }
                let (Some(parent), Some(name)) = (existing.parent(), existing.file_name()) else {
                    return Err(Unresolved::Io(error));
                };
                missing.push(name);
                existing = parent;
            }
            Err(error) => return Err(Unresolved::Io(error)),
        }
    }
}

/// Resolve a write target using the lexical path shown in edit and patch previews.
pub fn resolve_workspace_write_path(cwd: &Path, target: &str) -> Result<PathBuf, String> {
    resolve_workspace_path_inner(cwd, Some(target), true).map(|resolved| resolved.path)
}

fn resolve_workspace_path_inner(
    cwd: &Path,
    target: Option<&str>,
    allow_missing_parents: bool,
) -> Result<ResolvedWorkspacePath, String> {
    let target = target.filter(|target| !target.is_empty()).unwrap_or(".");
    #[cfg(windows)]
    reject_drive_relative(target)?;
    #[cfg(windows)]
    let candidate = PathBuf::from(target.replace('/', "\\"));
    #[cfg(not(windows))]
    let candidate = PathBuf::from(target);
    let root = if allow_missing_parents {
        cwd.canonicalize()
            .map_err(|error| format!("cannot resolve cwd: {error}"))?
    } else {
        open_workspace_root(cwd).map_err(|error| error.to_string())?;
        cwd.to_path_buf()
    };
    // Check the lexical target before resolving any components on disk.
    let (normalized, has_parent_component) = normalize_requested_path(cwd, &candidate);
    // An absolute path to write may name the workspace as it resolves, such
    // as `/private/tmp/x/a.txt` for `/tmp/x` on macOS or a path from `pwd -P`:
    // it is the same place below `cwd`. The resolved path is checked below.
    let normalized = match normalized.strip_prefix(&root) {
        Ok(relative) if !normalized.starts_with(cwd) => {
            let mut rebased = cwd.to_path_buf();
            rebased.extend(relative);
            rebased
        }
        _ => normalized,
    };
    #[cfg(windows)]
    let normalized = if cwd.is_absolute() {
        windows_path_in_workspace(cwd, &normalized, target)?
    } else {
        normalized
    };
    #[cfg(target_os = "macos")]
    let mut normalized = normalized;
    #[cfg(target_os = "macos")]
    if !allow_missing_parents && !normalized.starts_with(cwd) {
        normalized = macos_path_in_workspace(cwd, &normalized)
            .ok_or_else(|| format!("path escapes workspace: {target}"))?;
    }
    if !normalized.starts_with(cwd) {
        return Err(format!("path escapes workspace: {target}"));
    }

    let resolve_error = |error| format!("cannot resolve path {target}: {error}");
    let joined = if !allow_missing_parents && has_parent_component {
        resolve_parent_components(requested_path_components(cwd, &candidate))
            .map_err(resolve_error)?
    } else if cfg!(unix) && !allow_missing_parents && !candidate.is_absolute() {
        // Preserve the directory requirement of a trailing slash on Unix.
        cwd.join(&candidate)
    } else {
        normalized.clone()
    };
    let canonical = match joined.canonicalize() {
        Ok(path) => path,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let mut parent = joined.parent().ok_or_else(|| resolve_error(error))?;
            let canonical_parent = loop {
                match parent.canonicalize() {
                    Ok(path) if path.is_dir() => break path,
                    Ok(_) => {
                        return Err(format!(
                            "cannot resolve path {target}: a parent is not a directory"
                        ));
                    }
                    Err(error)
                        if allow_missing_parents
                            && error.kind() == std::io::ErrorKind::NotFound =>
                    {
                        parent = parent.parent().ok_or_else(|| resolve_error(error))?;
                    }
                    Err(error) => return Err(resolve_error(error)),
                }
            };
            canonical_parent.join(joined.strip_prefix(parent).expect("checked path parent"))
        }
        Err(error) => return Err(resolve_error(error)),
    };
    #[cfg(windows)]
    let canonical = windows_path_in_workspace(&root, &canonical, target)
        .map_err(|_| format!("path escapes workspace via symlink: {target}"))?;
    let relative = canonical
        .strip_prefix(&root)
        .map_err(|_| format!("path escapes workspace via symlink: {target}"))?;
    // A parent component after a link can lead to a different in-workspace
    // path than the label obtained by removing those components lexically.
    let path =
        if has_parent_component && normalized.canonicalize().ok().as_deref() != Some(&canonical) {
            cwd.join(relative)
        } else {
            normalized
        };
    Ok(ResolvedWorkspacePath {
        path,
        root,
        canonical,
    })
}

fn requested_path_components<'a>(
    cwd: &'a Path,
    target: &'a Path,
) -> impl Iterator<Item = std::path::Component<'a>> {
    // Parse the target before joining so it uses ordinary relative path rules
    // even when the workspace has a Windows verbatim prefix.
    let base_components = if target.is_absolute() {
        0
    } else if target.has_root() {
        // A Windows rooted path without a drive keeps only the base prefix.
        usize::from(matches!(
            cwd.components().next(),
            Some(std::path::Component::Prefix(_))
        ))
    } else {
        usize::MAX
    };
    cwd.components()
        .take(base_components)
        .chain(target.components())
}

fn normalize_requested_path(cwd: &Path, target: &Path) -> (PathBuf, bool) {
    use std::path::Component;

    let mut normalized = PathBuf::new();
    let mut has_parent_component = false;
    for component in requested_path_components(cwd, target) {
        match component {
            Component::ParentDir => {
                normalized.pop();
                has_parent_component = true;
            }
            Component::CurDir => {}
            _ => normalized.push(component),
        }
    }
