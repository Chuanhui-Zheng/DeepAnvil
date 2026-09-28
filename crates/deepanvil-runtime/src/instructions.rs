use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use deepanvil_core::conversation::{
    Conversation, InstructionScope, InternalContextKind, InternalContextOrigin, Message,
    NestedInstructionSource, NestedInstructionVersion,
};
use sha2::{Digest, Sha256};

use crate::history::SessionWriter;

const INSTRUCTIONS_FILE: &str = "AGENTS.md";
#[cfg(test)]
const RULES_DIR: &str = ".deepanvil/rules";
const CHAIN_BYTES: usize = 65_536;
const BUDGET_NOTE: &str = "\n\n[Instruction budget: ";
const ADDITIONAL: &str = "Additional instructions for ";
const UPDATED: &str = "Updated instructions for ";
pub(crate) const NESTED_CONTEXT: &str = "nested-project-instructions";
const PROJECT_OPEN: &str = "<project-instructions>\n";
const PROJECT_CLOSE: &str = "</project-instructions>";

#[derive(Clone, Debug, Default)]
pub struct ProjectInstructions {
    sections: Vec<InstructionSection>,
    trusted_workspace: Option<PathBuf>,
    trust_home: Option<PathBuf>,
}

#[derive(Clone, Debug)]
struct InstructionSection {
    source: PathBuf,
    content: String,
    trusted_sources: Vec<PathBuf>,
}

impl ProjectInstructions {
    pub fn is_empty(&self) -> bool {
        self.sections.is_empty()
    }

    pub(crate) fn scope(&self, cwd: &Path) -> InstructionScope {
        let mut sources = self
            .sections
            .iter()
            .flat_map(|section| section.trusted_sources.iter().cloned())
            .collect::<Vec<_>>();
        sources.sort();
        sources.dedup();
        InstructionScope {
            cwd: cwd.to_owned(),
            sources,
        }
    }

    pub fn to_system_prompt_block(&self) -> Option<String> {
        if self.is_empty() {
            return None;
        }

        let mut block = String::from(PROJECT_OPEN);
        for (index, section) in self.sections.iter().enumerate() {
            if index > 0 {
                block.push('\n');
            }
            block.push_str("# ");
            block.push_str(&section.source.display().to_string());
            block.push('\n');
            block.push_str(section.content.trim());
            block.push('\n');
        }
        block.push_str(PROJECT_CLOSE);
        Some(block)
    }
}

pub fn load_for_cwd_or_default(cwd: &Path) -> ProjectInstructions {
    match load_for_cwd(cwd) {
        Ok(instructions) => instructions,
        Err(error) => {
            eprintln!("deepanvil: warning: failed to load project instructions: {error}");
            ProjectInstructions::default()
        }
    }
}

pub fn load_for_cwd(cwd: &Path) -> io::Result<ProjectInstructions> {
    let deepanvil_home_path = deepanvil_core::home::deepanvil_home();
    load_for_cwd_with_home(cwd, deepanvil_home_path.as_deref())
}

fn load_for_cwd_with_home(
    cwd: &Path,
    deepanvil_home_path: Option<&Path>,
) -> io::Result<ProjectInstructions> {
    let mut sections = Vec::new();
    let mut visited = HashSet::new();

    if let Some(user_agents) = deepanvil_home_path.map(|home| home.join(INSTRUCTIONS_FILE))
        && user_agents.is_file()
    {
        sections.push(InstructionSection {
            source: user_agents.clone(),
            content: read_with_includes(
                &user_agents,
                &mut visited,
                deepanvil_home_path,
                None,
                &mut Vec::new(),
            )?,
            trusted_sources: Vec::new(),
        });
    }

    apply_prompt_budget(&mut sections);
    let mut project_sections = Vec::new();
    let is_trusted = |path: &Path| {
        deepanvil_home_path.is_some_and(|home| {
            deepanvil_core::config::folder_trust::is_trusted_with_config_dir(path, home)
        })
    };
    let project_root = find_project_root(cwd).filter(|root| is_trusted(root));
    if let Some(project_root) = &project_root {
        let home = deepanvil_home_path.expect("trusted project has a configuration directory");
        let root_agents = project_root.join(INSTRUCTIONS_FILE);
        let mut rules = BTreeMap::new();
        for directory in deepanvil_core::project_dirs::project_state_dirs_for_read(project_root) {
            for path in sorted_markdown_files(&directory.join("rules"))? {
                if trusted_project_file(project_root, &path, home) {
                    let name = path
                        .file_name()
                        .expect("a rule path has a filename")
                        .to_owned();
                    rules.entry(name).or_insert(path);
                }
            }
        }
        for path in std::iter::once(root_agents).chain(rules.into_values()) {
            if !path.is_file() || !trusted_project_file(project_root, &path, home) {
                continue;
            }
            let mut trusted_sources = Vec::new();
            let content = read_with_includes(
                &path,
                &mut visited,
                Some(project_root),
                Some(home),
                &mut trusted_sources,
            )?;
            project_sections.push(InstructionSection {
                source: path,
                content,
                trusted_sources,
            });
        }
    }
    let trusted_workspace = cwd.canonicalize().ok().filter(|path| is_trusted(path));
    if let Some((workspace, home)) = trusted_workspace.as_deref().zip(deepanvil_home_path) {
        let root = project_root
            .and_then(|root| root.canonicalize().ok())
            .filter(|root| workspace.starts_with(root));
        let mut scopes = match root.as_deref() {
            Some(root) => workspace
                .ancestors()
                .take_while(|scope| *scope != root)
                .collect(),
            None => vec![workspace],
        };
        while let Some(scope) = scopes.pop() {
            if !deepanvil_core::config::folder_trust::is_trusted_project_scope(
                root.as_deref().unwrap_or(workspace),
                scope,
                home,
            ) {
                continue;
            }
            let source = scope.join(INSTRUCTIONS_FILE);
            if let Ok((content, _, _)) = read_nested_source(&source) {
                project_sections.push(InstructionSection {
                    trusted_sources: vec![source.clone()],
                    source,
                    content,
                });
            }
        }
    }
    apply_prompt_budget(&mut project_sections);
    sections.extend(project_sections);
    Ok(ProjectInstructions {
        sections,
        trusted_workspace,
        trust_home: deepanvil_home_path.map(Path::to_owned),
    })
}

fn apply_prompt_budget(sections: &mut Vec<InstructionSection>) {
    let fits = sections
        .iter()
        .map(|section| section.source.to_string_lossy().len() + section.content.trim().len() + 6)
        .sum::<usize>()
        <= CHAIN_BYTES;
    if fits {
        return;
    }
    for section in sections.iter_mut() {
        section.content = section.content.trim().to_owned();
    }
    fit_root_chain(sections, |section| {
        section.source.to_string_lossy().len() + 6
    });
}

fn fit_root_chain(
    sections: &mut Vec<InstructionSection>,
    overhead: impl Fn(&InstructionSection) -> usize,
) {
    let mut remaining = sections
        .iter()
        .map(|section| overhead(section) + section.content.len())
        .sum::<usize>();
    if remaining <= CHAIN_BYTES {
        return;
    }
    let mut dropped = Vec::new();
    let mut skip = 0;
    while skip + 1 < sections.len() {
        let section = &sections[skip];
        remaining -= overhead(section) + section.content.len();
        dropped.push(section.source.display().to_string());
        skip += 1;
        let note = format!("{BUDGET_NOTE}Dropped {}.]", dropped.join(", "));
        if remaining + note.len() <= CHAIN_BYTES {
            sections.drain(..skip);
            sections.last_mut().unwrap().content.push_str(&note);
            return;
        }
    }
    sections.drain(..skip);
    let section = sections.last_mut().unwrap();
    let mut note = format!("{BUDGET_NOTE}Cut {}.", section.source.display());
    if !dropped.is_empty() {
        note.push_str(&format!(" Dropped {}.", dropped.join(", ")));
    }
    let room = CHAIN_BYTES.saturating_sub(overhead(section) + 1);
    if note.len() > room {
        let end = note.floor_char_boundary(room.saturating_sub('…'.len_utf8()));
        note.truncate(end);
        note.push('…');
    }
    note.push(']');
    let limit = CHAIN_BYTES.saturating_sub(overhead(section) + note.len());
    section
        .content
        .truncate(section.content.floor_char_boundary(limit));
    section.content.push_str(&note);
}

fn display_source(source: &Path) -> String {
    source
        .components()
        .map(|part| part.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

fn escape_text(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn escape_path(path: &str) -> String {
    escape_text(path)
        .replace('\r', "&#13;")
        .replace('\n', "&#10;")
}

fn nested_header(identity: &NestedInstructionSource) -> String {
    let source = escape_path(&display_source(&identity.source));
    let scope = source.strip_suffix(INSTRUCTIONS_FILE).unwrap_or(&source);
    let prefix = if identity.updated {
        UPDATED
    } else {
        ADDITIONAL
    };
    format!("# {prefix}{scope} from {source}:\n")
}

/// Whether `text`, a system message, is project instructions DeepAnvil read in.
pub(crate) fn is_project_instructions(text: &str) -> bool {
    text.starts_with(PROJECT_OPEN)
}

pub(crate) fn render_nested_record(identity: &NestedInstructionSource, content: &str) -> String {
    format!(
        "{PROJECT_OPEN}{}{}\n{PROJECT_CLOSE}",
        nested_header(identity),
        escape_text(content)
    )
}

fn trusted_project_file(root: &Path, source: &Path, home: &Path) -> bool {
    root.canonicalize()
        .ok()
        .zip(source.canonicalize().ok())
        .is_some_and(|(root, source)| {
            source.parent().is_some_and(|parent| {
                deepanvil_core::config::folder_trust::is_trusted_project_scope(&root, parent, home)
            })
        })
}

pub(crate) fn nested_scope_is_loaded(scope: &InstructionScope, cwd: &Path) -> bool {
    cwd.canonicalize().is_ok_and(|cwd| cwd == scope.cwd)
        && deepanvil_core::home::deepanvil_home().is_some_and(|home| {
            scope.sources.iter().all(|source| {
                trusted_source(&scope.cwd, source, &home)
                    && read_nested_source(&scope.cwd.join(source)).is_ok()
            })
        })
}

fn trusted_source(workspace: &Path, source: &Path, home: &Path) -> bool {
    use std::path::Component;
    source
        .file_name()
        .is_some_and(|name| name == INSTRUCTIONS_FILE)
        && source
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
        && source.parent().is_some_and(|parent| {
            !parent.as_os_str().is_empty()
                && deepanvil_core::config::folder_trust::is_trusted_project_scope(
                    workspace,
                    &workspace.join(parent),
                    home,
                )
        })
}

fn render_effective_chain(conversation: &mut Conversation, workspace: &Path, home: Option<&Path>) {
    let mut versions = conversation
        .nested_instructions
        .versions
        .values()
        .filter(|version| {
            version.identity.workspace == workspace
                && home
                    .is_some_and(|home| trusted_source(workspace, &version.identity.source, home))
        })
        .collect::<Vec<_>>();
    versions.sort_by_key(|version| {
        (
            version.identity.source.components().count(),
            &version.identity.source,
        )
    });
    let block = if versions.is_empty() {
        None
    } else {
        Some(fit_nested_chain(&versions))
    };
    let scope = InstructionScope {
        cwd: workspace.to_owned(),
        sources: versions
            .iter()
            .map(|version| version.identity.source.clone())
            .collect(),
    };
    conversation.replace_internal_context(
        NESTED_CONTEXT,
        InternalContextKind::ProjectInstructions,
        InternalContextOrigin::System,
        block,
        CHAIN_BYTES,
    );
    conversation
        .internal_context
        .set_instruction_scope(NESTED_CONTEXT, scope);
}

fn fit_nested_chain(versions: &[&NestedInstructionVersion]) -> String {
    let sections = versions
        .iter()
        .map(|version| {
            let mut rendered = nested_header(&version.identity);
            rendered.push_str(&escape_text(&version.content));
            rendered.push('\n');
            rendered
        })
        .collect::<Vec<_>>();
    let room = CHAIN_BYTES - PROJECT_OPEN.len() - PROJECT_CLOSE.len();
    let mut remaining = sections.iter().map(String::len).sum::<usize>();
    let mut dropped = Vec::new();
    for (index, (version, section)) in versions.iter().zip(&sections).enumerate() {
        let source = escape_path(&display_source(&version.identity.source));
        let dropped_note = if dropped.is_empty() {
            String::new()
        } else {
            format!(" Dropped {}.", dropped.join(", "))
        };
        let note = if dropped.is_empty() {
            String::new()
        } else {
            format!("{BUDGET_NOTE}{}]\n", dropped_note.trim_start())
        };
        if remaining + note.len() <= room
            && !versions[index..]
                .iter()
                .any(|version| version.identity.shortened)
        {
            return format!(
                "{PROJECT_OPEN}{}{note}{PROJECT_CLOSE}",
                sections[index..].concat()
            );
        }
        if index + 1 < sections.len() {
            remaining -= section.len();
            dropped.push(source);
            continue;
        }
        let mut note = format!("{BUDGET_NOTE}Cut {source}.{dropped_note}]\n");
        let header = nested_header(&version.identity);
        let note_room = room.saturating_sub(header.len());
        if note_room < "…]\n".len() {
            return format!(
                "{PROJECT_OPEN}[Instruction budget: Dropped nested instructions because the source path exceeds the budget.]\n{PROJECT_CLOSE}"
            );
        }
        if note.len() > note_room {
            note.truncate(note.floor_char_boundary(note_room.saturating_sub("…]\n".len())));
            note.push_str("…]\n");
        }
        let body = &section[header.len()..section.len() - 1];
        let body_room = room.saturating_sub(header.len() + note.len());
        let mut end = body.floor_char_boundary(body_room);
        if let Some((start, _)) = body[..end].rmatch_indices(['&', ';']).next()
            && body.as_bytes()[start] == b'&'
        {
            end = start;
        }
        return format!(
            "{PROJECT_OPEN}{header}{}{note}{PROJECT_CLOSE}",
            &body[..end]
        );
    }
    unreachable!("a nested chain has a source")
}

fn read_nested_source(path: &Path) -> io::Result<(String, String, bool)> {
    let mut file = deepanvil_platform::fs::open_confined_regular(path)?;
    let mut digest = Sha256::new();
    let mut retained = Vec::new();
    let mut buffer = [0u8; 8192 + 3];
    let mut pending = 0;
    let mut shortened = false;
    loop {
        let read = match file.read(&mut buffer[pending..]) {
            Ok(0) => break,
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        digest.update(&buffer[pending..pending + read]);
        let bytes = &buffer[..pending + read];
        let valid = match std::str::from_utf8(bytes) {
            Ok(_) => bytes.len(),
            Err(error) if error.error_len().is_none() => error.valid_up_to(),
            Err(error) => return Err(io::Error::new(io::ErrorKind::InvalidData, error)),
        };
        if !shortened {
            let text = std::str::from_utf8(&bytes[..valid]).expect("checked UTF-8 prefix");
            let len = text.floor_char_boundary(CHAIN_BYTES - retained.len());
            retained.extend_from_slice(&bytes[..len]);
            shortened = len < valid;
        }
        pending = bytes.len() - valid;
        buffer.copy_within(valid..valid + pending, 0);
    }
    if pending != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "incomplete UTF-8 in project instructions",
        ));
    }
    Ok((
        String::from_utf8(retained).expect("checked UTF-8 prefix"),
        deepanvil_core::hex::lower(&digest.finalize()),
        shortened,
    ))
}

pub(crate) fn restore_nested_state(
    conversation: &mut Conversation,
    cwd: &Path,
    messages: &[Message],
    versions: &[NestedInstructionVersion],
    written_sources: &[PathBuf],
) {
    use deepanvil_core::tool_types::ToolStatus;
    let cwd = cwd.canonicalize().unwrap_or_else(|_| cwd.to_path_buf());
    let mut writes = HashMap::new();
    for message in messages {
        match message {
            Message::Assistant { tool_calls, .. } => {
                writes.clear();
                writes.extend(tool_calls.iter().filter_map(|call| {
                    matches!(call.function_name.as_str(), "write_file" | "edit")
                        .then_some((call.id.as_str(), call.function_name.as_str()))
                }));
            }
            Message::Tool {
                tool_call_id,
                content,
                terminal: Some(terminal),
                ..
            } if terminal.status == ToolStatus::Completed => {
                let path = match writes.remove(tool_call_id.as_str()) {
                    Some("edit") => content.strip_prefix("edited "),
                    Some("write_file") => content
                        .strip_prefix("wrote ")
                        .and_then(|text| text.split_once(" bytes to ").map(|(_, path)| path)),
                    _ => None,
                };
                if let Some(path) = path.map(|path| cwd.join(path))
                    && path
                        .file_name()
                        .is_some_and(|name| name == INSTRUCTIONS_FILE)
                    && let Ok(path) = path.canonicalize()
                {
                    conversation
                        .nested_instructions
                        .written_sources
                        .insert(path);
                }
            }
            _ => {}
        }
    }
    conversation
        .nested_instructions
        .written_sources
        .extend(written_sources.iter().cloned());
    let home = deepanvil_core::home::deepanvil_home();
    for version in versions
        .iter()
        .filter(|version| version.identity.workspace == cwd)
    {
        let source = &version.identity.source;
        if !home
            .as_deref()
            .is_some_and(|home| trusted_source(&cwd, source, home))
        {
            continue;
        }
        let path = cwd.join(source);
        let Ok((content, digest, shortened)) = read_nested_source(&path) else {
            continue;
        };
        let mut version = version.clone();
        if version.identity.digest.is_empty() {
            version.content = content;
            version.identity.digest = digest;
            version.identity.shortened = shortened;
        }
        conversation
            .nested_instructions
            .written_sources
            .remove(&path);
        conversation
            .nested_instructions
            .versions
            .insert(source.clone(), version);
    }
    render_effective_chain(conversation, &cwd, deepanvil_core::home::deepanvil_home().as_deref());
}

pub(crate) fn refresh_nested_instructions(conversation: &mut Conversation, cwd: &Path) {
    if conversation.nested_instructions.versions.is_empty() {
        return;
    }
    let cwd = cwd.canonicalize().unwrap_or_else(|_| cwd.to_owned());
    render_effective_chain(conversation, &cwd, deepanvil_core::home::deepanvil_home().as_deref());
}

pub(crate) fn queue_tool_touches(
    conversation: &mut Conversation,
    result: &deepanvil_core::tool_types::ToolResult,
) {
    use deepanvil_core::tool_types::ToolName;

    let modified = matches!(
        result.name,
        ToolName::WriteFile | ToolName::Edit | ToolName::ApplyPatch
    );
    let touches = &mut conversation.nested_instructions.pending_touches;
    let start = touches.len();
    touches.extend(
        result
            .touched_files
            .iter()
            .cloned()
            .map(|path| (path, modified)),
    );
    if result.name == ToolName::ApplyPatch {
        // Treat the patch as one touch when it changes its own instructions.
        touches[start..].sort_by_key(|(path, _)| {
            path.file_name()
                .is_some_and(|name| name == INSTRUCTIONS_FILE)
        });
    }
}

impl ProjectInstructions {
    pub(crate) fn append_nested_for_touches(
        &self,
        conversation: &mut Conversation,
        mut writer: Option<&mut SessionWriter>,
    ) {
        let touches = std::mem::take(&mut conversation.nested_instructions.pending_touches);
        let Some((root, home)) = self
            .trusted_workspace
            .as_ref()
            .zip(self.trust_home.as_deref())
        else {
            return;
        };
        let touches = touches
            .into_iter()
            .filter_map(|(path, modified)| {
                let path = match path.canonicalize() {
                    Ok(path) => path,
                    Err(error) if modified && error.kind() == io::ErrorKind::NotFound => {
                        path.parent()?.canonicalize().ok()?.join(path.file_name()?)
                    }
                    Err(_) => return None,
                };
                if !path.starts_with(root) {
                    return None;
                }
                let wrote_agents = modified
                    && path
                        .file_name()
                        .is_some_and(|name| name == INSTRUCTIONS_FILE);
                Some((path, wrote_agents))
            })
            .collect::<Vec<_>>();
        let last_writes = touches
            .iter()
            .enumerate()
            .filter_map(|(index, (path, wrote_agents))| wrote_agents.then_some((path, index)))
            .collect::<HashMap<_, _>>();
        for (index, (path, written_agents)) in touches.iter().enumerate() {
            let Some(parent) = path.parent().filter(|parent| parent.starts_with(root)) else {
                continue;
            };
            if *written_agents && parent != root {
                conversation
                    .nested_instructions
                    .written_sources
                    .insert(path.clone());
            }
            for dir in parent.ancestors().take_while(|dir| *dir != root) {
                let path = dir.join(INSTRUCTIONS_FILE);
                let source = path.strip_prefix(root).expect("workspace ancestor");
                if last_writes.get(&path).is_some_and(|write| *write >= index)
                    || !trusted_source(root, source, home)
                {
                    continue;
                }
                let Ok((content, digest, shortened)) = read_nested_source(&path) else {
                    continue;
                };
                let state = &mut conversation.nested_instructions;
                let written = state.written_sources.remove(&path);
                let previous = state.versions.get(source);
                if previous.is_some_and(|previous| previous.identity.digest == digest) {
                    continue;
                }
                let version = NestedInstructionVersion {
                    identity: NestedInstructionSource {
                        workspace: root.clone(),
                        source: source.to_owned(),
                        digest,
                        updated: previous.is_some() || written,
                        shortened,
                    },
                    content,
                };
                if let Some(writer) = writer.as_deref_mut()
                    && let Err(error) = writer.append_nested_instruction(&version)
                {
                    tracing::warn!(%error, "nested instructions could not be saved to the session");
                    writer.mark_degraded();
                }
                state.versions.insert(source.to_owned(), version);
            }
        }
        render_effective_chain(conversation, root, Some(home));
    }
}

fn find_project_root(cwd: &Path) -> Option<PathBuf> {
    // Search both the original path and canonical path to handle symlinks
    for start in [Some(cwd.to_path_buf()), cwd.canonicalize().ok()]
        .into_iter()
        .flatten()
    {
        for candidate in start.ancestors() {
            if candidate.join(".git").exists()
                || candidate.join("Cargo.toml").exists()
                || candidate.join("package.json").exists()
            {
                return Some(candidate.to_path_buf());
            }
        }
    }
    None
}

fn sorted_markdown_files(dir: &Path) -> io::Result<Vec<PathBuf>> {
    if !dir.is_dir() {
        return Ok(Vec::new());
    }

    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_file() && path.extension().and_then(|ext| ext.to_str()) == Some("md") {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

fn read_with_includes(
    path: &Path,
    visited: &mut HashSet<PathBuf>,
    allowed_root: Option<&Path>,
    trust_home: Option<&Path>,
    trusted_sources: &mut Vec<PathBuf>,
) -> io::Result<String> {
    let canonical = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    if !visited.insert(canonical.clone()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("cyclic @include in {}", path.display()),
        ));
    }

    let content = fs::read_to_string(path)?;
    if trust_home.is_some() {
        trusted_sources.push(canonical);
    }
    let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
    let mut output = String::new();
    let mut seen_includes = HashSet::new();

    for line in content.lines() {
        let trimmed = line.trim();
        if let Some(include_path) = trimmed.strip_prefix("@include ") {
            let include_path = include_path.trim();
            if include_path.is_empty() {
                continue;
            }
            let resolved = base_dir.join(include_path);
            // Path traversal guard: included file must reside within allowed_root
            if let Some(root) = allowed_root {
                let resolved_canonical =
                    resolved.canonicalize().unwrap_or_else(|_| resolved.clone());
                let root_canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
                if !resolved_canonical.starts_with(&root_canonical) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("@include path escapes project root: {}", include_path),
                    ));
                }
            }
            if let Some((root, home)) = allowed_root.zip(trust_home)
                && resolved.exists()
                && !trusted_project_file(root, &resolved, home)
            {
                continue;
            }
            if seen_includes.insert(resolved.clone()) {
                let included = read_with_includes(
                    &resolved,
                    visited,
                    allowed_root,
                    trust_home,
                    trusted_sources,
                )?;
                output.push_str(included.trim());
                output.push('\n');
            }
        } else {
            output.push_str(line);
            output.push('\n');
        }
    }

    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn trust_project(home: &Path, project: &Path) {
        deepanvil_core::config::folder_trust::set_trust_with_config_dir(
            project,
            home,
            deepanvil_core::config::folder_trust::TrustLevel::Trusted,
        )
        .unwrap();
    }

    use crate::history::SessionWriter;
    use deepanvil_core::conversation::{Conversation, Message};

    fn nested_project() -> (TempDir, TempDir, ProjectInstructions) {
        let project = TempDir::new().unwrap();
        let home = TempDir::new().unwrap();
        fs::create_dir(project.path().join(".git")).unwrap();
        fs::create_dir(project.path().join("src")).unwrap();
        fs::write(project.path().join("AGENTS.md"), "Root rules").unwrap();
        fs::write(project.path().join("src/one.txt"), "one").unwrap();
        fs::write(project.path().join("src/two.txt"), "two").unwrap();
        trust_project(home.path(), project.path());
        let instructions = load_for_cwd_with_home(project.path(), Some(home.path())).unwrap();
        (project, home, instructions)
    }

    fn touch(
        instructions: &ProjectInstructions,
        conversation: &mut Conversation,
        mut writer: Option<&mut SessionWriter>,
        project: &Path,
        path: &str,
    ) {
        use deepanvil_core::tool_types::{ToolName, ToolRequest, ToolStatus};
        let request = ToolRequest {
            id: path.into(),
            name: ToolName::ReadFile,
            action: deepanvil_core::approval_types::ActionKind::Read,
            target: None,
            raw_arguments: Some(serde_json::json!({"path": path}).to_string()),
        };
        let result = deepanvil_tools::registry::default_tool_registry()
            .execute(&request, &deepanvil_tools::ToolContext::new(project));
        assert_eq!(result.status, ToolStatus::Completed);
        crate::session::record_tool_result_for_agent(
            conversation,
