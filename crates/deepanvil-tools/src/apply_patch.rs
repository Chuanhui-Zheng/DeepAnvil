use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use deepanvil_core::tool_types::{
    FileChangePreview, FileEffect, ToolRequest, ToolResult, truncate_output,
};
use deepanvil_platform::fs::{
    FileAccess, FileIdentity, VerifiedDirectory, file_links, file_mode, stale_path,
};
use unicode_casefold::UnicodeCaseFold;
use unicode_normalization::UnicodeNormalization;

use crate::file_admission::{
    MAX_DIFF_OUTPUT_BYTES, MAX_EDIT_FILE_BYTES, build_file_change_preview_with_headers,
    read_utf8_reader_with_limit,
};
use crate::resolve_workspace_write_path;

const MAX_INPUT_BYTES: usize = 1024 * 1024;
const MAX_OPERATIONS: usize = 100;
const MAX_RETAINED_BYTES: usize = 64 * 1024 * 1024;
const MAX_LINE_TABLE_BYTES: usize = 64 * 1024 * 1024;
const MAX_MATCH_WORK: usize = 256 * 1024 * 1024;

#[derive(Debug)]
pub struct PatchError(String);

impl fmt::Display for PatchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl From<&str> for PatchError {
    fn from(message: &str) -> Self {
        Self(message.to_owned())
    }
}

pub(crate) struct Patch {
    pub(crate) ops: Vec<PatchOp>,
}

pub(crate) enum PatchOp {
    Add {
        path: String,
        lines: Vec<String>,
    },
    Delete {
        path: String,
    },
    Update {
        path: String,
        move_to: Option<String>,
        hunks: Vec<Hunk>,
    },
}

pub(crate) struct Hunk {
    pub(crate) context_hint: Option<String>,
    pub(crate) lines: Vec<HunkLine>,
    end_of_file: bool,
}

pub(crate) enum HunkLine {
    Context(String),
    Remove(String),
    Add(String),
}

pub(crate) fn parse_patch(input: &str) -> Result<Patch, PatchError> {
    if input.len() > MAX_INPUT_BYTES {
        return Err("patch input exceeds 1 MiB".into());
    }
    let lines: Vec<_> = input.lines().collect();
    let start = lines.iter().position(|line| !line.trim().is_empty());
    let end = lines.iter().rposition(|line| !line.trim().is_empty());
    let (Some(start), Some(end)) = (start, end) else {
        return Err("patch is empty".into());
    };
    if lines[start] != "*** Begin Patch" || lines[end] != "*** End Patch" {
        return Err("expected *** Begin Patch and *** End Patch".into());
    }

    let mut body = lines[start + 1..end].iter().copied().peekable();
    let mut ops = Vec::new();
    while let Some(line) = body.next() {
        if ops.len() == MAX_OPERATIONS {
            return Err("patch exceeds 100 operations".into());
        }
        let op = (|| {
            if let Some(path) = line.strip_prefix("*** Add File: ") {
                let path = parse_path(path)?;
                let mut lines = Vec::new();
                while let Some(text) = body.peek().and_then(|line| line.strip_prefix('+')) {
                    lines.push(text.to_owned());
                    body.next();
                }
                Ok(PatchOp::Add { path, lines })
            } else if let Some(path) = line.strip_prefix("*** Delete File: ") {
                Ok(PatchOp::Delete {
                    path: parse_path(path)?,
                })
            } else if let Some(path) = line.strip_prefix("*** Update File: ") {
                let path = parse_path(path)?;
                let move_to = if let Some(dest) = body
                    .peek()
                    .and_then(|line| line.strip_prefix("*** Move to: "))
                {
                    body.next();
                    Some(parse_path(dest)?)
                } else {
                    None
                };
                let mut hunks = Vec::new();
                while let Some(header) =
                    body.next_if(|line| *line == "@@" || line.starts_with("@@ "))
                {
                    hunks.push(parse_hunk(header, &mut body)?);
                }
                if hunks.is_empty() && move_to.is_none() {
                    return Err("expected at least one @@ hunk");
                }
                Ok(PatchOp::Update {
                    path,
                    move_to,
                    hunks,
                })
            } else {
                Err("expected an Add File, Delete File or Update File header")
            }
        })()
        .map_err(|reason| PatchError(format!("operation {} ({line}): {reason}", ops.len() + 1)))?;
        ops.push(op);
    }
    if ops.is_empty() {
        return Err("patch has no file operations".into());
    }
    Ok(Patch { ops })
}

fn parse_path(path: &str) -> Result<String, &'static str> {
    let path = path.trim();
    if path.is_empty() || path.contains('\0') {
        return Err("invalid file path");
    }
    Ok(path.to_owned())
}

fn parse_hunk<'a>(
    header: &str,
    body: &mut std::iter::Peekable<impl Iterator<Item = &'a str>>,
) -> Result<Hunk, &'static str> {
    let context_hint = header
        .strip_prefix("@@ ")
        .filter(|hint| !hint.is_empty())
        .map(str::to_owned);
    let mut lines = Vec::new();
    while let Some(line) = body.next_if(|line| line.starts_with([' ', '+', '-'])) {
        let text = line[1..].to_owned();
        lines.push(match line.as_bytes()[0] {
            b' ' => HunkLine::Context(text),
            b'-' => HunkLine::Remove(text),
            _ => HunkLine::Add(text),
        });
    }
    if lines.is_empty() {
        return Err("hunk has no lines");
    }
    if lines
        .iter()
        .all(|line| matches!(line, HunkLine::Context(_)))
    {
        return Err("hunk has no additions or removals");
    }
    let end_of_file = body.next_if_eq(&"*** End of File").is_some();
    Ok(Hunk {
        context_hint,
        lines,
        end_of_file,
    })
}

#[derive(Debug, serde::Serialize)]
pub struct PreparedPatch {
    root: PathBuf,
    root_identity: FileIdentity,
    ops: Vec<PlannedOp>,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct PlannedTarget {
    pub(crate) path: PathBuf,
    pub(crate) label: String,
    ancestor: PathBuf,
    ancestor_identity: FileIdentity,
    relative: String,
    requested_relative: String,
    mode: Option<u32>,
    identity: Option<FileIdentity>,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct PlannedOp {
    pub(crate) target: PlannedTarget,
    pub(crate) move_to: Option<PlannedTarget>,
    pub(crate) before: Option<String>,
    pub(crate) after: Option<String>,
    added: usize,
    removed: usize,
}

#[cfg(test)]
fn preflight(patch: &Patch, cwd: &Path) -> Result<PreparedPatch, PatchError> {
    preflight_or_cancel(patch, cwd, &|| false)
}

fn preflight_or_cancel(
    patch: &Patch,
    cwd: &Path,
    should_cancel: &dyn Fn() -> bool,
) -> Result<PreparedPatch, PatchError> {
    let root = cwd
        .canonicalize()
        .map_err(|error| PatchError(format!("cannot resolve workspace: {error}")))?;
    let root_identity = VerifiedDirectory::open(&root)
        .and_then(|directory| directory.identity())
        .map_err(|error| PatchError(format!("cannot verify workspace: {error}")))?;
    let mut identities = HashSet::new();
    let mut retained = 0;
    let mut matching = MatchBudget {
        remaining: MAX_MATCH_WORK,
        should_cancel,
    };
    let mut seen = HashSet::new();
    let mut ops = Vec::with_capacity(patch.ops.len());
    for (index, op) in patch.ops.iter().enumerate() {
        let (name, path, destination) = match op {
            PatchOp::Add { path, .. } => ("add", path, None),
            PatchOp::Delete { path } => ("delete", path, None),
            PatchOp::Update { path, move_to, .. } => ("update", path, move_to.as_deref()),
        };
        let planned = (|| {
            if should_cancel() {
                return Err("patch cancelled".into());
            }
            let removes_source = matches!(op, PatchOp::Delete { .. }) || destination.is_some();
            let mut target = resolve_target(cwd, &root, path, removes_source, &mut seen)?;
            let move_to = destination
                .map(|dest| resolve_target(cwd, &root, dest, false, &mut seen))
                .transpose()?;
            if let Some(dest) = &move_to {
                require_missing(dest)?;
            }
            let (before, after, (added, removed)) = match op {
                PatchOp::Add { lines, .. } => {
                    require_missing(&target)?;
                    let mut text = lines.join("\n");
                    if !lines.is_empty() {
                        text.push('\n');
                    }
                    (None, Some(text), (lines.len(), 0))
                }
                PatchOp::Delete { .. } => {
                    let before = read_existing(&mut target, should_cancel)?;
                    let removed = before.lines().count();
                    (Some(before), None, (0, removed))
                }
                PatchOp::Update { hunks, .. } => {
                    let before = read_existing(&mut target, should_cancel)?;
                    let after = apply_hunks(&before, hunks, &mut matching)?;
                    let counts = hunks.iter().flat_map(|hunk| &hunk.lines).fold(
                        (0, 0),
                        |(added, removed), line| match line {
                            HunkLine::Add(_) => (added + 1, removed),
                            HunkLine::Remove(_) => (added, removed + 1),
                            HunkLine::Context(_) => (added, removed),
                        },
                    );
                    (Some(before), Some(after), counts)
                }
            };
            if let Some(after) = &after
                && after.len() > MAX_EDIT_FILE_BYTES
            {
                return Err(format!("result exceeds {MAX_EDIT_FILE_BYTES} bytes"));
            }
            if let Some(identity) = target.identity
                && !identities.insert(identity)
            {
                return Err(format!("repeated path: {path}"));
            }
            retained +=
                before.as_ref().map_or(0, String::len) + after.as_ref().map_or(0, String::len);
            if retained > MAX_RETAINED_BYTES {
                return Err("patch before-and-after text exceeds 64 MiB".into());
            }
            Ok(PlannedOp {
                target,
                move_to,
                before,
                after,
                added,
                removed,
            })
        })()
        .map_err(|reason: String| {
            PatchError(format!("operation {} ({name} {path}): {reason}", index + 1))
        })?;
        ops.push(planned);
    }
    Ok(PreparedPatch {
        root,
        root_identity,
        ops,
    })
}

fn resolve_target(
    cwd: &Path,
    root: &Path,
    label: &str,
    removes_source: bool,
    seen: &mut HashSet<PathBuf>,
) -> Result<PlannedTarget, String> {
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        let requested = Path::new(label);
        if matches!(requested.components().next(), Some(Component::Prefix(prefix))
            if !matches!(prefix.kind(), Prefix::Disk(_)) || !requested.is_absolute())
            || (requested.has_root() && !requested.is_absolute())
        {
            return Err(format!("unsupported Windows path: {label}"));
        }
        let full = cwd.join(requested);
        deepanvil_platform::fs::PathPolicy::windows_sandbox()
            .identity(&full.to_string_lossy())
            .map_err(|error| error.to_string())?;
    }
    let path = resolve_workspace_write_path(cwd, label)?;
    let mut ancestor = path.as_path();
    let (canonical, directory) = loop {
        match fs::symlink_metadata(ancestor) {
            Ok(metadata) => {
                let canonical = ancestor
                    .canonicalize()
                    .map_err(|error| format!("cannot resolve {label}: {error}"))?;
                if !canonical.starts_with(root) {
                    return Err(format!("path escapes workspace: {label}"));
                }
                if ancestor == path {
                    if removes_source && metadata.is_symlink() {
                        return Err(format!("cannot delete or move symbolic link {label}"));
                    }
                    let directory = canonical.parent().unwrap_or(root).to_path_buf();
                    break (canonical, directory);
                }
                if !metadata.is_dir() && !canonical.is_dir() {
                    return Err(format!("a parent of {label} is not a directory"));
                }
                let resolved = canonical.join(
                    path.strip_prefix(ancestor)
                        .expect("ancestor of resolved path"),
                );
                break (resolved, canonical);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                ancestor = ancestor
                    .parent()
                    .ok_or_else(|| format!("cannot resolve {label}: {error}"))?;
            }
            Err(error) => return Err(format!("cannot resolve {label}: {error}")),
        }
    };
    let verified = VerifiedDirectory::open(&directory).map_err(|error| error.to_string())?;
    let case_insensitive = verified.ignores_case(&directory);
    let key = path_key(&canonical, case_insensitive);
    if seen.contains(&key) {
        return Err(format!("repeated path: {label}"));
    }
    if seen
        .iter()
        .any(|previous| previous.starts_with(&key) || key.starts_with(previous))
    {
        return Err(format!(
            "file path conflicts with another operation: {label}"
        ));
    }
    let relative = workspace_label(root, &canonical)?;
    let requested_relative = workspace_label(cwd, &path)?;
    if relative.is_empty() {
        return Err("patch target must name a file inside the workspace".into());
    }
    seen.insert(key);
    Ok(PlannedTarget {
        path: canonical,
        label: label.to_owned(),
        ancestor: directory,
        ancestor_identity: verified.identity().map_err(|error| error.to_string())?,
        relative,
        requested_relative,
        mode: None,
        identity: None,
    })
}

pub(crate) fn workspace_label(root: &Path, path: &Path) -> Result<String, String> {
    path.strip_prefix(root)
        .ok()
        .and_then(Path::to_str)
        .map(|label| {
            if cfg!(windows) {
                label.replace('\\', "/")
            } else {
                label.to_owned()
            }
        })
        .ok_or_else(|| {
            format!(
                "cannot express {} relative to the workspace",
                path.display()
            )
        })
}

fn path_key(path: &Path, case_insensitive: bool) -> PathBuf {
    let name = path.to_string_lossy();
    let normalized: String = name.nfc().collect();
    if case_insensitive {
        PathBuf::from(normalized.as_str().case_fold().nfc().collect::<String>())
    } else {
        PathBuf::from(normalized)
    }
}

fn require_missing(target: &PlannedTarget) -> Result<(), String> {
    match target.path.try_exists() {
        Ok(false) => Ok(()),
        Ok(true) => Err(format!("{} already exists", target.label)),
        Err(error) => Err(format!("cannot check {}: {error}", target.label)),
    }
}

fn read_existing(
    target: &mut PlannedTarget,
    should_cancel: &dyn Fn() -> bool,
) -> Result<String, String> {
    let read = || -> io::Result<(FileIdentity, Option<u32>, String)> {
        let directory = VerifiedDirectory::open(&target.ancestor)?;
        if directory.identity()? != target.ancestor_identity
            || target.path.parent() != Some(&target.ancestor)
        {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "file or parent is missing",
            ));
        }
        let file = directory.open_file(target.file_name(), FileAccess::Read)?;
        let identity = single_link_identity(&file)?;
        Ok((
            identity,
            file_mode(&file)?,
            read_opened(&file, should_cancel)?,
        ))
    };
    let (identity, mode, before) = read().map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            format!("{} does not exist", target.label)
        } else {
            format!("cannot read {}: {error}", target.label)
        }
    })?;
    target.identity = Some(identity);
    target.mode = mode;
    Ok(before)
}

fn single_link_identity(file: &fs::File) -> io::Result<FileIdentity> {
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("expected a regular file"));
    }
    let links = file_links(file)?;
    if links.count > 1 {
        return Err(io::Error::other("file has more than one hard link"));
    }
    Ok(links.identity)
}

fn read_opened(file: &fs::File, should_cancel: &dyn Fn() -> bool) -> io::Result<String> {
    let declared = file.metadata()?.len();
    let max = MAX_EDIT_FILE_BYTES as u64;
    if declared > max {
        return Err(io::Error::other(format!("file exceeds {max} bytes")));
    }
    read_utf8_reader_with_limit(file, declared, max, should_cancel).map_err(io::Error::other)
}

impl PlannedTarget {
    fn file_name(&self) -> &std::ffi::OsStr {
        self.path.file_name().expect("patch target has a file name")
    }

    fn parent_for_write(
        &self,
        plan: &PreparedPatch,
        created: &mut HashSet<FileIdentity>,
        effects: &mut Vec<FileEffect>,
    ) -> io::Result<VerifiedDirectory> {
        // Unix directory descriptors keep operations on the checked directory
        // even if another process moves it after the walk.
        let mut directory = VerifiedDirectory::open(&plan.root)?;
        if directory.identity()? != plan.root_identity {
            return Err(stale_path());
        }
        let mut path = plan.root.clone();
        for component in self
            .ancestor
            .strip_prefix(&plan.root)
            .expect("checked workspace ancestor")
            .iter()
        {
            directory = directory.child(component)?;
            path.push(component);
        }
        if directory.identity()? != self.ancestor_identity {
            return Err(stale_path());
        }
        let parent = self.path.parent().expect("patch target has a parent");
        for component in parent
            .strip_prefix(&path)
            .expect("checked target ancestor")
            .iter()
        {
            let next = path.join(component);
            directory = match directory.child(component) {
                Ok(child) if created.contains(&child.identity()?) => child,
                Ok(_) => return Err(stale_path()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    let label = workspace_label(&plan.root, &next).map_err(io::Error::other)?;
                    directory.create_directory(component)?;
                    effects.push(FileEffect::CreatedDirectory(label));
                    let child = directory.child(component)?;
                    created.insert(child.identity()?);
                    child
                }
                Err(error) => return Err(error),
            };
            path = next;
        }
        Ok(directory)
    }

    fn verify_existing(
        &self,
        directory: &VerifiedDirectory,
        access: FileAccess,
        before: &str,
    ) -> io::Result<fs::File> {
        let file = directory.open_file(self.file_name(), access)?;
        self.verify_contents(&file, before)?;
        Ok(file)
    }

    fn verify_contents(&self, mut file: &fs::File, before: &str) -> io::Result<()> {
        file.seek(SeekFrom::Start(0))?;
        if Some(single_link_identity(file)?) != self.identity
            || read_opened(file, &|| false)? != before
            || file_mode(file)? != self.mode
        {
            return Err(stale_path());
        }
        single_link_identity(file)?;
        Ok(())
    }
}

fn apply_hunks(
    original: &str,
    hunks: &[Hunk],
    budget: &mut MatchBudget<'_>,
) -> Result<String, String> {
    if hunks.is_empty() {
        return Ok(original.to_owned());
    }
    let source_count = original.lines().count();
    let add_count = hunks
        .iter()
        .flat_map(|hunk| &hunk.lines)
        .filter(|line| matches!(line, HunkLine::Add(_)))
        .count();
    let max_hunk_lines = hunks.iter().map(|hunk| hunk.lines.len()).max().unwrap_or(0);
    let result_capacity = source_count + add_count;
    if (source_count + result_capacity + max_hunk_lines) * size_of::<&str>() > MAX_LINE_TABLE_BYTES
    {
        return Err("patch line tables exceed the working memory limit".into());
    }
    let mut source = Vec::with_capacity(source_count);
    source.extend(original.lines());
    let mut result = Vec::with_capacity(result_capacity);
    let mut cursor = 0;
    let original_terminated = original.ends_with('\n');
    let mut trailing_newline = false;
    for (index, hunk) in hunks.iter().enumerate() {
        let start = if let Some(hint) = &hunk.context_hint {
            find_match(&source, cursor, &[hint.as_str()], false, budget)
                .map_err(|reason| format!("hunk {} hint: {reason}", index + 1))?
                + 1
        } else {
            cursor
        };
        let mut old = Vec::with_capacity(hunk.lines.len());
        old.extend(hunk.lines.iter().filter_map(|line| match line {
            HunkLine::Context(text) | HunkLine::Remove(text) => Some(text.as_str()),
            HunkLine::Add(_) => None,
        }));
        let offset = if old.is_empty() {
            if hunk.end_of_file || hunk.context_hint.is_none() {
                source.len()
            } else {
                start
            }
        } else {
            find_match(&source, start, &old, hunk.end_of_file, budget)
                .map_err(|reason| format!("hunk {}: {reason}", index + 1))?
        };
        if cursor < offset {
            trailing_newline = offset < source.len() || original_terminated;
            result.extend_from_slice(&source[cursor..offset]);
        }
        cursor = offset;
        for line in &hunk.lines {
            match line {
                HunkLine::Context(_) => {
                    result.push(source[cursor]);
                    cursor += 1;
                    trailing_newline = cursor < source.len() || original_terminated;
                }
                HunkLine::Remove(_) => cursor += 1,
                HunkLine::Add(text) => {
                    trailing_newline =
                        text.is_empty() || original.is_empty() || original_terminated;
                    result.push(text);
                }
            }
        }
    }
    result.extend_from_slice(&source[cursor..]);
    if cursor < source.len() {
        trailing_newline = original_terminated;
    }
    let newline_count = original.bytes().filter(|byte| *byte == b'\n').count();
    let ending = if original.match_indices("\r\n").count() > newline_count / 2 {
        "\r\n"
    } else {
        "\n"
    };
    let mut updated = result.join(ending);
    if trailing_newline {
        updated.push_str(ending);
    }
    Ok(updated)
}

struct MatchBudget<'a> {
    remaining: usize,
    should_cancel: &'a dyn Fn() -> bool,
}

impl MatchBudget<'_> {
    fn compare(&mut self, actual: &str, expected: &str) -> Result<(), &'static str> {
        if (self.should_cancel)() {
            return Err("patch cancelled");
        }
        // Trimming can scan both strings, so charge input bytes as well as comparisons.
        let work = 16 + actual.len() + expected.len();
        self.remaining = self
            .remaining
            .checked_sub(work)
            .ok_or("patch matching work limit exceeded")?;
        Ok(())
    }
}

fn find_match(
    source: &[&str],
    start: usize,
    old: &[&str],
    end_of_file: bool,
    budget: &mut MatchBudget<'_>,
) -> Result<usize, &'static str> {
    let last = source
        .len()
        .checked_sub(old.len())
        .filter(|last| *last >= start)
        .ok_or("context was not found")?;
    let first = if end_of_file { last } else { start };
    let normalizers: [fn(&str) -> &str; 3] = [|line| line, str::trim_end, str::trim];
    for (level, normalize) in normalizers.into_iter().enumerate() {
        let mut found = None;
        for offset in first..=last {
            if lines_match(&source[offset..], old, normalize, budget)?
                && found.replace(offset).is_some()
            {
                return Err("context matched multiple locations");
            }
        }
        if let Some(offset) = found {
            if level > 0 {
                for earlier in 0..start {
                    if lines_match(&source[earlier..], old, normalizers[0], budget)? {
                        return Err("ambiguous context: exact match before the current position");
                    }
                }
            }
            return Ok(offset);
        }
    }
    Err("context was not found")
}

fn lines_match(
    source: &[&str],
    old: &[&str],
    normalize: fn(&str) -> &str,
    budget: &mut MatchBudget<'_>,
) -> Result<bool, &'static str> {
    for (actual, expected) in source.iter().zip(old) {
        budget.compare(actual, expected)?;
        if normalize(actual) != normalize(expected) {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(serde::Deserialize)]
struct PatchArgs {
    input: String,
}

fn parse_request(request: &ToolRequest) -> Result<Patch, PatchError> {
    let raw = request
        .raw_arguments
        .as_deref()
        .ok_or("missing patch arguments")?;
    // A JSON escape can occupy six bytes per decoded byte.
    if raw.len() > 6 * MAX_INPUT_BYTES + 1024 {
        return Err("patch input exceeds 1 MiB".into());
    }
    let args: PatchArgs = serde_json::from_str(raw)
        .map_err(|error| PatchError(format!("invalid patch arguments: {error}")))?;
    parse_patch(&args.input)
}

/// Prepare the paths and file contents once for this invocation.
pub fn prepare(
    request: &ToolRequest,
    cwd: &Path,
    should_cancel: impl Fn() -> bool,
) -> Result<PreparedPatch, PatchError> {
    preflight_or_cancel(&parse_request(request)?, cwd, &should_cancel)
}

impl PreparedPatch {
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn approval_targets(&self) -> impl Iterator<Item = &str> {
        self.ops
            .iter()
            .flat_map(|op| std::iter::once(&op.target).chain(op.move_to.as_ref()))
            .flat_map(|target| {
                std::iter::once(target.relative.as_str()).chain(
                    (target.requested_relative != target.relative)
                        .then_some(target.requested_relative.as_str()),
                )
            })
    }

    pub fn approval_fingerprint(&self) -> Option<[u8; 32]> {
        use sha2::{Digest, Sha256};

        struct HashWriter(Sha256);
        impl Write for HashWriter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.update(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let mut writer = HashWriter(Sha256::new());
        serde_json::to_writer(&mut writer, self).ok()?;
        Some(writer.0.finalize().into())
    }

    pub fn pre_images(&self) -> impl Iterator<Item = (&str, Option<(&str, Option<u32>)>)> {
        self.ops.iter().flat_map(|op| {
            let source = (
                &*op.target.relative,
                op.before.as_deref().map(|before| (before, op.target.mode)),
            );
            std::iter::once(source).chain(op.move_to.as_ref().map(|dest| (&*dest.relative, None)))
        })
    }

    pub fn preview(&self) -> String {
        patch_diff(&self.ops)
    }

    pub fn commit(&self, request: &ToolRequest, should_cancel: impl Fn() -> bool) -> ToolResult {
        let mut result = commit(request, self, &should_cancel);
        result.touched_files = result
            .file_effects
            .iter()
            .filter_map(|effect| match effect {
                FileEffect::Written(path) | FileEffect::Deleted(path) => Some(self.root.join(path)),
                FileEffect::CreatedDirectory(_) => None,
            })
            .collect();
        result
    }
}

pub(crate) fn execute(
    request: &ToolRequest,
    cwd: &Path,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    match prepare(request, cwd, &should_cancel) {
        Ok(plan) => plan.commit(request, &should_cancel),
        Err(error) => ToolResult::failed(request, format!("patch preflight failed: {error}"), None),
    }
}

fn commit(
    request: &ToolRequest,
    plan: &PreparedPatch,
    should_cancel: &dyn Fn() -> bool,
) -> ToolResult {
    let mut written = Vec::new();
    let mut effects = Vec::new();
    let mut created = HashSet::new();
    for (index, op) in plan.ops.iter().enumerate() {
        let first_effect = effects.len();
        let cancelled = should_cancel();
        let outcome = if cancelled {
            Err(io::Error::new(io::ErrorKind::Interrupted, "patch cancelled").into())
        } else {
            op.write(plan, &mut created, &mut effects)
        };
        for effect in &effects[first_effect..] {
            if let FileEffect::CreatedDirectory(path) = effect {
                written.push(format!("created directory {path}"));
            }
        }
        if let Err(WriteFailure { error, changed }) = outcome {
            let failed = if cancelled {
                "(none)".to_owned()
            } else {
                op.label()
            };
            let pending = plan.ops[index + usize::from(!cancelled)..]
                .iter()
                .map(PlannedOp::label)
                .collect::<Vec<_>>();
            let mut result = if cancelled {
                if effects.is_empty() {
                    ToolResult::cancelled_before_start(request, "patch cancelled")
                } else {
                    ToolResult::cancelled(request, "patch cancelled", None)
                }
            } else {
                ToolResult::failed(request, format!("failed to apply {failed}: {error}"), None)
            };
            let written = if written.is_empty() {
                "(none)".into()
            } else {
                written.join("\n")
            };
            let pending = if pending.is_empty() {
                "(none)".into()
            } else {
                pending.join(", ")
            };
            result.output = Some(format!(
                "Written:\n{written}\nFailed: {failed}\nNot attempted: {pending}\nReason: {error}"
            ));
            result.file_effects = effects;
            let mut diff = patch_diff(&plan.ops[..index]);
            if let Some((target, file)) = changed {
                if let Some(output) = &mut result.output {
                    output.push_str(&format!("\nPartially written: {}", target.label));
                }
                diff.push_str(&op.partial_preview(target, &file));
                diff = truncate_output(diff, MAX_DIFF_OUTPUT_BYTES).0;
            }
            return if diff.is_empty() {
                result
            } else {
                result.with_file_change_preview(FileChangePreview::Patch { text: diff })
            };
        }
        written.push(op.summary());
    }
    let mut result = ToolResult::completed(request, written.join("\n"), false);
    result.file_effects = effects;
