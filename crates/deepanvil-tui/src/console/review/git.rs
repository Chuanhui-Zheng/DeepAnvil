use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use deepanvil_platform::fs::{FileIdentity, VerifiedDirectory};
use deepanvil_tools::{open_relative_file, open_workspace_root, read_relative_link};

use super::{PushTarget, ReviewFile, ReviewSnapshot, ReviewStatus, ReviewWrite};
use crate::git_command::{
    GitCommandResult, GitWrite, run_git, run_git_read, run_git_with_index, run_git_write,
    run_git_write_controlled, run_git_write_with_index,
};
use crate::workspace_status::discover_git_identity;

const MAX_FILES: usize = 500;
const MAX_DIFF_BYTES: usize = 256 * 1024;
const MAX_HUNK_BLOB_BYTES: usize = 8 * 1024 * 1024;
const GIT_LIMIT: usize = 1024 * 1024;
const GIT_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const LOSSY: &str = "\n… diff contains non-UTF-8 text";
pub(super) const TRUNCATED: &str = "\n… diff truncated";

pub(super) struct WorkspaceRoot {
    directory: VerifiedDirectory,
    identity: FileIdentity,
    git_dir: Option<GitDirectory>,
}

struct GitDirectory {
    path: PathBuf,
    _directory: VerifiedDirectory,
    identity: FileIdentity,
}

impl GitDirectory {
    fn open(path: PathBuf) -> io::Result<Self> {
        let directory = open_workspace_root(&path)?;
        let identity = directory.identity()?;
        Ok(Self {
            path,
            _directory: directory,
            identity,
        })
    }
}

impl WorkspaceRoot {
    fn open(workspace: &Path) -> io::Result<Self> {
        let directory = open_workspace_root(&workspace.canonicalize()?)?;
        let identity = directory.identity()?;
        Ok(Self {
            directory,
            identity,
            git_dir: None,
        })
    }

    pub(super) fn git_dir(&self) -> Option<&Path> {
        self.git_dir
            .as_ref()
            .map(|directory| directory.path.as_path())
    }

    fn verify(&self, workspace: &Path) -> io::Result<()> {
        if Self::open(workspace)?.identity != self.identity {
            return Err(io::Error::other("the workspace directory changed."));
        }
        Ok(())
    }
}

impl fmt::Debug for WorkspaceRoot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkspaceRoot")
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}

pub(super) fn git(workspace: &Path, args: &[&str]) -> io::Result<GitCommandResult> {
    query_git(workspace, args, || false)
}

pub(super) fn preparation_query(
    workspace: &Path,
    args: &[&str],
    cancelled: &AtomicBool,
) -> io::Result<GitCommandResult> {
    let should_cancel = || cancelled.load(Ordering::Relaxed);
    if should_cancel() {
        return Err(io::ErrorKind::Interrupted.into());
    }
    query_git(workspace, args, should_cancel)
}

fn query_git(
    workspace: &Path,
    args: &[&str],
    should_cancel: impl Fn() -> bool,
) -> io::Result<GitCommandResult> {
    let query = |args: &[&str], index: Option<&Path>| {
        run_git_read(
            workspace,
            args,
            "tui:review",
            GIT_TIMEOUT,
            GIT_LIMIT,
            index,
            &should_cancel,
        )
    };
    if args != ["write-tree"] {
        return query(args, None);
    }
    // Git updates its cached tree in the index during write-tree. Keep that
    // update in a disposable copy so reading Review cannot rewrite the index.
    let git_dir = resolve_git_dir(workspace, &mut |_, args| query(args, None))
        .ok_or_else(|| io::Error::other("Git could not find the index directory."))?;
    let temporary = tempfile::Builder::new()
        .prefix("deepanvil-review-tree-")
        .tempdir_in(&git_dir)?;
    let copy = temporary.path().join("index");
    match fs::copy(git_dir.join("index"), &copy) {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    query(args, Some(&copy))
}

fn checked(
    output: io::Result<GitCommandResult>,
    operation: &str,
) -> Result<GitCommandResult, String> {
    let output = output.map_err(|error| format!("Could not {operation}: {error}"))?;
    if output.timed_out {
        return Err(format!("Git timed out while trying to {operation}."));
    }
    Ok(output)
}

fn require_success(output: GitCommandResult, operation: &str) -> Result<GitCommandResult, String> {
    if output.success {
        Ok(output)
    } else {
        Err(format!("Git could not {operation}."))
    }
}

fn repository_prefix(
    workspace: &Path,
    run: &mut impl FnMut(&Path, &[&str]) -> io::Result<GitCommandResult>,
) -> Result<String, String> {
    let operation = "find the workspace in the repository";
    let output = require_success(
        checked(run(workspace, &["rev-parse", "--show-prefix"]), operation)?,
        operation,
    )?;
    let text =
        std::str::from_utf8(&output.stdout).map_err(|_| format!("Git could not {operation}."))?;
    Ok(text.strip_suffix('\n').unwrap_or(text).to_owned())
}

fn resolve_git_dir(
    workspace: &Path,
    run: &mut impl FnMut(&Path, &[&str]) -> io::Result<GitCommandResult>,
) -> Option<PathBuf> {
    let output = run(workspace, &["rev-parse", "--absolute-git-dir"]).ok()?;
    if !output.success || output.stdout_omitted {
        return None;
    }
    let path = std::str::from_utf8(&output.stdout)
        .ok()?
        .strip_suffix('\n')?;
    Path::new(path).canonicalize().ok()
}

pub(super) fn read_snapshot(
    workspace: &Path,
    mut run: impl FnMut(&Path, &[&str]) -> io::Result<GitCommandResult>,
) -> Result<Option<ReviewSnapshot>, String> {
    let root = WorkspaceRoot::open(workspace).ok();
    let inside = checked(
        run(workspace, &["rev-parse", "--is-inside-work-tree"]),
        "find the working tree",
    )?;
    if !inside.success || inside.stdout.trim_ascii() != b"true" {
        return Ok(None);
    }
    let root = root.map(|mut root| {
        root.git_dir =
            resolve_git_dir(workspace, &mut run).and_then(|path| GitDirectory::open(path).ok());
        Arc::new(root)
    });
    let prefix = repository_prefix(workspace, &mut run)?;
    let displayed = CommitTarget::read(workspace, &mut run);
    let operation = "list working-tree changes";
    let status = require_success(
        checked(
            run(
                workspace,
                &[
                    "status",
                    "--porcelain=v1",
                    "-z",
                    "--untracked-files=all",
                    "--",
                    ".",
                ],
            ),
            operation,
        )?,
        operation,
    )?;
    let operation = "count changed lines";
    let mut stats = Vec::new();
    let mut partial_stats = status.stdout_omitted;
    for staged in [false, true] {
        let mut args = vec![
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--relative",
            "--numstat",
            "-z",
        ];
        if staged {
            args.push("--cached");
        }
        args.extend(["--", "."]);
        let output = require_success(checked(run(workspace, &args), operation)?, operation)?;
        partial_stats |= output.stdout_omitted;
        stats.push(output);
    }
    let stats = [
        numstat(complete_records(&stats[0])),
        numstat(complete_records(&stats[1])),
    ];
    let staged = checked(
        run(
            workspace,
            &[
                "diff",
                "--cached",
                "--quiet",
                "--no-ext-diff",
                "--no-textconv",
                "--no-relative",
                "--",
            ],
        ),
        "check what is staged",
    )?;
    let has_staged = if staged.exit_code == Some(1) {
        true
    } else {
        require_success(staged, "check what is staged")?;
        false
    };
    let branch = discover_git_identity(workspace, |path, args| {
        let output = run(path, args)?;
        if output.timed_out {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Git timed out while reading the branch.",
            ));
        }
        Ok(output)
    });
    let commit_scope = has_staged.then(|| {
        let displayed = displayed?;
        if CommitTarget::read(workspace, &mut run)? != displayed {
            return Err(STAGED_CHANGED.into());
        }
        CommitScope::read(workspace, &prefix, displayed, &mut run)
    });
    let mut snapshot = ReviewSnapshot {
        push: push_target(workspace, branch.as_ref(), &mut run),
        branch,
        files: Vec::new(),
        commit_scope,
        workspace_root: root.clone(),
        more_files: 0,
        partial_status: status.stdout_omitted,
        partial_stats,
        insertions: 0,
        deletions: 0,
    };
    let mut groups = [Vec::new(), Vec::new()];
    let mut untracked_files = 0;
    for file in status_files(complete_records(&status), prefix.as_bytes()) {
        untracked_files += usize::from(file.status == ReviewStatus::Untracked);
        let group = &mut groups[usize::from(file.staged)];
        if group.len() < MAX_FILES {
            group.push(file);
        } else {
            snapshot.more_files += 1;
        }
    }
    let [mut changes, mut staged] = groups;
    let capacity = MAX_FILES - staged.len();
    snapshot.more_files += changes.len().saturating_sub(capacity);
    changes.truncate(capacity);
    staged.append(&mut changes);
    snapshot.files = staged;
    snapshot.partial_stats |= snapshot
        .files
        .iter()
        .filter(|file| file.status == ReviewStatus::Untracked)
        .count()
        < untracked_files;
    for &(insertions, deletions, _) in stats.iter().flat_map(HashMap::values) {
        snapshot.insertions = snapshot.insertions.saturating_add(insertions);
        snapshot.deletions = snapshot.deletions.saturating_add(deletions);
    }
    let verified_root = root.as_ref().filter(|root| root.verify(workspace).is_ok());
    for file in &mut snapshot.files {
        file.workspace_root = root.clone();
        if file.status == ReviewStatus::Untracked {
            if let Some(contents) =
                verified_root.and_then(|root| read_untracked(&root.directory, file).ok())
            {
                file.binary = contents.binary();
                if !file.binary {
                    snapshot.partial_stats |= contents.truncated;
                    file.insertions = contents.lines();
                    snapshot.insertions = snapshot.insertions.saturating_add(file.insertions);
                }
            } else {
                file.unreadable = true;
                snapshot.partial_stats = true;
            }
        } else if let Some(&(insertions, deletions, binary)) =
            stats[usize::from(file.staged)].get(file.path.as_bytes())
        {
            file.insertions = insertions;
            file.deletions = deletions;
            file.binary = binary;
        }
    }
    Ok(Some(snapshot))
}

fn complete_records(output: &GitCommandResult) -> &[u8] {
    let bytes = &output.stdout;
    if output.stdout_omitted {
        let end = bytes
            .iter()
            .rposition(|byte| *byte == 0)
            .map_or(0, |index| index + 1);
        &bytes[..end]
    } else {
        bytes
    }
}

fn status_files<'a>(bytes: &'a [u8], prefix: &'a [u8]) -> impl Iterator<Item = ReviewFile> + 'a {
    let mut records = bytes.split(|byte| *byte == 0);
    std::iter::from_fn(move || {
        loop {
            let record = records.next()?;
            let Some((&[index, worktree], path)) = record.first_chunk::<2>().zip(record.get(3..))
            else {
                continue;
            };
            let moved = |code| matches!(code, b'R' | b'C');
            let previous_path = if moved(index) || moved(worktree) {
                let old = records.next().filter(|path| !path.is_empty())?;
                old.strip_prefix(prefix)
                    .and_then(|path| std::str::from_utf8(path).ok())
                    .map(str::to_owned)
            } else {
                None
            };
            let Some(path) = path.strip_prefix(prefix) else {
                continue;
            };
            let valid_path = std::str::from_utf8(path).is_ok();
            let row = |staged, status, previous_path| ReviewFile {
                path: String::from_utf8_lossy(path).into_owned(),
                status,
                staged,
                previous_path,
                valid_path,
                insertions: 0,
                deletions: 0,
                binary: false,
                unreadable: false,
                workspace_root: None,
            };
            return Some(match [index, worktree] {
                [b'?', b'?'] => [None, Some(row(false, ReviewStatus::Untracked, None))],
                [b'!', b'!'] => continue,
                [b'U', _] | [_, b'U'] | [b'A', b'A'] | [b'D', b'D'] => {
                    [None, Some(row(false, ReviewStatus::Unmerged, None))]
                }
                _ => [
                    (index != b' ').then(|| {
                        row(
                            true,
                            ReviewStatus::from_status(index),
                            moved(index).then(|| previous_path.clone()).flatten(),
                        )
                    }),
                    (worktree != b' ').then(|| {
                        row(
                            false,
                            ReviewStatus::from_status(worktree),
                            moved(worktree).then_some(previous_path).flatten(),
                        )
                    }),
                ],
            });
        }
    })
    .flatten()
    .flatten()
}

fn numstat(bytes: &[u8]) -> HashMap<&[u8], (usize, usize, bool)> {
    let mut stats = HashMap::new();
    let mut records = bytes.split(|byte| *byte == 0);
    while let Some(record) = records.next() {
        let mut parts = record.splitn(3, |byte| *byte == b'\t');
        let (Some(added), Some(removed), Some(mut path)) =
            (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if path.is_empty() {
            let _old = records.next();
            let Some(new) = records.next() else {
                break;
            };
            path = new;
        }
        let parse = |value: &[u8]| {
            std::str::from_utf8(value)
                .ok()
                .and_then(|text| text.parse().ok())
                .unwrap_or(0)
        };
        stats.insert(
            path,
            (
                parse(added),
                parse(removed),
                added == b"-" || removed == b"-",
            ),
        );
    }
    stats
}

struct Untracked {
    bytes: Vec<u8>,
    mode: &'static str,
    truncated: bool,
}

impl Untracked {
    fn binary(&self) -> bool {
        self.bytes[..self.bytes.len().min(8192)].contains(&0)
    }

    fn lines(&self) -> usize {
        self.bytes.iter().filter(|byte| **byte == b'\n').count()
            + usize::from(self.bytes.last().is_some_and(|byte| *byte != b'\n'))
    }
}

fn read_untracked(root: &VerifiedDirectory, file: &ReviewFile) -> io::Result<Untracked> {
    let relative = Path::new(&file.path);
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "Expected a file inside the workspace.",
        )
    };
    if !file.valid_path
        || !relative
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(invalid());
    }
    let mut contents = Untracked {
        bytes: Vec::new(),
        mode: "100644",
        truncated: false,
    };
    match open_relative_file(root, relative) {
        Ok(file) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if file.metadata()?.permissions().mode() & 0o100 != 0 {
                    contents.mode = "100755";
                }
            }
            file.take(MAX_DIFF_BYTES as u64 + 1)
                .read_to_end(&mut contents.bytes)?;
            contents.truncated = contents.bytes.len() > MAX_DIFF_BYTES;
            contents.bytes.truncate(MAX_DIFF_BYTES);
        }
        Err(error) => {
            let target = read_relative_link(root, relative).map_err(|_| error)?;
            contents.mode = "120000";
            #[cfg(unix)]
            {
                contents.bytes = target.into_os_string().into_encoded_bytes();
            }
            #[cfg(not(unix))]
            {
                contents.bytes = target.to_string_lossy().as_bytes().to_vec();
            }
        }
    }
    Ok(contents)
}

#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct ReviewDiff {
    text: String,
    source: Option<HunkSource>,
}

impl ReviewDiff {
    #[cfg(test)]
    pub(super) fn fixture(text: String) -> Self {
        Self { text, source: None }
    }

    pub(super) fn can_stage(&self) -> bool {
        #[cfg(test)]
        if !super::TEST_WORKER.get() {
            return true;
        }
        self.source.is_some()
    }

    pub(super) fn action(&self, hunk: &str) -> Option<HunkAction> {
        Some(HunkAction {
            source: self.source.clone()?,
            hunk: hunk.to_owned(),
        })
    }
}

impl std::ops::Deref for ReviewDiff {
    type Target = str;

    fn deref(&self) -> &str {
        &self.text
    }
}

impl fmt::Display for ReviewDiff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct IndexEntry {
    mode: String,
    id: String,
}

#[derive(Clone, Debug)]
enum HunkSource {
    Tracked {
        entry: Option<IndexEntry>,
        missing_mode: String,
        base: HunkBase,
    },
    Untracked {
        mode: &'static str,
        bytes: Arc<[u8]>,
    },
}

#[derive(Clone, Debug)]
enum HunkBase {
    Index,
    Head(Option<String>),
}

pub(super) struct HunkAction {
    source: HunkSource,
    hunk: String,
}

fn index_entry(
    workspace: &Path,
    path: &str,
    run: &mut impl FnMut(&Path, &[&str]) -> io::Result<GitCommandResult>,
) -> Result<Option<IndexEntry>, String> {
    let operation = "read the index entry";
    let output = require_success(
        checked(
            run(
                workspace,
                &["--literal-pathspecs", "ls-files", "-s", "-z", "--", path],
            ),
            operation,
        )?,
        operation,
    )?;
    if output.stdout.is_empty() && !output.stdout_omitted {
        return Ok(None);
    }
    let parse = || {
        let record = output.stdout.strip_suffix(b"\0")?;
        if output.stdout_omitted || record.contains(&0) {
            return None;
        }
        let (fields, _) = std::str::from_utf8(record).ok()?.split_once('\t')?;
        let mut fields = fields.split(' ');
        let mode = fields.next()?;
        let id = fields.next()?;
        (fields.next()? == "0" && is_object_id(id)).then(|| IndexEntry {
            mode: mode.into(),
            id: id.into(),
        })
    };
    parse()
        .map(Some)
        .ok_or_else(|| format!("Git could not {operation}."))
}

fn is_object_id(id: &str) -> bool {
    matches!(id.len(), 40 | 64) && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn tracked_source(text: &str, entry: Option<IndexEntry>, base: HunkBase) -> Option<HunkSource> {
    let (old, new) = text
        .lines()
        .take_while(|line| !line.starts_with("@@ "))
        .find_map(|line| line.strip_prefix("index "))?
        .split_whitespace()
        .next()?
        .split_once("..")?;
    let shown_id = if matches!(base, HunkBase::Head(_)) {
        new
    } else {
        old
    };
    let matches = match &entry {
        Some(entry) => {
            entry.id == shown_id && matches!(entry.mode.as_str(), "100644" | "100755" | "120000")
        }
        None => is_object_id(shown_id) && shown_id.bytes().all(|byte| byte == b'0'),
    };
    let missing_mode = text
        .lines()
        .take_while(|line| !line.starts_with("@@ "))
        .find_map(|line| {
            line.strip_prefix("deleted file mode ")
                .or_else(|| line.strip_prefix("new file mode "))
        })
        .filter(|mode| matches!(*mode, "100644" | "100755" | "120000"))
        .unwrap_or("100644")
        .to_owned();
    matches.then_some(HunkSource::Tracked {
        entry,
        missing_mode,
        base,
    })
}

fn index_path(file: &ReviewFile) -> &str {
    if !file.staged && file.status == ReviewStatus::Renamed {
        file.previous_path.as_deref().unwrap_or(&file.path)
    } else {
        &file.path
    }
}

pub(super) fn read_diff(
    workspace: &Path,
    file: &ReviewFile,
    mut run: impl FnMut(&Path, &[&str]) -> io::Result<GitCommandResult>,
) -> Result<ReviewDiff, String> {
    if !file.valid_path {
        return Err("The filename cannot be displayed as text.".into());
    }
    if file.status == ReviewStatus::Untracked {
        let unreadable = |error| format!("Could not read the file: {error}");
        let root = file
            .workspace_root
            .as_ref()
            .ok_or("Could not read the file: the workspace directory could not be opened.")?;
        root.verify(workspace).map_err(unreadable)?;
        let contents = read_untracked(&root.directory, file).map_err(unreadable)?;
        if contents.binary() {
            return Ok(ReviewDiff {
                text: "Binary file".into(),
                source: None,
            });
        }
        let path = crate::command_surface::single_line(&file.path);
        let mode = contents.mode;
        let mut diff = format!(
            "diff --git a/{path} b/{path}\nnew file mode {mode}\n--- /dev/null\n+++ b/{path}\n@@ -0,0 +1,{} @@\n",
            contents.lines()
        );
        for line in String::from_utf8_lossy(&contents.bytes).split_inclusive('\n') {
            diff.push('+');
            diff.push_str(line);
        }
        if contents.bytes.last().is_some_and(|byte| *byte != b'\n') && !contents.truncated {
            diff.push_str("\n\\ No newline at end of file\n");
        }
        let mut diff = bounded_diff(diff.as_bytes(), contents.truncated);
        if !contents.truncated && std::str::from_utf8(&contents.bytes).is_err() {
            diff.push_str(LOSSY);
        }
        return Ok(ReviewDiff {
            text: diff,
            source: Some(HunkSource::Untracked {
                mode,
                bytes: contents.bytes.into(),
            }),
        });
    }
    file.workspace_root
        .as_ref()
        .filter(|root| root.verify(workspace).is_ok())
        .ok_or(
            "The workspace directory changed or is unavailable. Refresh Review to open this diff.",
        )?;
    let entry = index_entry(workspace, index_path(file), &mut run);
    let base = if file.staged {
        read_commit_ref(workspace, "HEAD^{tree}", &mut run).map(HunkBase::Head)
    } else {
        Ok(HunkBase::Index)
    };
    let operation = "read the file diff";
    let mut args = vec![
        "--literal-pathspecs",
        "diff",
        "--no-color",
        "--full-index",
        "--no-ext-diff",
        "--no-textconv",
        "--relative",
        "--src-prefix=a/",
        "--dst-prefix=b/",
        "--output-indicator-old=-",
        "--output-indicator-new=+",
        "--output-indicator-context= ",
    ];
    if file.staged {
        args.push("--cached");
        if let Ok(HunkBase::Head(Some(tree))) = &base {
            args.push(tree);
        }
    }
    args.extend(["--", &file.path]);
    args.extend(file.previous_path.as_deref());
    let output = require_success(checked(run(workspace, &args), operation)?, operation)?;
    let text = bounded_diff(&output.stdout, output.output_omitted);
    let source = entry.ok().zip(base.ok()).and_then(|(entry, base)| {
        if matches!(base, HunkBase::Head(None))
            && read_commit_ref(workspace, "HEAD^{tree}", &mut run) != Ok(None)
        {
            return None;
        }
        tracked_source(&text, entry, base)
    });
    Ok(ReviewDiff { text, source })
}

fn bounded_diff(bytes: &[u8], omitted: bool) -> String {
    let mut diff = String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_DIFF_BYTES)]).into_owned();
    if omitted || bytes.len() > MAX_DIFF_BYTES || diff.len() > MAX_DIFF_BYTES {
        let mut end = diff.len().min(MAX_DIFF_BYTES);
        while !diff.is_char_boundary(end) {
            end -= 1;
        }
        diff.truncate(end);
        diff.push_str(TRUNCATED);
    } else if std::str::from_utf8(bytes).is_err() {
        diff.push_str(LOSSY);
    }
    diff
}

pub(super) fn current_push_target(workspace: &Path) -> Result<PushTarget, String> {
    read_push_target(workspace, git)
}

pub(super) fn read_push_target(
    workspace: &Path,
    mut run: impl FnMut(&Path, &[&str]) -> io::Result<GitCommandResult>,
) -> Result<PushTarget, String> {
    let branch = discover_git_identity(workspace, &mut run);
    push_target(workspace, branch.as_ref(), &mut run)
}

fn push_target(
    workspace: &Path,
    branch: Option<&crate::workspace_status::GitIdentity>,
    run: &mut impl FnMut(&Path, &[&str]) -> io::Result<GitCommandResult>,
) -> Result<PushTarget, String> {
    let Some(crate::workspace_status::GitIdentity::Branch(branch)) = branch else {
        return Err("Check out a branch to push.".into());
    };
    let reference = format!("refs/heads/{branch}");
    let query = "find the upstream branch";
    let output = require_success(
        checked(
            run(
                workspace,
                &[
                    "for-each-ref",
                    "--format=%(objectname)%00%(upstream:remotename)%00%(upstream:remoteref)%00%(upstream)",
                    &reference,
                ],
            ),
            query,
        )?,
        query,
    )?;
    if output.stdout.is_empty() {
        return Err("Commit before pushing this branch.".into());
    }
    let (tip, upstream) = std::str::from_utf8(&output.stdout)
        .ok()
        .and_then(|text| text.strip_suffix('\n'))
        .and_then(|text| text.split_once('\0'))
        .filter(|(tip, _)| !output.stdout_omitted && is_object_id(tip))
        .ok_or("Git could not find the upstream branch.")?;
    let (remote, destination, tracking) = if upstream == "\0\0" {
        let query = "list git remotes";
        let output = require_success(checked(run(workspace, &["remote"]), query)?, query)?;
        let remotes =
            std::str::from_utf8(&output.stdout).map_err(|_| "Git could not list git remotes.")?;
        let remotes = remotes.lines().collect::<Vec<_>>();
        let remote = match remotes.as_slice() {
            [only] => *only,
            many if many.contains(&"origin") => "origin",
            _ => return Err("Set an upstream to push this branch.".into()),
        };
        (remote.to_owned(), branch.clone(), None)
    } else {
        let mut fields = upstream.split('\0');
        let (Some(remote), Some(destination), Some(tracking), None) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            return Err("Set an upstream to push this branch.".into());
        };
        let destination = destination
            .strip_prefix("refs/heads/")
            .filter(|_| !remote.is_empty() && !tracking.is_empty())
            .ok_or("Set an upstream to push this branch.")?;
        (remote.to_owned(), destination.to_owned(), Some(tracking))
    };
    let query = "read the push URLs";
    let output = require_success(
        checked(
            run(
                workspace,
                &["remote", "get-url", "--push", "--all", "--", &remote],
            ),
            query,
        )?,
        query,
    )?;
    let urls: Vec<_> = std::str::from_utf8(&output.stdout)
        .ok()
        .filter(|text| !text.trim().is_empty() && !output.stdout_omitted)
        .ok_or("Git could not read the push URLs.")?
        .lines()
        .map(str::to_owned)
        .collect();
    // Remote-tracking refs describe the fetch endpoint. Other push URLs
    // do not have a corresponding local ref that can establish their state.
    let fetch_url = run(workspace, &["remote", "get-url", "--", &remote])
        .ok()
        .filter(|output| output.success && !output.stdout_omitted)
        .and_then(|output| {
            std::str::from_utf8(&output.stdout)
                .ok()?
                .strip_suffix('\n')
                .map(str::to_owned)
        })
        .filter(|url| urls.contains(url));
    let tracking_tip = tracking
        .filter(|_| fetch_url.is_some())
        .and_then(|tracking| read_commit_ref(workspace, tracking, run).ok().flatten());
    let equal = tracking_tip.as_deref() == Some(tip);
    let ahead = if equal {
        Some(0)
    } else {
        tracking_tip.and_then(|tracking| {
            let range = format!("{tracking}..{tip}");
            let output = run(workspace, &["rev-list", "--count", &range, "--"]).ok()?;
            if !output.success || output.stdout_omitted {
                return None;
            }
            std::str::from_utf8(output.stdout.trim_ascii())
                .ok()?
                .parse()
                .ok()
        })
    };
    let up_to_date = equal && urls.iter().all(|url| Some(url) == fetch_url.as_ref());
    Ok(PushTarget {
        tip: tip.into(),
        remote,
        branch: branch.clone(),
        destination,
        ahead,
        fetch_url,
        up_to_date,
        urls,
        upstream: if upstream == "\0\0" {
            String::new()
        } else {
            upstream.into()
        },
    })
}

pub(super) fn safe_push_text(text: &str) -> String {
    let mut clean = String::new();
    let mut remaining = text;
    while let Some((prefix, after_scheme)) = remaining.split_once("://") {
        clean.push_str(prefix);
        clean.push_str("://");
        let end = after_scheme
            .find(|ch: char| ch.is_whitespace() || matches!(ch, '/' | '?' | '#'))
            .unwrap_or(after_scheme.len());
        let (authority, rest) = after_scheme.split_at(end);
        clean.push_str(
            authority
                .rsplit_once('@')
                .map_or(authority, |(_, host)| host),
        );
        remaining = rest;
    }
    clean.push_str(remaining);
    deepanvil_core::history_redaction::redact_sensitive_text(&clean)
}

fn push_target_matches(workspace: &Path, target: &PushTarget) -> bool {
    current_push_target(workspace).is_ok_and(|current| {
        current.branch == target.branch
            && current.tip == target.tip
            && current.upstream == target.upstream
            && current.remote == target.remote
            && current.urls == target.urls
    })
}

fn push(
    workspace: &Path,
    root: Option<&WorkspaceRoot>,
    target: &PushTarget,
    timeout: Duration,
    cancelled: &AtomicBool,
) -> Result<String, String> {
    verify_write_root(workspace, root)?;
    if !push_target_matches(workspace, target) {
        return Err("The push target changed. Press p again.".into());
    }
    if cancelled.load(Ordering::Relaxed) {
        return Err("Push cancelled.".into());
    }
    let output = run_git_write_controlled(
        workspace,
        GitWrite::Push {
            tip: &target.tip,
            remote: &target.remote,
            destination: &target.destination,
        },
        WRITE_LABEL,
        timeout,
        || cancelled.load(Ordering::Relaxed),
    )
    .map_err(|error| format!("Could not push: {error}"))?;
    if output.cancelled {
        return Err(cancelled_push_notice(&output.stdout));
    }
    if output.timed_out {
        return Err("Git timed out while trying to push.".into());
    }
    if !output.success {
        return Err(push_failure(&output));
    }
    let mut notice = format!(
        "Pushed {} to {}/{}",
        target.branch, target.remote, target.destination
    );
    if target.upstream.is_empty() {
        let upstream = format!("{}/{}", target.remote, target.destination);
        if !push_target_matches(workspace, target)
            || !run_git_write(
                workspace,
                GitWrite::SetUpstream {
                    upstream: &upstream,
                    branch: &target.branch,
                },
                WRITE_LABEL,
                GIT_TIMEOUT,
            )
            .is_ok_and(|output| output.success)
        {
            notice.push_str(". Upstream was not set.");
        }
    }
    Ok(notice)
}

fn cancelled_push_notice(stdout: &[u8]) -> String {
    // Each destination starts with a heading and reports its ref status below it.
    let stdout = String::from_utf8_lossy(stdout);
    let mut destination = None;
    let mut updated = Vec::new();
    for line in stdout
        .split_inclusive('\n')
        .filter_map(|line| line.strip_suffix('\n'))
    {
        if let Some(url) = line.strip_prefix("To ") {
            destination = Some(url.trim_end_matches('\r'));
        } else if let Some((status, fields)) = line.split_once('\t')
            && matches!(status, " " | "*" | "+")
            && fields.contains('\t')
            && let Some(url) = destination.take()
        {
            let label = push_destination_label(url);
            if !updated.contains(&label) {
                updated.push(label);
            }
        }
    }
    if updated.is_empty() {
        "Push cancelled.".into()
    } else {
        format!(
            "Push cancelled. {} may already have the new commit.",
            updated.join(", ")
        )
    }
}

fn push_destination_label(destination: &str) -> String {
    if destination.contains("://") {
        let clean = safe_push_text(destination);
        let Ok(url) = url::Url::parse(&clean) else {
            return "the remote".into();
        };
        if let Some(host) = url.host_str() {
            return host.into();
        }
        return local_destination_label(url.path());
    }
    // Git also accepts SSH destinations written as [user@]host:path.
    if let Some((address, _)) = destination.split_once("]:")
        && let Some((user, host)) = address.split_once('[')
        && (user.is_empty() || user.ends_with('@'))
        && !user.contains(['/', '\\'])
    {
        return format!("[{}]", crate::command_surface::single_line(host));
    }
    if let Some((host, path)) = destination.split_once(':')
        && !host.contains(['/', '\\'])
        && !(host.len() == 1 && host.as_bytes()[0].is_ascii_alphabetic())
        && !path.starts_with(':')
    {
        let host = host.rsplit_once('@').map_or(host, |(_, host)| host);
        return crate::command_surface::single_line(host);
    }
    local_destination_label(destination)
}

fn local_destination_label(path: &str) -> String {
    path.trim_end_matches(['/', '\\'])
        .rsplit(['/', '\\'])
        .next()
        .filter(|name| !name.is_empty())
        .map_or_else(
            || "the remote".into(),
            |name| crate::command_surface::single_line(&safe_push_text(name)),
        )
}

fn push_failure(output: &GitCommandResult) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let reasons = || {
        stdout.lines().filter_map(|line| {
            let rejection = line.strip_prefix("!\t")?;
            rejection.split_once('\t').map(|(_, reason)| reason)
        })
    };
    if reasons().any(|reason| {
        matches!(
            reason,
            "[rejected] (non-fast-forward)" | "[rejected] (fetch first)"
        )
    }) {
        return "The remote has commits you don't have. Pull or rebase in a terminal, then push again.".into();
    }
    if reasons().any(|reason| reason.starts_with("[remote rejected]") && reason.contains("hook")) {
        return "A hook on the remote rejected the push.".into();
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let diagnostic = stderr.to_ascii_lowercase();
    if [
        "terminal prompts disabled",
        "could not read username",
        "could not read password",
        "unable to get password from user",
        "unable to get username from user",
        "authentication failed",
        "permission denied (publickey",
        "http 401",
        "returned error: 401",
    ]
    .iter()
    .any(|text| diagnostic.contains(text))
    {
        return "Push needs credentials. Run git push in a terminal once, then try again.".into();
    }
    if [
        "failed to connect",
        "couldn't connect",
        "could not resolve host",
        "could not resolve hostname",
        "connection refused",
        "connection timed out",
        "network is unreachable",
        "no route to host",
        "connection reset",
    ]
    .iter()
    .any(|text| diagnostic.contains(text))
    {
        return "Could not reach the remote. Check your network connection and try again.".into();
    }
    stderr
        .lines()
        .next()
        .map(|line| crate::command_surface::single_line(&safe_push_text(line)))
        .filter(|line| !line.trim().is_empty())
        .unwrap_or_else(|| "Git could not push.".into())
}

const WRITE_LABEL: &str = "tui:review-write";
const WRITE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
pub(super) struct Deadlines {
    pub(super) commit: Duration,
    pub(super) push: Duration,
}

impl Default for Deadlines {
    fn default() -> Self {
        Self {
            commit: Duration::from_secs(60),
            push: Duration::from_secs(120),
        }
    }
}

#[cfg(test)]
pub(super) fn write(workspace: &Path, action: ReviewWrite) -> Result<String, String> {
    write_controlled(
        workspace,
        action,
        Deadlines::default(),
        &AtomicBool::new(false),
    )
}

pub(super) fn write_controlled(
    workspace: &Path,
    action: ReviewWrite,
    deadlines: Deadlines,
    cancelled: &AtomicBool,
) -> Result<String, String> {
    let (file, stage, hunk) = match action {
        ReviewWrite::Stage { file } => (file, true, None),
        ReviewWrite::Unstage { file } => (file, false, None),
        ReviewWrite::StageHunk { file, patch } => (file, true, Some(patch)),
        ReviewWrite::UnstageHunk { file, patch } => (file, false, Some(patch)),
        ReviewWrite::Push { root, target } => {
            return push(
                workspace,
                root.as_deref(),
                &target,
                deadlines.push,
                cancelled,
            );
        }
        ReviewWrite::Commit {
            root,
            target,
            message,
        } => {
            return commit(
                workspace,
                root.as_deref(),
                &target,
                &message,
                deadlines.commit,
                cancelled,
            );
        }
    };
    if !file.can_write() {
        return Err("This file cannot be changed from Review.".into());
    }
    let root = file.workspace_root.as_deref();
    verify_write_root(workspace, root)?;
    let verb = if stage { "Staged" } else { "Unstaged" };
    let path = crate::command_surface::single_line(&file.path);
    let operation = if stage {
        "stage the change"
    } else {
        "unstage the change"
    };
    if let Some(hunk) = hunk {
        write_hunk(workspace, &file, stage, hunk, operation)?;
        return Ok(format!("{verb} a hunk in {path}"));
    }
    let mut paths = vec![file.path.as_str()];
    if file.status == ReviewStatus::Renamed {
        paths.extend(file.previous_path.as_deref());
    }
    let action = if stage && file.status == ReviewStatus::Deleted {
        match fs::symlink_metadata(workspace.join(&file.path)) {
            Ok(metadata) if metadata.is_dir() => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) => {}
            _ => return Err(FILE_CHANGED.into()),
        }
        GitWrite::RemoveIndex(&paths)
    } else if stage {
        GitWrite::Stage(&paths)
    } else {
        let head = checked(
            git(workspace, &["rev-parse", "--verify", "--quiet", "HEAD"]),
            "find the base revision",
        )?;
        if head.exit_code == Some(1) {
            GitWrite::RemoveIndex(&paths)
        } else {
            require_success(head, "find the base revision")?;
            GitWrite::RestoreStaged(&paths)
        }
    };
    write_result(
        run_git_write(workspace, action, WRITE_LABEL, WRITE_TIMEOUT),
        operation,
    )?;
    Ok(format!("{verb} {path}"))
}

const FILE_CHANGED: &str = "This file changed since Review read it. Refresh Review.";

struct IndexLock {
    path: PathBuf,
    file: Option<File>,
    published: bool,
}

impl IndexLock {
    fn acquire(git_dir: &Path) -> Result<Self, String> {
        let path = git_dir.join("index.lock");
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|error| match error.kind() {
                io::ErrorKind::AlreadyExists => {
                    "Git is busy (index.lock exists). Try again.".into()
                }
                _ => format!("Could not lock the Git index: {error}"),
            })?;
        Ok(Self {
            path,
            file: Some(file),
            published: false,
        })
    }

    fn publish(mut self, copy: &Path, index: &Path) -> io::Result<()> {
        let mut lock = self.file.take().expect("index lock is open");
        io::copy(&mut File::open(copy)?, &mut lock)?;
        lock.sync_all()?;
        drop(lock);
        // On Windows std::fs::rename uses the replace-over-existing primitive.
        fs::rename(&self.path, index)?;
        self.published = true;
        Ok(())
    }
}

impl Drop for IndexLock {
    fn drop(&mut self) {
        drop(self.file.take());
        if !self.published {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn require_regular_index(workspace: &Path, git_dir: &Path) -> Result<(), String> {
    let operation = "check for a split index";
    let configured = checked(
        git(
            workspace,
            &["config", "--type=bool", "--get", "core.splitIndex"],
        ),
        operation,
    )?;
    let enabled = if configured.exit_code == Some(1) {
        false
    } else {
        require_success(configured, operation)?.stdout.trim_ascii() == b"true"
    };
    let shared = || -> io::Result<bool> {
        for entry in fs::read_dir(git_dir)? {
            if entry?
                .file_name()
                .as_encoded_bytes()
                .starts_with(b"sharedindex.")
            {
                return Ok(true);
            }
        }
        Ok(false)
    };
    if enabled || shared().map_err(|error| format!("Could not {operation}: {error}"))? {
        return Err("Hunk staging needs a regular index. Stage the whole file instead.".into());
    }
    Ok(())
}

#[cfg(test)]
type TestHook = std::cell::RefCell<Option<Box<dyn FnOnce()>>>;

#[cfg(test)]
thread_local! {
    pub(super) static AFTER_HUNK_INDEX_CHECK: TestHook =
        const { std::cell::RefCell::new(None) };
}

fn read_hunk_blob(workspace: &Path, id: &str) -> Result<Vec<u8>, String> {
    const TOO_LARGE: &str =
        "This file is too large to stage by hunk. Stage the whole file instead.";
    let operation = "read the index blob size";
    let size = require_success(
        checked(
            git(workspace, &["--no-replace-objects", "cat-file", "-s", id]),
            operation,
        )?,
        operation,
    )?;
    let size: usize = std::str::from_utf8(size.stdout.trim_ascii())
        .ok()
        .and_then(|size| size.parse().ok())
        .ok_or("Git could not read the index blob size.")?;
    if size > MAX_HUNK_BLOB_BYTES {
        return Err(TOO_LARGE.into());
    }
    let operation = "read the index blob";
    let output = require_success(
        checked(
            run_git(
                workspace,
                &["--no-replace-objects", "cat-file", "blob", id],
                "tui:review",
                GIT_TIMEOUT,
                MAX_HUNK_BLOB_BYTES,
            ),
            operation,
        )?,
        operation,
    )?;
    if output.stdout_omitted {
        return Err(TOO_LARGE.into());
    }
    Ok(output.stdout)
}

fn write_hunk(
    workspace: &Path,
    file: &ReviewFile,
    stage: bool,
    action: HunkAction,
    operation: &str,
) -> Result<(), String> {
    let path = index_path(file);
    let full_path = format!("{}{path}", repository_prefix(workspace, &mut git)?);
    let (expected, mode, contents, filter, base) = match action.source {
        HunkSource::Tracked {
            entry,
            missing_mode,
            base,
        } => {
            let blob = match &entry {
                Some(entry) => read_hunk_blob(workspace, &entry.id)?,
                None => Vec::new(),
            };
            let contents = super::hunks::apply(&blob, &action.hunk, !stage).ok_or(FILE_CHANGED)?;
            let mode = entry
                .as_ref()
                .map(|entry| entry.mode.clone())
                .unwrap_or(missing_mode);
            (entry, mode, Arc::from(contents), None, base)
        }
        HunkSource::Untracked { mode, bytes } => (
            None,
            mode.into(),
            bytes,
            (mode != "120000").then_some(path),
            HunkBase::Index,
        ),
    };
    let remove = contents.is_empty()
        && matches!(
            (stage, file.status),
            (true, ReviewStatus::Deleted) | (false, ReviewStatus::Added)
        );
    let entry = if remove {
        None
    } else {
        let output = require_success(
            checked(
                run_git_write(
                    workspace,
                    GitWrite::StoreBlob {
                        path: filter,
                        bytes: &contents,
                    },
                    WRITE_LABEL,
                    WRITE_TIMEOUT,
                ),
                "store the index blob",
            )?,
            "store the index blob",
        )?;
        let id = std::str::from_utf8(output.stdout.trim_ascii())
            .ok()
            .filter(|id| is_object_id(id))
            .ok_or("Git could not store the index blob.")?;
        Some(id.to_owned())
    };
    let root = file.workspace_root.as_deref();
    verify_write_root(workspace, root)?;
    let git_dir = root
        .and_then(WorkspaceRoot::git_dir)
        .expect("verified Git directory");
    let lock = IndexLock::acquire(git_dir)?;
    require_regular_index(workspace, git_dir)?;
    let index = git_dir.join("index");
    // Keep both the working copy and any temporary Git lock inside this directory.
    let temporary = tempfile::Builder::new()
        .prefix("deepanvil-review-index-")
        .tempdir_in(git_dir)
        .map_err(|error| format!("Could not create an index copy: {error}"))?;
    let copy = temporary.path().join("index");
    match fs::copy(&index, &copy) {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("Could not copy the Git index: {error}")),
    }
    let mut read = |workspace: &Path, args: &[&str]| {
        run_git_with_index(
            workspace,
            args,
            "tui:review",
            GIT_TIMEOUT,
            GIT_LIMIT,
            Some(&copy),
        )
    };
    if index_entry(workspace, path, &mut read)? != expected {
        return Err(FILE_CHANGED.into());
    }
    #[cfg(test)]
    AFTER_HUNK_INDEX_CHECK.with(|hook| {
        if let Some(run) = hook.take() {
            run();
        }
    });
    let paths = [path];
    let action = match &entry {
        Some(id) => GitWrite::SetIndex {
            mode: &mode,
            id,
            path: &full_path,
            add: expected.is_none(),
        },
        None => GitWrite::RemoveIndex(&paths),
    };
    write_result(
        run_git_write_with_index(workspace, action, WRITE_LABEL, WRITE_TIMEOUT, Some(&copy)),
        operation,
    )?;
    if let HunkBase::Head(tree) = base
        && read_commit_ref(workspace, "HEAD^{tree}", &mut git).map_err(|_| FILE_CHANGED)? != tree
    {
        return Err(FILE_CHANGED.into());
    }
    lock.publish(&copy, &index)
        .map_err(|error| format!("Could not publish the Git index: {error}"))
}

fn verify_write_root(workspace: &Path, root: Option<&WorkspaceRoot>) -> Result<(), String> {
    verify_root(workspace, root, &mut git)
}

fn verify_root(
    workspace: &Path,
    root: Option<&WorkspaceRoot>,
    run: &mut impl FnMut(&Path, &[&str]) -> io::Result<GitCommandResult>,
) -> Result<(), String> {
    let root = root
        .filter(|root| root.verify(workspace).is_ok())
        .ok_or("The workspace directory changed or is unavailable. Refresh Review to continue.")?;
    let current = resolve_git_dir(workspace, run).and_then(|path| GitDirectory::open(path).ok());
    if root
        .git_dir
        .as_ref()
        .zip(current)
