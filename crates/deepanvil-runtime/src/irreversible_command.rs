//! Recognizes shell commands whose effect DeepAnvil cannot undo.
//!
//! A command recognized here needs a person's confirmation even in
//! auto-edit and full-auto, and is denied where nobody can confirm. Deleting
//! files that all lie inside the workspace is not irreversible: DeepAnvil keeps a
//! copy of them for rewind first (`crate::rewind::plan_deletion_copy`), and only
//! asks when it cannot.

use std::path::{Path, PathBuf};

use deepanvil_approval::ApprovalPolicy;
use deepanvil_core::config::RunConfig;
use deepanvil_core::tool_types::{ToolName, ToolRequest};

use crate::shell_words::{ShellDialect, ShellWord};

/// What DeepAnvil checks in a bash call before it asks for it or runs it.
#[derive(Debug, Default)]
pub(crate) struct ShellCallCheck {
    /// The parts a person must confirm, one line each.
    pub(crate) irreversible: Vec<Irreversible>,
    /// The files to copy for rewind right before the command runs.
    pub(crate) deletion_copy: Option<crate::rewind::DeletionCopy>,
}

/// Checks a bash call run from `workspace`: what in it cannot be undone, and
/// what it deletes inside the workspace. A deletion is copied only while
/// rewind records the turn, in the checkpoint folder `rewind_root`; without
/// it nothing is copied and nothing more is asked, as before. `None` for
/// other tools.
pub(crate) fn check_shell_call(
    config: &RunConfig,
    workspace: &Path,
    request: &ToolRequest,
    rewind_root: Option<&Path>,
) -> Option<ShellCallCheck> {
    if request.name != ToolName::Bash {
        return None;
    }
    let arguments: serde_json::Value =
        serde_json::from_str(request.raw_arguments.as_deref()?).ok()?;
    let command = arguments.get("command")?.as_str()?;
    let workdir = arguments
        .get("workdir")
        .and_then(serde_json::Value::as_str)
        .map(Path::new);
    let cwd = crate::runtime_normal_tool::resolve_workdir(workspace, workdir).ok()?;
    // The shell the bash tool runs the command with.
    let dialect = deepanvil_platform::shell::ShellResolver::for_current_host()
        .resolve_from_environment()
        .map(|shell| ShellDialect::from_kind(shell.kind()))
        .unwrap_or(ShellDialect::Posix);
    let mut roots = vec![workspace.to_path_buf()];
    roots.extend(
        config
            .additional_working_directories
            .iter()
            .map(|directory| directory.path.clone()),
    );
    roots.extend(config.runtime_workspace_roots.iter().flatten().cloned());
    let home = dirs::home_dir();
    let assessment = assess(
        command,
        dialect,
        &CommandScope {
            cwd: &cwd,
            roots: &roots,
            home: home.as_deref(),
        },
    );
    let mut check = ShellCallCheck {
        irreversible: assessment.irreversible,
        deletion_copy: None,
    };
    if let Some(root) = rewind_root
        && !assessment.deletions.is_empty()
    {
        // The files it can copy are kept whenever the call goes ahead, also
        // when another part of it asks.
        let (copy, refused) = crate::rewind::plan_deletion_copy(root, &assessment.deletions);
        if let Some((deletion, why)) = refused {
            check.irreversible.push(Irreversible {
                kind: IrreversibleKind::DeleteUncopied(why),
                command: deletion.command.clone(),
                written: deletion.written.clone(),
            });
        }
        check.deletion_copy = Some(copy);
    }
    Some(check)
}

/// Whether a bash call parked by a background turn must wait for a person
/// although `policy` would run it: it does something that cannot be undone,
/// and no allow rule names each part that does. `arguments` is the call's
/// JSON; `workspace` is where it runs.
pub fn background_shell_call_needs_person(
    policy: &ApprovalPolicy,
    config: &RunConfig,
    workspace: &Path,
    tool: &str,
    arguments: &str,
) -> bool {
    let request = ToolRequest {
        id: String::new(),
        name: ToolName::plain(tool),
        action: deepanvil_core::approval_types::ActionKind::Shell,
        target: None,
        raw_arguments: Some(arguments.to_string()),
    };
    let rewind_root = crate::rewind::checkpoint_root(config, workspace);
    check_shell_call(config, workspace, &request, rewind_root.as_deref())
        .is_some_and(|check| needs_confirmation(policy, tool, &check.irreversible))
}

/// Whether the irreversible parts of a `tool` call need a person: unless an
/// allow rule names each of them, as written or as shown, they do. A rule
/// that only matches the whole line does not count, since its `*` also
/// covers what is chained after the command it names.
pub(crate) fn needs_confirmation(
    policy: &ApprovalPolicy,
    tool: &str,
    irreversible: &[Irreversible],
) -> bool {
    let texts = irreversible
        .iter()
        .map(|part| [part.written.as_str(), part.command.as_str()])
        .collect::<Vec<_>>();
    let parts = texts.iter().map(|texts| &texts[..]).collect::<Vec<_>>();
    policy.requires_irreversible_confirmation(tool, &parts)
}

/// The lines a person reads in the confirmation, without repeats.
pub(crate) fn confirmation_lines(irreversible: &[Irreversible]) -> String {
    unique_lines(irreversible.iter().map(Irreversible::confirmation))
}

/// What the model reads when nobody can confirm, without repeats.
pub(crate) fn denial_lines(irreversible: &[Irreversible]) -> String {
    unique_lines(irreversible.iter().map(Irreversible::denial))
}

fn unique_lines(lines: impl Iterator<Item = String>) -> String {
    let mut unique: Vec<String> = Vec::new();
    for line in lines {
        if !unique.contains(&line) {
            unique.push(line);
        }
    }
    unique.join("\n")
}

/// Where a command runs and which folders count as the workspace.
pub(crate) struct CommandScope<'a> {
    /// The command's working directory.
    pub(crate) cwd: &'a Path,
    /// The workspace roots.
    pub(crate) roots: &'a [PathBuf],
    /// What `~` stands for.
    pub(crate) home: Option<&'a Path>,
}

/// What a command does that matters before it runs.
#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct CommandAssessment {
    /// Each part of the command that cannot be undone.
    pub(crate) irreversible: Vec<Irreversible>,
    /// What the command deletes inside the workspace.
    pub(crate) deletions: Vec<Deletion>,
}

/// One part of a command that cannot be undone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Irreversible {
    pub(crate) kind: IrreversibleKind,
    /// The command as the person and the model see it, e.g. `git push --force`.
    pub(crate) command: String,
    /// The simple command it is part of, as written: the whole line when
    /// the line is that one command, else its words joined with spaces. An
    /// allow rule lets the part run when it names this text or `command`.
    pub(crate) written: String,
}

/// A deletion inside the workspace.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Deletion {
    /// The command that deletes, as shown to the person.
    pub(crate) command: String,
    /// The command as written; see [`Irreversible::written`].
    pub(crate) written: String,
    pub(crate) target: DeletionTarget,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum DeletionTarget {
    /// The entry this path names, with links in its folders resolved.
    Path(PathBuf),
    /// The entries a wildcard pattern matches below `base`: `/`-separated
    /// components; a trailing `/` matches folders only. See
    /// [`expand_pattern`].
    Pattern { base: PathBuf, pattern: String },
}

/// Why the matches of a wildcard could not be listed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PatternWalkError {
    /// It passes through a link to a folder, or may reach `..`: what it
    /// matches may lie anywhere.
    LeavesBase,
    /// A folder or a name could not be read, or there are too many entries
    /// to look at.
    Unreadable,
}

/// Most entries a wildcard walk looks at before it gives up.
const MAX_PATTERN_ENTRIES: usize = 100_000;

/// The entries `pattern` matches below `base`, found the way bash expands
/// it: one folder level per component; a name starting with `.` only
/// matches a component that starts with `.`; a component followed by
/// another (or by a trailing `/`) only matches folders, and fails with
/// [`PatternWalkError::LeavesBase`] when one it would pass through is a
/// link, because what lies behind the link may be anywhere.
pub(crate) fn expand_pattern(base: &Path, pattern: &str) -> Result<Vec<PathBuf>, PatternWalkError> {
    use PatternWalkError::{LeavesBase, Unreadable};
    let trailing = pattern.ends_with('/');
    let components = pattern
        .split('/')
        .filter(|component| !component.is_empty() && *component != ".")
        .collect::<Vec<_>>();
    let mut current = vec![base.to_path_buf()];
    let mut visited = 0;
    for (index, component) in components.iter().enumerate() {
        if *component == ".." {
            return Err(LeavesBase);
        }
        let through = index + 1 < components.len() || trailing;
        let matcher = if component.contains(['*', '?', '[']) {
            Some(component_matcher(component).ok_or(Unreadable)?)
        } else {
            None
        };
        // `.*` matches `..` in dash and in bash before 5.2.
        if through
            && component.starts_with('.')
            && matcher
                .as_ref()
                .is_some_and(|matcher| matcher.is_match(".."))
        {
            return Err(LeavesBase);
        }
        let mut next = Vec::new();
        for folder in &current {
            let mut found = Vec::new();
            if let Some(matcher) = &matcher {
                let entries = match std::fs::read_dir(folder) {
                    Ok(entries) => entries,
                    Err(error) if is_missing(&error) => continue,
                    Err(_) => return Err(Unreadable),
                };
                for entry in entries {
                    let entry = entry.map_err(|_| Unreadable)?;
                    visited += 1;
                    if visited > MAX_PATTERN_ENTRIES {
                        return Err(Unreadable);
                    }
                    let name = entry.file_name();
                    let name = name.to_str().ok_or(Unreadable)?;
                    if (name.starts_with('.') && !component.starts_with('.'))
                        || !matcher.is_match(name)
                    {
                        continue;
                    }
                    found.push((entry.path(), entry.file_type().map_err(|_| Unreadable)?));
                }
            } else {
                let path = folder.join(component);
                match std::fs::symlink_metadata(&path) {
                    Ok(metadata) => found.push((path, metadata.file_type())),
                    Err(error) if is_missing(&error) => continue,
                    Err(_) => return Err(Unreadable),
                }
            }
            for (path, file_type) in found {
                if !through {
                    next.push(path);
                } else if file_type.is_symlink() {
                    // Passing through a link to a file fails in the shell too.
                    if path.is_dir() {
                        return Err(LeavesBase);
                    }
                } else if file_type.is_dir() {
                    next.push(path);
                }
            }
        }
        current = next;
    }
    current.sort();
    Ok(current)
}

/// A matcher for one component of a wildcard: `*`, `?` and `[…]` as in
/// bash; braces are plain characters.
fn component_matcher(component: &str) -> Option<globset::GlobMatcher> {
    let escaped = component.replace('{', "[{]").replace('}', "[}]");
    globset::GlobBuilder::new(&escaped)
        .literal_separator(true)
        .backslash_escape(false)
        .case_insensitive(CASE_INSENSITIVE_HOST)
        .build()
        .ok()
        .map(|glob| glob.compile_matcher())
}

fn is_missing(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

/// Why a command cannot be undone. Each kind names the commands it covers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum IrreversibleKind {
    /// `rm`, `rmdir`, `unlink`; PowerShell `Remove-Item` and its aliases; cmd
    /// `del`, `erase`, `rd /s`, `rmdir /s` — on a target outside the workspace.
    DeleteOutside,
    /// The same deletions on a target DeepAnvil cannot resolve before the command
    /// runs: a variable, a command substitution, `~user`, a brace list, a
    /// wildcard that reaches outside the workspace, or what a pipeline sends
    /// PowerShell's `Remove-Item`.
    DeleteUnresolved,
    /// The same deletions inside the workspace, when DeepAnvil cannot keep a copy
    /// of what they delete. Holds why.
    DeleteUncopied(String),
    /// `find … -delete`, `find … -exec rm`, `xargs rm`.
    HiddenDelete,
    /// `shred`.
    Shred,
    /// `git reset --hard`, `git checkout -- <paths>`, `git checkout .`,
    /// `git checkout <path>`, `git checkout -f`, `git switch -f` or
    /// `--discard-changes`, `git restore` without `--staged`.
    DiscardChanges,
    /// `git clean -f`.
    CleanUntracked,
    /// `git stash drop`, `git stash clear`.
    DropStash,
    /// `git push --force`, `-f`, `--force-with-lease`, or a `+` refspec.
    ForcePush,
    /// `git push --mirror`.
    MirrorPush,
    /// `git push --delete`, `-d`, or a `:` refspec.
    DeleteRemoteRef,
    /// `dd` with `of=`.
    RawWrite,
    /// `mkfs*`, `diskutil erase*`, Windows `format`, PowerShell `Format-Volume`.
    EraseDisk,
    /// `gh repo delete`.
    DeleteRepository,
    /// `gh release delete`.
    DeleteRelease,
    /// `kubectl delete`.
    DeleteKubernetes,
    /// `terraform destroy`, `terraform apply -destroy` (or `--destroy`).
    DestroyInfrastructure,
    /// `aws s3 rm`.
    DeleteS3Objects,
    /// `aws s3 rb`.
    DeleteS3Bucket,
}

impl IrreversibleKind {
    /// What the command does, and what to do instead where nobody can
    /// confirm it.
    fn text(&self) -> (String, &'static str) {
        const TELL: &str = "tell the person what to delete.";
        match self {
            Self::DeleteOutside => (
                "deletes files outside the workspace".into(),
                "delete only files inside the workspace, or tell the person what to delete.",
            ),
            Self::DeleteUnresolved => (
                "deletes paths DeepAnvil cannot check before it runs".into(),
                "name the files inside the workspace as plain paths, or tell the person what to delete.",
            ),
            Self::DeleteUncopied(why) => (
                format!("deletes files DeepAnvil cannot keep a copy of ({why})"),
                TELL,
            ),
            Self::HiddenDelete => (
                "deletes files DeepAnvil cannot see before it runs".into(),
                "list the files first and delete them by name with rm, or tell the person what to delete.",
            ),
            Self::Shred => (
                "overwrites files so they cannot be recovered".into(),
                "delete them with rm, or tell the person what to shred.",
            ),
            Self::DiscardChanges => (
                "discards uncommitted changes".into(),
                "commit or stash the changes first, or tell the person what to discard.",
            ),
            Self::CleanUntracked => (
                "deletes untracked files".into(),
                "list them with git clean -n, or tell the person what to remove.",
            ),
            Self::DropStash => (
                "deletes stashed changes".into(),
                "keep the stash, or tell the person which stash to drop.",
            ),
            Self::ForcePush => (
                "rewrites the remote branch".into(),
                "push without --force, or tell the person what needs a force push.",
            ),
            Self::MirrorPush => (
                "overwrites and deletes branches on the remote".into(),
                "push the branches you need by name, or tell the person what needs a mirror push.",
            ),
            Self::DeleteRemoteRef => (
                "deletes a branch or tag on the remote".into(),
                "tell the person which remote branch or tag to delete.",
            ),
            Self::RawWrite => (
                "writes raw data over a file or disk".into(),
                "write files with normal commands, or tell the person what dd should write.",
            ),
            Self::EraseDisk => (
                "erases a disk".into(),
                "tell the person which disk to erase.",
            ),
            Self::DeleteRepository => ("deletes a GitHub repository".into(), TELL),
            Self::DeleteRelease => ("deletes a GitHub release".into(), TELL),
            Self::DeleteKubernetes => ("deletes Kubernetes resources".into(), TELL),
            Self::DestroyInfrastructure => (
                "destroys infrastructure".into(),
                "tell the person what to destroy.",
            ),
            Self::DeleteS3Objects => ("deletes objects from S3".into(), TELL),
            Self::DeleteS3Bucket => ("deletes an S3 bucket".into(), TELL),
        }
    }
}

impl Irreversible {
    /// The line the confirmation shows.
    pub(crate) fn confirmation(&self) -> String {
        let (effect, _) = self.kind.text();
        format!("Irreversible: {} {effect}.", self.command)
    }

    /// What the model reads when nobody can confirm.
    pub(crate) fn denial(&self) -> String {
        let (effect, instead) = self.kind.text();
        format!(
            "Denied: {} {effect}, and nobody is here to confirm it. Do not retry it; {instead}",
            self.command
        )
    }
}

/// Reads `command`, written for `dialect`, run in `scope`.
pub(crate) fn assess(
    command: &str,
    dialect: ShellDialect,
    scope: &CommandScope<'_>,
) -> CommandAssessment {
    let roots = scope
        .roots
        .iter()
        .map(|root| root.canonicalize().unwrap_or_else(|_| root.clone()))
        .collect::<Vec<_>>();
    // Physical paths are compared with the canonical roots.
    let cwd = scope
        .cwd
        .canonicalize()
        .unwrap_or_else(|_| scope.cwd.to_path_buf());
    let mut reader = Reader {
        roots: &roots,
        home: scope.home,
        assessment: CommandAssessment::default(),
        placeholders: Vec::new(),
        whole_line: None,
        written: String::new(),
    };
    reader.script(command, dialect, Some(cwd), 0);
    reader.assessment
}

/// How deep a nested command (`sh -c '…'`, `$(…)`) is still read.
const MAX_NESTING: usize = 1;
/// The longest command shown in a confirmation or a denial.
const MAX_SHOWN_CHARS: usize = 60;

struct Reader<'a> {
    roots: &'a [PathBuf],
    home: Option<&'a Path>,
    assessment: CommandAssessment,
    /// Text that `find -exec` or `xargs` replaces with what it found, in the
    /// script they run: a target holding it cannot be resolved.
    placeholders: Vec<String>,
    /// The line, when it is one simple command and nothing else.
    whole_line: Option<String>,
    /// The simple command being read, as written.
    written: String,
}

/// What a deletion target resolves to.
enum Resolved {
    Inside(DeletionTarget),
    Outside,
    Unresolved,
}

impl Reader<'_> {
    /// Reads every simple command of `command`. `cwd` is `None` once a `cd`
    /// went somewhere DeepAnvil cannot follow.
    fn script(
        &mut self,
        command: &str,
        dialect: ShellDialect,
        mut cwd: Option<PathBuf>,
        depth: usize,
    ) {
        let script = crate::shell_words::parse(command, dialect);
        if depth == 0
            && script.commands.len() == 1
            && script.substitutions.is_empty()
            && script.heredocs.is_empty()
        {
            self.whole_line = Some(command.trim().to_string());
        }
        for (index, words) in script.commands.iter().enumerate() {
            // What the command reads on its input, from a heredoc or a
            // here-string; the last one wins.
            let input = script
                .heredocs
                .iter()
                .rev()
                .find(|(command, _)| *command == index)
                .map(|(_, body)| body.as_str());
            self.simple(words, input, dialect, &mut cwd, depth);
        }
        if depth < MAX_NESTING {
            for substitution in &script.substitutions {
                self.script(substitution, dialect, cwd.clone(), depth + 1);
            }
        }
    }

    fn found(&mut self, kind: IrreversibleKind, command: String) {
        self.assessment.irreversible.push(Irreversible {
            kind,
            command,
            written: self.written.clone(),
        });
    }

    /// Reads one simple command, which reads `input` from a heredoc or a
    /// here-string. Every program DeepAnvil recognizes as irreversible is
    /// matched here; see [`IrreversibleKind`] for the list.
    fn simple(
        &mut self,
        words: &[ShellWord],
        input: Option<&str>,
        dialect: ShellDialect,
        cwd: &mut Option<PathBuf>,
        depth: usize,
    ) {
        let words = crate::shell_words::strip_word_redirections(words);
        let written = self.whole_line.take().unwrap_or_else(|| joined(&words));
        // A nested script read below has its own; this one is restored for
        // what is found after it.
        let outer = std::mem::replace(&mut self.written, written);
        self.simple_command(words, input, dialect, cwd, depth);
        self.written = outer;
    }

    fn simple_command(
        &mut self,
        mut words: Vec<ShellWord>,
        input: Option<&str>,
        dialect: ShellDialect,
        cwd: &mut Option<PathBuf>,
        depth: usize,
    ) {
        // `env -S '…'` splits its string into the program and its first
        // arguments: read them in its place, then skip the prefixes again.
        // Each pass takes out an option word, so this ends.
        let (start, directories) = loop {
            let prefixes = skip_prefixes(&words, dialect);
            match prefixes.split_string {
                Some((range, string)) => {
                    let split = crate::shell_words::parse(&string.text, ShellDialect::Posix)
                        .commands
                        .into_iter()
                        .flatten()
                        .collect::<Vec<_>>();
                    words.splice(range, split);
                }
                None => break (prefixes.program, prefixes.directories),
            }
        };
        if dialect == ShellDialect::Cmd {
            split_cmd_switches(&mut words, start);
        }
        let Some(program_word) = words.get(start) else {
            return;
        };
        if program_word.expands {
            return;
        }
        // `env -C dir` and `sudo -D dir` run the program in another folder.
        let mut wrapped_cwd;
        let cwd = if directories.is_empty() {
            cwd
        } else {
            wrapped_cwd = cwd.clone();
            for directory in &directories {
                wrapped_cwd = self.changed_directory(
                    std::slice::from_ref(directory),
                    dialect,
                    wrapped_cwd.as_deref(),
                );
            }
            &mut wrapped_cwd
        };
        let program = program_name(&program_word.text, dialect);
        let arguments = &words[start + 1..];
        let shown = || shown_command(&program, arguments);
        let windows = dialect != ShellDialect::Posix;
        match program.as_str() {
            // Directory changes move where later relative paths point.
            "cd" | "pushd" | "chdir" | "set-location" | "sl" | "push-location" => {
                *cwd = self.changed_directory(arguments, dialect, cwd.as_deref());
            }
            "popd" | "pop-location" => *cwd = None,
            // Deletions.
            "rm" | "rmdir" | "unlink" if dialect == ShellDialect::Posix => {
                let targets = posix_delete_targets(arguments);
                self.deletion(&targets, dialect, cwd.as_deref(), shown());
            }
            "remove-item" | "rm" | "del" | "rd" | "rmdir" | "erase" | "ri"
                if dialect == ShellDialect::PowerShell =>
            {
                match powershell_delete_targets(arguments) {
                    // Without a path it deletes what a pipeline sends it.
                    Some(targets) if targets.is_empty() => {
                        self.found(IrreversibleKind::DeleteUnresolved, shown())
                    }
                    Some(targets) => self.deletion(&targets, dialect, cwd.as_deref(), shown()),
                    None => {}
                }
            }
            "del" | "erase" if dialect == ShellDialect::Cmd => {
                let targets = cmd_targets(arguments);
                self.deletion(&targets, dialect, cwd.as_deref(), shown());
            }
            "rd" | "rmdir" if dialect == ShellDialect::Cmd && has_cmd_switch(arguments, "s") => {
                let targets = cmd_targets(arguments);
                self.deletion(&targets, dialect, cwd.as_deref(), shown());
            }
            // Deletions whose targets are only known when they run.
            "find" if find_deletes(arguments) => {
                self.found(IrreversibleKind::HiddenDelete, shown())
            }
            "xargs" if xargs_deletes(arguments) => {
                self.found(IrreversibleKind::HiddenDelete, shown())
            }
            // The shell scripts they run, where `{}` or the replace text
            // stands for what they found.
            "find" if depth < MAX_NESTING => {
                for (script, in_cwd) in find_shell_scripts(arguments) {
                    let script_cwd = if in_cwd { cwd.clone() } else { None };
                    self.placeholder_script(&script, vec!["{}".into()], script_cwd, depth);
                }
            }
            "xargs" if depth < MAX_NESTING => {
                if let Some((script, placeholder)) = xargs_shell_script(arguments) {
                    self.placeholder_script(
                        &script,
                        placeholder.into_iter().collect(),
                        cwd.clone(),
                        depth,
                    );
                }
            }
            "shred" => self.found(IrreversibleKind::Shred, shown()),
            // git commands that discard work or rewrite a remote.
            "git" => {
                if let Some((kind, command)) = git(arguments, cwd.as_deref()) {
                    self.found(kind, command);
                }
            }
            // Raw disk writes and disk erasure.
            "dd" if arguments
                .iter()
                .any(|argument| argument.text.starts_with("of=")) =>
            {
                self.found(IrreversibleKind::RawWrite, shown())
            }
            name if name == "mkfs" || name.starts_with("mkfs.") => {
                self.found(IrreversibleKind::EraseDisk, shown())
            }
            "diskutil"
                if first_positional(arguments)
                    .is_some_and(|verb| verb.to_ascii_lowercase().starts_with("erase")) =>
            {
                self.found(IrreversibleKind::EraseDisk, shown())
            }
            "format" | "format-volume" if windows => {
                self.found(IrreversibleKind::EraseDisk, shown())
            }
            // Remote deletions.
            "gh" => {
                let positionals = positionals(arguments);
                let kind = match positionals.as_slice() {
                    ["repo", "delete", ..] => Some(IrreversibleKind::DeleteRepository),
                    ["release", "delete", ..] => Some(IrreversibleKind::DeleteRelease),
                    _ => None,
                };
                if let Some(kind) = kind {
                    self.found(kind, shown());
                }
            }
            "kubectl" if has_word(arguments, "delete") => {
                self.found(IrreversibleKind::DeleteKubernetes, shown())
            }
            "terraform"
                if has_word(arguments, "destroy")
                    || (has_word(arguments, "apply") && has_go_flag(arguments, "destroy")) =>
            {
                self.found(IrreversibleKind::DestroyInfrastructure, shown())
            }
            "aws" => {
                let positionals = positionals(arguments);
                let kind = positionals.windows(2).find_map(|pair| match pair {
                    ["s3", "rm"] => Some(IrreversibleKind::DeleteS3Objects),
                    ["s3", "rb"] => Some(IrreversibleKind::DeleteS3Bucket),
                    _ => None,
                });
                if let Some(kind) = kind {
                    self.found(kind, shown());
                }
            }
            // Nested shells are read one level deep: the `-c` script, or what
            // they read on their input from a heredoc.
            "sh" | "bash" | "zsh" | "dash" | "ksh" if depth < MAX_NESTING => {
                let script = match posix_shell_runs(arguments) {
                    ShellRuns::Script(script) => Some(script),
                    ShellRuns::Input => input.map(str::to_string),
                    ShellRuns::File => None,
                };
                if let Some(script) = script {
                    self.script(&script, ShellDialect::Posix, cwd.clone(), depth + 1);
                }
            }
            // `su -c` runs its script in the user's shell; a login shell
            // starts in that user's home.
            "su" if dialect == ShellDialect::Posix && depth < MAX_NESTING => {
                if let Some((script, login)) = su_script(arguments) {
                    let script_cwd = if login { None } else { cwd.clone() };
                    self.script(&script, ShellDialect::Posix, script_cwd, depth + 1);
                }
            }
            "eval" if dialect == ShellDialect::Posix && depth < MAX_NESTING => {
                let script = joined(arguments);
                self.script(&script, ShellDialect::Posix, cwd.clone(), depth + 1);
            }
            "powershell" | "pwsh" if depth < MAX_NESTING => {
                if let Some(script) = powershell_script(arguments) {
                    self.script(&script, ShellDialect::PowerShell, cwd.clone(), depth + 1);
                }
            }
            "cmd" if depth < MAX_NESTING => {
                if let Some(script) = cmd_script(arguments) {
                    self.script(&script, ShellDialect::Cmd, cwd.clone(), depth + 1);
                }
            }
            _ => {}
        }
    }

    /// Reads the POSIX script a `find -exec` or `xargs` runs for each thing
    /// it finds, with `placeholders` standing for it.
    fn placeholder_script(
        &mut self,
        script: &str,
        placeholders: Vec<String>,
        cwd: Option<PathBuf>,
        depth: usize,
    ) {
        let outer = std::mem::replace(&mut self.placeholders, placeholders);
        self.script(script, ShellDialect::Posix, cwd, depth + 1);
        self.placeholders = outer;
    }

    /// Records a deletion: irreversible when any target is outside the
    /// workspace or cannot be resolved. Its targets inside the workspace are
    /// listed to copy first either way, since a person may let it run.
    fn deletion(
        &mut self,
        targets: &[ShellWord],
        dialect: ShellDialect,
        cwd: Option<&Path>,
        shown: String,
    ) {
        let mut inside = Vec::new();
        let mut irreversible = None;
        for target in targets {
            match self.resolve(target, dialect, cwd) {
                Resolved::Inside(target) => inside.push(target),
                Resolved::Outside => irreversible = Some(IrreversibleKind::DeleteOutside),
                Resolved::Unresolved => {
                    irreversible.get_or_insert(IrreversibleKind::DeleteUnresolved);
                }
            }
        }
        if let Some(kind) = irreversible {
            self.found(kind, shown.clone());
        }
        self.assessment
            .deletions
            .extend(inside.into_iter().map(|target| Deletion {
                command: shown.clone(),
                written: self.written.clone(),
                target,
            }));
    }

    /// The directory a `cd` moves to, or `None` when it cannot be followed.
    fn changed_directory(
        &self,
        arguments: &[ShellWord],
        dialect: ShellDialect,
        cwd: Option<&Path>,
    ) -> Option<PathBuf> {
        let mut operands = arguments.iter().filter(|argument| {
            !(argument.text.starts_with('-') && argument.text.len() > 1)
                && !(dialect == ShellDialect::Cmd && argument.text.starts_with('/'))
        });
        let Some(target) = operands.next() else {
            // A bare `cd` goes home in sh; it prints the directory in cmd.
            return match dialect {
                ShellDialect::Cmd => cwd.map(Path::to_path_buf),
                _ => self.home.map(Path::to_path_buf),
            };
        };
        if target.text == "-" {
            // The previous directory.
            return None;
        }
        let path = match self.resolve(target, dialect, cwd) {
            Resolved::Inside(DeletionTarget::Path(path)) => path,
            Resolved::Outside => self.path_of(target, dialect, cwd)?,
            _ => return None,
        };
        // Where the shell ends up, with a link to a folder resolved; a
        // folder that does not exist yet cannot be followed.
        path.canonicalize().ok()
    }

    /// The physical path `word` names, when it can be known statically.
    fn path_of(
        &self,
        word: &ShellWord,
        dialect: ShellDialect,
        cwd: Option<&Path>,
    ) -> Option<PathBuf> {
        if word.expands || word.glob || word.brace || word.text.is_empty() {
            return None;
        }
        let text = host_path_text(&word.text, dialect)?;
        let follow = text.ends_with('/') || text.ends_with(std::path::MAIN_SEPARATOR);
        let path = if word.tilde && dialect != ShellDialect::Cmd {
            let rest = text.strip_prefix('~')?;
            if !(rest.is_empty()
                || rest.starts_with('/')
                || rest.starts_with(std::path::MAIN_SEPARATOR))
            {
                return None;
            }
            self.home?
                .join(rest.trim_start_matches(['/', std::path::MAIN_SEPARATOR]))
        } else {
            let path = PathBuf::from(&text);
            if path.is_absolute() {
                path
            } else if path.has_root()
                || ((dialect != ShellDialect::Posix || cfg!(windows)) && has_drive_prefix(&text))
            {
                // A path from the root of the current drive, or relative to
                // another drive's directory: not resolved here.
                return None;
            } else {
                cwd?.join(path)
            }
        };
        physical_path(&path, follow)
    }

    fn resolve(&self, word: &ShellWord, dialect: ShellDialect, cwd: Option<&Path>) -> Resolved {
        // A brace list stands for several words, each of which may lie
        // anywhere.
        if word.expands
            || word.brace
            || self
                .placeholders
                .iter()
                .any(|placeholder| !placeholder.is_empty() && word.text.contains(placeholder))
        {
            return Resolved::Unresolved;
        }
        if word.glob {
            return self.resolve_pattern(word, dialect, cwd);
        }
        if word.tilde
            && dialect != ShellDialect::Cmd
            && !(word.text == "~" || word.text.starts_with("~/") || word.text.starts_with("~\\"))
        {
            // `~user`.
            return Resolved::Unresolved;
        }
        if dialect != ShellDialect::Posix && !cfg!(windows) && is_windows_absolute(&word.text) {
            return Resolved::Outside;
        }
        let Some(path) = self.path_of(word, dialect, cwd) else {
            return Resolved::Unresolved;
        };
        if self.inside(&path) {
            Resolved::Inside(DeletionTarget::Path(path))
        } else {
            Resolved::Outside
        }
    }

    /// A wildcard target: the directory before the first wildcard must be
    /// inside the workspace, and the rest must not climb out of it.
    fn resolve_pattern(
        &self,
        word: &ShellWord,
