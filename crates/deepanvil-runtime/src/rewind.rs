//! `/rewind` runtime integration: per-turn pre-image capture and the
//! coordinator that lists checkpoints and restores files / conversation.
//!
//! The durable records live in the session transcript (`session.snapshot`,
//! `session.rewind`) and the file contents live in `deepanvil_rewind`'s
//! content-addressed store under `$DEEPANVIL_HOME/rewind/sessions/<session_id>`.
//! This module only wires those two together:
//!
//! * [`RewindTurn`] — the per-turn capture. It is registered in the thread's
//!   [`ExtensionData`](crate::extension::ExtensionData) so the tool dispatch
//!   path can capture a file's pre-image before an `edit` / `write_file`
//!   actually runs. Capture is best-effort: a failure records a limitation
//!   and never blocks the tool.
//! * [`list_checkpoints`] / [`apply_rewind`] — the coordinator behind
//!   `InteractiveSession::{rewind_checkpoints,rewind_to_checkpoint}` and the
//!   runtime host commands.
//!
//! Every filesystem-touching step here is fallible on purpose; callers turn a
//! failure into `RuntimeHostError::RewindFailed` and surface it to the user.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use chrono::Utc;
use deepanvil_core::approval_types::ActionKind;
use deepanvil_core::config::file::RewindFileConfig;
use deepanvil_core::config::{HistoryMode, RunConfig};
use deepanvil_core::conversation::{
    Conversation, Message, PLAN_CONTEXT_FRAGMENT_ID, RestoredPrompt, is_internal_image_analysis,
    restored_prompt,
};
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::rewind::{
    ConversationRewindReport, RewindCheckpointView, RewindFilePreview, RewindFilesReport,
    RewindMode, RewindOutcome, RewindReport, RewindSkip, RewindStats, RewindWarning,
};
use deepanvil_core::tool_types::{ToolName, ToolRequest, ToolStatus};
use deepanvil_provider::{ProviderConfig, context};
use deepanvil_rewind::{
    Applier, BlobEncoding, BlobRef as RewindBlobRef, PlanOptions, PlanSkip, PlanWarning, PreImage,
    RestorePlan, RewindStore, SnapshotFileView, SnapshotView, build_plan, file_sha256,
};
use serde_json::Value;

use crate::session::InteractiveSession;
use crate::thread_store::{
    BlobRef, ConversationRewindRecord, FileSnapshotRecord, RewindFilesSummary, SessionRewindRecord,
    SessionWriter, SnapshotChangeStats, SnapshotFileEntry, read_effective_user_messages,
    read_last_message_sent_by_person, read_session_meta, read_snapshots_and_evictions,
    read_transcript_before_message, saved_as,
};
use crate::workspace_observation;

/// Characters of the first prompt line kept for the picker.
const PROMPT_PREVIEW_CHARS: usize = 80;
const REWIND_SCHEMA_VERSION: u32 = 1;
/// Retention window used by the crate-internal contract tests; the runtime
/// value comes from `[rewind] max_checkpoints` (see [`RewindSettings`]).
#[cfg(test)]
pub(crate) const MAX_CHECKPOINTS: usize = 100;
/// Why restoring files to a checkpoint that retention evicted is refused:
/// its pre-images may be gone, so a restore would undo later work and skip
/// the rest.
pub(crate) const SNAPSHOT_EVICTED: &str = "The files of this checkpoint are no longer kept \
    (snapshot_evicted). Only the conversation can be rewound to this message.";
/// Dry-run preview caps: files and unified-diff bytes per file.
const MAX_PREVIEW_FILES: usize = 20;
const MAX_PREVIEW_DIFF_BYTES: usize = 64 * 1024;

/// The `[rewind]` section of the effective configuration with the environment
/// kill switches applied on top.
///
/// The environment always wins: `DEEPANVIL_DISABLE_FILE_HISTORY` overrides
/// `enabled` and `DEEPANVIL_REWIND_DISABLE_OBSERVE` overrides `observe_untracked`,
/// so an operator can turn capture off without editing a config file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RewindSettings {
    pub(crate) enabled: bool,
    pub(crate) observe_untracked: bool,
    pub(crate) max_checkpoints: usize,
}

impl Default for RewindSettings {
    fn default() -> Self {
        Self::from_parts(RewindFileConfig::default(), false, false)
    }
}

impl RewindSettings {
    /// Loads `[rewind]` from the effective configuration resolved at `cwd`.
    /// A configuration error falls back to the documented defaults instead of
    /// disabling checkpoints.
    pub(crate) fn load(cwd: &Path) -> Self {
        let config = deepanvil_core::config::file::load_effective_config(
            cwd,
            deepanvil_core::config::file::ConfigOverrides::default(),
        )
        .map(|config| config.rewind)
        .unwrap_or_default();
        Self::from_env(config)
    }

    fn from_env(config: RewindFileConfig) -> Self {
        let disable_file_history = deepanvil_core::brand::env_var_os("DISABLE_FILE_HISTORY");
        // Any value (even empty) disables the turn-boundary workspace observation.
        let disable_observe = deepanvil_core::brand::env_var_os("REWIND_DISABLE_OBSERVE");
        Self::from_parts(
            config,
            env_disables_file_history(disable_file_history.as_deref()),
            disable_observe.is_some(),
        )
    }

    fn from_parts(
        config: RewindFileConfig,
        env_disable_file_history: bool,
        env_disable_observe: bool,
    ) -> Self {
        Self {
            enabled: config.enabled && !env_disable_file_history,
            observe_untracked: config.observe_untracked && !env_disable_observe,
            // A zero window would evict every checkpoint; one is the minimum
            // that still leaves a usable rewind target.
            max_checkpoints: usize::try_from(config.max_checkpoints)
                .unwrap_or(usize::MAX)
                .max(1),
        }
    }
}

/// Whether file checkpointing is on for the workspace at `cwd`.
pub fn is_rewind_enabled(cwd: &Path) -> bool {
    RewindSettings::load(cwd).enabled
}

/// `DEEPANVIL_DISABLE_FILE_HISTORY` uses the historical contract: an empty value or
/// `0` leaves capture on, anything else disables it.
fn env_disables_file_history(value: Option<&OsStr>) -> bool {
    match value {
        Some(value) => {
            let value = value.to_string_lossy();
            let value = value.trim();
            !(value.is_empty() || value == "0")
        }
        None => false,
    }
}

/// A user message that represents a real turn and can therefore be a rewind
/// target.
///
/// Pinned user messages count: headless sessions (`deepanvil exec --save-history`)
/// submit their prompt with `PinnedUser` placement, and excluding them would
/// leave those sessions with no listable checkpoint. Pinned system context and
/// internal image-analysis records are still filtered out.
pub(crate) fn is_rewindable_user(message: &Message) -> bool {
    matches!(message,
        Message::User { content, images, .. }
            if !images.is_empty() || !is_internal_image_analysis(content))
}

// ---------------------------------------------------------------------------
// Per-turn capture
// ---------------------------------------------------------------------------

/// One captured file of a turn: its pre-image (possibly a tombstone) and the
/// digest observed after the most recent write.
struct CapturedFile {
    pre: PreImage,
    post_sha256: Option<String>,
}

struct RewindTurnState {
    root: PathBuf,
    session_id: String,
    store_dir: PathBuf,
    at_message_id: String,
    turn_id: Option<String>,
    ordinal: u32,
    /// Retention window from the `[rewind]` configuration at turn start.
    max_checkpoints: usize,
    start: Option<workspace_observation::Snapshot>,
    files: BTreeMap<String, CapturedFile>,
    created_directories: BTreeSet<String>,
    limitations: BTreeSet<String>,
}

/// The per-turn checkpoint capture, shared through the thread extension store.
#[derive(Clone)]
pub(crate) struct RewindTurn {
    inner: Arc<Mutex<RewindTurnState>>,
}

fn lock_state(state: &Mutex<RewindTurnState>) -> MutexGuard<'_, RewindTurnState> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Starts a turn's checkpoint capture, or `None` when checkpointing is off or
/// the session is not being recorded.
///
/// The writer and the conversation are passed as separate borrows because
/// [`InteractiveSession::runtime_parts`] already splits them; `turn_id` is the
/// runtime turn that owns the writes captured from now on.
pub(crate) fn begin_turn(
    config: &RunConfig,
    cwd: &Path,
    turn_id: &str,
    conversation: &Conversation,
    writer: Option<&mut SessionWriter>,
) -> Option<RewindTurn> {
    let settings = RewindSettings::load(cwd);
    if !settings.enabled || matches!(config.history_mode, HistoryMode::Disabled) {
        return None;
    }
    let writer = writer?;
    let session_id = writer.session_id()?;
    // The snapshot joins the transcript on the user message that is being
    // committed right now; without one the record could never be selected.
    let at_message_id = writer.last_committed_message_id()?;
    let root = cwd.canonicalize().ok()?;
    let store_dir = deepanvil_core::home::deepanvil_home()?
        .join("rewind")
        .join("sessions")
        .join(&session_id);
    let ordinal = conversation
        .messages
        .iter()
        .filter(|message| is_rewindable_user(message))
        .count()
        .saturating_sub(1) as u32;
    let start = settings
        .observe_untracked
        .then(|| workspace_observation::Snapshot::capture(&root));
    Some(RewindTurn {
        inner: Arc::new(Mutex::new(RewindTurnState {
            root,
            session_id,
            store_dir,
            at_message_id,
            turn_id: Some(turn_id.to_string()),
            ordinal,
            max_checkpoints: settings.max_checkpoints,
            start,
            files: BTreeMap::new(),
            created_directories: BTreeSet::new(),
            limitations: BTreeSet::new(),
        })),
    })
}

pub(crate) fn validate_patch_paths(
    patch: &deepanvil_tools::apply_patch::PreparedPatch,
) -> Result<(), String> {
    for (path, _) in patch.pre_images() {
        if let Some(directory) = deepanvil_rewind::excluded_directory(path) {
            return Err(format!(
                "rewind cannot restore {path}: directory {directory} is excluded"
            ));
        }
        deepanvil_rewind::resolve_inside(patch.root(), path)
            .map_err(|error| format!("rewind cannot restore {path}: {error}"))?;
    }
    Ok(())
}

impl RewindTurn {
    /// Captures the pre-image of a write-class tool's target, if the target is
    /// a regular file inside the workspace root. Called before the tool runs.
    ///
    /// Errors never propagate: they are recorded as snapshot limitations so
    /// the tool keeps executing and the checkpoint is honest about its gaps.
    pub(crate) fn capture_pre_image(&self, cwd: &Path, request: &ToolRequest) {
        if !matches!(request.name, ToolName::Edit | ToolName::WriteFile) {
            return;
        }
        let Some(raw_arguments) = request.raw_arguments.as_deref() else {
            return;
        };
        let Ok(arguments) = serde_json::from_str::<Value>(raw_arguments) else {
            return;
        };
        let Some(path) = arguments.get("path").and_then(Value::as_str) else {
            return;
        };
        let mut state = lock_state(&self.inner);
        let resolved = resolve_request_path(&state.root, cwd, path);
        Self::capture_path(&mut state, resolved);
    }

    pub(crate) fn prepare_patch_capture(
        &self,
        patch: &deepanvil_tools::apply_patch::PreparedPatch,
    ) -> io::Result<BTreeMap<String, PreImage>> {
        let state = lock_state(&self.inner);
        if patch.root() != state.root {
            return Err(io::Error::other(
                "patch workspace differs from the checkpoint workspace",
            ));
        }
        let store = RewindStore::open(&state.store_dir)?;
        patch
            .pre_images()
            .map(|(path, before)| {
                let pre = match before {
                    Some((text, mode)) => PreImage::Blob(store.put_bytes(text.as_bytes(), mode)?),
                    None => PreImage::Missing,
                };
                Ok((path.to_owned(), pre))
            })
            .collect()
    }

    pub(crate) fn record_patch_effects(
        &self,
        mut capture: BTreeMap<String, PreImage>,
        effects: &[deepanvil_core::tool_types::FileEffect],
    ) {
        use deepanvil_core::tool_types::FileEffect;
        let mut state = lock_state(&self.inner);
        for effect in effects {
            let path = effect.path();
            if matches!(effect, FileEffect::CreatedDirectory(_)) {
                state.created_directories.insert(path.to_owned());
            } else if let Some(pre) = capture.remove(path) {
                state.files.entry(path.to_owned()).or_insert(CapturedFile {
                    pre,
                    post_sha256: None,
                });
            }
        }
    }

    fn capture_path(state: &mut RewindTurnState, resolved: Result<(String, PathBuf), String>) {
        let resolved = match resolved {
            Ok(resolved) => resolved,
            Err(limitation) => {
                state.limitations.insert(limitation);
                return;
            }
        };
        let (workspace_relative, absolute) = resolved;
        // Same turn, same file: keep the original pre-image and only refresh
        // the post digest (the content written by the previous tool call).
        if let Some(captured) = state.files.get_mut(&workspace_relative) {
            if let Ok(digest) = file_sha256(&absolute) {
                captured.post_sha256 = digest;
            }
            return;
        }
        let store = match RewindStore::open(&state.store_dir) {
            Ok(store) => store,
            Err(error) => {
                state.limitations.insert(format!("io:{error}"));
                return;
            }
        };
        match store.put_pre_image(&absolute) {
            Ok(pre) => {
                state.files.insert(
                    workspace_relative,
                    CapturedFile {
                        pre,
                        post_sha256: None,
                    },
                );
            }
            Err(error) => {
                state.limitations.insert(capture_limitation(&error));
            }
        }
    }

    /// Ends the turn: refreshes post digests, compares the bounded workspace
    /// observation with the turn start, and durably appends the
    /// `session.snapshot` record when at least one file was captured.
    pub(crate) fn finish(
        &self,
        session: &mut InteractiveSession,
    ) -> io::Result<Option<FileSnapshotRecord>> {
        let Some(record) = self.finish_record()? else {
            return Ok(None);
        };
        let writer = session.writer_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "session writer is unavailable; the file checkpoint was not saved",
            )
        })?;
        writer.append_file_snapshot(record.clone())?;
        // Retention is best effort: losing the watermark only means the
        // picker keeps offering older checkpoints that still exist on disk.
        if let Err(error) = enforce_snapshot_retention_with_limit(
            writer,
            &record.session_id,
            self.max_checkpoints(),
        ) {
            tracing::warn!(%error, "rewind snapshot retention watermark was not saved");
        }
        Ok(Some(record))
    }

    /// Builds the durable snapshot record without appending it. Exposed for
    /// the crate-internal capture tests; [`Self::finish`] is the runtime path.
    pub(crate) fn finish_record(&self) -> io::Result<Option<FileSnapshotRecord>> {
        let record = {
            let mut state = lock_state(&self.inner);
            let root = state.root.clone();
            for (path, captured) in state.files.iter_mut() {
                if let Ok(digest) = file_sha256(&root.join(path)) {
                    captured.post_sha256 = digest;
                }
            }
            let mut limitations = std::mem::take(&mut state.limitations);
            let mut untracked = Vec::new();
            if let Some(start) = state.start.take() {
                let end = workspace_observation::Snapshot::capture(&root);
                let diff = start.compare(&end);
                for limitation in diff
                    .get("limitations")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    limitations.insert(limitation.to_string());
                }
                for change in diff
                    .get("changes")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let Some(path) = change.get("path").and_then(Value::as_str) else {
                        continue;
                    };
                    let observed_after = change.get("after_sha256").and_then(Value::as_str);
                    match state.files.get(path) {
                        // Never touched by a write tool: bash/external change.
                        None => untracked.push(path.to_string()),
                        // Touched, but the disk no longer holds what the agent
                        // wrote last: also outside the restore guarantee.
                        Some(captured) if captured.post_sha256.as_deref() != observed_after => {
                            untracked.push(path.to_string());
                        }
                        Some(_) => {}
                    }
                }
            }
            if state.files.is_empty() && state.created_directories.is_empty() {
                None
            } else {
                let change_stats = change_stats_for(&state.files, &root, &state.store_dir);
                let files = state
                    .files
                    .iter()
                    .map(|(path, captured)| {
                        (
                            path.clone(),
                            SnapshotFileEntry {
                                pre: stored_blob_ref(&captured.pre),
                                post_sha256: captured.post_sha256.clone(),
                            },
                        )
                    })
                    .collect::<BTreeMap<_, _>>();
                Some(FileSnapshotRecord {
                    schema_version: REWIND_SCHEMA_VERSION,
                    snapshot_id: format!("snap_{}", uuid::Uuid::now_v7()),
                    session_id: state.session_id.clone(),
                    at_message_id: state.at_message_id.clone(),
                    turn_id: state.turn_id.clone(),
                    ordinal: state.ordinal,
                    root: root.to_string_lossy().into_owned(),
                    workspace_fingerprint: workspace_fingerprint(&root),
                    complete: limitations.is_empty(),
                    start_digest: None,
                    end_digest: None,
                    files,
                    created_directories: state.created_directories.iter().cloned().collect(),
                    change_stats: Some(change_stats),
                    untracked,
                    limitations: limitations.into_iter().collect(),
                    recorded_at: Utc::now(),
                })
            }
        };
        Ok(record)
    }

    /// Retention window captured when the turn started.
    fn max_checkpoints(&self) -> usize {
        lock_state(&self.inner).max_checkpoints
    }
}

// ---------------------------------------------------------------------------
// Copies of what a shell command deletes
// ---------------------------------------------------------------------------

/// Most files and folders one shell command may delete with a copy kept.
const MAX_DELETION_COPY_ENTRIES: usize = 1000;
/// Most bytes one shell command may delete with a copy kept.
const MAX_DELETION_COPY_BYTES: u64 = 64 * 1024 * 1024;
/// Folders a build or a tool makes again: a command may delete their files
/// without a copy. `dist`, `build` and `out` are not among them, as they may
/// hold files nothing makes again.
const REBUILT_DIRECTORIES: [&str; 16] = [
    "target",
    "node_modules",
    ".venv",
    "venv",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    ".tox",
    ".nox",
    ".next",
    ".nuxt",
    ".turbo",
    ".parcel-cache",
    ".gradle",
    ".cache",
];

/// The files a shell command will delete inside the checkpoint root, listed
/// before it runs so a copy can be kept for rewind.
#[derive(Debug, Default)]
pub(crate) struct DeletionCopy {
    /// Workspace-relative path (`/`-separated) to absolute path.
    files: BTreeMap<String, PathBuf>,
}

#[cfg(test)]
impl DeletionCopy {
    /// The workspace-relative paths of the files to copy, in order.
    pub(crate) fn relative_paths(&self) -> Vec<&str> {
        self.files.keys().map(String::as_str).collect()
    }
}

/// Lists every file `deletions` would remove below the checkpoint `root`,
/// so a copy can be kept. Lists what it can, within the caps, and also
/// returns the first deletion whose files it could not all list, with why:
/// the reason reads after "deletes files DeepAnvil cannot keep a copy of".
pub(crate) fn plan_deletion_copy<'a>(
    root: &Path,
    deletions: &'a [crate::irreversible_command::Deletion],
) -> (
    DeletionCopy,
    Option<(&'a crate::irreversible_command::Deletion, String)>,
) {
    let mut lister = DeletionLister {
        root: root.to_path_buf(),
        copy: DeletionCopy::default(),
        entries: 0,
        bytes: 0,
    };
    let mut refused = None;
    for deletion in deletions {
        if let Err(why) = lister.target(&deletion.target) {
            refused.get_or_insert((deletion, why));
        }
    }
    (lister.copy, refused)
}

/// The folder a turn started now would record checkpoints for, or `None`
/// when rewind would not record it.
pub(crate) fn checkpoint_root(config: &RunConfig, cwd: &Path) -> Option<PathBuf> {
    if matches!(config.history_mode, HistoryMode::Disabled) || !is_rewind_enabled(cwd) {
        return None;
    }
    cwd.canonicalize().ok()
}

impl RewindTurn {
    /// The folder this turn records checkpoints for.
    pub(crate) fn root(&self) -> PathBuf {
        lock_state(&self.inner).root.clone()
    }

    /// Keeps a copy of each listed file in the turn's checkpoint. Runs after
    /// approval, right before the command. A file this turn already captured
    /// keeps its first copy.
    pub(crate) fn keep_deletion_copy(&self, copy: &DeletionCopy) -> io::Result<()> {
        let mut state = lock_state(&self.inner);
        let store = RewindStore::open(&state.store_dir)?;
        for (relative, absolute) in &copy.files {
            if state.files.contains_key(relative) {
                continue;
            }
            let pre = store.put_pre_image(absolute)?;
            state.files.insert(
                relative.clone(),
                CapturedFile {
                    pre,
                    post_sha256: None,
                },
            );
        }
        Ok(())
    }
}

struct DeletionLister {
    root: PathBuf,
    copy: DeletionCopy,
    entries: usize,
    bytes: u64,
}

const UNREADABLE: &str = "a file or folder it cannot read";

impl DeletionLister {
    fn target(
        &mut self,
        target: &crate::irreversible_command::DeletionTarget,
    ) -> Result<(), String> {
        use crate::irreversible_command::DeletionTarget;
        match target {
            DeletionTarget::Path(path) => self.entry(path),
            DeletionTarget::Pattern { base, pattern } => {
                let base = match base.canonicalize() {
                    Ok(base) => base,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                    Err(_) => return Err(UNREADABLE.into()),
                };
                // The same matches the shell will delete.
                let matches = crate::irreversible_command::expand_pattern(&base, pattern)
                    .map_err(|_| UNREADABLE.to_string())?;
                for path in matches {
                    self.entry(&path)?;
                }
                Ok(())
            }
        }
    }

    /// Lists the files below the entry `path` names. A link is left out:
    /// deleting it loses no data, and rewind does not bring it back.
    fn entry(&mut self, path: &Path) -> Result<(), String> {
        let path = match (path.parent(), path.file_name()) {
            (Some(parent), Some(name)) => match parent.canonicalize() {
                Ok(parent) => parent.join(name),
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(_) => return Err(UNREADABLE.into()),
            },
            _ => path.to_path_buf(),
        };
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(_) => return Err(UNREADABLE.into()),
        };
        if metadata.file_type().is_symlink() {
            return Ok(());
        }
        let relative = self.relative(&path)?;
        // The folders it lies in, and the entry itself when it is a folder.
        let parts = relative.split('/').collect::<Vec<_>>();
        let folders = if metadata.is_dir() {
            parts.len()
        } else {
            parts.len() - 1
        };
        for part in &parts[..folders] {
            if rebuilt_folder(part)? {
                return Ok(());
            }
        }
        if !metadata.is_dir() {
            return self.file(&path, relative, &metadata);
        }
        let mut walk = walkdir::WalkDir::new(&path).follow_links(false).into_iter();
        while let Some(entry) = walk.next() {
            let entry = entry.map_err(|_| UNREADABLE.to_string())?;
            let file_type = entry.file_type();
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                if entry.depth() > 0 {
                    let name = entry
                        .file_name()
                        .to_str()
                        .ok_or_else(|| "a file name that is not UTF-8".to_string())?;
                    if rebuilt_folder(name)? {
                        walk.skip_current_dir();
                        continue;
                    }
                }
                self.count(0)?;
                if !deepanvil_platform::fs::same_volume(entry.path(), &self.root).unwrap_or(false) {
                    return Err("a mount point".into());
                }
            } else {
                let metadata = entry.metadata().map_err(|_| UNREADABLE.to_string())?;
                let relative = self.relative(entry.path())?;
                self.file(entry.path(), relative, &metadata)?;
            }
        }
        Ok(())
    }

    fn file(
        &mut self,
        path: &Path,
        relative: String,
        metadata: &std::fs::Metadata,
    ) -> Result<(), String> {
        if !metadata.is_file() {
            return Err("a special file".into());
        }
        if metadata.len() > deepanvil_rewind::MAX_SNAPSHOT_FILE_BYTES {
            return Err("a file over 16 MiB".into());
        }
        std::fs::File::open(path).map_err(|_| UNREADABLE.to_string())?;
        self.count(metadata.len())?;
        self.copy.files.insert(relative, path.to_path_buf());
        Ok(())
    }

    fn count(&mut self, bytes: u64) -> Result<(), String> {
        self.entries += 1;
        self.bytes = self.bytes.saturating_add(bytes);
        if self.entries > MAX_DELETION_COPY_ENTRIES {
            return Err(format!(
                "more than {MAX_DELETION_COPY_ENTRIES} files and folders"
            ));
        }
        if self.bytes > MAX_DELETION_COPY_BYTES {
            return Err("more than 64 MiB in all".into());
        }
        Ok(())
    }

    /// `path` relative to the checkpoint root, `/`-separated.
    fn relative(&self, path: &Path) -> Result<String, String> {
        let relative = path
            .strip_prefix(&self.root)
            .map_err(|_| "files outside the folder rewind covers".to_string())?;
        let mut parts = Vec::new();
        for component in relative.components() {
            let Component::Normal(part) = component else {
                return Err("files outside the folder rewind covers".into());
            };
            parts.push(
                part.to_str()
                    .ok_or_else(|| "a file name that is not UTF-8".to_string())?,
            );
        }
        if parts.is_empty() {
            return Err("the workspace folder itself".into());
        }
        Ok(parts.join("/"))
    }
}

/// Whether a folder named `name` needs no copy because a build or a tool
/// makes it again: a name in [`REBUILT_DIRECTORIES`]. A file in the folder,
/// such as a `CACHEDIR.TAG`, does not count: writing one would let any
/// folder go without a copy. Fails for the other folders rewind never
/// restores, such as `.git`.
fn rebuilt_folder(name: &str) -> Result<bool, String> {
    if REBUILT_DIRECTORIES.contains(&name) {
        return Ok(true);
    }
    match deepanvil_rewind::excluded_directory(&format!("{name}/-")) {
        Some(folder) => Err(format!("files in {folder}, which rewind does not restore")),
        None => Ok(false),
    }
}

/// Resolves a tool argument path against the turn's `cwd` and the checkpoint
/// root. Returns `(workspace_relative, absolute)` or a snapshot limitation.
///
/// Paths outside the root, absolute paths, `..` components, symlinks and
/// non-regular files are refused; they are recorded as limitations instead of
/// being captured.
fn resolve_request_path(root: &Path, cwd: &Path, raw: &str) -> Result<(String, PathBuf), String> {
    let raw_path = Path::new(raw);
    if raw_path.as_os_str().is_empty() {
        return Err("outside_root".to_string());
    }
    let mut relative = PathBuf::new();
    for component in raw_path.components() {
        match component {
            Component::Normal(part) => relative.push(part),
            // "./x" names the same file as "x"; just drop the prefix.
            Component::CurDir => {}
            // Absolute paths, `..` and Windows prefixes can escape the root.
            _ => return Err("outside_root".to_string()),
        }
    }
    if relative.as_os_str().is_empty() {
        return Err("outside_root".to_string());
    }
    // `root` is canonicalised when the turn starts; the cwd handed to tool dispatch may not be
    // (for example macOS `/tmp` versus `/private/tmp`), so compare canonical forms.
    let cwd = cwd.canonicalize().unwrap_or_else(|_| cwd.to_path_buf());
    let relative_from_root = if cwd == root {
        relative
    } else {
        let cwd_relative = cwd
            .strip_prefix(root)
            .map_err(|_| "outside_root".to_string())?;
        cwd_relative.join(relative)
    };
    let mut workspace_relative = String::new();
    let components = relative_from_root
        .components()
        .collect::<Vec<Component<'_>>>();
    for component in &components {
        let Component::Normal(part) = component else {
            return Err("outside_root".to_string());
