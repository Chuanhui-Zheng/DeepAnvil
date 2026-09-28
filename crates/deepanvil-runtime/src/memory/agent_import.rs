//! Import progress and entries are published under the same agent lock. A failed
//! source keeps its previous checkpoint so a later load can retry it safely.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{self, Read};
use std::ops::Range;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Local};
use deepanvil_platform::PlatformError;
use deepanvil_platform::fs::{
    AtomicWritePolicy, ExclusiveFileLock, atomic_write, open_nofollow_nonblocking, sync_directory,
};
use serde::{Deserialize, Serialize};

use super::agent::{AgentMemory, ImportFailure, MemoryError, refused_as_secret};
use super::sha256_hex;

#[derive(Clone, Deserialize, Serialize)]
struct Checkpoint {
    schema_version: u32,
    imports: BTreeMap<String, Progress>,
    #[serde(default)]
    skipped: Vec<SkippedItem>,
}
#[derive(Clone, Deserialize, Serialize, PartialEq)]
struct Progress {
    bytes: usize,
    sha256: String,
    /// Saved by a removal before it replaces the file: the progress, and the
    /// file's skips, for the file as the removal writes it. The import takes
    /// whichever of the two the file matches, so a removal that replaced the
    /// file but could not save agent.json does not make it import the whole
    /// file again. v0.6.3 ignores this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<Pending>,
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
struct Pending {
    bytes: usize,
    sha256: String,
    #[serde(default)]
    skipped: Vec<SkippedItem>,
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
struct SkippedItem {
    source: String,
    sha256: String,
    reason: String,
    /// The byte offset the import split the file from when it skipped the
    /// note. An import of an appended tail starts where the last one ended,
    /// which can be the middle of a line.
    #[serde(default, skip_serializing_if = "is_zero")]
    start: usize,
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

/// The ranges a removal takes out of a file, sorted and apart, with the
/// number of bytes before each, so that the bytes removed before an offset
/// take one binary search.
struct Removed<'a> {
    ranges: &'a [Range<usize>],
    /// How many bytes the ranges before each range hold.
    sums: Vec<usize>,
}

impl<'a> Removed<'a> {
    fn new(ranges: &'a [Range<usize>]) -> Self {
        let mut total = 0;
        let sums = ranges
            .iter()
            .map(|range| {
                let before = total;
                total += range.len();
                before
            })
            .collect();
        Self { ranges, sums }
    }

    /// How many bytes of the ranges lie before `offset`.
    fn before(&self, offset: usize) -> usize {
        // Every range before the last one that starts before `offset` ends
        // before it too.
        match self.ranges.partition_point(|range| range.start < offset) {
            0 => 0,
            n => self.sums[n - 1] + self.ranges[n - 1].end.min(offset) - self.ranges[n - 1].start,
        }
    }

    /// Where each range was, in the file without them.
    fn points(&self) -> Vec<usize> {
        self.ranges
            .iter()
            .zip(&self.sums)
            .map(|(range, before)| range.start - before)
            .collect()
    }
}

impl SkippedItem {
    /// Only a note skipped as a secret can be removed from its old file. The
    /// record keeps the reason as text, as v0.6.3 wrote it.
    fn removable(&self) -> bool {
        self.reason == MemoryError::Secret.to_string()
    }
}

/// What removing a skipped note from its old file did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SkippedNoteRemoval {
    Removed,
    /// The note was not in the file any more; its record is dropped.
    Gone,
    /// The note is not in the file as the page listed it, but the file still
    /// holds a note skipped as a secret, such as this note edited since;
    /// nothing was removed.
    Changed,
}

/// Why a skipped note was not removed from its old file. None of these holds
/// the note's text.
#[derive(Debug)]
pub(crate) enum SkippedNoteError {
    /// The old file is a link or not a regular file; nothing changed.
    NotRegularFile,
    /// The old file is not UTF-8; nothing changed.
    NotUtf8,
    /// A copy of the note could not be removed safely; nothing changed.
    StillHeld,
    /// The search for a copy glued to the end of a line read the whole
    /// budget without finding one; nothing changed.
    TooLargeToSearch,
    /// Read again just before it was to be replaced, the old file was not as
    /// the removal first read it; nothing changed.
    Changed,
    /// Nothing changed; the reason.
    NotRemoved(String),
    /// The note was removed, but the import's record could not be saved.
    NotSaved(String),
}

impl SkippedNoteError {
    /// The message for the person, with `file` naming the old file.
    pub(crate) fn message(&self, file: &str) -> String {
        match self {
            Self::NotRegularFile => {
                format!("{file} is not a regular file, so the note was not removed.")
            }
            Self::NotUtf8 => format!("{file} is not valid UTF-8, so the note was not removed."),
            Self::StillHeld => format!(
                "{file} still holds the note. A copy of it could not be removed safely, so the file was not changed."
            ),
            Self::TooLargeToSearch => format!(
                "{file} is too large to search for the note, so the file was not changed. Remove the note by hand if it is still there."
            ),
            Self::Changed => format!(
                "{file} changed while the note was being removed, so it was not changed. Try again."
            ),
            Self::NotRemoved(error) => format!("The note was not removed: {error}"),
            Self::NotSaved(error) => format!(
                "The note was removed from {file}, but agent.json could not be saved: {error}"
            ),
        }
    }
}

/// The points in a removal where a test can act, or make the removal fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// Just before the old file is read again, to see that nothing changed it.
    Reread,
    /// Just after the old file was replaced.
    Replaced,
    /// Just before agent.json is saved with the progress the file will have.
    SavePending,
    /// Just before agent.json is saved once the file was replaced.
    SaveFinal,
    /// Just before the directory of the old file is synced again, in a
    /// removal whose sync failed or in the import after it.
    Sync,
}

/// What a test does at each step of a removal on its thread.
#[cfg(test)]
type StepHook = Box<dyn FnMut(Step) -> io::Result<()>>;

#[cfg(test)]
thread_local! {
    static STEP: std::cell::RefCell<Option<StepHook>> = const { std::cell::RefCell::new(None) };
}

/// Runs the hook a test set on this thread, at `step` of a removal.
fn at_step(step: Step) -> io::Result<()> {
    #[cfg(test)]
    return STEP.with_borrow_mut(|hook| hook.as_mut().map_or(Ok(()), |hook| hook(step)));
    #[cfg(not(test))]
    {
        let _ = step;
        Ok(())
    }
}

/// Syncs the directory of an old notes file, so that the file a removal
/// renamed into it is still there after a crash.
fn sync_old_directory(path: &Path) -> io::Result<()> {
    at_step(Step::Sync)?;
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    sync_directory(directory).map_err(io::Error::other)
}

/// Syncing the directory of a file a removal replaced failed, so the import
/// keeps both places in the file. The file's notes are in agent memory all
/// the same.
#[derive(Debug)]
struct NotSynced(io::Error);

impl std::fmt::Display for NotSynced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a note was removed from it, but its directory could not be synced: {}",
            self.0
        )
    }
}

impl std::error::Error for NotSynced {}

/// How many bytes one removal may read in all looking for notes glued to the
/// end of a line, so that a file with many "- " in its lines cannot stall the
/// page.
const GLUED_SEARCH_BUDGET: usize = 16 * 1024 * 1024;

/// One top-level item of an old notes file: the byte range of its lines,
/// line endings included, and the text the import saves for it.
struct LegacyItem {
    range: Range<usize>,
    text: String,
}

/// Splits old notes the way the import reads them: a line starting with "- "
/// begins an item, and every other line belongs to the item before it. Text
/// before the first item is an item of its own.
fn legacy_items(text: &str) -> Vec<LegacyItem> {
    let mut items = Vec::new();
    let mut start = 0;
    let mut lines: Vec<&str> = Vec::new();
    let mut finish = |lines: &mut Vec<&str>, range: Range<usize>| {
        if !lines.is_empty() {
            items.push(LegacyItem {
                range,
                text: lines.join("\n").trim().to_owned(),
            });
        }
        lines.clear();
    };
    let mut offset = 0;
    for raw in text.split_inclusive('\n') {
        let line = match raw.strip_suffix('\n') {
            Some(line) => line.strip_suffix('\r').unwrap_or(line),
            None => raw,
        };
        if let Some(first) = line.strip_prefix("- ") {
            finish(&mut lines, start..offset);
            start = offset;
            lines.push(first);
        } else {
            lines.push(line);
        }
        offset += raw.len();
    }
    finish(&mut lines, start..offset);
    items
}

/// The items of `text` whose saved text hashes to `note`, split as the import
/// that skipped the note did, from `start`, and from the beginning for copies
/// before that.
fn note_items(text: &str, start: usize, note: &str) -> Vec<LegacyItem> {
    let splits = if start > 0 { vec![0, start] } else { vec![0] };
    let mut found = Vec::new();
    for from in splits {
        let Some(tail) = text.get(from..) else {
            continue;
        };
        for item in legacy_items(tail) {
            if sha256_hex(item.text.as_bytes()) == note {
                found.push(LegacyItem {
                    range: item.range.start + from..item.range.end + from,
                    text: item.text,
                });
            }
        }
    }
    found
}

/// The hashes of the items of one text, for each split asked for, so that
/// many records can be looked up while the text is split and hashed once
/// for each split.
struct ItemHashes<'a> {
    text: &'a str,
    splits: HashMap<usize, HashSet<String>>,
}

impl<'a> ItemHashes<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            splits: HashMap::new(),
        }
    }

    /// Whether `note_items(text, start, note)` finds an item.
    fn holds(&mut self, start: usize, note: &str) -> bool {
        let splits: &[usize] = if start > 0 { &[0, start] } else { &[0] };
        splits.iter().any(|&from| self.split(from).contains(note))
    }

    /// The hashes of the items of the text read from `from`.
    fn split(&mut self, from: usize) -> &HashSet<String> {
        let text = self.text;
        self.splits.entry(from).or_insert_with(|| {
            text.get(from..).map_or_else(HashSet::new, |tail| {
                legacy_items(tail)
                    .iter()
                    .map(|item| sha256_hex(item.text.as_bytes()))
                    .collect()
            })
        })
    }
}

/// The search for a copy glued to the end of a line read its whole budget.
struct BudgetUsed;

/// The first item whose text hashes to `note` among the items that start at
/// a "- " in the middle of a line. An import of a tail appended after a line
/// with no line break split the file there, and v0.6.3 did not record where.
/// Only the item that starts at each "- " is read, up to the next line that
/// starts with "- ", and what is read is taken from `left`.
fn glued_item(text: &str, note: &str, left: &mut usize) -> Result<Option<LegacyItem>, BudgetUsed> {
    let mut from = 0;
    while let Some(found) = text[from..].find("- ") {
        let at = from + found;
        from = at + 1;
        if !mid_line(text, at) {
            continue;
        }
        // Seeing where the item ends takes the next line's "- " too.
        let window = text.floor_char_boundary(at.saturating_add(*left).saturating_add(2));
        let end = match text[at..window].find("\n- ") {
            Some(i) => at + i + 1,
            None if window == text.len() => text.len(),
            None => return Err(BudgetUsed),
        };
        *left = left.checked_sub(end - at).ok_or(BudgetUsed)?;
        if let Some(item) = legacy_items(&text[at..end]).pop()
            && sha256_hex(item.text.as_bytes()) == note
        {
            return Ok(Some(LegacyItem {
                range: at..end,
                text: item.text,
            }));
        }
    }
    Ok(None)
}

/// The ways `note` can be written in a file: as the import saves it, and with
/// CRLF line endings.
fn note_forms(note: &str) -> Vec<String> {
    let mut forms = vec![note.to_owned()];
    if note.contains('\n') {
        forms.push(note.replace('\n', "\r\n"));
    }
    forms
}

/// Whether `at` is in the middle of a line, after other text.
fn mid_line(text: &str, at: usize) -> bool {
    at > 0 && text.as_bytes()[at - 1] != b'\n'
}

/// Where to stop removing a copy glued to the end of a line, whose text ends
/// at `end`: after the spaces that end the line. The line break stays, so the
/// line before and the next line stay apart, unless only whitespace follows.
fn glued_end(text: &str, end: usize) -> usize {
    let rest = &text[end..];
    if rest.trim().is_empty() {
        return text.len();
    }
    text.len() - rest.trim_start_matches([' ', '\t']).len()
}

/// For a copy that ends at `end`: where its line ends, and where the text of
/// that line ends, before the spaces that close it.
fn line_after(text: &str, end: usize) -> (usize, usize) {
    let line_end = text[end..].find('\n').map_or(text.len(), |i| end + i);
    (line_end, text[..line_end].trim_end().len())
}

/// The byte ranges that hold a copy of a note: each item the import split it
/// into, and every other place its text appears, such as a copy an older
/// DeepAnvil glued to the end of a line, or a longer note that holds it. A copy
/// glued to the end of a line goes with its "- " but not the text before it
/// or the line break after it.
fn note_copies(text: &str, items: &[LegacyItem]) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    for item in items {
        let range = item.range.clone();
        if mid_line(text, range.start) {
            let copy = text[range.clone()].trim_end();
            ranges.push(range.start..glued_end(text, range.start + copy.len()));
        } else {
            ranges.push(range);
        }
    }
    for form in items
        .first()
        .map_or(Vec::new(), |item| note_forms(&item.text))
    {
        if form.is_empty() {
            continue;
        }
        let mut from = 0;
        // The end of the line the last copy after a "- " was on, and where
        // its text ends, kept for the next such copies on that line.
        let mut line: Option<(usize, usize)> = None;
        while let Some(found) = text[from..].find(&form) {
            let at = from + found;
            let end = at + form.len();
            let marker = text[..at].trim_end_matches([' ', '\t']);
            // Only a copy after a "- " in the middle of a line can be glued
            // to it, so only then is the end of the line looked for.
            let after_dash =
                marker.len() < at && marker.ends_with('-') && mid_line(text, marker.len() - 1);
            if after_dash && line.is_some_and(|(line_end, _)| end > line_end) {
                // Copies come in order, so this one is on a later line.
                line = None;
            }
            let glued = after_dash && end >= line.get_or_insert_with(|| line_after(text, end)).1;
            ranges.push(if glued {
                marker.len() - 1..glued_end(text, end)
            } else {
                at..end
            });
            // Copies may overlap.
            from = at + text[at..].chars().next().map_or(1, char::len_utf8);
        }
    }
    ranges.sort_by_key(|range| range.start);
    ranges.dedup_by(|next, previous| {
        // Merge a range that overlaps the one before it.
        if next.start < previous.end {
            previous.end = previous.end.max(next.end);
            true
        } else {
            false
        }
    });
    ranges
}

/// Records for the items of `kept`, split from `start`, that held a removed
/// copy, at one of the sorted offsets in `removed`, and that the import would
/// still skip as secrets.
fn secrets_left(kept: &str, start: usize, removed: &[usize], source: &str) -> Vec<SkippedItem> {
    legacy_items(&kept[start..])
        .into_iter()
        .filter(|item| {
            let range = item.range.start + start..item.range.end + start;
            // The first copy at or after the item's start.
            removed
                .get(removed.partition_point(|&at| at < range.start))
                .is_some_and(|&at| at < range.end || (at == range.end && range.end == kept.len()))
        })
        .filter(|item| !item.text.is_empty() && refused_as_secret(&item.text))
        .map(|item| SkippedItem {
            source: source.to_owned(),
            sha256: sha256_hex(item.text.as_bytes()),
            reason: MemoryError::Secret.to_string(),
            start,
        })
        .collect()
}

/// `bytes` without `ranges`, which are sorted and apart.
fn without(bytes: &[u8], ranges: &[Range<usize>]) -> Vec<u8> {
    let mut kept = Vec::with_capacity(bytes.len());
    let mut cursor = 0;
    for range in ranges {
        kept.extend_from_slice(&bytes[cursor..range.start]);
        cursor = range.end;
    }
    kept.extend_from_slice(&bytes[cursor..]);
    kept
}

/// Opens an old file to read it, following links as v0.6.3 did, without
/// blocking on a FIFO or a device: anything but a regular file is refused.
pub(super) fn open_regular(path: &Path) -> io::Result<fs::File> {
    // Opening without blocking does not follow a link at the end of the path,
    // so links are resolved first. Windows has no FIFOs among plain files.
    #[cfg(unix)]
    let file = open_nofollow_nonblocking(&fs::canonicalize(path)?).map_err(|e| match e {
        PlatformError::Io { kind, .. } => io::Error::new(kind, e),
        e => io::Error::other(e),
    })?;
    #[cfg(not(unix))]
    let file = fs::File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("not a regular file"));
    }
    Ok(file)
}

/// The bytes of an old file opened with `open_regular`.
fn read_regular(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    open_regular(path)?.read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// The bytes of the old file a removal works on, opened without following a
/// link or blocking; `None` when the file is not there.
fn read_old(path: &Path) -> Result<Option<Vec<u8>>, SkippedNoteError> {
    let not_removed = |e: &dyn std::fmt::Display| SkippedNoteError::NotRemoved(e.to_string());
    let mut file = match open_nofollow_nonblocking(path) {
        Ok(file) => file,
        Err(PlatformError::ReparsePointRejected { .. }) => {
            return Err(SkippedNoteError::NotRegularFile);
        }
        Err(PlatformError::Io {
            kind: io::ErrorKind::NotFound,
            ..
        }) => return Ok(None),
        Err(e) => return Err(not_removed(&e)),
    };
    if !file.metadata().map_err(|e| not_removed(&e))?.is_file() {
        return Err(SkippedNoteError::NotRegularFile);
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(|e| not_removed(&e))?;
    Ok(Some(bytes))
}

/// Builds the path of a checkpoint key, which always uses '/', one component at
/// a time so it displays with the platform's separators.
fn under_root(root: &Path, relative: &str) -> PathBuf {
    relative
        .split('/')
        .fold(root.to_path_buf(), |path, part| path.join(part))
}

impl Checkpoint {
    fn read(path: &Path) -> Result<Self, ImportFailure> {
        let unreadable = || ImportFailure {
            source: path.into(),
            reason: "agent.json is not readable".into(),
            item: false,
            in_memory: false,
            removable: None,
        };
        let data = match fs::read(path) {
            Ok(data) => data,
            Err(e) if e.kind() == io::ErrorKind::NotFound && !path.is_symlink() => {
                return Ok(Self {
                    schema_version: 1,
                    imports: BTreeMap::new(),
                    skipped: Vec::new(),
                });
            }
            Err(_) => return Err(unreadable()),
        };
        let checkpoint: Self = serde_json::from_slice(&data).map_err(|_| unreadable())?;
        if checkpoint.schema_version != 1 {
            return Err(unreadable());
        }
        Ok(checkpoint)
    }

    fn write(&self, path: &Path) -> io::Result<()> {
        let bytes = serde_json::to_vec(self).map_err(io::Error::other)?;
        atomic_write(path, &bytes, AtomicWritePolicy::NoFollow).map_err(io::Error::other)
    }

    fn prune_missing_skips(&mut self, root: &Path) -> bool {
        let before = self.skipped.len();
        self.skipped.retain(|skip| {
            if let Err(e) = fs::symlink_metadata(under_root(root, &skip.source))
                && e.kind() == io::ErrorKind::NotFound
            {
                // If the file returns, even identical bytes need their skips rebuilt.
                self.imports.remove(&skip.source);
                return false;
            }
            true
        });
        self.skipped.len() != before
    }
}
impl AgentMemory {
    pub(crate) fn import_legacy(&self) -> Vec<ImportFailure> {
        self.import_legacy_with_lock(ExclusiveFileLock::acquire)
    }

    pub(super) fn import_legacy_for_prompt(&self) -> Vec<ImportFailure> {
        self.import_legacy_with_lock(ExclusiveFileLock::try_acquire)
    }

    fn import_legacy_with_lock(
        &self,
        acquire: impl FnOnce(&Path) -> Result<ExclusiveFileLock, PlatformError>,
    ) -> Vec<ImportFailure> {
        let state = self.directory().join("agent.json");
        let user = self.root.join("user.md");
        let projects = self.root.join("projects");
        if !needs_import(&state, &user, &projects) {
            return Vec::new();
        }

        let lock_path = self.directory().join(".lock");
        let lock = match acquire(&lock_path) {
            Ok(lock) => lock,
            Err(PlatformError::LockContended { .. }) => return Vec::new(),
            Err(e) => return vec![failure(&lock_path, io::Error::other(e))],
        };
        match self.import_locked(&lock) {
            Ok((checkpoint, mut failures)) => {
                failures.extend(checkpoint.skipped.into_iter().map(|skipped| ImportFailure {
                    source: under_root(&self.root, &skipped.source),
                    removable: skipped.removable().then(|| skipped.sha256.clone()),
                    reason: skipped.reason,
                    item: true,
                    in_memory: false,
                }));
                failures
            }
            Err(e) => vec![e],
        }
    }

    /// Imports every old file under the held lock and returns the checkpoint
    /// as saved, with the failures of whole files.
    fn import_locked(
        &self,
        lock: &ExclusiveFileLock,
    ) -> Result<(Checkpoint, Vec<ImportFailure>), ImportFailure> {
        let state = self.directory().join("agent.json");
        let user = self.root.join("user.md");
        let projects = self.root.join("projects");
        let mut checkpoint = Checkpoint::read(&state)?;
        let mut failures = Vec::new();
        let mut changed = false;
        let mut import = |source: &Path, project: Option<&Path>| match self.import_source(
            lock,
            source,
            project,
            &mut checkpoint,
        ) {
            Ok(wrote) => changed |= wrote,
            Err(e) => {
                let in_memory = e.get_ref().is_some_and(|e| e.is::<NotSynced>());
                failures.push(ImportFailure {
                    in_memory,
                    ..failure(source, e)
                });
            }
        };
        import(&user, None);
        let directory_errors =
            for_project_sources(&projects, |source, project| import(source, Some(project)));
        failures.extend(directory_errors);
        changed |= checkpoint.prune_missing_skips(&self.root);
        if changed && let Err(e) = checkpoint.write(&state) {
            failures.push(failure(&state, e));
        }
        Ok((checkpoint, failures))
    }

    /// Removes a note the import skipped as a secret from its old file, and
    /// only that note: every copy of its text goes, and every other byte of
    /// the file stays as it is. `note` is the id the import reported in
    /// `ImportFailure::removable`. Errors never hold the note's text.
    pub(crate) fn remove_skipped_note(
        &self,
        source: &Path,
        note: &str,
    ) -> Result<SkippedNoteRemoval, SkippedNoteError> {
        self.remove_skipped_note_searching(source, note, GLUED_SEARCH_BUDGET)
    }

    /// `remove_skipped_note`, reading at most `budget` bytes in all in the
    /// searches for notes glued to the end of a line.
    fn remove_skipped_note_searching(
        &self,
        source: &Path,
        note: &str,
        mut budget: usize,
    ) -> Result<SkippedNoteRemoval, SkippedNoteError> {
        let not_removed = |e: &dyn std::fmt::Display| SkippedNoteError::NotRemoved(e.to_string());
        let lock = self.lock().map_err(|e| not_removed(&e))?;
        let state = self.directory().join("agent.json");
        let (checkpoint, failures) = self
            .import_locked(&lock)
            .map_err(|failure| not_removed(&failure.reason))?;
        let Some(relative) = self.checkpoint_key(source) else {
            return Ok(SkippedNoteRemoval::Gone);
        };
        // Until the import can read the file, its records can be out of date
        // and an earlier removal can still be staged, so nothing is touched.
        if let Some(failed) = failures
            .iter()
            .find(|failure| self.checkpoint_key(&failure.source).as_ref() == Some(&relative))
        {
            return Err(not_removed(&format_args!(
                "the file could not be imported: {}",
                failed.reason
            )));
        }
        let Some(record) = checkpoint
            .skipped
            .iter()
            .position(|s| s.source == relative && s.sha256 == note && s.removable())
        else {
            // The file still holds a note skipped as a secret, which can be
            // this note as edited since the page listed it.
            let held = checkpoint
                .skipped
                .iter()
                .any(|skip| skip.source == relative && skip.removable());
            return Ok(if held {
                SkippedNoteRemoval::Changed
            } else {
                SkippedNoteRemoval::Gone
            });
        };
        let path = under_root(&self.root, &relative);
        let gone = |mut checkpoint: Checkpoint| {
            checkpoint.skipped.remove(record);
            checkpoint
                .write(&state)
                .map(|()| SkippedNoteRemoval::Gone)
                .map_err(|e| not_removed(&e))
        };
        let Some(bytes) = read_old(&path)? else {
            return gone(checkpoint);
        };
        let text = std::str::from_utf8(&bytes).map_err(|_| SkippedNoteError::NotUtf8)?;
        let mut items = note_items(text, checkpoint.skipped[record].start, note);
        if items.is_empty() {
            match glued_item(text, note, &mut budget) {
                Ok(Some(item)) => items.push(item),
                Ok(None) => return gone(checkpoint),
                // The note may still be in the file, so its record stays.
                Err(BudgetUsed) => return Err(SkippedNoteError::TooLargeToSearch),
            }
        }
        let first = &items[0];
        let ranges = note_copies(text, &items);
        let taken = Removed::new(&ranges);
        let kept = without(&bytes, &ranges);
        // Taking copies out can join the text around them into a new copy.
        // Then nothing is written: success would leave the note in the file.
        let kept_text = std::str::from_utf8(&kept).map_err(|_| SkippedNoteError::StillHeld)?;
        let start = checkpoint.skipped[record].start;
        if note_forms(&first.text)
            .iter()
            .any(|form| kept_text.contains(form.as_str()))
            || !note_items(kept_text, start - taken.before(start), note).is_empty()
        {
            return Err(SkippedNoteError::StillHeld);
        }
        // The checkpoint once the note is removed. The import keeps its place
        // in the file, so it neither starts the file again nor sees the
        // shortened prefix as changed.
        let mut done = checkpoint.clone();
        let progress = done.imports.get_mut(&relative).filter(|progress| {
            bytes
                .get(..progress.bytes)
                .is_some_and(|prefix| sha256_hex(prefix) == progress.sha256)
        });
        let moved = progress.is_some();
        if let Some(progress) = progress {
            progress.bytes -= taken.before(progress.bytes);
            progress.sha256 = sha256_hex(&kept[..progress.bytes]);
            progress.pending = None;
        }
        done.skipped.remove(record);
        // Whether the note of each record is in the file. v0.6.3 did not save
        // where it split the file for a note an older DeepAnvil glued to the end
        // of a line, so such a note is looked for as the note to remove is,
        // from the same budget, and its record keeps where it starts.
        let mut found = Vec::with_capacity(done.skipped.len());
        let mut in_text = ItemHashes::new(text);
        for skip in &mut done.skipped {
            let mut here = skip.source == relative && in_text.holds(skip.start, &skip.sha256);
            if skip.source == relative
                && !here
                && let Some(item) = glued_item(text, &skip.sha256, &mut budget)
                    .map_err(|BudgetUsed| SkippedNoteError::TooLargeToSearch)?
            {
                skip.start = item.range.start;
                here = true;
            }
            found.push(here);
        }
        // Where each copy was, in the kept file.
        let removed = taken.points();
        let mut left = Vec::new();
        let mut in_kept = ItemHashes::new(kept_text);
        // The records are visited in order, once each.
        let mut found = found.into_iter();
        done.skipped.retain_mut(|skip| {
            let found = found.next() == Some(true);
            if skip.source != relative {
                return true;
            }
            skip.start -= taken.before(skip.start);
            if !found || in_kept.holds(skip.start, &skip.sha256) {
                return true;
            }
            // A longer note that held a copy is no longer the note that was
            // skipped, so its record goes. What is left of it can still hold
            // another secret; the import has passed it, so it gets a record.
            left.extend(secrets_left(kept_text, skip.start, &removed, &relative));
            false
        });
        for skip in left {
            if !done
                .skipped
                .iter()
                .any(|s| s.source == skip.source && s.sha256 == skip.sha256)
            {
                done.skipped.push(skip);
            }
        }

        // Before the file is replaced, its new progress and skips are saved
        // next to the old ones. If agent.json cannot be saved once the file
        // was replaced, the import takes the ones the file matches, instead
        // of importing the whole file again.
        if moved {
            let mut staged = checkpoint.clone();
            let next = &done.imports[&relative];
            if let Some(progress) = staged.imports.get_mut(&relative) {
                progress.pending = Some(Pending {
                    bytes: next.bytes,
                    sha256: next.sha256.clone(),
                    skipped: done
                        .skipped
                        .iter()
                        .filter(|skip| skip.source == relative)
                        .cloned()
                        .collect(),
                });
            }
            at_step(Step::SavePending)
                .and_then(|()| staged.write(&state))
                .map_err(|e| not_removed(&e))?;
        }
        // When the file is not replaced after all, agent.json goes back to
        // what it was. If that fails, the old progress still matches the file.
        let undo = || {
            if moved {
                let _ = checkpoint.write(&state);
            }
        };
        // Another program can have written the file since it was read, and
        // replacing it would drop that write. A write in the moment after
        // this read is not caught.
        at_step(Step::Reread).map_err(|e| not_removed(&e))?;
        if read_old(&path).ok().flatten().as_ref() != Some(&bytes) {
            undo();
            return Err(SkippedNoteError::Changed);
        }
        let replaced = atomic_write(&path, &kept, AtomicWritePolicy::NoFollow)
            .map_err(|e| match e {
                PlatformError::ReparsePointRejected { .. } => SkippedNoteError::NotRegularFile,
                e => not_removed(&e),
            })
            .and_then(|()| at_step(Step::Replaced).map_err(|e| not_removed(&e)));
        // Writing can fail after the file was replaced, while syncing its
        // directory. Then the note is gone, and the record must follow.
        if let Err(error) = replaced {
            if read_old(&path).ok().flatten().as_ref() != Some(&kept) {
                undo();
                return Err(error);
            }
            // Unless syncing the directory works when tried once more, the
            // rename may not last a crash, so the file can hold either the
            // old bytes or the new ones. agent.json keeps the place in both,
            // as saved before, and the import takes the one it holds.
            if moved && sync_old_directory(&path).is_err() {
                return Ok(SkippedNoteRemoval::Removed);
            }
        }
        at_step(Step::SaveFinal)
            .and_then(|()| done.write(&state))
            .map_err(|e| SkippedNoteError::NotSaved(e.to_string()))?;
        Ok(SkippedNoteRemoval::Removed)
    }

    /// For a project's old notes file, `projects/<id>/memory.md`, the
    /// project's id and the working directory its `project.json` last saw,
    /// if that can be read.
    pub(crate) fn notes_project(&self, source: &Path) -> Option<(String, Option<PathBuf>)> {
        let relative = self.checkpoint_key(source)?;
        let ["projects", id, "memory.md"] = relative.split('/').collect::<Vec<_>>()[..] else {
            return None;
        };
        let dir = self.root.join("projects").join(id);
        Some((id.to_owned(), last_seen_cwd(&dir)))
    }

    /// The checkpoint key of an old notes file under the memory root, with
    /// '/' between components.
    fn checkpoint_key(&self, source: &Path) -> Option<String> {
        let parts = source
            .strip_prefix(&self.root)
            .ok()?
            .iter()
            .map(|part| part.to_str())
            .collect::<Option<Vec<_>>>()?;
        Some(parts.join("/"))
    }
    fn import_source(
        &self,
        lock: &ExclusiveFileLock,
        source: &Path,
        project_dir: Option<&Path>,
        checkpoint: &mut Checkpoint,
    ) -> io::Result<bool> {
        let mut file = match open_regular(source) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound && !source.is_symlink() => {
                return Ok(false);
            }
            Err(e) => return Err(e),
        };
        let project = project_dir.map(import_identity).transpose()?;
        // The source and root are constructed together. JSON paths always use '/',
        // including when the previous import was performed on Windows.
        let relative = self
            .checkpoint_key(source)
            .ok_or_else(|| io::Error::other("invalid utf-8"))?;
        let modified = DateTime::<Local>::from(file.metadata()?.modified()?).fixed_offset();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let covers = |imported: usize, sha256: &str| {
            bytes
                .get(..imported)
                .is_some_and(|prefix| sha256_hex(prefix) == sha256)
        };
        // A removal saved the progress and skips of the file it was about to
        // write. If it replaced the file but could not save agent.json after
        // it, they are the ones the file matches; otherwise they are dropped.
        let mut changed = false;
        if let Some(progress) = checkpoint.imports.get_mut(&relative)
            && let Some(pending) = progress.pending.take()
        {
            if !covers(progress.bytes, &progress.sha256) && covers(pending.bytes, &pending.sha256) {
                // The new place is kept only once the rename lasts a crash.
                if let Err(e) = sync_old_directory(source) {
                    progress.pending = Some(pending);
                    return Err(io::Error::other(NotSynced(e)));
                }
                progress.bytes = pending.bytes;
                progress.sha256 = pending.sha256;
                checkpoint.skipped.retain(|skip| skip.source != relative);
                checkpoint.skipped.extend(pending.skipped);
            }
            changed = true;
        }
        let previous = checkpoint.imports.get(&relative);
        let matched = previous.filter(|p| covers(p.bytes, &p.sha256));
        if matched.is_some_and(|p| p.bytes == bytes.len()) {
            return Ok(changed);
        }
        let start = matched.map_or(0, |p| p.bytes);
        let text = std::str::from_utf8(&bytes[start..]).map_err(io::Error::other)?;
        // Stage skips until the entire source succeeds, just like its byte checkpoint.
        let mut skipped = Vec::new();
        for item in legacy_items(text) {
            let text = item.text.as_str();
            if text.is_empty() {
                continue;
            }
            match self.remember_locked(lock, text, project.clone(), modified, false) {
                Ok(_) => {}
                Err(
                    error @ (MemoryError::Secret
                    | MemoryError::Description
                    | MemoryError::Body
                    | MemoryError::FileSize
                    | MemoryError::InvalidName),
                ) => skipped.push(SkippedItem {
                    source: relative.clone(),
                    sha256: sha256_hex(text.as_bytes()),
                    reason: error.to_string(),
                    start,
                }),
                Err(error) => return Err(io::Error::other(error)),
            }
        }
        if start == 0 {
            checkpoint.skipped.retain(|s| s.source != relative);
        }
        for skip in skipped {
            if !checkpoint
                .skipped
                .iter()
                .any(|s| s.source == relative && s.sha256 == skip.sha256)
            {
                checkpoint.skipped.push(skip);
            }
        }
        checkpoint.imports.insert(
            relative,
            Progress {
                bytes: bytes.len(),
                sha256: sha256_hex(&bytes),
                pending: None,
            },
        );
        Ok(true)
    }
}

fn needs_import(state: &Path, user: &Path, projects: &Path) -> bool {
    if !is_missing(state) || !is_missing(user) {
        return true;
    }
    let mut has_source = false;
    let errors = for_project_sources(projects, |source, _| {
        has_source = has_source || !is_missing(source);
    });
    has_source || !errors.is_empty()
}

fn is_missing(path: &Path) -> bool {
    // A dangling link or any error other than absence needs normal import handling.
    matches!(fs::symlink_metadata(path), Err(e) if e.kind() == io::ErrorKind::NotFound)
}

fn import_identity(dir: &Path) -> io::Result<String> {
    #[derive(Deserialize)]
    struct Metadata {
        project_identity: String,
    }
    let data = read_regular(&dir.join("project.json"))?;
    let meta: Metadata = serde_json::from_slice(&data)
        .map_err(|_| io::Error::other("invalid project memory metadata"))?;
    if meta.project_identity.trim().is_empty() {
        return Err(io::Error::other("invalid project memory metadata"));
    }
    Ok(meta.project_identity)
}
/// The working directory a project's `project.json` last saw.
fn last_seen_cwd(dir: &Path) -> Option<PathBuf> {
    #[derive(Deserialize)]
    struct Metadata {
        last_seen_cwd: String,
    }
    let data = read_regular(&dir.join("project.json")).ok()?;
    let meta: Metadata = serde_json::from_slice(&data).ok()?;
    (!meta.last_seen_cwd.trim().is_empty()).then(|| PathBuf::from(meta.last_seen_cwd))
}
fn for_project_sources(path: &Path, mut visit: impl FnMut(&Path, &Path)) -> Vec<ImportFailure> {
    let dirs = match fs::read_dir(path) {
        Ok(dirs) => dirs,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => return vec![failure(path, e)],
    };
    let mut errors = Vec::new();
    let mut projects = Vec::new();
    for entry in dirs {
        match entry.and_then(|e| Ok((e.file_type()?, e.path()))) {
            Ok((kind, dir)) if kind.is_dir() => projects.push(dir),
            Ok(_) => {}
            Err(e) => errors.push(failure(path, e)),
        }
    }
    projects.sort();
    for dir in projects {
        visit(&dir.join("memory.md"), &dir);
    }
    errors
}
fn failure(source: &Path, error: io::Error) -> ImportFailure {
    ImportFailure {
        source: source.into(),
        reason: error.to_string(),
        item: false,
        in_memory: false,
        removable: None,
    }
}

#[cfg(test)]
mod import_tests {
    use super::super::agent::{Author, DEFAULT_AGENT, Entry, Listed, MemoryCategory};
    use super::*;
    use std::io::Write;
    use std::time::{Duration, UNIX_EPOCH};
    use tempfile::tempdir;

    fn legacy(root: &Path, relative: &str, content: &str) -> PathBuf {
        let path = root.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, content).unwrap();
        path
    }
    fn note(store: &AgentMemory, text: &str) -> Entry {
        let name = format!("note-{}", &super::super::sha256_hex(text.as_bytes())[..8]);
        let Listed::Entry { entry, .. } = store.read(&name).unwrap() else {
            panic!("expected {name}")
        };
        entry
    }
    fn state(store: &AgentMemory) -> PathBuf {
        store.entries_dir().parent().unwrap().join("agent.json")
    }
    fn mtime(path: &Path) -> std::time::SystemTime {
        fs::metadata(path).unwrap().modified().unwrap()
    }

    #[test]
    fn import_legacy_without_sources_leaves_missing_root_absent() {
        let home = tempdir().unwrap();
        let root = home.path().join("memory");
        let store = AgentMemory::open(&root, DEFAULT_AGENT);

        assert!(store.import_legacy().is_empty());
        assert!(matches!(
            fs::symlink_metadata(&root),
            Err(error) if error.kind() == io::ErrorKind::NotFound
        ));
    }

    #[test]
    fn import_legacy_without_sources_leaves_empty_root_empty() {
        let root = tempdir().unwrap();
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);

        assert!(store.import_legacy().is_empty());
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }

    #[test]
    #[cfg(unix)]
    fn import_legacy_reports_dangling_links() {
        for relative in [
            "agents/default/agent.json",
            "user.md",
            "projects/one/memory.md",
        ] {
            let root = tempdir().unwrap();
            let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
            let path = root.path().join(relative);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::os::unix::fs::symlink(root.path().join("missing"), &path).unwrap();

            let failures = store.import_legacy();
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0].source, path);
            assert!(!failures[0].item);
        }
    }

    /// Makes a FIFO at `path`: opening it to read blocks until a writer comes.
    #[cfg(unix)]
    fn fifo(path: &Path) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let name = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    }

    /// Runs `work` on another thread and fails if it does not finish soon.
    fn in_time<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || sender.send(work()));
        receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("did not finish in time")
    }

    #[test]
    #[cfg(unix)]
    fn import_refuses_old_files_that_are_not_regular_without_blocking() {
        let root = tempdir().unwrap();
        let user = root.path().join("user.md");
        fifo(&user);
        legacy(
            root.path(),
            "projects/one/project.json",
            r#"{"project_identity":"one"}"#,
        );
        let one = root.path().join("projects/one/memory.md");
        fifo(&one);
        let two = legacy(root.path(), "projects/two/memory.md", "- second\n");
        fifo(&root.path().join("projects/two/project.json"));
        legacy(
            root.path(),
            "projects/three/project.json",
            r#"{"project_identity":"three"}"#,
        );
        legacy(root.path(), "projects/three/memory.md", "- third\n");

        let path = root.path().to_path_buf();
        let failures = in_time(move || AgentMemory::open(&path, DEFAULT_AGENT).import_legacy());
        let mut reasons: Vec<_> = failures
            .iter()
            .map(|f| (f.source.clone(), f.reason.as_str(), f.item))
            .collect();
        reasons.sort();
        assert_eq!(
            reasons,
            [
                (one.clone(), "not a regular file", false),
                (two.clone(), "not a regular file", false),
                (user.clone(), "not a regular file", false),
            ]
        );
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
        assert_eq!(note(&store, "third").project.as_deref(), Some("three"));

        // Removal runs the import first.
        let path = root.path().to_path_buf();
        let removal = in_time(move || {
            AgentMemory::open(&path, DEFAULT_AGENT).remove_skipped_note(&user, &"0".repeat(64))
        });
        assert!(matches!(
            removal,
            Err(SkippedNoteError::NotRemoved(reason))
                if reason == "the file could not be imported: not a regular file"
        ));
    }

    #[test]
    fn imports_items_projects_and_source_times_without_changing_legacy_files() {
        let root = tempdir().unwrap();
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
        let user = "before\nfirst\n- Alpha\nBeta\n- \n  \n- Last\n";
        let user_path = legacy(root.path(), "user.md", user);
        let when = UNIX_EPOCH + Duration::from_secs(1700000000);
        fs::File::options()
            .write(true)
            .open(&user_path)
            .unwrap()
            .set_modified(when)
            .unwrap();
        let mut sources = vec![(user_path, user.to_string())];
        for project in ["one", "two"] {
            let metadata = format!(r#"{{"project_identity":"git-root:{project}"}}"#);
            let content = format!("- Project {project}\n");
            for (file, text) in [("project.json", metadata), ("memory.md", content)] {
                sources.push((
                    legacy(root.path(), &format!("projects/{project}/{file}"), &text),
                    text,
                ));
            }
        }
        assert!(store.import_legacy().is_empty());
        assert_eq!(store.list().unwrap().len(), 5);
        for body in ["before\nfirst", "Alpha\nBeta", "Last"] {
            let e = note(&store, body);
            assert_eq!(e.body, body);
            assert_eq!(e.description, body.lines().next().unwrap());
            assert_eq!(e.author, Author::Person);
            assert_eq!(e.kind, MemoryCategory::User);
            assert_eq!(e.created, DateTime::<Local>::from(when).fixed_offset());
            assert_eq!(e.updated, e.created);
        }
        for p in ["one", "two"] {
            let e = note(&store, &format!("Project {p}"));
            assert_eq!(e.project, Some(format!("git-root:{p}")));
            assert_eq!(e.kind, MemoryCategory::Project);
        }
        for (path, original) in &sources {
            assert_eq!(fs::read(path).unwrap(), original.as_bytes());
        }
        let record: serde_json::Value =
            serde_json::from_slice(&fs::read(state(&store)).unwrap()).unwrap();
        assert_eq!(record["schema_version"], 1);
        assert_eq!(
            record["imports"]["user.md"],
            serde_json::json!({"bytes":user.len(),"sha256":super::super::sha256_hex(user.as_bytes())})
        );
        assert!(record["imports"].get("projects/one/memory.md").is_some());
        let checkpoint = state(&store);
        fs::File::options()
            .write(true)
            .open(&checkpoint)
            .unwrap()
            .set_modified(when)
            .unwrap();
        let entry = store
            .entries_dir()
            .join(format!("{}.md", note(&store, "Last").name));
        fs::File::options()
            .write(true)
            .open(&entry)
            .unwrap()
            .set_modified(when)
            .unwrap();
        let other = AgentMemory::open(root.path(), DEFAULT_AGENT);
        assert!(other.import_legacy().is_empty());
        assert_eq!(mtime(&checkpoint), when);
        assert_eq!(mtime(&entry), when);
        assert_eq!(other.list().unwrap().len(), 5);
        assert!(checkpoint.with_file_name(".lock").is_file());
    }

    #[test]
    fn imports_the_same_note_in_two_project_scopes() {
        let root = tempdir().unwrap();
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
        let mut projects = Vec::new();
        for name in ["one", "two"] {
            let project = format!("git-root:{name}");
            legacy(
                root.path(),
                &format!("projects/{name}/project.json"),
                &serde_json::json!({"project_identity": project}).to_string(),
            );
            legacy(
                root.path(),
                &format!("projects/{name}/memory.md"),
                "- Shared decision\n",
            );
            projects.push(project);
        }
        assert!(store.import_legacy().is_empty());
        assert_eq!(store.list().unwrap().len(), 2);
        for project in projects {
            let index = store.index(Some(&project)).unwrap().unwrap();
            assert_eq!(index.listed, 1);
            assert!(index.lines.contains("Shared decision"));
        }
    }
    #[test]
    fn append_imports_only_the_tail_and_changed_prefix_reimports_whole_file() {
        let root = tempdir().unwrap();
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
        let path = legacy(root.path(), "user.md", "- old\n- kept\n");
        assert!(store.import_legacy().is_empty());
        let old = note(&store, "old").name;
        store.delete(&old, None).unwrap();
        let other = AgentMemory::open(root.path(), DEFAULT_AGENT);
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"- appended\n")
            .unwrap();
        assert!(other.import_legacy().is_empty());
        assert!(other.read(&old).is_err());
        assert_eq!(note(&other, "appended").body, "appended");
        fs::write(&path, "- old\n- kept\n- rewritten at length\n").unwrap();
        assert!(store.import_legacy().is_empty());
        assert_eq!(store.list().unwrap().len(), 4);
        assert_eq!(note(&store, "old").name, old);
        fs::write(&path, "- tiny").unwrap();
        assert!(other.import_legacy().is_empty());
        assert_eq!(other.list().unwrap().len(), 5);
    }
    #[test]
    fn project_metadata_failures_are_local_and_retryable() {
        let root = tempdir().unwrap();
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
        legacy(root.path(), "user.md", "- general");
        let source = legacy(root.path(), "projects/one/memory.md", "- scoped");
        legacy(root.path(), "projects/empty/project.json", "{");
        for invalid in [None, Some("{"), Some("{}")] {
            if let Some(content) = invalid {
                legacy(root.path(), "projects/one/project.json", content);
            }
            let failures = store.import_legacy();
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0].source, source);
            assert!(!failures[0].reason.is_empty());
            assert!(!failures[0].item);
            assert_eq!(store.list().unwrap().len(), 1);
        }
        legacy(
            root.path(),
            "projects/one/project.json",
            r#"{"project_identity":"repo"}"#,
        );
        assert!(store.import_legacy().is_empty());
        assert_eq!(note(&store, "scoped").project.as_deref(), Some("repo"));
    }
    #[test]
    fn unreadable_or_unknown_checkpoint_stops_all_importing() {
        let root = tempdir().unwrap();
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
        legacy(root.path(), "user.md", "- untouched");
        for bad in ["{", r#"{"schema_version":2,"imports":{}}"#] {
            let p = legacy(root.path(), "agents/default/agent.json", bad);
            let failures = store.import_legacy();
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0].source, p);
            assert_eq!(failures[0].reason, "agent.json is not readable");
            assert!(!failures[0].item);
            assert_eq!(fs::read_to_string(p).unwrap(), bad);
            assert!(store.list().unwrap().is_empty());
        }
    }
    #[test]
    fn oversized_legacy_note_is_skipped_when_memory_is_full() {
        use super::super::agent::Remembered;

        let root = tempdir().unwrap();
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
        let existing = "Already in memory";
        store.remember(existing, None).unwrap();
        let now = DateTime::parse_from_rfc3339("2026-12-16T12:00:00+00:00").unwrap();
        for i in 1..200 {
            let name = format!("entry-{i}");
            let entry = Entry {
                name: name.clone(),
                description: "Existing entry".into(),
                kind: MemoryCategory::User,
                project: None,
                author: Author::Person,
                created: now,
                updated: now,
                body: "An existing note".into(),
            };
            let text = deepanvil_core::frontmatter::render(&entry, &entry.body).unwrap();
            fs::write(store.entries_dir().join(format!("{name}.md")), text).unwrap();
        }
        assert_eq!(store.entries().unwrap().count(), 200);
        assert!(matches!(
            store.remember(existing, None).unwrap(),
            Remembered::Already { .. }
        ));
        assert!(matches!(
            store.remember("A new note that fits", None),
            Err(MemoryError::Full)
        ));

        let body = "x".repeat(64 * 1024 - 1);
        let source = legacy(root.path(), "user.md", &format!("- {existing}\n- {body}\n"));
        for _ in 0..2 {
            let failures = store.import_legacy();
            let [skip] = failures.as_slice() else {
                panic!("expected an item skip: {failures:?}");
            };
            assert!(skip.item, "{skip:?}");
            assert_eq!(skip.source, source);
            assert_eq!(skip.reason, "too large for one entry (over 64 KiB)");
            assert_eq!(store.entries().unwrap().count(), 200);
        }
        let checkpoint = Checkpoint::read(&state(&store)).unwrap();
        assert!(checkpoint.imports.contains_key("user.md"));
        assert_eq!(checkpoint.skipped.len(), 1);
    }

    #[test]
    fn import_allows_a_body_over_four_kib_and_retries_a_partial_source() {
        let root = tempdir().unwrap();
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
        let long = "x".repeat(5000);
        let path = legacy(root.path(), "user.md", &format!("- {long}\n"));
        assert!(store.import_legacy().is_empty());
        let checkpoint = fs::read(state(&store)).unwrap();
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"- \xff\n")
            .unwrap();
        let failures = store.import_legacy();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].source, path);
        assert!(!failures[0].item);
        assert_eq!(fs::read(state(&store)).unwrap(), checkpoint);
        assert_eq!(note(&store, &long).body, long);
        fs::write(path, format!("- {long}\n- fixed\n")).unwrap();
        assert!(store.import_legacy().is_empty());
        assert_eq!(store.list().unwrap().len(), 2);
    }

    #[test]
    fn skipped_item_is_reported_across_reloads_and_whole_file_reimports() {
        let root = tempdir().unwrap();
        let store = AgentMemory::open(root.path(), DEFAULT_AGENT);
        let rejected = ["sk", "fixture"].join("-");
        let original = format!("- first\n-  {rejected}  \n- last\n");
        let source = legacy(root.path(), "user.md", &original);
        legacy(
            root.path(),
            "agents/default/agent.json",
            r#"{"schema_version":1,"imports":{}}"#,
        );

        let reason = "This looks like it contains a secret; memory does not keep secrets.";
        let check = |store: &AgentMemory, contents: &str| {
            let failures = store.import_legacy();
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0].source, source);
            assert_eq!(failures[0].reason, reason);
            assert!(failures[0].item);
            let checkpoint = fs::read(state(store)).unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&checkpoint).unwrap(),
                serde_json::json!({
                    "schema_version": 1,
                    "imports": {"user.md": {"bytes": contents.len(), "sha256": sha256_hex(contents.as_bytes())}},
                    "skipped": [{"source": "user.md", "sha256": sha256_hex(rejected.as_bytes()), "reason": reason}]
                })
            );
        };
        check(&store, &original);
        assert_eq!(store.list().unwrap().len(), 2);
        let mut files = vec![state(&store)];
        for text in ["first", "last"] {
            let entry = note(&store, text);
            assert_eq!(entry.body, text);
            files.push(store.entries_dir().join(format!("{}.md", entry.name)));
        }
        let when = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        for file in &files {
            fs::File::options()
                .write(true)
                .open(file)
                .unwrap()
                .set_modified(when)
                .unwrap();
        }
        let reopened = AgentMemory::open(root.path(), DEFAULT_AGENT);
        check(&reopened, &original);
        for file in files {
            assert_eq!(mtime(&file), when);
        }

        let edited = original.replace("first", "edited");
        fs::write(&source, &edited).unwrap();
