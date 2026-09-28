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
