//! File-backed memory for one agent. Readers use atomic entry snapshots and writers
//! compare and publish under the same agent-wide lock.

// The prompt, tools and memory page consume this crate-private API in phase two.
#![allow(dead_code)]

use std::cmp::Ordering;
use std::fmt;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, FixedOffset, Local, SecondsFormat};
use deepanvil_core::frontmatter;
use deepanvil_platform::PlatformError;
use deepanvil_platform::fs::{
    AtomicWritePolicy, ExclusiveFileLock, atomic_write, open_nofollow_nonblocking,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

pub(crate) use super::agent_import::SkippedNoteRemoval;
pub(crate) use super::auto::MemoryCategory;
pub(crate) const DEFAULT_AGENT: &str = "default";
pub(crate) const INDEX_MAX_BYTES: usize = 12 * 1024;
pub(crate) const READ_NAMES_MAX: usize = 10;
pub(crate) const SEARCH_RESULTS_MAX: usize = 20;
pub(crate) const READ_OUTPUT_MAX_BYTES: usize = 32 * 1024;
const FILE_LIMIT: usize = 64 * 1024;
const BODY_LIMIT: usize = 4 * 1024;
const NAME_LIMIT: usize = 64;
const DESCRIPTION_LIMIT: usize = 120;
const ENTRY_LIMIT: usize = 200;
pub(crate) type Digest = [u8; 32];

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Author {
    Agent,
    Person,
}
impl Author {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Person => "person",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub name: String,
    pub description: String,
    #[serde(rename = "type")]
    pub kind: MemoryCategory,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    pub author: Author,
    #[serde(serialize_with = "seconds")]
    pub created: DateTime<FixedOffset>,
    #[serde(serialize_with = "seconds")]
    pub updated: DateTime<FixedOffset>,
    #[serde(skip)]
    pub body: String,
}
impl Entry {
    /// The entry's line in the `<memory>` index.
    pub(crate) fn index_line(&self) -> String {
        let scope = if self.project.is_some() {
            ", this project"
        } else {
            ""
        };
        let author = if self.author == Author::Person {
            ", by person"
        } else {
            ""
        };
        format!(
            "- {} ({}{scope}{author}): {}",
            self.name,
            self.kind.as_str(),
            self.description
        )
    }
}
fn seconds<S: serde::Serializer>(
    time: &DateTime<FixedOffset>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&time.to_rfc3339_opts(SecondsFormat::Secs, false))
}

pub(crate) struct EntryDraft {
    pub description: String,
    pub kind: MemoryCategory,
    pub project: Option<String>,
    pub body: String,
}
#[derive(Debug)]
pub(crate) enum Listed {
    Entry {
        entry: Entry,
        digest: Digest,
    },
    Broken {
        name: String,
        reason: String,
        raw: String,
    },
}
impl Listed {
    fn name(&self) -> &str {
        match self {
            Self::Entry { entry, .. } => &entry.name,
            Self::Broken { name, .. } => name,
        }
    }
    fn order(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Entry { entry: a, .. }, Self::Entry { entry: b, .. }) => {
                b.updated.cmp(&a.updated).then_with(|| a.name.cmp(&b.name))
            }
            (Self::Entry { .. }, Self::Broken { .. }) => Ordering::Less,
            (Self::Broken { .. }, Self::Entry { .. }) => Ordering::Greater,
            (Self::Broken { name: a, .. }, Self::Broken { name: b, .. }) => a.cmp(b),
        }
    }
}
#[derive(Debug)]
pub(crate) enum Remembered {
    Saved { name: String, path: PathBuf },
    Already { name: String, path: PathBuf },
}

/// The memory page lists both kinds of import failure. Only file failures
/// (item is false) whose notes are not in agent memory keep the legacy source
/// in the prompt.
#[derive(Debug)]
pub(crate) struct ImportFailure {
    pub source: PathBuf,
    pub reason: String,
    pub item: bool,
    /// For a file failure, whether the file's notes are in agent memory all
    /// the same, as when only syncing its directory failed after a removal.
    /// The prompt then does not fall back to the file.
    pub in_memory: bool,
    /// For a note skipped as a secret, the id that removes it from its old
    /// file with `AgentMemory::remove_skipped_note`.
    pub removable: Option<String>,
}

pub(crate) struct MemoryIndex {
    pub lines: String,
    pub listed: usize,
    pub omitted: usize,
}
#[derive(Debug)]
pub(crate) enum MemoryError {
    InvalidName,
    Description,
    Body,
    FileSize,
    Secret,
    Full,
    Exists(String),
    Missing(String),
    Broken(String, String),
    Changed(String),
    NoHome,
    Io(io::Error),
}
impl fmt::Display for MemoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
        Self::InvalidName=>f.write_str("Memory names use lowercase letters, digits and hyphens, start with a letter or digit, and have at most 64 characters."),
        Self::Description=>f.write_str("The description must be one non-empty line of at most 120 characters."),
        Self::Body=>f.write_str("The body must be at most 4 KiB."),
        Self::FileSize=>f.write_str("too large for one entry (over 64 KiB)"),
        Self::Secret=>f.write_str("This looks like it contains a secret; memory does not keep secrets."),
        Self::Full=>f.write_str("Memory holds 200 entries already; merge or delete some first."),
        Self::Exists(name)=>write!(f,"{name} exists already; read it and update it instead."),
        Self::Missing(name)=>write!(f,"There is no memory named {name}."),
        Self::Broken(name,reason)=>write!(f,"{name} is malformed ({reason}); the person can fix or delete it in /memory."),
        Self::Changed(name)=>write!(f,"{name} changed since you last read it, or you have not read it; read it again before changing it."),
        Self::NoHome=>f.write_str("cannot determine DEEPANVIL_HOME (or DEEPANVIL_HOME) or home directory"),
        Self::Io(e)=>write!(f,"memory could not be saved: {e}"),
    }
    }
}
impl std::error::Error for MemoryError {}
impl From<io::Error> for MemoryError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
fn platform_io(e: PlatformError) -> io::Error {
    match e {
        PlatformError::Io { kind, .. } => io::Error::new(kind, e),
        _ => io::Error::other(e),
    }
}
fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= NAME_LIMIT
        && !name.starts_with('-')
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}
fn safe_stem(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && !name.contains(['/', '\\', '\0'])
        && Path::new(name).file_name().is_some_and(|n| n == name)
}
fn valid_description(description: &str) -> bool {
    !description.trim().is_empty()
        && !description.contains(['\r', '\n'])
        && description.chars().count() <= DESCRIPTION_LIMIT
}

/// The name and entry `remember` makes of a note's text.
fn note_draft(text: &str, project: Option<String>) -> (String, EntryDraft) {
    let body = text.trim().replace("\r\n", "\n");
    let base = format!("note-{}", &super::sha256_hex(body.as_bytes())[..8]);
    let draft = EntryDraft {
        description: body
            .lines()
            .next()
            .unwrap_or_default()
            .trim()
            .chars()
            .take(DESCRIPTION_LIMIT)
            .collect(),
        kind: if project.is_some() {
            MemoryCategory::Project
        } else {
            MemoryCategory::User
        },
        project,
        body,
    };
    (base, draft)
}

/// Whether the import would skip `text` as a secret, by the check it uses.
pub(super) fn refused_as_secret(text: &str) -> bool {
    let (base, draft) = note_draft(text, None);
    matches!(validate(&base, &draft, false), Err(MemoryError::Secret))
}

pub(super) fn validate(
    name: &str,
    draft: &EntryDraft,
    limit_body: bool,
) -> Result<(), MemoryError> {
    if !valid_name(name) {
        return Err(MemoryError::InvalidName);
    }
    if !valid_description(&draft.description) {
        return Err(MemoryError::Description);
    }
    if limit_body && draft.body.len() > BODY_LIMIT {
        return Err(MemoryError::Body);
    }
    if [name, &draft.description, &draft.body]
        .iter()
        .any(|s| crate::thread_store::redact_sensitive_text(s) != *s)
    {
        return Err(MemoryError::Secret);
    }
    Ok(())
}

pub(crate) struct AgentMemory {
    pub(super) root: PathBuf,
    agent: String,
    clock: Arc<dyn Fn() -> DateTime<FixedOffset> + Send + Sync>,
}
impl AgentMemory {
    pub(crate) fn open(memory_root: &Path, agent: &str) -> Self {
        Self {
            root: memory_root.into(),
            agent: agent.into(),
            clock: Arc::new(|| Local::now().fixed_offset()),
        }
    }
    pub(crate) fn open_default() -> Option<Self> {
        super::memory_root().map(|p| Self::open(&p, DEFAULT_AGENT))
    }
    pub(super) fn directory(&self) -> PathBuf {
        self.root.join("agents").join(&self.agent)
    }
    pub(crate) fn entries_dir(&self) -> PathBuf {
        self.directory().join("entries")
    }
    fn path(&self, name: &str) -> PathBuf {
        self.entries_dir().join(format!("{name}.md"))
    }
    pub(crate) fn set_clock(
        &mut self,
        clock: Arc<dyn Fn() -> DateTime<FixedOffset> + Send + Sync>,
    ) {
        self.clock = clock;
    }
    pub(super) fn lock(&self) -> io::Result<ExclusiveFileLock> {
        ExclusiveFileLock::acquire(&self.directory().join(".lock")).map_err(platform_io)
    }

    pub(crate) fn list(&self) -> io::Result<Vec<Listed>> {
        let files = match fs::read_dir(self.entries_dir()) {
            Ok(files) => files,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut items = Vec::new();
        for file in files {
            let file = file?;
            let filename = file.file_name();
            let Some(name) = filename.to_str().and_then(|s| s.strip_suffix(".md")) else {
                continue;
            };
            if name.is_empty() || name.starts_with('.') {
                continue;
            }
            let file_type = match file.file_type() {
                Ok(file_type) => file_type,
                Err(error) => {
                    items.push(Listed::Broken {
                        name: name.into(),
                        reason: format!("cannot be read: {}", error.kind()),
                        raw: String::new(),
                    });
                    continue;
                }
            };
            if file_type.is_dir() {
                continue;
            }
            match load(&file.path(), name, false) {
                Ok(item) => items.push(item),
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => items.push(Listed::Broken {
                    name: name.into(),
                    reason: format!("cannot be read: {}", e.kind()),
                    raw: String::new(),
                }),
            }
        }
        items.sort_by(Listed::order);
        Ok(items)
    }
    pub(crate) fn read(&self, name: &str) -> Result<Listed, MemoryError> {
        if !safe_stem(name) {
            return Err(MemoryError::InvalidName);
        }
        load(&self.path(name), name, true).map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound {
                if valid_name(name) {
                    MemoryError::Missing(name.into())
                } else {
                    MemoryError::InvalidName
                }
            } else {
                e.into()
            }
        })
    }
    fn checked(&self, name: &str, expected: Digest) -> Result<Entry, MemoryError> {
        match self.read(name)? {
            Listed::Broken { reason, .. } => Err(MemoryError::Broken(name.into(), reason)),
            Listed::Entry { digest, .. } if digest != expected => {
                Err(MemoryError::Changed(name.into()))
            }
            Listed::Entry { entry, .. } => Ok(entry),
        }
    }
    pub(crate) fn create(
        &self,
        name: &str,
        draft: EntryDraft,
        author: Author,
    ) -> Result<Digest, MemoryError> {
        validate(name, &draft, true)?;
        let _lock = self.lock()?;
        let entries = self.list()?;
        if entries.iter().any(|e| e.name().eq_ignore_ascii_case(name)) {
            return Err(MemoryError::Exists(name.into()));
        }
        check_capacity(&entries)?;
        let now = (self.clock)();
        let text = Self::render_entry(name, draft, author, now, now)?;
        self.save(name, &text)
    }
    pub(crate) fn update(
        &self,
        name: &str,
        draft: EntryDraft,
        expected: Digest,
    ) -> Result<Digest, MemoryError> {
        validate(name, &draft, true)?;
        let _lock = self.lock()?;
        let previous = self.checked(name, expected)?;
        let text = Self::render_entry(
            name,
            draft,
            previous.author,
            previous.created,
            (self.clock)(),
        )?;
        self.save(name, &text)
    }
    pub(crate) fn delete(&self, name: &str, expected: Option<Digest>) -> Result<(), MemoryError> {
        if !valid_name(name) && (expected.is_some() || !safe_stem(name)) {
            return Err(MemoryError::InvalidName);
        }
        let _lock = self.lock()?;
        if let Some(expected) = expected {
            self.checked(name, expected)?;
        }
        fs::remove_file(self.path(name)).map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound {
                if valid_name(name) {
                    MemoryError::Missing(name.into())
                } else {
                    MemoryError::InvalidName
                }
            } else {
                e.into()
            }
        })
    }
    fn render_entry(
        name: &str,
        draft: EntryDraft,
        author: Author,
        created: DateTime<FixedOffset>,
        updated: DateTime<FixedOffset>,
    ) -> Result<String, MemoryError> {
        let entry = Entry {
            name: name.into(),
            description: draft.description,
            kind: draft.kind,
            project: draft.project,
            author,
            created,
            updated,
            body: draft.body,
        };
        let text = frontmatter::render(&entry, &entry.body).map_err(io::Error::other)?;
        if text.len() > FILE_LIMIT {
            return Err(MemoryError::FileSize);
        }
        Ok(text)
    }
    fn save(&self, name: &str, text: &str) -> Result<Digest, MemoryError> {
        fs::create_dir_all(self.entries_dir())?;
        atomic_write(
            &self.path(name),
            text.as_bytes(),
            AtomicWritePolicy::NoFollow,
        )
        .map_err(platform_io)?;
        Ok(Sha256::digest(text.as_bytes()).into())
    }
    pub(super) fn entries(&self) -> io::Result<impl Iterator<Item = Entry>> {
        Ok(self.list()?.into_iter().filter_map(|item| match item {
            Listed::Entry { entry, .. } => Some(entry),
            Listed::Broken { .. } => None,
        }))
    }
    pub(crate) fn index(&self, project: Option<&str>) -> io::Result<Option<MemoryIndex>> {
        let mut lines = Vec::new();
        let mut bytes = 0;
        let mut total = 0;
        for entry in self
            .entries()?
            .filter(|e| e.project.is_none() || e.project.as_deref() == project)
        {
            total += 1;
            if total != lines.len() + 1 {
                continue;
            }
            let line = entry.index_line();
            if bytes + line.len() < INDEX_MAX_BYTES {
                bytes += line.len() + 1;
                lines.push(line);
            }
        }
        if lines.is_empty() {
            return Ok(None);
        }
        let mut omitted = total - lines.len();
        let listed = loop {
            if omitted == 0 {
                break lines.len();
            }
            let last =
                format!("{omitted} more entries are not listed; search them with memory_read.");
            if bytes + last.len() < INDEX_MAX_BYTES {
                let listed = lines.len();
                lines.push(last);
                break listed;
            }
            bytes -= lines
                .pop()
                .expect("the omission line fits on its own")
                .len()
                + 1;
            omitted += 1;
        };
        Ok(Some(MemoryIndex {
            lines: lines.join("\n"),
            listed,
            omitted,
        }))
    }
    pub(crate) fn remember(
        &self,
        text: &str,
        project: Option<String>,
    ) -> Result<Remembered, MemoryError> {
        let lock = self.lock()?;
        self.remember_locked(&lock, text, project, (self.clock)(), true)
    }
    pub(super) fn remember_locked(
        &self,
        _lock: &ExclusiveFileLock,
        text: &str,
        project: Option<String>,
        time: DateTime<FixedOffset>,
        limit_body: bool,
    ) -> Result<Remembered, MemoryError> {
        let (base, draft) = note_draft(text, project);
        validate(&base, &draft, limit_body)?;
        let entries = self.list()?;
        let mut first_free = None;
        for suffix in 1..=99 {
            let name = if suffix == 1 {
                base.clone()
            } else {
                format!("{base}-{suffix}")
            };
            match entries
                .iter()
                .find(|e| e.name().eq_ignore_ascii_case(&name))
            {
                Some(Listed::Entry { entry, .. })
                    if entry.body == draft.body && entry.project == draft.project =>
                {
                    return Ok(Remembered::Already {
                        path: self.path(&name),
                        name,
                    });
                }
                None => {
                    first_free.get_or_insert(name);
                }
                _ => {}
            }
        }
        let name = first_free.ok_or_else(|| io::Error::other("too many notes share a name"))?;
        let text = Self::render_entry(&name, draft, Author::Person, time, time)?;
        check_capacity(&entries)?;
        self.save(&name, &text)?;
        Ok(Remembered::Saved {
            path: self.path(&name),
            name,
        })
    }
    /// Entries holding any word of the query, those holding more of them first;
    /// ties keep the most recently updated first.
    pub(crate) fn search(&self, query: &str) -> io::Result<Vec<Entry>> {
        let mut words = Vec::new();
        for word in query.split_whitespace().map(str::to_lowercase) {
            if !words.contains(&word) {
                words.push(word);
            }
        }
        let mut found = Vec::new();
        for entry in self.entries()? {
            let fields = [&entry.name, &entry.description, &entry.body].map(|s| s.to_lowercase());
            let count = words
                .iter()
                .filter(|word| fields.iter().any(|field| field.contains(word.as_str())))
                .count();
            if count > 0 {
                found.push((count, entry));
            }
        }
        found.sort_by_key(|(count, _)| std::cmp::Reverse(*count));
        Ok(found
            .into_iter()
            .take(SEARCH_RESULTS_MAX)
            .map(|(_, entry)| entry)
            .collect())
    }
}
fn check_capacity(entries: &[Listed]) -> Result<(), MemoryError> {
    if entries
        .iter()
        .filter(|e| matches!(e, Listed::Entry { .. }))
        .count()
        >= ENTRY_LIMIT
    {
        Err(MemoryError::Full)
    } else {
        Ok(())
    }
}

fn load(path: &Path, name: &str, include_raw: bool) -> io::Result<Listed> {
    let broken = |reason: &str, raw: String| Listed::Broken {
        name: name.into(),
        reason: reason.into(),
        raw,
    };
    let file = match open_nofollow_nonblocking(path) {
        Ok(file) => file,
        Err(PlatformError::ReparsePointRejected { .. }) => {
            return Ok(broken("not a regular file", String::new()));
        }
        Err(e) => return Err(platform_io(e)),
    };
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Ok(broken("not a regular file", String::new()));
    }
    let oversize = meta.len() > FILE_LIMIT as u64;
    let known_reason = if !valid_name(name) {
        Some("the file name is not a valid memory name")
    } else if oversize {
        Some("larger than 64 KiB")
    } else {
        None
    };
    if !include_raw && let Some(reason) = known_reason {
        return Ok(broken(reason, String::new()));
    }
    let mut bytes = Vec::new();
    file.take((FILE_LIMIT + 1) as u64).read_to_end(&mut bytes)?;
    if let Some(reason) =
        known_reason.or_else(|| (bytes.len() > FILE_LIMIT).then_some("larger than 64 KiB"))
    {
        bytes.truncate(FILE_LIMIT);
        return Ok(broken(reason, bounded_text(&bytes)));
    }
    let Ok(raw) = std::str::from_utf8(&bytes) else {
        return Ok(broken("invalid utf-8", bounded_text(&bytes)));
    };
    match parse(name, raw) {
        Ok(entry) => Ok(Listed::Entry {
            entry,
            digest: Sha256::digest(&bytes).into(),
        }),
        Err(reason) => Ok(broken(reason, raw.into())),
    }
}
fn bounded_text(bytes: &[u8]) -> String {
    let mut text = String::from_utf8_lossy(bytes).into_owned();
    text.truncate(text.floor_char_boundary(FILE_LIMIT));
    text
}
fn parse(name: &str, raw: &str) -> Result<Entry, &'static str> {
    let (yaml, body) = frontmatter::split(raw).map_err(|_| "missing front matter")?;
    // Decode into the typed entry. The YAML parser's diagnostics identify missing
    // fields, enum values and timestamp errors without exposing file contents.
    let mut entry: Entry = frontmatter::parse(yaml).map_err(|e| {
        if e.starts_with("missing field") {
            "missing field"
        } else if e.starts_with("type: unknown variant") {
            "unknown type"
        } else if e.starts_with("author: unknown variant") {
            "unknown author"
        } else if e.starts_with("created:") || e.starts_with("updated:") {
            "invalid timestamp"
        } else {
            "invalid front matter"
        }
    })?;
    if entry.name != name {
        return Err("name does not match the file name");
    }
    if !valid_description(&entry.description) {
        return Err("invalid description");
    }
    entry.body = body
        .strip_suffix("\r\n")
        .or_else(|| body.strip_suffix('\n'))
        .unwrap_or(body)
        .replace("\r\n", "\n");
