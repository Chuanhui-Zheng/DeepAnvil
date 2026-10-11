use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use deepanvil_platform::fs::{ExclusiveFileLock, open_nofollow_nonblocking};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};

use super::{TaskOutputBuffer, TaskOutputChunk, TaskOutputRead, TaskOutputStream};

pub(super) const MAX_PAGE_BYTES: usize = 256 * 1024;
const CHUNK_BYTES: usize = 8192;
const DATABASE: &str = "archive.sqlite3";

#[derive(Clone, Copy, Debug)]
pub(super) struct ArchiveLimits {
    pub task_bytes: usize,
    pub session_bytes: usize,
    pub tasks: usize,
    pub chunks: usize,
}

impl Default for ArchiveLimits {
    fn default() -> Self {
        Self {
            task_bytes: 32 * 1024 * 1024,
            session_bytes: 128 * 1024 * 1024,
            tasks: 256,
            chunks: 32 * 1024,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ArchivedShell {
    pub task_id: String,
    pub state: String,
    pub exit_code: Option<i32>,
    pub requested_pty: bool,
    pub effective_pty: bool,
    pub cursor: usize,
}

pub(crate) struct OutputArchive {
    connection: Connection,
    root: PathBuf,
    #[cfg(unix)]
    directory: File,
    #[cfg(unix)]
    database: File,
    #[cfg(windows)]
    _database: File,
    owner: Option<ExclusiveFileLock>,
    limits: ArchiveLimits,
    write_failure: Option<String>,
}

pub(crate) type SharedArchive = Arc<Mutex<OutputArchive>>;
type ArchiveCache = Mutex<HashMap<PathBuf, Weak<Mutex<OutputArchive>>>>;
static OPEN_ARCHIVES: OnceLock<ArchiveCache> = OnceLock::new();

#[derive(Clone, Copy, PartialEq)]
enum OpenMode {
    Create,
    Recover,
    LegacyRead,
}

impl std::fmt::Debug for OutputArchive {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OutputArchive")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl OutputArchive {
    pub(super) fn open(root: &Path, session_id: &str) -> io::Result<SharedArchive> {
        // Same-process managers for bash and exec share the owner. A second host
        // cannot take over a live archive and mistake its processes for survivors.
        let mut cache = OPEN_ARCHIVES
            .get_or_init(Mutex::default)
            .lock()
            .map_err(poisoned)?;
        cache.retain(|_, archive| archive.strong_count() != 0);
        prepare_directory(root)
            .map_err(|error| io_context("prepare task output archive directory", error))?;
        let root = fs::canonicalize(root)
            .map_err(|error| io_context("canonicalize task output archive directory", error))?;
        if let Some(archive) = cache.get(&root).and_then(Weak::upgrade) {
            archive
                .lock()
                .map_err(poisoned)?
                .verify_session(session_id)
                .map_err(|error| io_context("verify cached task output archive", error))?;
            return Ok(archive);
        }
        let archive = Arc::new(Mutex::new(Self::open_exclusive(
            &root,
            session_id,
            ArchiveLimits::default(),
        )?));
        cache.insert(root, Arc::downgrade(&archive));
        Ok(archive)
    }

    fn open_exclusive(root: &Path, session_id: &str, limits: ArchiveLimits) -> io::Result<Self> {
        Self::open_mode(root, session_id, limits, OpenMode::Create)
    }

    pub(super) fn remove_empty_directory(root: &Path) -> io::Result<bool> {
        check_components(root)?;
        check_private(&fs::symlink_metadata(root)?, true)?;
        let mut entries = fs::read_dir(root)?;
        if let Some(entry) = entries.next().transpose()? {
            if entry.file_name() != "owner.lock" || entries.next().is_some() {
                return Ok(false);
            }
            let path = entry.path();
            let lock = ExclusiveFileLock::try_acquire_file(&path, existing_private_file(&path)?)
                .map_err(io::Error::other)?;
            drop(lock);
            fs::remove_file(path)?;
        }
        drop(entries);
        fs::remove_dir(root)?;
        Ok(true)
    }

    pub(super) fn cached(root: &Path) -> io::Result<Option<SharedArchive>> {
        check_components(root)?;
        let path = fs::canonicalize(root)?;
        Ok(OPEN_ARCHIVES
            .get_or_init(Mutex::default)
            .lock()
            .map_err(poisoned)?
            .get(&path)
            .and_then(Weak::upgrade))
    }

    pub(super) fn existing(root: &Path, session_id: &str, legacy: bool) -> io::Result<Self> {
        Self::open_mode(
            root,
            session_id,
            ArchiveLimits::default(),
            if legacy {
                OpenMode::LegacyRead
            } else {
                OpenMode::Recover
            },
        )
    }

    fn open_mode(
        root: &Path,
        session_id: &str,
        limits: ArchiveLimits,
        mode: OpenMode,
    ) -> io::Result<Self> {
        if limits.task_bytes == 0
            || limits.session_bytes == 0
            || limits.tasks == 0
            || limits.chunks == 0
        {
            return Err(invalid("archive limits must be positive"));
        }
        if mode == OpenMode::Create {
            prepare_directory(root)
                .map_err(|error| io_context("prepare task output archive directory", error))?;
        } else {
            check_components(root)?;
            check_private(&fs::symlink_metadata(root)?, true)?;
        }
        let root = fs::canonicalize(root)
            .map_err(|error| io_context("canonicalize task output archive directory", error))?;
        #[cfg(unix)]
        let directory = open_directory(&root)
            .map_err(|error| io_context("open task output archive directory", error))?;
        let lock_path = root.join("owner.lock");
        let file = if mode == OpenMode::Create {
            private_file
        } else {
            existing_private_file
        };
        let owner = if mode == OpenMode::LegacyRead {
            None
        } else {
            let owner_file = file(&lock_path)
                .map_err(|error| io_context("open task output archive owner file", error))?;
            Some(
                ExclusiveFileLock::try_acquire_file(&lock_path, owner_file).map_err(|error| {
                    io::Error::other(format!("task output archive owner: {error}"))
                })?,
            )
        };
        let path = root.join(DATABASE);
        let database =
            file(&path).map_err(|error| io_context("open task output archive database", error))?;
        check_sidecars(&root)
            .map_err(|error| io_context("verify task output archive sidecars", error))?;
        let flags = (if mode == OpenMode::LegacyRead {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        } else {
            OpenFlags::SQLITE_OPEN_READ_WRITE
        }) | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let connection = Connection::open_with_flags(&path, flags).map_err(sql_error)?;
        connection
            .busy_timeout(Duration::from_secs(2))
            .map_err(sql_error)?;
        // DELETE journaling bounds sidecars by the database size. FULL sync
        // commits each observed chunk before it can be evicted from RAM.
        if mode == OpenMode::Create {
            connection
                .execute_batch(
                    "PRAGMA journal_mode = DELETE;
             PRAGMA synchronous = FULL;
             PRAGMA auto_vacuum = FULL;
             PRAGMA cache_size = -2048;
             PRAGMA mmap_size = 0;
             PRAGMA temp_store = MEMORY;
             PRAGMA foreign_keys = ON;
             PRAGMA trusted_schema = OFF;",
                )
                .map_err(sql_error)?;
            let max_pages = (limits.session_bytes.saturating_mul(2)
                + limits.chunks.saturating_mul(512)
                + limits.tasks.saturating_mul(4096)
                + 1024 * 1024)
                / 4096;
            connection
                .pragma_update(None, "max_page_count", max_pages)
                .map_err(sql_error)?;
            connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS archive_meta (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                version INTEGER NOT NULL,
                session_id TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS shells (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                shell_id TEXT NOT NULL UNIQUE,
                task_id TEXT NOT NULL UNIQUE,
                state TEXT NOT NULL,
                exit_code INTEGER,
                requested_pty INTEGER NOT NULL,
                effective_pty INTEGER NOT NULL,
                cursor INTEGER NOT NULL DEFAULT 0,
                total INTEGER NOT NULL DEFAULT 0,
                stdout_total INTEGER NOT NULL DEFAULT 0,
                stderr_total INTEGER NOT NULL DEFAULT 0,
                retained_start INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE IF NOT EXISTS chunks (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL REFERENCES shells(task_id) ON DELETE CASCADE,
                start INTEGER NOT NULL,
                end INTEGER NOT NULL,
                stream INTEGER NOT NULL,
                stdout_before INTEGER NOT NULL,
                stderr_before INTEGER NOT NULL,
                content BLOB NOT NULL,
                UNIQUE(task_id, start)
             );
             CREATE TABLE IF NOT EXISTS usage (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                bytes INTEGER NOT NULL,
                chunks INTEGER NOT NULL
             );
             INSERT OR IGNORE INTO usage VALUES(1, 0, 0);
             CREATE TRIGGER IF NOT EXISTS chunk_insert AFTER INSERT ON chunks BEGIN
                UPDATE usage SET bytes = bytes + NEW.end - NEW.start, chunks = chunks + 1 WHERE id = 1;
             END;
             CREATE TRIGGER IF NOT EXISTS chunk_delete AFTER DELETE ON chunks BEGIN
                UPDATE usage SET bytes = bytes - OLD.end + OLD.start, chunks = chunks - 1 WHERE id = 1;
                UPDATE shells SET retained_start = MAX(retained_start, OLD.end) WHERE task_id = OLD.task_id;
             END;",
        ).map_err(sql_error)?;
            connection
                .execute(
                    "INSERT OR IGNORE INTO archive_meta VALUES(1, 1, ?1)",
                    [session_id],
                )
                .map_err(sql_error)?;
        } else {
            connection
                .execute_batch("PRAGMA trusted_schema = OFF; PRAGMA temp_store = MEMORY;")
                .map_err(sql_error)?;
        }
        let archive = Self {
            connection,
            root,
            #[cfg(unix)]
            directory,
            #[cfg(unix)]
            database,
            #[cfg(windows)]
            _database: database,
            owner,
            limits,
            write_failure: None,
        };
        archive
            .verify_session(session_id)
            .map_err(|error| io_context("initialize task output archive", error))?;
        if mode != OpenMode::LegacyRead {
            archive
            .connection
            .execute(
                "UPDATE shells SET state = 'interrupted', exit_code = NULL WHERE state = 'running'",
                [],
            )
            .map_err(sql_error)?;
        }
        Ok(archive)
    }

    pub(super) fn footprint(&self) -> io::Result<(Vec<String>, usize)> {
        self.check_files()?;
        let mut query = self
            .connection
            .prepare("SELECT task_id FROM shells")
            .map_err(sql_error)?;
        let ids = query
            .query_map([], |row| row.get(0))
            .map_err(sql_error)?
            .collect::<Result<_, _>>()
            .map_err(sql_error)?;
        let bytes = self
            .connection
            .query_row("SELECT bytes FROM usage WHERE id = 1", [], |row| row.get(0))
            .map_err(sql_error)?;
        Ok((ids, bytes))
    }

    fn verify_session(&self, session_id: &str) -> io::Result<()> {
        self.check_files()?;
        let (version, owner): (i64, String) = self
            .connection
            .query_row(
                "SELECT version, session_id FROM archive_meta WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(sql_error)?;
        if version != 1 || owner != session_id {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "task output archive scope/version mismatch",
            ));
        }
        Ok(())
    }

    fn check_files(&self) -> io::Result<()> {
        if let Some(error) = &self.write_failure {
            return Err(io::Error::other(format!(
                "task output archive unavailable after write failure: {error}"
            )));
        }
        check_components(&self.root)
            .map_err(|error| io_context("validate task output archive path", error))?;
        #[cfg(unix)]
        {
            verify_identity(&self.root, &self.directory, true)
                .map_err(|error| io_context("verify task output archive directory", error))?;
            verify_identity(&self.root.join(DATABASE), &self.database, false)
                .map_err(|error| io_context("verify task output archive database", error))?;
            if let Some(owner) = &self.owner {
                verify_identity(&self.root.join("owner.lock"), owner.file(), false)
                    .map_err(|error| io_context("verify task output archive owner file", error))?;
            }
        }
        #[cfg(windows)]
        {
            verify_named_path(&self.root.join(DATABASE), false)
                .map_err(|error| io_context("verify task output archive database", error))?;
            if self.owner.is_some() {
                verify_named_path(&self.root.join("owner.lock"), false)
                    .map_err(|error| io_context("verify task output archive owner file", error))?;
            }
        }
        check_sidecars(&self.root)
            .map_err(|error| io_context("verify task output archive sidecars", error))
    }

    pub(super) fn register(
        &mut self,
        shell_id: &str,
        task_id: &str,
        requested_pty: bool,
        effective_pty: bool,
    ) -> io::Result<()> {
        validate_id(shell_id)?;
        validate_id(task_id)?;
        self.check_files()?;
        let tx = self.connection.transaction().map_err(sql_error)?;
        let count: usize = tx
            .query_row("SELECT COUNT(*) FROM shells", [], |row| row.get(0))
            .map_err(sql_error)?;
        if count >= self.limits.tasks {
            let removed = tx
                .execute(
                    "DELETE FROM shells WHERE sequence = (
                    SELECT sequence FROM shells WHERE state != 'running' ORDER BY sequence LIMIT 1
                 )",
                    [],
                )
                .map_err(sql_error)?;
            if removed == 0 {
                return Err(io::Error::other(
                    "task output archive has too many active tasks",
                ));
            }
        }
        tx.execute(
            "INSERT INTO shells(shell_id, task_id, state, requested_pty, effective_pty)
             VALUES(?1, ?2, 'running', ?3, ?4)",
            params![shell_id, task_id, requested_pty, effective_pty],
        )
        .map_err(sql_error)?;
        tx.commit().map_err(sql_error)
    }

    pub(super) fn shell(&self, shell_id: &str) -> io::Result<ArchivedShell> {
        validate_id(shell_id)?;
        self.check_files()?;
        self.connection
            .query_row(
                "SELECT task_id, state, exit_code, requested_pty, effective_pty, cursor
             FROM shells WHERE shell_id = ?1",
                [shell_id],
                |row| {
                    Ok(ArchivedShell {
                        task_id: row.get(0)?,
                        state: row.get(1)?,
                        exit_code: row.get(2)?,
                        requested_pty: row.get(3)?,
                        effective_pty: row.get(4)?,
                        cursor: row.get(5)?,
                    })
                },
            )
            .optional()
            .map_err(sql_error)?
            .ok_or_else(missing)
    }

    pub(super) fn finished_shell_id(&self, task_id: &str) -> io::Result<String> {
        self.check_files()?;
        self.connection
            .query_row(
                "SELECT shell_id FROM shells WHERE task_id = ?1 AND state != 'running'",
                [task_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error)?
            .ok_or_else(missing)
    }

    pub(super) fn finish(
        &self,
        task_id: &str,
        state: &str,
        exit_code: Option<i32>,
    ) -> io::Result<()> {
        self.check_files()?;
        if !matches!(state, "exited" | "cancelled" | "timed_out" | "interrupted") {
            return Err(invalid("invalid task output terminal state"));
        }
        if self
            .connection
            .execute(
                "UPDATE shells SET state = ?2, exit_code = ?3 WHERE task_id = ?1",
                params![task_id, state, exit_code],
            )
            .map_err(sql_error)?
            != 1
        {
            return Err(missing());
        }
        Ok(())
    }

    pub(super) fn set_cursor(&self, shell_id: &str, cursor: usize) -> io::Result<()> {
        self.check_files()?;
        if self
            .connection
            .execute(
                "UPDATE shells SET cursor = ?2 WHERE shell_id = ?1 AND total >= ?2",
                params![shell_id, offset(cursor)?],
            )
            .map_err(sql_error)?
            != 1
        {
            return Err(invalid("invalid automatic output cursor"));
        }
        Ok(())
    }

    pub(super) fn append(
        &mut self,
        task_id: &str,
        stream: TaskOutputStream,
        content: &str,
    ) -> io::Result<()> {
        self.check_files()?;
        let limits = self.limits;
        let result = (|| {
            let tx = self.connection.transaction().map_err(sql_error)?;
            // Keep the persisted row bound stable while committing all chunks
            // observed in one reader batch atomically.
            let mut remaining = content;
            while !remaining.is_empty() {
                let end = super::utf8_ceil(remaining, CHUNK_BYTES.min(remaining.len()));
                Self::append_chunk(&tx, limits, task_id, stream, &remaining[..end])?;
                remaining = &remaining[end..];
            }
            tx.commit().map_err(sql_error)
        })();
        if let Err(error) = result {
            self.write_failure = Some(error.to_string());
            return Err(error);
        }
        Ok(())
    }

    fn append_chunk(
        tx: &Transaction<'_>,
        limits: ArchiveLimits,
        task_id: &str,
        stream: TaskOutputStream,
        content: &str,
    ) -> io::Result<()> {
        let (start, stdout, stderr): (i64, i64, i64) = tx.query_row(
            "SELECT total, stdout_total, stderr_total FROM shells WHERE task_id = ?1 AND state = 'running'",
            [task_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).map_err(sql_error)?;
        let end = start
            .checked_add(offset(content.len())?)
            .ok_or_else(|| invalid("output offset overflow"))?;
        let stream_id = if stream == TaskOutputStream::Stdout {
            0
        } else {
            1
        };
        tx.execute(
            "INSERT INTO chunks(task_id, start, end, stream, stdout_before, stderr_before, content)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                task_id,
                start,
                end,
                stream_id,
                stdout,
                stderr,
                content.as_bytes()
            ],
        )
        .map_err(sql_error)?;
        tx.execute(
            "UPDATE shells SET total = ?2, stdout_total = ?3, stderr_total = ?4 WHERE task_id = ?1",
            params![
                task_id,
                end,
                stdout
                    + if stream_id == 0 {
                        offset(content.len())?
                    } else {
                        0
                    },
                stderr
                    + if stream_id == 1 {
                        offset(content.len())?
                    } else {
                        0
                    }
            ],
        )
        .map_err(sql_error)?;
        let cutoff = end.saturating_sub(offset(limits.task_bytes.min(limits.session_bytes))?);
        tx.execute(
            "DELETE FROM chunks WHERE task_id = ?1 AND end <= ?2",
            params![task_id, cutoff],
        )
        .map_err(sql_error)?;
        let first: Option<(i64, i64, Vec<u8>)> = tx
            .query_row(
                "SELECT start, stream, content FROM chunks
             WHERE task_id = ?1 AND start < ?2 ORDER BY start LIMIT 1",
                params![task_id, cutoff],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error)?;
        if let Some((start, stream, bytes)) = first {
            let content = std::str::from_utf8(&bytes)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            let trim = super::utf8_ceil(content, (cutoff - start) as usize);
            if trim == bytes.len() {
                tx.execute(
                    "DELETE FROM chunks WHERE task_id = ?1 AND start = ?2",
                    params![task_id, start],
                )
                .map_err(sql_error)?;
            } else {
                tx.execute(
                    "UPDATE chunks SET start = start + ?3, content = ?4,
                     stdout_before = stdout_before + ?5, stderr_before = stderr_before + ?6
                     WHERE task_id = ?1 AND start = ?2",
                    params![
                        task_id,
                        start,
                        offset(trim)?,
                        &bytes[trim..],
                        if stream == 0 { offset(trim)? } else { 0 },
                        if stream == 1 { offset(trim)? } else { 0 }
                    ],
                )
                .map_err(sql_error)?;
                tx.execute(
                    "UPDATE usage SET bytes = bytes - ?1 WHERE id = 1",
                    [offset(trim)?],
                )
                .map_err(sql_error)?;
                tx.execute(
                    "UPDATE shells SET retained_start = ?2 WHERE task_id = ?1",
                    params![task_id, start + offset(trim)?],
                )
                .map_err(sql_error)?;
            }
        }
        loop {
            let (bytes, chunks): (usize, usize) = tx
                .query_row("SELECT bytes, chunks FROM usage WHERE id = 1", [], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .map_err(sql_error)?;
            if bytes <= limits.session_bytes && chunks <= limits.chunks {
                break;
            }
            let removed = tx
                .execute(
                    "DELETE FROM chunks WHERE sequence = (SELECT MIN(sequence) FROM chunks)",
                    [],
                )
                .map_err(sql_error)?;
            if removed == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid task output usage metadata",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn tail(&self, task_id: &str, max_bytes: usize) -> io::Result<TaskOutputRead> {
        let total = self.read(task_id, 0, 0)?.bytes_total;
        let from = total.saturating_sub(max_bytes.min(MAX_PAGE_BYTES));
        let page = self.read(task_id, from, max_bytes)?;
        let mut start = page.next_offset - page.combined.len();
        let chunk_start: Option<usize> = self.connection.query_row(
            "SELECT start FROM chunks WHERE task_id = ?1 AND start <= ?2 ORDER BY start DESC LIMIT 1",
            params![task_id, offset(from)?], |row| row.get(0),
        ).optional().map_err(sql_error)?;
        if chunk_start.is_some_and(|chunk_start| chunk_start < from)
            && page.combined.starts_with('\n')
        {
            start += 1;
        }
        let mut page = self.read(task_id, start, max_bytes)?;
        page.omitted_prefix_bytes = start;
        Ok(page)
    }

    pub(super) fn read(
        &self,
        task_id: &str,
        from: usize,
        max_bytes: usize,
    ) -> io::Result<TaskOutputRead> {
        self.check_files()?;
        let (total, retained, stdout_total, stderr_total): (usize, usize, usize, usize) =
            self.connection.query_row(
                "SELECT total, retained_start, stdout_total, stderr_total FROM shells WHERE task_id = ?1",
                [task_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            ).optional().map_err(sql_error)?.ok_or_else(missing)?;
        if retained > total || stdout_total.checked_add(stderr_total) != Some(total) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid task output byte totals",
            ));
        }
        if from > total {
            return Err(invalid("output_offset exceeds output_bytes_total"));
        }
        let start = from.max(retained);
        let end = start
            .saturating_add(max_bytes.min(MAX_PAGE_BYTES))
            .min(total);
        let first: Option<usize> = self.connection.query_row(
            "SELECT start FROM chunks WHERE task_id = ?1 AND start <= ?2 ORDER BY start DESC LIMIT 1",
            params![task_id, offset(start)?], |row| row.get(0),
        ).optional().map_err(sql_error)?;
        let mut buffer = TaskOutputBuffer {
            chunks: Vec::new(),
            bytes_total: total,
            trimmed_stdout_bytes: stdout_total,
            trimmed_stderr_bytes: stderr_total,
        };
        if start < total {
            let mut stmt = self.connection.prepare(
                "SELECT start, stream, substr(content, 1, 8196), stdout_before, stderr_before, length(content) FROM chunks
                 WHERE task_id = ?1 AND start >= ?2 AND start < ?3 ORDER BY start",
            ).map_err(sql_error)?;
            let mut rows = stmt
                .query(params![
                    task_id,
                    offset(first.unwrap_or(start))?,
                    offset(end.max(start + 1))?
                ])
                .map_err(sql_error)?;
            let mut expected = first.unwrap_or(start);
            while let Some(row) = rows.next().map_err(sql_error)? {
                let chunk_start: usize = row.get(0).map_err(sql_error)?;
                let stream: i64 = row.get(1).map_err(sql_error)?;
                let bytes: Vec<u8> = row.get(2).map_err(sql_error)?;
                let stored_len: usize = row.get(5).map_err(sql_error)?;
                if chunk_start != expected || bytes.is_empty() || stored_len > CHUNK_BYTES + 3 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "task output archive has invalid chunk bounds",
                    ));
                }
                if buffer.chunks.is_empty() {
                    buffer.trimmed_stdout_bytes = row.get(3).map_err(sql_error)?;
                    buffer.trimmed_stderr_bytes = row.get(4).map_err(sql_error)?;
                }
                let content = String::from_utf8(bytes)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                expected = chunk_start + content.len();
                buffer.chunks.push(TaskOutputChunk {
                    start: chunk_start,
                    content,
                    stream: match stream {
                        0 => TaskOutputStream::Stdout,
                        1 => TaskOutputStream::Stderr,
                        _ => {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "invalid output stream",
                            ));
                        }
                    },
                });
            }
            if expected < end || expected <= start {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "task output archive is missing chunks",
                ));
            }
        }
        Ok(buffer.read_range(start, end, start - from))
    }
}

fn offset(value: usize) -> io::Result<i64> {
    i64::try_from(value).map_err(|_| invalid("output offset is too large"))
}

fn validate_id(value: &str) -> io::Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(invalid("invalid shell/task id"));
    }
    Ok(())
}

pub(crate) fn prepare_directory(path: &Path) -> io::Result<()> {
    check_components(path)?;
    if !path.exists() {
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(path)?;
