use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use deepanvil_core::thread_title_search::ThreadTitleSearch;
use rusqlite::config::DbConfig;
use rusqlite::functions::FunctionFlags;
use rusqlite::{
    Connection, ErrorCode, OptionalExtension, Transaction, TransactionBehavior, params,
};

use super::local::{
    collect_session_files, is_regular_history_file, deepanvil_home, storage_identity_for_path,
    summarize_session_with_archive_flag,
};
use super::types::{SessionMeta, SessionSummary, StoredSessionHealth, StoredSessionHealthIssue};

pub(crate) const DATABASE_FILENAME: &str = "sessions-index.sqlite3";
const SCHEMA_VERSION: i64 = 6;
const RECENT_SEED_LIMIT: usize = 20;
const SUMMARY_REFRESH_LIMIT: usize = 8;
const INDEX_BUSY_TIMEOUT: Duration = Duration::from_secs(2);
const WAL_CHECKPOINT_BYTES: u64 = 1024 * 1024;

static BACKFILLS: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
static RECENT_TOUCHES: OnceLock<Mutex<HashMap<PathBuf, Instant>>> = OnceLock::new();

#[derive(Clone, Debug)]
pub struct SessionSummaryPage {
    pub sessions: Vec<SessionSummary>,
    pub next_offset: Option<usize>,
    pub backfill_complete: bool,
}

pub(crate) fn list_page(
    offset: usize,
    limit: usize,
    include_archived: bool,
    search_term: Option<&str>,
) -> io::Result<SessionSummaryPage> {
    let home = deepanvil_home();
    list_page_at(&home, offset, limit, include_archived, search_term)
}

pub(crate) fn list_page_with_parent_context(
    offset: usize,
    limit: usize,
    search_term: Option<&str>,
) -> io::Result<SessionSummaryPage> {
    let home = deepanvil_home();
    let mut page = list_page_filtered(
        &home,
        offset,
        limit,
        false,
        search_term.map(TitleFilter::Threads),
        None,
    )?;
    append_saved_children(&home, &mut page)?;
    if search_term.is_none() {
        return Ok(page);
    }
    let mut seen: HashSet<_> = page
        .sessions
        .iter()
        .map(|session| session.session_id.clone())
        .collect();
    let parents: Vec<_> = page
        .sessions
        .iter()
        .filter(|session| session.is_child_thread())
        .filter_map(|session| session.parent_id.clone())
        .collect();
    for parent in parents {
        if seen.insert(parent.clone())
            && let Ok(Some(path)) = find_path(&parent, false)
            && is_regular_history_file(&path)
            && let Ok(summary) = summarize_session_with_archive_flag(&path, false)
            && summary.session_id == parent
        {
            page.sessions.push(summary);
        }
    }
    Ok(page)
}

/// Include a conversation's saved agents even when their titles miss the
/// query or their index rows fall outside the requested page.
fn append_saved_children(home: &Path, page: &mut SessionSummaryPage) -> io::Result<()> {
    let parent_ids: HashSet<_> = page
        .sessions
        .iter()
        .map(|session| session.session_id.as_str())
        .collect();
    if parent_ids.is_empty() {
        return Ok(());
    }
    let ids = serde_json::to_string(&parent_ids).map_err(io::Error::other)?;
    let connection = open_index(home)?;
    let mut statement = connection
        .prepare(
            "SELECT path, summary_json FROM sessions
         WHERE archived = 0 AND CASE WHEN json_valid(summary_json) THEN
           json_extract(summary_json, '$.parent_id') IN (SELECT value FROM json_each(?1))
           AND json_extract(summary_json, '$.forked') = 0
         END
         ORDER BY updated_at_ms DESC, created_at_ms DESC, session_id DESC",
        )
        .map_err(io::Error::other)?;
    let rows = statement
        .query_map([ids], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(io::Error::other)?;
    let present: HashSet<_> = page
        .sessions
        .iter()
        .map(|session| session.path.as_path())
        .collect();
    let mut children = Vec::new();
    for row in rows {
        let (path, summary) = row.map_err(io::Error::other)?;
        let path = PathBuf::from(path);
        if !present.contains(path.as_path())
            && is_regular_history_file(&path)
            && let Ok(mut summary) = serde_json::from_str::<SessionSummary>(&summary)
        {
            summary.path = path;
            summary.archived = false;
            children.push(summary);
        }
    }
    page.sessions.extend(children);
    Ok(())
}

/// Like [`list_page`] without archived sessions or a title search, counting
/// only sessions whose working directory is exactly `cwd`.
pub(crate) fn list_page_in_cwd(
    offset: usize,
    limit: usize,
    cwd: &str,
) -> io::Result<SessionSummaryPage> {
    let home = deepanvil_home();
    list_page_filtered(&home, offset, limit, false, None, Some(cwd))
}

fn list_page_at(
    home: &Path,
    offset: usize,
    limit: usize,
    include_archived: bool,
    search_term: Option<&str>,
) -> io::Result<SessionSummaryPage> {
    list_page_filtered(
        home,
        offset,
        limit,
        include_archived,
        search_term.map(TitleFilter::Sessions),
        None,
    )
}

enum TitleFilter<'a> {
    Sessions(&'a str),
    Threads(&'a str),
}

fn list_page_filtered(
    home: &Path,
    offset: usize,
    limit: usize,
    include_archived: bool,
    title_filter: Option<TitleFilter<'_>>,
    cwd: Option<&str>,
) -> io::Result<SessionSummaryPage> {
    list_page_filtered_with(
        home,
        offset,
        limit,
        include_archived,
        title_filter,
        cwd,
        #[cfg(test)]
        || Ok(()),
    )
}

fn list_page_filtered_with(
    home: &Path,
    offset: usize,
    limit: usize,
    include_archived: bool,
    title_filter: Option<TitleFilter<'_>>,
    cwd: Option<&str>,
    #[cfg(test)] after_backfill_flag: impl FnOnce() -> io::Result<()>,
) -> io::Result<SessionSummaryPage> {
    let connection = open_index(home)?;
    let seed_pending = seed_recent_if_empty(&connection, home, include_archived)?;
    let (mut refreshed, refresh_pending) =
        refresh_cached_summaries(&connection, home, include_archived)?;
    // The worker commits its rows and completion flag in the same transaction.
    // Read the flag first so an earlier view of the rows can never be reported
    // as complete if that transaction commits during the page read.
    let backfill_complete = !seed_pending && !refresh_pending && backfill_complete(&connection)?;
    #[cfg(test)]
    after_backfill_flag()?;
    spawn_backfill_if_needed(home.to_path_buf());

    let page_size = limit.max(1);
    let wanted = page_size.saturating_add(1);
    let (search_term, title_predicate) = match title_filter {
        Some(TitleFilter::Threads(query)) => {
            let search = ThreadTitleSearch::new(query);
            connection
                .create_scalar_function(
                    "threads_title_matches",
                    1,
                    FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
                    move |context| Ok(search.matches(context.get_raw(0).as_str()?)),
                )
                .map_err(io::Error::other)?;
            (query, "threads_title_matches(title)")
        }
        Some(TitleFilter::Sessions(query)) => (query, "instr(lower(title), lower(?2)) > 0"),
        None => ("", "instr(lower(title), lower(?2)) > 0"),
    };
    // A cached summary that is not JSON matches no cwd rather than failing
    // the page.
    let sql = format!(
        "SELECT summary_json, path, archived, updated_at_ms
         FROM sessions
         WHERE (?1 = 1 OR archived = 0)
           AND (?2 = '' OR {title_predicate})
           AND (?5 IS NULL OR CASE WHEN json_valid(summary_json)
                THEN json_extract(summary_json, '$.cwd') END = ?5)
         ORDER BY updated_at_ms DESC, created_at_ms DESC, session_id DESC
         LIMIT ?3 OFFSET ?4"
    );

    let mut sessions = Vec::with_capacity(wanted.min(1024));
    let mut repaired_summaries = Vec::new();
    // The rows a page reads start here. A row whose file is gone is dropped
    // from the index once read, and the page reads on past it, so that the
    // rows of files deleted outside DeepAnvil neither cut it short nor end the
    // list.
    let mut window = offset;
    loop {
        let need = wanted - sessions.len();
        let mut read = 0;
        let mut stale_paths = Vec::new();
        let mut statement = connection.prepare(&sql).map_err(io::Error::other)?;
        let rows = statement
            .query_map(
                params![
                    include_archived,
                    search_term,
                    i64::try_from(need).unwrap_or(i64::MAX),
                    i64::try_from(window).unwrap_or(i64::MAX),
                    cwd
                ],
                |row| {
                    let summary_json: String = row.get(0)?;
                    let path: String = row.get(1)?;
                    let archived: bool = row.get(2)?;
                    let updated_at_ms: i64 = row.get(3)?;
                    Ok((summary_json, path, archived, updated_at_ms))
                },
            )
            .map_err(io::Error::other)?;
        for row in rows {
            read += 1;
            let (summary_json, path, archived, updated_at_ms) = row.map_err(io::Error::other)?;
            let path = PathBuf::from(path);
            if !is_regular_history_file(&path) {
                // A deleted, replaced, or unsafe entry is no longer a catalog
                // record. Parse failures are different: those remain visible.
                stale_paths.push(path);
                continue;
            }
            let cached_summary = serde_json::from_str::<SessionSummary>(&summary_json).ok();
            let scan = refreshed
                .remove(&path)
                .map_or_else(|| summarize_session_with_archive_flag(&path, archived), Ok);
            let mut summary = match scan {
                Ok(summary) => summary,
                Err(_error) => {
                    // Keep the old catalog row visible even if a transient read
                    // fails. The SQLite cache is rebuildable, so malformed cache
                    // JSON must not turn one row into a whole-page failure.
                    let mut cached = cached_summary
                        .clone()
                        .unwrap_or_else(|| unreadable_summary(&path, archived, updated_at_ms));
                    cached.health = StoredSessionHealth::Quarantined;
                    cached.health_issue = Some(StoredSessionHealthIssue {
                        code: "scan_failed".to_string(),
                        line: None,
                        offset: None,
                        record_type: None,
                    });
                    cached.path = path.clone();
                    cached.archived = archived;
                    cached
                }
            };
            // The source can change after index insertion. Re-scan before
            // returning the row and repair derived health in place.
            let needs_repair = cached_summary.as_ref().is_none_or(|cached| {
                cached.source_fingerprint != summary.source_fingerprint
                    || cached.health != summary.health
                    || cached.health_issue != summary.health_issue
                    || cached.storage_identity != summary.storage_identity
            });
            if needs_repair {
                repaired_summaries.push(summary.clone());
            }
            summary.path = path;
            summary.archived = archived;
            if let Some(updated_at) = DateTime::<Utc>::from_timestamp_millis(updated_at_ms) {
                summary.updated_at = updated_at;
            }
            sessions.push(summary);
        }
        drop(statement);

        let removed: usize = stale_paths
            .iter()
            .map(|path| remove_index_entry(&connection, home, path).unwrap_or(0))
            .sum();
        // Read on only when this window was full and had rows that are gone:
        // what is left of it now comes before the next window.
        if stale_paths.is_empty() || read < need {
            break;
        }
        window += read - removed;
    }
    for summary in repaired_summaries {
        let _ = write_index_summary(&connection, home, &summary);
    }

    let has_more = sessions.len() > page_size;
    sessions.truncate(page_size);
    let next_offset =
        (has_more || !backfill_complete).then(|| offset.saturating_add(sessions.len()));
    Ok(SessionSummaryPage {
        sessions,
        next_offset,
        backfill_complete,
    })
}

fn refresh_cached_summaries(
    connection: &Connection,
    home: &Path,
    include_archived: bool,
) -> io::Result<(HashMap<PathBuf, SessionSummary>, bool)> {
    let has_outdated_rows = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions
             WHERE summary_version < ?1 AND (?2 OR archived = 0))",
            params![SCHEMA_VERSION, include_archived],
            |row| row.get::<_, bool>(0),
        )
        .map_err(io::Error::other)?;
    if !has_outdated_rows {
        return Ok((HashMap::new(), false));
    }

    // Older summaries can lack a title or cwd the reader now understands.
    // Select and update a batch together so other pages pick up where it left off.
    let Some(transaction) = begin_index_refresh(connection, home)? else {
        return Ok((HashMap::new(), true));
    };
    let mut statement = transaction
        .prepare(
            "SELECT path, archived FROM sessions
             WHERE summary_version < ?1 AND (?2 OR archived = 0)
             ORDER BY summary_version, updated_at_ms, path
             LIMIT ?3",
        )
        .map_err(io::Error::other)?;
    let rows = statement
        .query_map(
            params![SCHEMA_VERSION, include_archived, SUMMARY_REFRESH_LIMIT + 1],
            |row| {
                Ok((
                    PathBuf::from(row.get::<_, String>(0)?),
                    row.get::<_, bool>(1)?,
                ))
            },
        )
        .map_err(io::Error::other)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(io::Error::other)?;
    drop(statement);

    let refresh_pending = rows.len() > SUMMARY_REFRESH_LIMIT;
    let mut refreshed = HashMap::new();
    for (path, archived) in rows.into_iter().take(SUMMARY_REFRESH_LIMIT) {
        if !is_regular_history_file(&path) {
            remove_path_with_connection(&transaction, &path)?;
            continue;
        }
        #[cfg(test)]
        tests::REFRESH_READS.with(|reads| reads.set(reads.get() + 1));
        match summarize_session_with_archive_flag(&path, archived) {
            Ok(summary) => {
                upsert_summary_with_connection(&transaction, &summary)?;
                refreshed.insert(path, summary);
            }
            Err(_) => {
                // The file stopped being a regular history file before the scan.
                remove_path_with_connection(&transaction, &path)?;
            }
        }
    }
    transaction.commit().map_err(io::Error::other)?;
    Ok((refreshed, refresh_pending))
}

pub(crate) fn upsert_meta(path: &Path, meta: &SessionMeta, archived: bool) -> io::Result<()> {
    let Some((home, inferred_archived)) = managed_home(path) else {
        return Ok(());
    };
    let archived = inferred_archived || archived;
    // This write-side fast path still scans the just-written bytes. Health is
    // derived cache data, never an assumption based solely on the metadata.
    let summary = summarize_session_with_archive_flag(path, archived)
        .or_else(|_| summary_from_meta(path, meta.clone(), archived))?;
    let connection = open_index(&home)?;
    write_index_summary(&connection, &home, &summary)
}

pub(crate) fn upsert_summary(summary: &SessionSummary) -> io::Result<()> {
    let Some((home, _)) = managed_home(&summary.path) else {
        return Ok(());
    };
    let connection = open_index(&home)?;
    write_index_summary(&connection, &home, summary)
}

pub(crate) fn touch_path(path: &Path) -> io::Result<()> {
    let now = Instant::now();
    let touches = RECENT_TOUCHES.get_or_init(|| Mutex::new(HashMap::new()));
    let mut recent = touches
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if recent
        .get(path)
        .is_some_and(|previous| now.duration_since(*previous) < Duration::from_secs(1))
    {
        return Ok(());
    }
    recent.insert(path.to_path_buf(), now);
    drop(recent);
    touch_path_force(path)
}

pub(crate) fn touch_path_force(path: &Path) -> io::Result<()> {
    let Some((home, _)) = managed_home(path) else {
        return Ok(());
    };
    let connection = open_index(&home)?;
    let updated_at_ms = modified_millis(path).unwrap_or_else(now_millis);
    let transaction = begin_index_write(&connection, &home)?;
    transaction
        .execute(
            "UPDATE sessions SET updated_at_ms = ?1 WHERE path = ?2",
            params![updated_at_ms, path.to_string_lossy()],
        )
        .map_err(io::Error::other)?;
    transaction.commit().map_err(io::Error::other)
}

pub(crate) fn move_path(old_path: &Path, new_path: &Path, archived: bool) -> io::Result<()> {
    clear_recent_touch(old_path);
    let Some((home, inferred_archived)) = managed_home(new_path) else {
        return Ok(());
    };
    let connection = open_index(&home)?;
    let transaction = begin_index_write(&connection, &home)?;
    transaction
        .execute(
            "UPDATE sessions
             SET path = ?1, archived = ?2, updated_at_ms = ?3
             WHERE path = ?4",
            params![
                new_path.to_string_lossy(),
                inferred_archived || archived,
                modified_millis(new_path).unwrap_or_else(now_millis),
                old_path.to_string_lossy()
            ],
        )
        .map_err(io::Error::other)?;
    transaction.commit().map_err(io::Error::other)
}

pub(crate) fn remove_path(path: &Path) -> io::Result<()> {
    clear_recent_touch(path);
    let Some((home, _)) = managed_home(path) else {
        return Ok(());
    };
    let connection = open_index(&home)?;
    remove_index_entry(&connection, &home, path).map(drop)
}

fn clear_recent_touch(path: &Path) {
    RECENT_TOUCHES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(path);
}

fn managed_home(path: &Path) -> Option<(PathBuf, bool)> {
    path.ancestors().find_map(|ancestor| {
        let name = ancestor.file_name()?.to_str()?;
        let archived = match name {
            "sessions" => false,
            "archive" => true,
            _ => return None,
        };
        Some((ancestor.parent()?.to_path_buf(), archived))
    })
}

pub(crate) fn find_path(session_id: &str, include_archived: bool) -> io::Result<Option<PathBuf>> {
    let home = deepanvil_home();
    let connection = open_index(&home)?;
    let path = connection
        .query_row(
            "SELECT path FROM sessions
             WHERE (session_id = ?1 OR storage_identity = ?1)
               AND (?2 = 1 OR archived = 0)
             ORDER BY updated_at_ms DESC, created_at_ms DESC, path DESC
             LIMIT 1",
            params![session_id, include_archived],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map(|path| path.map(PathBuf::from))
        .map_err(io::Error::other)?;
    let Some(path) = path else {
        return Ok(None);
    };
    if is_regular_history_file(&path) {
        return Ok(Some(path));
    }
    remove_index_entry(&connection, &home, &path)?;
    Ok(None)
}

pub(crate) fn ensure_backfill_complete() -> io::Result<()> {
    let home = deepanvil_home();
    ensure_backfill_complete_at(&home)
}

fn ensure_backfill_complete_at(home: &Path) -> io::Result<()> {
    loop {
        let connection = open_index(home)?;
        if backfill_complete(&connection)? {
            return Ok(());
        }
        drop(connection);

        let backfills = BACKFILLS.get_or_init(|| Mutex::new(HashSet::new()));
        let mut active = backfills
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if active.insert(home.to_path_buf()) {
            drop(active);
            // A pinned WAL can defer this attempt. Listing callers still read
            // cached rows, and the persisted completion flag remains pending.
            let result = backfill(home, true);
            backfills
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(home);
            return result;
        }
        drop(active);
        thread::sleep(Duration::from_millis(25));
    }
}

fn open_index(home: &Path) -> io::Result<Connection> {
    fs::create_dir_all(home)?;
    let path = home.join(DATABASE_FILENAME);
    match open_and_initialize(&path) {
        Ok(connection) => Ok(connection),
        Err(error) if is_corrupt_database(&error) => {
            let _ = fs::remove_file(&path);
            let _ = fs::remove_file(path.with_extension("sqlite3-wal"));
            let _ = fs::remove_file(path.with_extension("sqlite3-shm"));
            open_and_initialize(&path).map_err(io::Error::other)
        }
        Err(error) => Err(io::Error::other(error)),
    }
}

fn is_corrupt_database(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(inner, _)
            if matches!(
                inner.code,
                ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase
            )
    )
}

fn open_and_initialize(path: &Path) -> rusqlite::Result<Connection> {
    let connection = Connection::open(path)?;
    // The first short connection after the last close rebuilds the WAL index
    // with no backfilled frames. SQLite's default passive auto-checkpoint can
    // then copy the same pages on each commit without restarting the log.
    // Defer both kinds of checkpoint to the size check in begin_index_write.
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    connection.pragma_update(None, "wal_autocheckpoint", 0)?;
    initialize_index(connection)
}

fn begin_index_write<'a>(connection: &'a Connection, home: &Path) -> io::Result<Transaction<'a>> {
    let wal = home.join(DATABASE_FILENAME).with_extension("sqlite3-wal");
    loop {
        // Check with the writer lock held. The WAL is bounded by the threshold
        // plus the bytes added by one transaction, even with concurrent touches.
        // A bulk rebuild may add more frames than a touch.
        let transaction = Transaction::new_unchecked(connection, TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        match fs::metadata(&wal) {
            Ok(metadata) if metadata.len() < WAL_CHECKPOINT_BYTES => return Ok(transaction),
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(transaction),
            Err(error) => return Err(error),
        }
        // TRUNCATE needs its own writer lock. If a reader pins the WAL or another
        // writer is active, let a later cache update retry.
        transaction.rollback().map_err(io::Error::other)?;
        connection
            .busy_timeout(Duration::ZERO)
            .map_err(io::Error::other)?;
        let checkpoint = connection.query_row("PRAGMA main.wal_checkpoint(TRUNCATE)", [], |row| {
            row.get::<_, bool>(0)
        });
        connection
            .busy_timeout(INDEX_BUSY_TIMEOUT)
            .map_err(io::Error::other)?;
        let busy = checkpoint.map_err(io::Error::other)?;
        if busy {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "session index WAL checkpoint is busy",
            ));
        }
    }
}

// Catalog maintenance can wait for a pinned reader without failing a listing.
// Callers leave the seed, summary version or backfill flag pending for a retry.
fn begin_index_refresh<'a>(
    connection: &'a Connection,
    home: &Path,
) -> io::Result<Option<Transaction<'a>>> {
    match begin_index_write(connection, home) {
        Ok(transaction) => Ok(Some(transaction)),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn initialize_index(mut connection: Connection) -> rusqlite::Result<Connection> {
    connection.busy_timeout(INDEX_BUSY_TIMEOUT)?;
    connection.execute_batch(
        "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             CREATE TABLE IF NOT EXISTS index_meta (
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );",
    )?;
    let current = SCHEMA_VERSION.to_string();
    if read_schema_version(&connection)?.as_deref() != Some(current.as_str()) {
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        match read_schema_version(&transaction)?.as_deref() {
            Some(version) if version == current => {}
            Some("4") => {
                let has_sessions = transaction.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'sessions' AND type = 'table')",
                    [],
                    |row| row.get::<_, bool>(0),
                )?;
                if has_sessions {
                    transaction.execute_batch(
                        "ALTER TABLE sessions ADD COLUMN summary_version INTEGER NOT NULL DEFAULT 0;",
                    )?;
                }
            }
            Some("5") => {}
            Some(_) => transaction.execute_batch(
                "DROP TABLE IF EXISTS sessions;
                 DELETE FROM index_meta;",
            )?,
            None => {}
        }
        initialize_sessions_table(&transaction)?;
        transaction.execute(
            "INSERT OR REPLACE INTO index_meta(key, value) VALUES('schema_version', ?1)",
            [current],
        )?;
        transaction.commit()?;
    }
    Ok(connection)
}

#[cfg(test)]
pub(crate) fn open_and_initialize_for_test(path: &Path) -> rusqlite::Result<Connection> {
    open_and_initialize(path)
