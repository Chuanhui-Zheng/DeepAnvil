use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use chrono::{DateTime, Utc};
use deepanvil_core::approval_rules::PermissionRules;
use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::config::{ActivePermissionProfile, AdditionalWorkingDirectory};
use deepanvil_core::tool_types::truncate_output;

use super::LiveThread;
use super::assets::{self, HydrateImages};
use super::pagination::{page_thread_items, page_thread_turns, page_vec};
use super::projection::{
    conversation_records_to_thread_items, conversation_records_to_thread_turns,
    is_surface_coordinator_record, normalized_stored_messages, stored_message_to_thread_json,
};
use super::reader::{is_ignorable_search_line, iter_records};
use super::session_index::{self, SessionSummaryPage};
use super::types::{
    SessionMeta, SessionRecord, SessionSummary, SessionTranscript, SortDirection,
    StoredConversationRecord, StoredSessionHealth, StoredThreadItemPage, StoredThreadProjection,
    StoredThreadSearchDiagnostic, StoredThreadSearchHit, StoredThreadSearchPage,
    StoredThreadSummary, StoredThreadSummaryPage, StoredThreadTurnPage, ThreadListFilters,
    ThreadMetadataPatch, ThreadRelationFilter, ThreadSortKey, ThreadStore, TurnItemsView,
};
use super::writer::{
    acquire_file_lock, conversation_record_from_semantic_event, open_regular_history_file,
    read_history_lines, read_session_meta, read_transcript, read_transcript_until,
    rewrite_records_unlocked, scan_session, select_transcript_sibling, write_durable_record,
};

#[derive(Clone, Debug, Default)]
pub struct JsonlThreadStore;

pub type SessionStore = JsonlThreadStore;

impl JsonlThreadStore {
    pub(crate) fn append_surface_commit_prepared(
        &self,
        path: &Path,
        commit_id: String,
        event_count: u32,
        batch_digest: Vec<u8>,
        cursor_before: u64,
        cursor_after: u64,
        durable_revision: u64,
        batch: crate::runtime_surface::StoredSurfaceCommitBatchV1,
    ) -> io::Result<()> {
        write_durable_record(
            path,
            &SessionRecord::SurfaceCommitPrepared {
                commit_id,
                event_count,
                batch_digest,
                cursor_before,
                cursor_after,
                durable_revision,
                batch: Some(batch),
            },
        )
    }

    pub(crate) fn append_surface_commit_committed(
        &self,
        path: &Path,
        commit_id: String,
        event_count: u32,
        batch_digest: Vec<u8>,
        cursor_after: u64,
        durable_revision: u64,
    ) -> io::Result<()> {
        write_durable_record(
            path,
            &SessionRecord::SurfaceCommitCommitted {
                commit_id,
                event_count,
                batch_digest,
                cursor_after,
                durable_revision,
            },
        )
    }

    pub(crate) fn append_surface_owner_epoch(
        &self,
        path: &Path,
        owner_epoch: u64,
    ) -> io::Result<()> {
        write_durable_record(path, &SessionRecord::SurfaceOwnerEpoch { owner_epoch })
    }

    pub(crate) fn append_surface_finalize_intent(
        &self,
        path: &Path,
        finalize_intent_id: crate::runtime_surface::SurfaceFinalizeIntentId,
        expected_settlements: Vec<crate::runtime_surface::SurfaceSettlementId>,
    ) -> io::Result<()> {
        write_durable_record(
            path,
            &SessionRecord::SurfaceFinalizeIntent {
                finalize_intent_id,
                expected_settlements,
            },
        )
    }

    pub(crate) fn append_surface_settlement(
        &self,
        path: &Path,
        settlement_id: String,
        receipt_digest: Vec<u8>,
    ) -> io::Result<()> {
        write_durable_record(
            path,
            &SessionRecord::SurfaceSettlement {
                settlement_id,
                receipt_digest,
            },
        )
    }

    pub(crate) fn append_surface_shutdown_barrier(
        &self,
        path: &Path,
        barrier_id: String,
        plan_digest: Vec<u8>,
        record: crate::runtime_surface::StoredShutdownBarrierRecordV1,
    ) -> io::Result<()> {
        write_durable_record(
            path,
            &SessionRecord::SurfaceShutdownBarrier {
                barrier_id,
                plan_digest,
                record,
            },
        )
    }

    pub(crate) fn probe_surface_control_record(
        &self,
        path: &Path,
        requested_type: &str,
        requested_id: &str,
    ) -> io::Result<
        Option<(
            Vec<u8>,
            crate::runtime_surface::StoredShutdownBarrierRecordV1,
        )>,
    > {
        if !path.exists() {
            return Ok(None);
        }
        let mut found = None;
        for record in iter_records(path, HydrateImages::NotToolMessages)? {
            match record? {
                SessionRecord::SurfaceShutdownBarrier {
                    barrier_id,
                    plan_digest,
                    record,
                } if requested_type == "shutdown" && barrier_id == requested_id => {
                    found = Some((plan_digest, record));
                }
                _ => {}
            }
        }
        Ok(found)
    }

    pub(crate) fn probe_surface_finalize_intent(
        &self,
        path: &Path,
        requested_id: &crate::runtime_surface::SurfaceFinalizeIntentId,
    ) -> io::Result<Option<Vec<crate::runtime_surface::SurfaceSettlementId>>> {
        if !path.exists() {
            return Ok(None);
        }
        let mut found = None;
        for record in iter_records(path, HydrateImages::NotToolMessages)? {
            if let SessionRecord::SurfaceFinalizeIntent {
                finalize_intent_id,
                expected_settlements,
            } = record?
                && &finalize_intent_id == requested_id
            {
                found = Some(expected_settlements);
            }
        }
        Ok(found)
    }

    #[cfg(test)]
    pub(crate) fn load_surface_commit_batches(
        &self,
        path: &Path,
    ) -> io::Result<Vec<(bool, crate::runtime_surface::StoredSurfaceCommitBatchV1)>> {
        if !path.exists() {
            return Ok(Vec::new());
        }
        let mut batches = Vec::<(bool, crate::runtime_surface::StoredSurfaceCommitBatchV1)>::new();
        let mut batch_indices = HashMap::<String, usize>::new();
        for record in iter_records(path, HydrateImages::NotToolMessages)? {
            match record? {
                SessionRecord::SurfaceCommitPrepared {
                    commit_id,
                    batch: Some(batch),
                    ..
                } => {
                    if let Some(index) = batch_indices.get(&commit_id).copied() {
                        batches[index].1 = batch;
                    } else {
                        let index = batches.len();
                        batch_indices.insert(commit_id, index);
                        batches.push((false, batch));
                    }
                }
                SessionRecord::SurfaceCommitPrepared { batch: None, .. } => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "surface commit is missing its durable batch payload",
                    ));
                }
                SessionRecord::SurfaceCommitCommitted { commit_id, .. } => {
                    let Some(index) = batch_indices.get(&commit_id).copied() else {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "committed surface record has no prepared batch",
                        ));
                    };
                    batches[index].0 = true;
                }
                _ => {}
            }
        }
        Ok(batches)
    }

    pub fn list_sessions(&self, limit: usize) -> io::Result<Vec<SessionSummary>> {
        list_sessions(limit)
    }

    pub fn list_sessions_with_archived(
        &self,
        limit: usize,
        include_archived: bool,
    ) -> io::Result<Vec<SessionSummary>> {
        list_sessions_with_archived(limit, include_archived)
    }

    pub fn load_session(&self, selector: &str) -> io::Result<SessionTranscript> {
        load_session(selector)
    }

    pub fn load_session_until(
        &self,
        selector: &str,
        boundary_message_id: &str,
    ) -> io::Result<SessionTranscript> {
        load_session_until(selector, boundary_message_id)
    }

    pub fn search_sessions(
        &self,
        query: &str,
        include_archived: bool,
    ) -> io::Result<Vec<SearchHit>> {
        search_sessions(query, include_archived)
    }

    pub fn delete_session(&self, selector: &str) -> io::Result<PathBuf> {
        delete_session(selector)
    }

    pub fn archive_session(&self, selector: &str) -> io::Result<PathBuf> {
        archive_session(selector)
    }

    pub fn rename_session(&self, selector: &str, title: &str) -> io::Result<PathBuf> {
        rename_session(selector, title)
    }

    pub fn compress_session(&self, selector: &str) -> io::Result<PathBuf> {
        compress_session(selector)
    }

    /// Export portable JSONL with image bytes included. Raw transcript copies
    /// must instead travel with their sibling `.jsonl.assets` directory.
    pub fn export_session(&self, selector: &str, target: &Path) -> io::Result<()> {
        let path = resolve_session_path(selector, true)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "session not found"))?;
        if path == target {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "export target must differ from source",
            ));
        }
        let _lock = acquire_file_lock(&path)?;
        deepanvil_platform::fs::atomic_write_with(
            target,
            deepanvil_platform::fs::AtomicWritePolicy::NoFollow,
            |output| {
                for record in iter_records(&path, HydrateImages::All)?.require_metadata() {
                    let mut record = record?;
                    super::spill::omit_from_export(&mut record);
                    super::writer::write_record_line(&mut *output, &record)?;
                }
                Ok(())
            },
        )
        .map_err(io::Error::other)
    }
}

pub fn delete_session(selector: &str) -> io::Result<PathBuf> {
    let path = match resolve_session_path(selector, true)? {
        Some(path) => Some(path),
        None if !is_latest_selector(selector) => super::retention::find_pending_delete(selector)?,
        None => None,
    }
    .ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no saved session matches '{selector}'"),
        )
    })?;
    let _owner = super::retention::acquire_idle_owner(&path)?;
    let _lock = acquire_file_lock(&path)?;
    super::retention::finish_delete(&path)?;
    Ok(path)
}

pub fn archive_session(selector: &str) -> io::Result<PathBuf> {
    let path = if is_latest_selector(selector) {
        latest_session_path(false)?
    } else {
        find_session_path(selector, false)?
    }
    .ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no active session matches '{selector}'"),
        )
    })?;
    let relative = path.strip_prefix(sessions_dir()).unwrap_or(&path);
    move_saved_session(&path, archive_dir().join(relative), true)
}

pub(crate) fn unarchive_session(selector: &str) -> io::Result<PathBuf> {
    let archived = archive_dir();
    let mut candidates = Vec::new();
    collect_matching_paths(&archived, selector, &mut candidates)?;
    let path = candidates.into_iter().max().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no archived session matches '{selector}'"),
        )
    })?;
    let relative = path
        .strip_prefix(&archived)
        .expect("candidate was found in the archive");
    move_saved_session(&path, sessions_dir().join(relative), false)
}

fn move_saved_session(path: &Path, destination: PathBuf, archived: bool) -> io::Result<PathBuf> {
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent)?;
    }
    let _owner = super::retention::acquire_idle_owner(path)?;
    let _lock = acquire_file_lock(path)?;
    if fs::symlink_metadata(&destination).is_ok() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            if archived {
                "archive already exists"
            } else {
                "active session already exists"
            },
        ));
    }
    let asset_dir_existed = fs::symlink_metadata(assets::directory(&destination)).is_ok();
    let publish =
        assets::copy_directory(path, &destination).and_then(|()| fs::rename(path, &destination));
    if let Err(error) = publish {
        if !asset_dir_existed {
            assets::remove_directory(&destination).map_err(|cleanup| {
                io::Error::other(format!(
                    "session move failed: {error}; asset cleanup failed: {cleanup}"
                ))
            })?;
        }
        return Err(error);
    }
    assets::remove_directory(path)?;
    #[cfg(not(test))]
    let _ = session_index::move_path(path, &destination, archived);
    Ok(destination)
}

pub fn rename_session(selector: &str, title: &str) -> io::Result<PathBuf> {
    let path = resolve_session_path(selector, true)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no saved session matches '{selector}'"),
        )
    })?;
    let meta = read_session_meta(&path)?;
    JsonlThreadStore::new().update_thread_metadata(
        &meta.session_id,
        ThreadMetadataPatch {
            title: Some(title.to_string()),
            ..ThreadMetadataPatch::default()
        },
    )?;
    Ok(path)
}

pub fn compress_session(selector: &str) -> io::Result<PathBuf> {
    let path = resolve_session_path(selector, true)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no saved session matches '{selector}'"),
        )
    })?;
    if path.extension().and_then(|ext| ext.to_str()) == Some("zst") {
        return Ok(path);
    }
    let compressed_path = path.with_extension("jsonl.zst");
    let _owner = super::retention::acquire_idle_owner(&path)?;
    let _lock = acquire_file_lock(&path)?;
    let mut records = iter_records(&path, HydrateImages::All)?;
    for record in records.by_ref() {
        record?;
    }
    if records.health != StoredSessionHealth::Healthy {
        return Err(super::writer::session_health_error(
            &path,
            records.health,
            records.issue.as_ref(),
        ));
    }
    let result = (|| {
        let input = open_regular_history_file(&path)?;
        let output = File::create(&compressed_path)?;
        if let Err(error) = zstd::stream::copy_encode(input, output, 3) {
            let _ = fs::remove_file(&compressed_path);
            return Err(io::Error::other(error));
        }
        fs::remove_file(&path)?;
        #[cfg(not(test))]
        {
            let archived = compressed_path.starts_with(archive_dir());
            let _ = session_index::move_path(&path, &compressed_path, archived);
        }
        Ok(compressed_path)
    })();
    result
}

pub(crate) fn load_thread_records(
    thread_id: &str,
) -> io::Result<(SessionMeta, Vec<StoredConversationRecord>)> {
    let path = find_session_path(thread_id, true)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no saved session matches '{thread_id}'"),
        )
    })?;
    let records = iter_records(&path, HydrateImages::NotToolMessages)?;
    let mut meta = None;
    let mut conversation_records = Vec::new();
    for record in records {
        let record = record?;
        if is_surface_coordinator_record(&record) {
            continue;
        }
        match record {
            SessionRecord::Meta(record_meta) => meta = Some(record_meta),
            SessionRecord::Message {
                id,
                turn_id,
                message,
            } => conversation_records.push(StoredConversationRecord {
                item_id: id,
                turn_id,
                message,
                completed_model_items: None,
            }),
            SessionRecord::SemanticEvent { event } => {
                if let Some(record) = conversation_record_from_semantic_event(&event)? {
                    conversation_records.push(record);
                }
            }
            _ => {}
        }
    }
    let meta = meta.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("session '{thread_id}' is missing metadata"),
        )
    })?;
    Ok((meta, conversation_records))
}

pub fn list_sessions(limit: usize) -> io::Result<Vec<SessionSummary>> {
    list_sessions_with_archived(limit, false)
}

pub fn list_session_page(
    offset: usize,
    limit: usize,
    include_archived: bool,
    search_term: Option<&str>,
) -> io::Result<SessionSummaryPage> {
    session_index::list_page(offset, limit, include_archived, search_term)
}

/// A page of unarchived sessions whose working directory is exactly `cwd`.
pub fn list_session_page_in_cwd(
    offset: usize,
    limit: usize,
    cwd: &str,
) -> io::Result<SessionSummaryPage> {
    session_index::list_page_in_cwd(offset, limit, cwd)
}

pub fn list_sessions_with_archived(
    limit: usize,
    include_archived: bool,
) -> io::Result<Vec<SessionSummary>> {
    if limit == usize::MAX {
        session_index::ensure_backfill_complete()?;
    }
    Ok(list_session_page(0, limit, include_archived, None)?.sessions)
}

pub fn load_session(selector: &str) -> io::Result<SessionTranscript> {
    let path = if is_latest_selector(selector) {
        latest_session_path(false)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no saved sessions"))?
    } else {
        find_session_path(selector, true)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("no saved session matches '{selector}'"),
            )
        })?
    };

    // Resume callers also use this read for workspace and policy checks. Let
    // them see the complete source before the writer reconciles it under lock.
    let source = select_transcript_sibling(&path)?;
    read_transcript(source.as_deref().unwrap_or(&path))
}

pub(crate) fn load_session_preview(
    selector: &str,
    max_decoded_bytes: u64,
) -> io::Result<Option<SessionTranscript>> {
    let path = resolve_session_path(selector, true)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no saved session matches '{selector}'"),
        )
    })?;
    super::writer::read_transcript_preview(&path, max_decoded_bytes)
}

/// Like [`load_session`], but restores only the message log up to the
/// persisted conversation item id `boundary_message_id` (inclusive).
pub fn load_session_until(
    selector: &str,
    boundary_message_id: &str,
) -> io::Result<SessionTranscript> {
    let path = if is_latest_selector(selector) {
        latest_session_path(false)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no saved sessions"))?
    } else {
        find_session_path(selector, true)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("no saved session matches '{selector}'"),
            )
        })?
    };

    read_transcript_until(&path, boundary_message_id)
}

pub(crate) fn summarize_session_with_archive_flag(
    path: &Path,
    archived: bool,
) -> io::Result<SessionSummary> {
    let scan = scan_session(path)?;
    let updated_at = fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .map(DateTime::<Utc>::from)
        .unwrap_or_else(Utc::now);
    let meta = scan.records.iter().find_map(|record| match record {
        SessionRecord::Meta(meta) => Some(meta.clone()),
        _ => None,
    });
    // The catalog identity deliberately comes from storage rather than the
    // JSONL metadata. A damaged file may contain an absent, malformed, or
    // duplicated session id, but it must still have its own visible row.
    let storage_identity = storage_identity_for_path(path);
    let (
        session_id,
        title,
        cwd,
        provider,
        model,
        created_at,
        parent_id,
        forked,
        approval_mode,
        active_permission_profile,
        runtime_workspace_roots,
        permission_rule_count,
        additional_working_directories,
        network_domain_permissions,
    ) = match meta {
        Some(meta) => (
            meta.session_id,
            meta.title,
            meta.cwd,
            meta.provider,
            meta.model,
            meta.created_at,
            meta.parent_id,
            meta.forked,
            meta.approval_mode,
            meta.active_permission_profile,
            meta.runtime_workspace_roots,
            meta.permission_rules.rules.len(),
            meta.additional_working_directories,
            meta.network_domain_permissions,
        ),
        None => (
            storage_identity.clone(),
            path.file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("Unreadable session")
                .to_string(),
            String::new(),
            "unknown".to_string(),
            None,
            updated_at,
            None,
            false,
            None,
            None,
            Vec::new(),
            0,
            Vec::new(),
            HashMap::new(),
        ),
    };

    Ok(SessionSummary {
        session_id,
        title,
        cwd,
        provider,
        model,
        created_at,
        updated_at,
        path: path.to_path_buf(),
        archived,
        parent_id,
        forked,
        approval_mode,
        active_permission_profile,
        runtime_workspace_roots,
        permission_rule_count,
        additional_working_directories,
        network_domain_permissions,
        health: scan.health,
        health_issue: scan.health_issue,
        source_fingerprint: scan.source_fingerprint,
        storage_identity,
    })
}

pub(crate) fn storage_identity_for_path(path: &Path) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"deepanvil-storage-identity-v1\n");
    hasher.update(path.to_string_lossy().as_bytes());
    format!("storage-{}", deepanvil_core::hex::lower(&hasher.finalize()))
}

pub fn search_sessions(query: &str, include_archived: bool) -> io::Result<Vec<SearchHit>> {
    let mut hits = Vec::new();
    // The in-process backend searches only the inspected prefix. Ripgrep can
    // also match raw lines past that limit, with each hit checked against the
    // bounded catalog health and its own skippable marker.
    let used_ripgrep = search_roots_with_ripgrep(query, include_archived, &mut hits)?;
    let mut seen: HashSet<(PathBuf, usize)> = hits
        .iter()
        .map(|hit| (hit.path.clone(), hit.line_number))
        .collect();

    if !used_ripgrep {
        search_root_in_process(&sessions_dir(), false, query, &mut hits, &mut seen)?;
    } else {
        search_compressed_root(&sessions_dir(), false, query, &mut hits, &mut seen)?;
    }
    if include_archived {
        if !used_ripgrep {
            search_root_in_process(&archive_dir(), true, query, &mut hits, &mut seen)?;
        } else {
            search_compressed_root(&archive_dir(), true, query, &mut hits, &mut seen)?;
        }
    }
    Ok(hits)
}

#[derive(Clone, Debug)]
pub struct SearchHit {
    pub session_id: String,
    pub title: String,
    pub archived: bool,
    pub path: PathBuf,
    pub line_number: usize,
    pub line: String,
}

const THREAD_SEARCH_TIMEOUT: Duration = Duration::from_secs(120);
const THREAD_SEARCH_MAX_JSON_LINE_BYTES: usize = 1024 * 1024;
const THREAD_SEARCH_MAX_SNIPPET_BYTES: usize = 8 * 1024;
const THREAD_SEARCH_MAX_PROCESS_HITS: usize = 4_096;

struct RipgrepSearchMatch {
    path: PathBuf,
    archived: bool,
    line_number: usize,
    line: String,
}

struct RipgrepSearchCollector {
    archive_root: PathBuf,
    matches: Vec<RipgrepSearchMatch>,
}

impl RipgrepSearchCollector {
    fn new() -> Self {
        Self {
            archive_root: archive_dir(),
            matches: Vec::new(),
        }
    }

    fn push(&mut self, line: deepanvil_tools::process::BoundedLine<'_>) {
        if line.omitted_bytes > 0 || self.matches.len() >= THREAD_SEARCH_MAX_PROCESS_HITS {
            return;
        }
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(line.bytes) else {
            return;
        };
        if value["type"].as_str() != Some("match") {
            return;
        }
        let Some(path_text) = value["data"]["path"]["text"].as_str() else {
            return;
        };
        let Some(line_number) = value["data"]["line_number"].as_u64() else {
            return;
        };
        let Some(line_text) = value["data"]["lines"]["text"].as_str() else {
            return;
        };
        if is_ignorable_search_line(line_text) {
            return;
        }
        let path = PathBuf::from(path_text);
        let (line, _) = truncate_output(
            line_text.trim_end_matches('\n').to_string(),
            THREAD_SEARCH_MAX_SNIPPET_BYTES,
        );
        self.matches.push(RipgrepSearchMatch {
            archived: path.starts_with(&self.archive_root),
            path,
            line_number: line_number as usize,
            line,
        });
    }
}

fn ripgrep_search_command(query: &str, roots: &[PathBuf]) -> Command {
    let mut command = Command::new("rg");
    command
        .arg("--no-config")
        .arg("--json")
        .arg("--fixed-strings")
        .arg("--glob")
        .arg("*.jsonl")
        .arg(format!("--regexp={query}"))
        .arg("--")
        .args(roots)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn search_roots_with_ripgrep(
    query: &str,
    include_archived: bool,
    hits: &mut Vec<SearchHit>,
) -> io::Result<bool> {
    let mut roots = Vec::new();
    if sessions_dir().exists() {
        roots.push(sessions_dir());
    }
    if include_archived && archive_dir().exists() {
        roots.push(archive_dir());
    }
    if roots.is_empty() {
        return Ok(true);
    }

    let mut command = ripgrep_search_command(query, &roots);
    deepanvil_tools::process::prepare_non_interactive_command(&mut command);
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let (child, process_job, _receipt) =
        match deepanvil_tools::process::spawn_user_trusted(command, "thread-store:search", &cwd) {
            Ok(spawned) => spawned,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
    let output = deepanvil_tools::process::wait_for_child_stdout_lines_with_timeout(
        child,
        process_job,
        THREAD_SEARCH_TIMEOUT,
        THREAD_SEARCH_MAX_JSON_LINE_BYTES,
        RipgrepSearchCollector::new(),
        |collector, line| {
            collector.push(line);
            Ok(())
        },
    )?;

    if output.timed_out {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "thread search timed out after {}s",
                THREAD_SEARCH_TIMEOUT.as_secs()
            ),
        ));
    }

    if !output.status.success() && output.status.code() != Some(1) {
        return Ok(false);
    }

    for matched in output.value.matches {
        push_search_hit(
            &matched.path,
            matched.archived,
            matched.line_number,
            matched.line,
            hits,
        );
    }

    Ok(true)
}

fn search_root_in_process(
    root: &Path,
    archived: bool,
    query: &str,
    hits: &mut Vec<SearchHit>,
    seen: &mut HashSet<(PathBuf, usize)>,
) -> io::Result<()> {
    if !root.exists() {
        return Ok(());
    }
    collect_session_files(root, &mut |path| {
        if let Ok(lines) = read_history_lines(path) {
            push_matching_lines(path, archived, query, &lines, hits, seen);
        }
    })
}

fn search_compressed_root(
    root: &Path,
    archived: bool,
    query: &str,
    hits: &mut Vec<SearchHit>,
    seen: &mut HashSet<(PathBuf, usize)>,
) -> io::Result<()> {
    if !root.exists() {
        return Ok(());
    }
    collect_session_files(root, &mut |path| {
        if path.extension().and_then(|ext| ext.to_str()) != Some("zst") {
            return;
        }
        if let Ok(lines) = read_history_lines(path) {
            push_matching_lines(path, archived, query, &lines, hits, seen);
        }
    })
}

fn push_matching_lines(
    path: &Path,
    archived: bool,
    query: &str,
    lines: &[Option<String>],
    hits: &mut Vec<SearchHit>,
    seen: &mut HashSet<(PathBuf, usize)>,
) {
    for (index, line) in lines.iter().enumerate() {
        let line_number = index + 1;
        if let Some(line) = line
            && line.contains(query)
            && seen.insert((path.to_path_buf(), line_number))
        {
            push_search_hit(path, archived, line_number, line.clone(), hits);
        }
    }
}

fn push_search_hit(
    path: &Path,
    archived: bool,
    line_number: usize,
    line: String,
    hits: &mut Vec<SearchHit>,
) {
    // A bounded index scan may be incomplete without making its prefix
    // unusable for search or turning a large transcript into a corrupt one.
    if let Ok(summary) = summarize_session_with_archive_flag(path, archived) {
        if summary.health.blocks_mutation() {
            return;
        }
        hits.push(SearchHit {
            session_id: summary.session_id,
            title: summary.title,
            archived,
            path: path.to_path_buf(),
            line_number,
            line,
        });
    }
}

pub(crate) fn find_session_path(
    selector: &str,
    include_archived: bool,
) -> io::Result<Option<PathBuf>> {
    #[cfg(not(test))]
    if let Ok(Some(path)) = session_index::find_path(selector, include_archived)
        && path.exists()
    {
        return Ok(Some(path));
    }
    let mut candidates: Vec<PathBuf> = Vec::new();
    collect_matching_paths(&sessions_dir(), selector, &mut candidates)?;
    if include_archived {
        collect_matching_paths(&archive_dir(), selector, &mut candidates)?;
    }

