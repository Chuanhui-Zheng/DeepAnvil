use super::types::TranscriptDelivery;
use crate::schedules::delivery::{DeliveryKind, PresentedDelivery, report_body};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use chrono::Utc;
use deepanvil_core::conversation::{
    Message, RestoredPrompt, SummaryState, TypedParts, UserOrigin, is_rewindable_user_prompt,
    restored_prompt,
};
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::event_schema::{EventEnvelope, EventPublicationStore, EventType};
use deepanvil_core::plan_types::{PlanItem, PlanStatus};
use deepanvil_core::thread_identity::{ConversationItemId, TurnId};
use deepanvil_core::thread_item_projection::CompletedModelResponse;
use deepanvil_core::tool_images::{
    MAX_REQUEST_TOOL_IMAGES, RESUMED_TOOL_IMAGE_NOTE, drop_tool_images, keep_newest_tool_images,
};
use deepanvil_core::tool_types::ToolResult;
use deepanvil_platform::fs::{
    AtomicWritePolicy, ExclusiveFileLock, atomic_write_with, open_nofollow_nonblocking,
    sync_directory,
};
use sha2::Digest;

use crate::alarms::AlarmsRecord;
use crate::history::{self, CompactionRecord, ContextSummaryRecord};
use crate::schedules::SchedulesRecord;

use super::assets::{self, HydrateImages};
use super::reader::{INDEX_BUDGET, InspectionBudget, SessionRecords, iter_records};
use super::redact_sensitive_text;
use super::rewind_fold::{
    ConversationFold, CutPlace, FoldedConversation, FoldedMessage, RewindCounts, inherited_summary,
    message_key,
};
#[cfg(not(test))]
use super::session_index;
use super::types::{
    FileSnapshotRecord, ManualCompactionDurableSnapshot, ManualCompactionSnapshotRecord,
    SessionMeta, SessionRecord, SessionRewindRecord, SessionTranscript, SnapshotRetentionRecord,
    StoredConversationRecord, StoredMessage, StoredSessionHealth, StoredSessionHealthIssue,
};

/// Durable JSONL record bound, including the line terminator. Total history
/// size is not a validity limit; only inspection readers have a scan budget.
pub(crate) const MAX_SESSION_LINE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub(crate) struct SessionScan {
    pub records: Vec<SessionRecord>,
    /// Decoded JSONL lines retained only up to the same record/line bounds.
    /// Skipped records have no snippet. Blank lines keep their own slots.
    pub lines: Vec<Option<String>>,
    pub health: StoredSessionHealth,
    pub health_issue: Option<StoredSessionHealthIssue>,
    pub source_fingerprint: Option<String>,
}

impl SessionScan {
    fn new(path: &Path) -> Self {
        Self {
            records: Vec::new(),
            lines: Vec::new(),
            health: StoredSessionHealth::Healthy,
            health_issue: None,
            source_fingerprint: source_fingerprint(path),
        }
    }

    fn issue(
        mut self,
        health: StoredSessionHealth,
        code: impl Into<String>,
        line: Option<u64>,
        offset: Option<u64>,
    ) -> Self {
        self.health = health;
        self.health_issue = Some(StoredSessionHealthIssue {
            code: code.into(),
            line,
            offset,
            record_type: None,
        });
        self
    }
}

#[cfg(test)]
static MANUAL_COMPACTION_SNAPSHOT_FAILURES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
#[cfg(test)]
static PREPARE_SYNC_FAILURES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
#[cfg(test)]
static PREPARE_ROLLBACK_FAILURES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

#[cfg(test)]
pub(crate) fn fail_prepare_sync_and_rollback(path: PathBuf) {
    PREPARE_SYNC_FAILURES
        .get_or_init(Mutex::default)
        .lock()
        .unwrap()
        .insert(path.clone());
    PREPARE_ROLLBACK_FAILURES
        .get_or_init(Mutex::default)
        .lock()
        .unwrap()
        .insert(path);
}
#[cfg(test)]
static MANUAL_COMPACTION_SNAPSHOT_POST_WRITE_FAILURES: OnceLock<Mutex<HashSet<PathBuf>>> =
    OnceLock::new();
#[cfg(test)]
static BACKGROUND_REPLY_WRITE_FAILURES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
#[cfg(test)]
static BACKGROUND_REPLY_POST_WRITE_FAILURES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

pub(crate) fn read_manual_compaction_snapshot(
    path: &Path,
    operation_id: &crate::runtime_surface::SurfaceOperationId,
) -> io::Result<Option<ManualCompactionDurableSnapshot>> {
    let mut record = None;
    for candidate in iter_records(path, HydrateImages::NotToolMessages)? {
        if let SessionRecord::ManualCompactionSnapshot(snapshot) = candidate?
            && snapshot.operation_id == *operation_id
        {
            record = Some(snapshot);
        }
    }
    Ok(record.map(|record| {
        let mut conversation = deepanvil_core::conversation::Conversation::new();
        conversation.messages = record.messages.into_iter().map(Message::from).collect();
        conversation.rolling_summary = record.rolling_summary;
        conversation.summary = record.summary_state;
        conversation.nested_instructions.versions = record
            .nested_instructions
            .into_iter()
            .map(|version| (version.identity.source.clone(), version))
            .collect();
        conversation.nested_instructions.written_sources =
            record.written_instruction_sources.into_iter().collect();
        ManualCompactionDurableSnapshot {
            operation_id: record.operation_id,
            strategy: record.strategy,
            before_messages: record.before_messages,
            conversation,
        }
    }))
}

pub(crate) fn read_prompt_queue_snapshot(
    path: &Path,
) -> io::Result<crate::prompt_queue::PromptQueueSnapshot> {
    let mut latest = None;
    for record in iter_records(path, HydrateImages::NotToolMessages)? {
        if let SessionRecord::PromptQueueSnapshot(snapshot) = record? {
            latest = Some(snapshot);
        }
    }
    Ok(latest.unwrap_or_default())
}

pub(crate) fn write_prompt_queue_snapshot(
    path: &Path,
    snapshot: &crate::prompt_queue::PromptQueueSnapshot,
) -> io::Result<()> {
    write_durable_record(path, &SessionRecord::PromptQueueSnapshot(snapshot.clone()))
}

impl SessionWriter {
    #[cfg(test)]
    pub(crate) fn fail_background_reply_writes(path: &Path, fail: bool) {
        let mut failures = BACKGROUND_REPLY_WRITE_FAILURES
            .get_or_init(Default::default)
            .lock()
            .unwrap();
        if fail {
            failures.insert(path.to_path_buf());
        } else {
            failures.remove(path);
        }
    }

    #[cfg(test)]
    pub(crate) fn fail_background_reply_after_write_once(path: &Path) {
        BACKGROUND_REPLY_POST_WRITE_FAILURES
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .insert(path.to_path_buf());
    }

    pub(crate) fn read_alarms_snapshot(path: &Path) -> io::Result<Option<AlarmsRecord>> {
        let mut latest = None;
        for record in iter_records(path, HydrateImages::NotToolMessages)? {
            if let SessionRecord::AlarmsSnapshot(snapshot) = record? {
                latest = Some(snapshot);
            }
        }
        Ok(latest)
    }

    pub(crate) fn write_alarms_snapshot(path: &Path, snapshot: &AlarmsRecord) -> io::Result<()> {
        write_durable_record(path, &SessionRecord::AlarmsSnapshot(snapshot.clone()))
    }

    pub(crate) fn read_schedules_snapshot(path: &Path) -> io::Result<Option<SchedulesRecord>> {
        let mut latest = None;
        for record in iter_records(path, HydrateImages::NotToolMessages)? {
            if let SessionRecord::SchedulesSnapshot(snapshot) = record? {
                latest = Some(snapshot);
            }
        }
        Ok(latest)
    }

    pub(crate) fn write_schedules_snapshot(
        path: &Path,
        snapshot: &SchedulesRecord,
    ) -> io::Result<()> {
        write_durable_record(path, &SessionRecord::SchedulesSnapshot(snapshot.clone()))
    }
}

fn open_completion_history_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // FILE_FLAG_OPEN_REPARSE_POINT, matching the no-follow resume reader.
        options.custom_flags(0x0020_0000);
        // Exclude FILE_SHARE_DELETE so recovery cannot read a replacement
        // while completion validates and writes the pinned transcript.
        options.share_mode(0x0000_0001 | 0x0000_0002);
    }
    let file = options.open(path)?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // FILE_ATTRIBUTE_REPARSE_POINT: reject the opened object before reading or writing.
        if file.metadata()?.file_attributes() & 0x0000_0400 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "history is a reparse point",
            ));
        }
    }
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "history is not a regular file",
        ));
    }
    Ok(file)
}

pub(crate) fn write_record(path: &Path, record: &SessionRecord) -> io::Result<()> {
    append_record(path, record).map(|_| ())
}

fn append_record(path: &Path, record: &SessionRecord) -> io::Result<bool> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let _lock = acquire_file_lock(path)?;
    if let Some(update) = boundary_section_update(record) {
        let stored = redact_session_record(record);
        let mut last = None;
        for candidate in iter_records(path, HydrateImages::NotToolMessages)? {
            let candidate = candidate?;
            if let Some(previous) = boundary_section_update(&candidate)
                && previous.resume_boundary == update.resume_boundary
                && previous.sections[0].name == update.sections[0].name
            {
                last = Some(candidate);
            }
        }
        if last.as_ref().and_then(boundary_section_update) == boundary_section_update(&stored) {
            return Ok(false);
        }
    }
    let line = encode_record_line(path, record)?;
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    repair_incomplete_final_record(&mut file)?;
    file.write_all(&line)?;
    file.flush()?;
    #[cfg(not(test))]
    {
        match record {
            SessionRecord::Meta(meta) => {
                let _ = session_index::upsert_meta(path, meta, false);
            }
            SessionRecord::Completed { .. } => {
                let _ = session_index::touch_path_force(path);
            }
            _ => {
                let _ = session_index::touch_path(path);
            }
        }
    }
    Ok(true)
}

#[derive(Debug)]
pub(crate) struct CommitAppendRollbackError {
    write: io::Error,
    rollback: io::Error,
}

impl std::fmt::Display for CommitAppendRollbackError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}. Could not roll back the commit append. {}",
            self.write, self.rollback
        )
    }
}

impl std::error::Error for CommitAppendRollbackError {}

pub(crate) fn write_durable_record(path: &Path, record: &SessionRecord) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let _lock = acquire_file_lock(path)?;
    let line = encode_record_line(path, record)?;
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    repair_incomplete_final_record(&mut file)?;
    let sync = |file: &mut File| {
        file.flush()?;
        #[cfg(test)]
        if matches!(record, SessionRecord::SurfaceCommitPrepared { .. })
            && PREPARE_SYNC_FAILURES
                .get_or_init(Mutex::default)
                .lock()
                .unwrap()
                .remove(path)
        {
            return Err(io::Error::other("injected prepare sync failure"));
        }
        file.sync_data()
    };
    if matches!(
        record,
        SessionRecord::SurfaceCommitPrepared { .. } | SessionRecord::SurfaceCommitCommitted { .. }
    ) {
        let append_offset = file.stream_position()?;
        if let Err(error) = file.write_all(&line).and_then(|()| sync(&mut file)) {
            // A failed sync can leave a whole record that the ledger never indexed.
            let rollback = || file.set_len(append_offset).and_then(|()| file.sync_data());
            #[cfg(test)]
            let result = if PREPARE_ROLLBACK_FAILURES
                .get_or_init(Mutex::default)
                .lock()
                .unwrap()
                .remove(path)
            {
                Err(io::Error::other("injected prepare rollback failure"))
            } else {
                rollback()
            };
            #[cfg(not(test))]
            let result = rollback();
            if let Err(rollback) = result {
                return Err(io::Error::new(
                    error.kind(),
                    CommitAppendRollbackError {
                        write: error,
                        rollback,
                    },
                ));
            }
            return Err(error);
        }
    } else {
        file.write_all(&line)?;
        sync(&mut file)?;
    }
    #[cfg(not(test))]
    let _ = session_index::touch_path(path);
    Ok(())
}

/// Remove a verified JSONL record while the caller holds the append lock.
pub(crate) fn remove_record_unlocked(path: &Path, bytes: Range<u64>) -> io::Result<()> {
    let mut source = open_regular_history_file(path)?;
    if bytes.end == source.metadata()?.len() {
        drop(source);
        let file = OpenOptions::new().write(true).open(path)?;
        file.set_len(bytes.start)?;
        file.sync_all()?;
    } else {
        atomic_write_with(path, AtomicWritePolicy::NoFollow, |temporary| {
            let copied = io::copy(&mut (&mut source).take(bytes.start), temporary)?;
            if copied != bytes.start {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
            }
            source.seek(SeekFrom::Start(bytes.end))?;
            io::copy(&mut source, temporary)?;
            drop(source);
            Ok(())
        })
        .map_err(io::Error::other)?;
    }
    #[cfg(not(test))]
    let _ = session_index::touch_path(path);
    Ok(())
}

fn repair_incomplete_final_record(file: &mut File) -> io::Result<()> {
    let file_len = file.metadata()?.len();
    if file_len == 0 {
        file.seek(SeekFrom::End(0))?;
        return Ok(());
    }

    file.seek(SeekFrom::End(-1))?;
    let mut final_byte = [0; 1];
    file.read_exact(&mut final_byte)?;
    if final_byte[0] == b'\n' {
        file.seek(SeekFrom::End(0))?;
        return Ok(());
    }

    file.seek(SeekFrom::Start(0))?;
    let mut reader = BufReader::new(&mut *file);
    let mut line = Vec::new();
    let mut line_start = 0_u64;
    loop {
        line.clear();
        let Some((read, _)) = read_bounded_line(&mut reader, &mut line, MAX_SESSION_LINE_BYTES)?
        else {
            break;
        };
        if line.len() > MAX_SESSION_LINE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "record_bytes_limit",
            ));
        }
        if line.last() == Some(&b'\n') {
            line_start = line_start
                .checked_add(read as u64)
                .ok_or_else(|| io::Error::other("JSONL offset overflow"))?;
            continue;
        }
        break;
    }
    drop(reader);

    // A disk asset envelope is also a complete JSON record; hydration is
    // performed by the authoritative scan before tail repair.
    if line.iter().all(u8::is_ascii_whitespace) {
        file.seek(SeekFrom::End(0))?;
        return file.write_all(b"\n");
    }
    match serde_json::from_slice::<serde_json::Value>(&line) {
        Ok(_) => {
            file.seek(SeekFrom::End(0))?;
            file.write_all(b"\n")?;
        }
        Err(error) if error.is_eof() || super::reader::incomplete_utf8_json_tail(&line) => {
            file.set_len(line_start)?;
            file.seek(SeekFrom::End(0))?;
        }
        Err(error) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid complete final JSONL record: {error}"),
            ));
        }
    }
    Ok(())
}

pub(crate) fn write_record_line(mut writer: impl Write, record: &SessionRecord) -> io::Result<()> {
    if let SessionRecord::Ignorable(bytes) | SessionRecord::MalformedSurfacePrepare(bytes) = record
    {
        return writer.write_all(bytes);
    }
    let redacted = redact_session_record(record);
    writer.write_all(&bounded_json_line(&redacted)?)
}

fn encode_record_line(path: &Path, record: &SessionRecord) -> io::Result<Vec<u8>> {
    let redacted = redact_session_record(record);
    // These records contain no image assets. Serialize the typed record so its wire
    // key order is independent of serde_json::Value's map representation.
    if matches!(
        redacted,
        SessionRecord::AlarmsSnapshot(_)
            | SessionRecord::SchedulesSnapshot(_)
            | SessionRecord::ScheduledRunMarker { .. }
            | SessionRecord::DeliveryPresented { .. }
    ) {
        return bounded_json_line(&redacted);
    }
    // Validate the hydrated representation too. A small reference envelope
    // must not expand past the reader's allocation bound.
    bounded_json_length(&redacted)?;
    let value = serde_json::to_value(redacted).map_err(io::Error::other)?;
    let value = assets::externalize(path, value)?;
    bounded_json_line(&value)
}

fn bounded_json_length(value: &impl serde::Serialize) -> io::Result<()> {
    struct Counting(usize);
    impl Write for Counting {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            if self.0 >= MAX_SESSION_LINE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "record_bytes_limit",
                ));
            }
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(&mut Counting(0), value).map_err(io::Error::other)
}

fn bounded_json_line(value: &impl serde::Serialize) -> io::Result<Vec<u8>> {
    struct Bounded(Vec<u8>);
    impl Write for Bounded {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.0.len().saturating_add(bytes.len()) >= MAX_SESSION_LINE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "record_bytes_limit",
                ));
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut output = Bounded(Vec::new());
    serde_json::to_writer(&mut output, value).map_err(io::Error::other)?;
    output.0.push(b'\n');
    Ok(output.0)
}

#[cfg(test)]
pub(crate) fn read_records(path: &Path) -> io::Result<Vec<SessionRecord>> {
    iter_records(path, HydrateImages::NotToolMessages)?.collect()
}

pub(crate) fn conversation_record_from_semantic_event(
    event: &EventEnvelope,
) -> io::Result<Option<StoredConversationRecord>> {
    if event.event_type != EventType::ModelResponseCompleted {
        return Ok(None);
    }
    let response = serde_json::from_value::<CompletedModelResponse>(event.payload.clone())
        .map_err(io::Error::other)?;
    Ok(Some(StoredConversationRecord::completed_model_response(
        &response,
    )))
}

fn line_has_conversation_identity(line: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(line).is_ok_and(|value| {
        value["type"] == "conversation.message"
            && (!value["id"].is_null() || !value["turn_id"].is_null())
    })
}

fn line_has_invalid_tool_terminal(line: &str) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
        return false;
    };
    if value["type"].as_str() != Some("conversation.message")
        || value["message"]["role"].as_str() != Some("tool")
    {
        return false;
    }
    super::types::validate_stored_tool_terminal_fields(&value["message"])
        .is_some_and(|result| result.is_err())
}

pub(crate) fn rewrite_records_unlocked(
    path: &Path,
    records: impl IntoIterator<Item = io::Result<SessionRecord>>,
) -> io::Result<()> {
    atomic_write_with(path, AtomicWritePolicy::NoFollow, |temporary| {
        write_records_to(temporary, path, records)
    })
    .map_err(io::Error::other)?;
    #[cfg(not(test))]
    let _ = session_index::touch_path(path);
    Ok(())
}

fn write_records_to(
    file: &mut File,
    target_path: &Path,
    records: impl IntoIterator<Item = io::Result<SessionRecord>>,
) -> io::Result<()> {
    let lines = records.into_iter().map(|record| match record? {
        SessionRecord::Ignorable(bytes) | SessionRecord::MalformedSurfacePrepare(bytes) => {
            Ok(bytes)
        }
        record => encode_record_line(target_path, &record),
    });
    if target_path.extension().and_then(|ext| ext.to_str()) == Some("zst") {
        let mut encoder = zstd::stream::write::Encoder::new(file, 3)?;
        for line in lines {
            encoder.write_all(&line?)?;
        }
        encoder.finish()?;
    } else {
        let mut writer = io::BufWriter::new(file);
        for line in lines {
            writer.write_all(&line?)?;
        }
        writer.flush()?;
    }
    Ok(())
}

/// Build a bounded catalog projection without loading image assets. A partial
/// projection is not resumable history; authoritative consumers use iter_records.
pub(crate) fn scan_session(path: &Path) -> io::Result<SessionScan> {
    scan_session_inner(path, false)
}

fn scan_session_with_lines(path: &Path) -> io::Result<SessionScan> {
    scan_session_inner(path, true)
}

fn scan_session_inner(path: &Path, collect_lines: bool) -> io::Result<SessionScan> {
    let mut reader = match SessionRecords::open(path, Some(INDEX_BUDGET), HydrateImages::None) {
        Ok(reader) => reader.require_metadata(),
        Err(error) => {
            let metadata = fs::symlink_metadata(path).ok();
            if metadata
                .as_ref()
                .is_some_and(|metadata| metadata.file_type().is_file())
            {
                return Ok(SessionScan::new(path).issue(
                    StoredSessionHealth::Quarantined,
                    "open_failed",
                    None,
                    None,
                ));
            }
            return Err(error);
        }
    };
    let mut scan = SessionScan::new(path);
    let mut last_searchable_line = 0;
    while let Some(record) = reader.next() {
        let Ok(record) = record else {
            break;
        };
        let skipped = matches!(
            record,
            SessionRecord::Ignorable(_) | SessionRecord::MalformedSurfacePrepare(_)
        );
        if collect_lines {
            let line_number = reader.line_number as usize;
            scan.lines
                .resize_with(line_number - 1, || Some(String::new()));
            scan.lines.push(if skipped {
                None
            } else {
                last_searchable_line = line_number;
                Some(reader.text().to_owned())
            });
        }
        if !skipped {
            scan.records.push(record);
        }
    }
    scan.lines.truncate(last_searchable_line);
    if let Some(meta) = reader.newer_meta {
        scan.records.push(SessionRecord::Meta(meta));
    }
    scan.health = reader.health;
    scan.health_issue = reader.issue;
    Ok(scan)
}

/// Reads at most `max_bytes + 1` bytes for one line. `read_until` is not used
/// here because it allocates the entire attacker-controlled line before a
/// caller can enforce the record limit.
pub(super) fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    line: &mut Vec<u8>,
    max_bytes: usize,
) -> io::Result<Option<(usize, bool)>> {
    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            return if line.is_empty() {
                Ok(None)
            } else {
                Ok(Some((line.len(), false)))
            };
        }
        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let available = newline.map(|index| index + 1).unwrap_or(buffer.len());
        let remaining = max_bytes.saturating_add(1).saturating_sub(line.len());
        let take = available.min(remaining.max(1));
        line.extend_from_slice(&buffer[..take]);
        reader.consume(take);
        if line.len() > max_bytes {
            return Ok(Some((line.len(), newline.is_some() && take == available)));
        }
        if newline.is_some() && take == available {
            return Ok(Some((line.len(), true)));
        }
        if take == 0 {
            return Ok(Some((line.len(), false)));
        }
    }
}

pub(super) fn parse_session_record(line: &str) -> Result<SessionRecord, &'static str> {
    let value = match serde_json::from_str::<SessionRecord>(line) {
        Ok(record) => record,
        Err(error) if error.classify() == serde_json::error::Category::Eof => {
            return Err("incomplete_record");
        }
        Err(_) => {
            let value = serde_json::from_str::<serde_json::Value>(line).ok();
            if value
                .as_ref()
                .is_some_and(|value| value["type"] == "event.semantic")
            {
                return Err("invalid_semantic_record");
            }
            if value
                .as_ref()
                .is_some_and(|value| value["type"] == "conversation.message")
            {
                if line_has_invalid_tool_terminal(line) {
                    return Err("invalid_tool_terminal");
                }
                if line_has_conversation_identity(line) {
                    return Err("invalid_conversation_identity");
                }
            }
            return Err("malformed_record");
        }
    };

    validate_session_record(value)
}

pub(super) fn validate_session_record(value: SessionRecord) -> Result<SessionRecord, &'static str> {
    match &value {
        SessionRecord::Unrecognized => Err("unknown_record_type"),
        SessionRecord::Message { id, turn_id, .. } if id.is_some() != turn_id.is_some() => {
            Err("invalid_conversation_identity")
        }
        SessionRecord::SemanticEvent { event } => conversation_record_from_semantic_event(event)
            .map(|_| value)
            .map_err(|_| "invalid_semantic_record"),
        _ => Ok(value),
    }
}

fn source_fingerprint(path: &Path) -> Option<String> {
    let metadata = fs::symlink_metadata(path).ok()?;
    let modified = metadata
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?;
    let mut hasher = sha2::Sha256::new();
    hasher.update(path.as_os_str().to_string_lossy().as_bytes());
    hasher.update(metadata.len().to_le_bytes());
    hasher.update(modified.as_secs().to_le_bytes());
    hasher.update(modified.subsec_nanos().to_le_bytes());
    Some(deepanvil_core::hex::lower(&hasher.finalize()))
}

