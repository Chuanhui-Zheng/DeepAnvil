use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Datelike, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::thread_store::sessions_dir;
use deepanvil_core::config::{ActivePermissionProfile, AdditionalWorkingDirectory};
use deepanvil_core::conversation::{
    Conversation, Message, SummaryState, SystemPromptRecord, UserOrigin, is_delivered_notice,
    is_internal_image_analysis, normalize_tool_boundaries,
};
use deepanvil_core::{approval_rules::PermissionRules, approval_types::ApprovalMode};

pub use crate::thread_store::{
    JsonlThreadStore, LiveThread, SearchHit, SessionMeta, SessionStore, SessionSummary,
    SessionSummaryPage, SessionTranscript, SessionWriter, SortDirection, StoredSessionHealth,
    StoredSessionHealthIssue, StoredThreadItem, StoredThreadItemPage, StoredThreadProjection,
    StoredThreadSearchDiagnostic, StoredThreadSearchHit, StoredThreadSearchPage,
    StoredThreadSummary, StoredThreadSummaryPage, StoredThreadTurn, StoredThreadTurnPage,
    ThreadListFilters, ThreadMetadataPatch, ThreadRelationFilter, ThreadSortKey, ThreadStore,
    TurnItemsView, archive_session, compress_session, delete_session, list_session_page,
    list_session_page_in_cwd, list_sessions, list_sessions_with_archived, load_session,
    rename_session, search_sessions,
};

pub(crate) const SESSION_SCHEMA_VERSION: u32 = 1;

/// A saved unified diff keyed by its tool call identity in the transcript.
pub struct SavedToolDiff {
    pub tool_name: String,
    pub text: String,
}

impl SessionTranscript {
    /// Committed typed tool diffs for presentation. This optional enrichment
    /// inspects at most 8 MiB and 10,000 JSONL records without loading assets.
    /// A partial or invalid scan leaves the ordinary transcript usable.
    pub fn saved_tool_diffs(&self) -> HashMap<String, SavedToolDiff> {
        crate::runtime_surface::saved_tool_diffs(&self.path, &self.meta.session_id)
            .unwrap_or_default()
    }
}

/// Serializes tests that deliberately share process-wide state (the session
/// index, the task registry index, recorded sessions under the process-wide
/// isolated home). This is the v0.3.14 serialization behavior: the shared
/// index stores are safe under serial execution, so tests that touch them
/// hold this mutex for their whole body. Home resolution itself never takes
/// this lock (see [`deepanvil_core::home::deepanvil_home`] and [`with_test_deepanvil_home`]), so a
/// test holding it while waiting for its own host threads can never deadlock
/// against them.
#[cfg(test)]
pub(crate) static TEST_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
fn recover_test_lock(mutex: &'static std::sync::Mutex<()>) -> std::sync::MutexGuard<'static, ()> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
pub(crate) fn lock_test_env() -> std::sync::MutexGuard<'static, ()> {
    recover_test_lock(&TEST_ENV_LOCK)
}

// Per-test `DEEPANVIL_HOME` overrides live in `deepanvil_core::home` (thread-local,
// never the environment) so that config, folder-trust and workflow script
// resolution observe the same private home as sessions, goals, and task
// sessions: every one of them resolves through `deepanvil_core::home::deepanvil_home`.
// Hosts spawned inside a test-home scope capture it (`current_test_deepanvil_home`)
// and install it on all their worker threads via `set_host_deepanvil_home`.

#[cfg(test)]
pub(crate) fn current_test_deepanvil_home() -> Option<std::path::PathBuf> {
    deepanvil_core::home::current_test_deepanvil_home()
}

/// Installs `home` as the `DEEPANVIL_HOME` override for the calling thread (a
/// host supervisor or worker thread). `None` restores environment-based
/// resolution.
#[cfg(test)]
pub(crate) fn set_host_deepanvil_home(home: Option<std::path::PathBuf>) {
    deepanvil_core::home::install_host_deepanvil_home(home);
}

/// Runs `body` with `DEEPANVIL_HOME` resolving to `home` for the calling thread
/// and for any host spawned inside the closure, then restores the previous
/// resolution — even when `body` panics. `DEEPANVIL_HOME` itself is never
/// mutated: the override is a thread-local that other tests cannot observe,
/// so concurrent tests, background hosts, and server threads always resolve
/// the process-wide home and never see a half-switched value.
#[cfg(test)]
pub(crate) fn with_test_deepanvil_home<T>(
    home: &std::path::Path,
    body: impl FnOnce(&std::path::Path) -> T,
) -> T {
    let previous = current_test_deepanvil_home();
    deepanvil_core::home::install_test_deepanvil_home(Some(home.to_path_buf()));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body(home)));
    deepanvil_core::home::install_test_deepanvil_home(previous);
    match result {
        Ok(value) => value,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

/// Guard returned by [`redirect_test_deepanvil_home`]; restores the previous
/// per-test home override on drop.
#[cfg(test)]
pub(crate) struct TestDeepAnvilHomeGuard {
    previous: Option<std::path::PathBuf>,
}

#[cfg(test)]
impl Drop for TestDeepAnvilHomeGuard {
    fn drop(&mut self) {
        deepanvil_core::home::install_test_deepanvil_home(self.previous.take());
    }
}

/// Redirects `DEEPANVIL_HOME` resolution to `home` for the calling thread until
/// the returned guard drops (the guard restores the previous override).
/// Unlike [`with_test_deepanvil_home`], the caller keeps the override alive
/// across statements, which tests with multi-phase bodies (host setup,
/// assertions, resume) need. The redirect is a thread-local and is invisible
/// to every other test.
#[cfg(test)]
pub(crate) fn redirect_test_deepanvil_home(home: &std::path::Path) -> TestDeepAnvilHomeGuard {
    let previous = current_test_deepanvil_home();
    deepanvil_core::home::install_test_deepanvil_home(Some(home.to_path_buf()));
    TestDeepAnvilHomeGuard { previous }
}

/// One process-wide temporary `DEEPANVIL_HOME` for the whole lib test binary. The
/// real user home may be in use by live `deepanvil` processes, so every lib test
/// resolves `DEEPANVIL_HOME` to this isolated directory instead. It is the same
/// directory `deepanvil_core::home::deepanvil_home` falls back to when nothing names a
/// home, created once and never removed while the test process runs; this
/// function does not touch the environment.
///
/// Resolution itself is `deepanvil_core::home::deepanvil_home`: this thread's host-home
/// override (installed on host worker threads), this thread's test-home
/// override (inside a `with_test_deepanvil_home` / `redirect_test_deepanvil_home`
/// scope), then the process-wide `DEEPANVIL_HOME` variable. No lock is taken: the
/// variable is only ever set to the process-wide isolated home, so reads never
/// observe a half-switched value.
#[cfg(test)]
pub(crate) fn isolated_test_deepanvil_home_dir() -> &'static std::path::Path {
    deepanvil_core::home::process_temp_home()
}

/// Re-applies `DEEPANVIL_HOME` to the process-wide isolated home and returns it.
/// Safe to call from anywhere: nothing else ever mutates the variable (all
/// per-test homes are thread-local overrides), so this is idempotent.
#[cfg(test)]
pub(crate) fn isolated_test_deepanvil_home() -> &'static std::path::Path {
    let home = isolated_test_deepanvil_home_dir();
    static DEEPANVIL_HOME_TEST_GUARD: std::sync::OnceLock<deepanvil_core::home::TestDeepAnvilHomeGuard> =
        std::sync::OnceLock::new();
    DEEPANVIL_HOME_TEST_GUARD.get_or_init(deepanvil_core::home::TestDeepAnvilHomeGuard::clear);
    // edition 2024: set_var is unsafe.
    unsafe {
        std::env::set_var("DEEPANVIL_HOME", home);
    }
    home
}

/// Ensures the process-wide isolated DEEPANVIL_HOME directory exists for tests
/// that run without any explicit home. The variable is stable for the whole
/// test process (per-test homes are thread-local), so a claim simply
/// re-applies the same value. Recovery children receive an explicit fixture
/// DEEPANVIL_HOME on their command line and keep it.
#[cfg(test)]
pub(crate) fn claim_isolated_test_deepanvil_home_if_unset() -> bool {
    if std::env::var_os("DEEPANVIL_HOME").is_some() {
        return false;
    }
    let _ = isolated_test_deepanvil_home();
    true
}

/// Reserves a unique subdirectory inside the process-wide isolated home for a
/// test that needs an exclusive empty home (for example to create a repository
/// or write trust receipts). The subdirectory is never removed and is never
/// exported through `DEEPANVIL_HOME`: tests that only need a private fixture
/// directory receive it as an explicit path and leave the environment alone.
/// Allocation is atomic (a process-wide counter), so concurrent tests never
/// receive the same subdirectory.
#[cfg(test)]
pub(crate) fn isolated_test_deepanvil_home_subdir(label: &str) -> std::path::PathBuf {
    static SUBDIR_COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let home = isolated_test_deepanvil_home_dir();
    let sequence = SUBDIR_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let candidate = home.join(format!("{label}-{}-{}", std::process::id(), sequence));
    std::fs::create_dir_all(&candidate).expect("create isolated test home subdir");
    candidate
}

/// Reserves an exclusive never-removed subdirectory of the process-wide
/// isolated home and runs `body` with `DEEPANVIL_HOME` resolving to it for the
/// calling thread (and any host spawned inside), restoring the previous
/// resolution afterwards — even on panic. Use this for tests whose fixture
/// must be visible through the home itself (a broken legacy goal file, a
/// transcript directory replaced with a file, task-registry migrations).
#[cfg(test)]
pub(crate) fn with_redirected_deepanvil_home<T>(
    label: &str,
    body: impl FnOnce(&std::path::Path) -> T,
) -> T {
    let home = isolated_test_deepanvil_home_subdir(label);
    with_test_deepanvil_home(&home, body)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CompactionRecord {
    pub collapsed_at: DateTime<Utc>,
    pub before_messages: usize,
    pub after_messages: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ContextSummaryRecord {
    pub summarized_at: DateTime<Utc>,
    pub before_messages: usize,
    pub after_messages: usize,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_state: Option<SummaryState>,
}

impl JsonlThreadStore {
    pub fn new() -> Self {
        Self
    }

    pub fn create_meta(
        &self,
        cwd: &Path,
        provider: &str,
        model: Option<String>,
        prompt: &str,
    ) -> SessionMeta {
        create_meta(cwd, provider, model, prompt)
    }

    pub fn create_meta_with_permissions(
        &self,
        cwd: &Path,
        provider: &str,
        model: Option<String>,
        prompt: &str,
        active_permission_profile: Option<ActivePermissionProfile>,
        approval_mode: ApprovalMode,
        permission_rules: PermissionRules,
        additional_working_directories: Vec<AdditionalWorkingDirectory>,
    ) -> SessionMeta {
        let mut meta = create_meta(cwd, provider, model, prompt);
        meta.active_permission_profile = active_permission_profile;
        meta.approval_mode = Some(approval_mode);
        meta.runtime_workspace_roots = vec![cwd.to_path_buf()];
        meta.permission_rules = permission_rules;
        meta.additional_working_directories = additional_working_directories;
        meta
    }

    pub fn create_fork_meta(
        &self,
        cwd: &Path,
        provider: &str,
        model: Option<String>,
        prompt: &str,
        parent_id: String,
    ) -> SessionMeta {
        create_fork_meta(cwd, provider, model, prompt, parent_id)
    }

    pub fn start_writer(
        &self,
        cwd: &Path,
        provider: &str,
        model: Option<String>,
        prompt: &str,
    ) -> io::Result<SessionWriter> {
        SessionWriter::start(cwd, provider, model, prompt)
    }

    pub fn start_writer_from_meta(&self, meta: SessionMeta) -> io::Result<SessionWriter> {
        SessionWriter::start_from_meta(meta)
    }

    pub fn resume_conversation(
        &self,
        transcript: &SessionTranscript,
        system_prompt: String,
    ) -> Conversation {
        resume_conversation(transcript, system_prompt)
    }
}

pub fn resume_conversation(transcript: &SessionTranscript, system_prompt: String) -> Conversation {
    resume_conversation_in_cwd(transcript, system_prompt, Path::new(&transcript.meta.cwd))
}

pub(crate) fn resume_conversation_in_cwd(
    transcript: &SessionTranscript,
    system_prompt: String,
    active_cwd: &Path,
) -> Conversation {
    let restored = replay_compactions_for_resume(
        &transcript.messages,
        &transcript.compactions,
        &transcript.summaries,
    );
    let mut loaded_sources = HashMap::new();
    let prompt_sources_are_loaded = |message: &Message| {
        message.system_prompt_record().is_none_or(|record| {
            !record.redacted && prompt_sources_can_replay(record, active_cwd, &mut loaded_sources)
        })
    };
    let instruction_messages_can_replay = restored.iter().all(|message| {
        instruction_fragments_can_replay(message, active_cwd)
            && crate::skill_context::should_replay_mention(message, active_cwd) != Some(false)
    });
    let prompt_can_replay =
        instruction_messages_can_replay && restored.iter().all(prompt_sources_are_loaded);
    let recorded_prompt = restored.first().filter(|message| {
        prompt_can_replay
            && message
                .system_prompt_record()
                .is_some_and(|record| leading_prompt_matches_sections(message, record))
    });
    let mut conversation = Conversation::new();
    conversation.repeat_tool_streak = transcript
        .repeat_tool_streak
        .clone()
        .or_else(|| crate::session::repeat_tool_streak_from_history(&transcript.messages));
    conversation.messages.push(
        recorded_prompt
            .cloned()
            .unwrap_or_else(|| Message::system(system_prompt)),
    );
    crate::instructions::restore_nested_state(
        &mut conversation,
        Path::new(&transcript.meta.cwd),
        &transcript.messages,
        &transcript.nested_instructions,
        &transcript.written_instruction_sources,
    );
    let replay_prompt_updates = recorded_prompt.is_some();
    let last_redactions = restored
        .iter()
        .enumerate()
        .flat_map(|(index, message)| {
            let changes = match message {
                Message::System {
                    context_fragments, ..
                } => context_fragments.as_slice(),
                _ => &[],
            };
            changes
                .iter()
                .filter(|change| change.redacted)
                .map(move |change| (change.id.clone(), index))
        })
        .collect::<HashMap<_, _>>();
    let mut restored_messages = restored
        .into_iter()
        .enumerate()
        .filter_map(|(index, message)| restore_fragment_batch(message, index, &last_redactions))
        // Keep delivered context in its original position when its sources still apply.
        .filter(|message| {
            if message.is_context_fragment_batch() {
                return instruction_fragments_can_replay(message, active_cwd);
            }
            if message.is_system_prompt_update() {
                return replay_prompt_updates;
            }
            if let Some(replay) = crate::skill_context::should_replay_mention(message, active_cwd) {
                return replay;
            }
            if message.background_reply_prompt().is_some() {
                return true;
            }
            !matches!(
                message,
                Message::System {
                    content,
                    pinned: false,
                ..
                } if !content.starts_with(
                    "[Earlier conversation history was truncated to fit context window]"
                ) && !is_delivered_notice(content)
            )
        })
        .collect::<Vec<_>>();
    normalize_tool_boundaries(&mut restored_messages);
    for message in restored_messages.iter() {
        conversation.messages.push(message.clone());
    }
    if let Some(summary_state) = saved_summary_state(&transcript.summaries) {
        conversation.summary = summary_state;
        let spill_dir = crate::thread_store::spill::directory(&transcript.meta.session_id);
        conversation.summary.tool_output_spills.retain(|spill| {
            spill_dir
                .as_deref()
                .is_some_and(|dir| spill.belongs_to_directory(dir))
        });
        conversation.rolling_summary = transcript
            .summaries
            .last()
            .map(|record| record.summary.clone());
    }
    restore_external_reads(&mut conversation);
    conversation
}

/// The summary state saved `summaries` give a conversation: that of the
/// latest record that has one, or, from records saved without one, the
/// first as the baseline and each later one as an update.
pub(crate) fn saved_summary_state(summaries: &[ContextSummaryRecord]) -> Option<SummaryState> {
    if let Some(summary_state) = summaries
        .iter()
        .rev()
        .find_map(|record| record.summary_state.clone())
    {
        return Some(summary_state);
    }
    let (first, later) = summaries.split_first()?;
    Some(SummaryState {
        baseline: Some(first.summary.clone()),
        deltas: later.iter().map(|record| record.summary.clone()).collect(),
        ..SummaryState::default()
    })
}

/// What the turn under way had read from outside the workspace, and what the
/// next turn is to read, rebuilt from the marked text in the history: the
/// reads are kept in memory only, and the marked text is saved.
///
/// The turn under way began at the last prompt a person gave, with the
/// notices delivered just before it; a turn DeepAnvil started after it (an
/// alarm, a wake, a goal's next step) kept what it read. Notices delivered
/// after the last answer, or after a turn that was cut off, are for the
/// next turn; context DeepAnvil pinned after them does not change that. Where
/// the history cannot tell, more is counted, never less.
fn restore_external_reads(conversation: &mut Conversation) {
    use deepanvil_core::external_content::marked_sources;
    let messages = &conversation.messages;
    let is_system = |message: &Message| matches!(message, Message::System { .. });
    let written_by_deepanvil = |message: &Message| {
        matches!(
            message,
            Message::User {
                origin: UserOrigin::DeepAnvil,
                ..
            }
        )
    };
    let start = (0..messages.len())
        .rev()
        .find(|&index| starts_a_persons_turn(messages, index))
        .map_or(0, |mut start| {
            while start > 0 && is_system(&messages[start - 1]) {
                start -= 1;
            }
            start
        });
    // Notices after the last answer are the next turn's. After a turn that
    // was cut off, they may have reached it or have been delivered while
    // idle, so they count for both.
    let last = messages
        .iter()
        .rposition(|message| !is_system(message) && !written_by_deepanvil(message));
    let next_turn_from = last.map_or(0, |last| last + 1).max(start);
    let this_turn_to = match last {
        Some(last) if is_final_answer(&messages[last]) => next_turn_from,
        _ => messages.len(),
    };
    let sources = |messages: &[Message]| {
        messages
            .iter()
            .flat_map(|message| match message {
                Message::Tool { content, .. } | Message::System { content, .. } => {
                    marked_sources(content)
                }
                Message::User {
                    content, images, ..
                } if images.is_empty() && is_internal_image_analysis(content) => content
                    .split_once('\n')
                    .and_then(|(_, body)| serde_json::from_str::<serde_json::Value>(body).ok())
                    .and_then(|record| record["description"].as_str().map(marked_sources))
                    .unwrap_or_default(),
                // An MCP resource a person mentioned is marked in their prompt.
                Message::User { content, .. } => crate::mentions::mentioned_resource_reads(content),
                Message::Assistant { .. } => Vec::new(),
            })
            .collect::<Vec<_>>()
    };
    let this_turn = sources(&messages[start..this_turn_to]);
    let next_turn = sources(&messages[next_turn_from..]);
    conversation.note_external_reads(&this_turn);
    conversation.note_external_reads_for_next_turn(&next_turn);
}

/// Whether the message at `index` is a prompt a person gave to start a turn,
/// as saved with it. A message saved before DeepAnvil recorded that is told by
/// its text and place: not one DeepAnvil wrote, and not one given while a turn
/// ran, which follows a tool's result rather than the last turn's answer.
fn starts_a_persons_turn(messages: &[Message], index: usize) -> bool {
    let Message::User {
        content,
        images,
        origin,
        ..
    } = &messages[index]
    else {
        return false;
    };
    match origin {
        UserOrigin::Prompt => return true,
        UserOrigin::Steer | UserOrigin::DeepAnvil => return false,
        UserOrigin::Unrecorded => {}
    }
    let written_by_deepanvil = (images.is_empty() && is_internal_image_analysis(content))
        || crate::runtime_host::written_by_deepanvil(content);
    !written_by_deepanvil
        && messages[..index]
            .iter()
            .rfind(|message| !matches!(message, Message::System { .. }))
            .is_none_or(is_final_answer)
}

fn is_final_answer(message: &Message) -> bool {
    matches!(message, Message::Assistant { tool_calls, .. } if tool_calls.is_empty())
}

pub(crate) fn prompt_sources_can_replay(
    record: &SystemPromptRecord,
    active_cwd: &Path,
    loaded_sources: &mut HashMap<PathBuf, Vec<PathBuf>>,
) -> bool {
    record.version == deepanvil_core::conversation::SYSTEM_PROMPT_RECORD_VERSION
        && record.sections.iter().all(|section| {
            if section.name != "project instructions" || section.text.is_none() {
                return true;
            }
            let Some(scope) = &section.instruction_scope else {
                return false;
            };
            scope.sources.is_empty()
                || ((scope.cwd == active_cwd
                    || deepanvil_core::config::folder_trust::is_trusted(active_cwd))
                    && {
                        let loaded = loaded_sources.entry(scope.cwd.clone()).or_insert_with(|| {
                            crate::instructions::load_for_cwd_or_default(&scope.cwd)
                                .scope(&scope.cwd)
                                .sources
                        });
                        scope
                            .sources
                            .iter()
                            .all(|source| loaded.binary_search(source).is_ok())
                    })
        })
}

pub(crate) fn leading_prompt_matches_sections(
    message: &Message,
    record: &deepanvil_core::conversation::SystemPromptRecord,
) -> bool {
    if record.update || record.sections.is_empty() {
        return false;
    }
    let mut names = std::collections::HashSet::new();
    if !record
        .sections
        .iter()
        .all(|section| section.text.is_some() && names.insert(&section.name))
    {
        return false;
    }
    let reconstructed = record
        .sections
        .iter()
        .filter_map(|section| section.text.as_deref())
        .collect::<String>();
    message.content_str() == Some(reconstructed.as_str())
}

fn restore_fragment_batch(
    message: Message,
    index: usize,
    last_redactions: &HashMap<String, usize>,
) -> Option<Message> {
    let Message::System {
        content,
        context_fragments,
        ..
    } = &message
    else {
        return Some(message);
    };
    let keep = |change: &deepanvil_core::conversation::ContextFragmentChange| {
        last_redactions
            .get(&change.id)
            .is_none_or(|redacted_at| *redacted_at < index)
    };
    if context_fragments.iter().all(keep) {
        return Some(message);
    }
    let mut restored = String::new();
    let mut changes = Vec::new();
    for change in context_fragments.iter().filter(|change| keep(change)) {
        let text = content.get(change.span.clone()?)?;
        if !restored.is_empty() {
            restored.push_str("\n\n");
        }
        let start = restored.len();
        restored.push_str(text);
        let mut change = change.clone();
        change.span = Some(start..restored.len());
        changes.push(change);
    }
    (!changes.is_empty()).then(|| Message::context_fragment_batch(restored, changes))
}

pub(crate) fn instruction_fragments_can_replay(message: &Message, cwd: &Path) -> bool {
    let Message::System {
        context_fragments, ..
    } = message
    else {
        return true;
    };
    context_fragments
        .iter()
        .all(|change| match change.id.as_str() {
            crate::instructions::NESTED_CONTEXT if change.digest.is_some() || change.redacted => {
                change
                    .instruction_scope
                    .as_ref()
                    .is_some_and(|scope| crate::instructions::nested_scope_is_loaded(scope, cwd))
            }
            deepanvil_core::conversation::SKILLS_CONTEXT_FRAGMENT_ID
                if change.digest.is_some() || change.redacted =>
            {
                change
                    .instruction_scope
                    .as_ref()
                    .is_some_and(|scope| crate::skill_context::catalog_scope_is_loaded(scope, cwd))
            }
            _ => true,
        })
}

fn replay_compactions_for_resume(
    messages: &[Message],
    compactions: &[CompactionRecord],
    summaries: &[ContextSummaryRecord],
) -> Vec<Message> {
    let mut summarized_compactions = HashMap::<(usize, usize), usize>::new();
    for summary in summaries {
        *summarized_compactions
            .entry((summary.before_messages, summary.after_messages))
            .or_default() += 1;
    }
    let mut restored = messages.to_vec();
    for compaction in compactions {
        let has_remote_summary = summarized_compactions
            .get_mut(&(compaction.before_messages, compaction.after_messages))
            .is_some_and(|remaining| {
                if *remaining == 0 {
                    return false;
                }
                *remaining -= 1;
                true
            });
        restored = replay_compaction_for_resume(restored, compaction, has_remote_summary);
    }
    restored
}

fn replay_compaction_for_resume(
    messages: Vec<Message>,
    compaction: &CompactionRecord,
    has_remote_summary: bool,
) -> Vec<Message> {
    if compaction.before_messages == 0
        || compaction.after_messages >= compaction.before_messages
        || messages.len() < compaction.before_messages
    {
        return messages;
    }

    let prefix = &messages[..compaction.before_messages];
    let suffix = &messages[compaction.before_messages..];
    let system = prefix
        .iter()
        .find(|message| matches!(message, Message::System { .. }))
        .cloned();
    let pinned: Vec<Message> = prefix
        .iter()
        .filter(|message| !matches!(message, Message::System { .. }) && message.is_pinned())
        .cloned()
        .collect();

    let structural_messages = usize::from(system.is_some()) + usize::from(!has_remote_summary);
    let retained_non_system = compaction
        .after_messages
        .saturating_sub(structural_messages);
    let retained_tail = retained_non_system.saturating_sub(pinned.len());
    let mut tail: Vec<Message> = prefix
        .iter()
        .filter(|message| !matches!(message, Message::System { .. }) && !message.is_pinned())
        .rev()
        .take(retained_tail)
        .cloned()
        .collect();
    tail.reverse();

    let mut replayed = Vec::with_capacity(
        usize::from(system.is_some()) + pinned.len() + tail.len() + suffix.len(),
    );
    if let Some(system) = system {
        replayed.push(system);
    }
    replayed.extend(pinned);
    replayed.extend(tail);
    replayed.extend_from_slice(suffix);
    replayed
}

pub fn create_meta(cwd: &Path, provider: &str, model: Option<String>, prompt: &str) -> SessionMeta {
    let now = Utc::now();
    SessionMeta {
        schema_version: SESSION_SCHEMA_VERSION,
        session_id: Uuid::new_v4().to_string(),
        cwd: cwd.display().to_string(),
        provider: provider.to_string(),
        model,
        title: title_from_prompt(prompt),
        created_at: now,
        parent_id: None,
        agent_scope: None,
        forked: false,
        approval_mode: None,
        active_permission_profile: None,
        runtime_workspace_roots: vec![cwd.to_path_buf()],
        permission_rules: PermissionRules::default(),
        additional_working_directories: Vec::new(),
        metadata_writable_directories: Vec::new(),
        network_domain_permissions: Default::default(),
        additional_fields: Default::default(),
    }
}

pub fn create_fork_meta(
    cwd: &Path,
    provider: &str,
    model: Option<String>,
    prompt: &str,
    parent_id: String,
) -> SessionMeta {
    let mut meta = create_meta(cwd, provider, model, prompt);
    meta.parent_id = Some(parent_id);
    meta.forked = true;
    meta
}

pub(crate) fn session_path(session_id: &str, timestamp: DateTime<Utc>) -> io::Result<PathBuf> {
    let path = prospective_session_path(session_id, timestamp);
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    Ok(path)
}

pub(crate) fn prospective_session_path(session_id: &str, timestamp: DateTime<Utc>) -> PathBuf {
    let dir = sessions_dir()
        .join(format!("{:04}", timestamp.year()))
        .join(format!("{:02}", timestamp.month()))
        .join(format!("{:02}", timestamp.day()));
    dir.join(format!(
        "session-{}-{}.jsonl",
        timestamp.format("%Y-%m-%dT%H-%M-%S"),
        session_id
    ))
}

/// A conversation's title as its first prompt gives it: the prompt on one
/// line, cut at 80 characters.
pub fn title_from_prompt(prompt: &str) -> String {
    let normalized = prompt.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.is_empty() {
        return "(empty prompt)".to_string();
    }
    const MAX_CHARS: usize = 80;
    let mut title: String = normalized.chars().take(MAX_CHARS).collect();
    if normalized.chars().count() > MAX_CHARS {
        title.push_str("...");
    }
    title
}

#[cfg(test)]
mod tests {
    use super::*;
    use deepanvil_core::approval_types::ActionKind;
    use deepanvil_core::conversation::RawToolCall;
    use deepanvil_core::event_schema::{
        EVENT_SEQUENCE_RESERVATION_SIZE, EventEnvelope, EventPublicationStore, EventType,
    };

    /// Points DEEPANVIL_HOME resolution at an exclusive never-removed subdirectory
    /// of the process-wide isolated home for the duration of `body`. The
    /// override is a thread-local (never the environment), so concurrent
    /// tests keep resolving the process-wide home.
    fn with_isolated_home<T>(body: impl FnOnce() -> T) -> T {
        let home = isolated_test_deepanvil_home_subdir("history-test");
        super::with_test_deepanvil_home(&home, |_| body())
    }
    use deepanvil_core::plan_types::{PlanItem, PlanStatus};
    use deepanvil_core::thread_identity::TurnId;
    use deepanvil_core::tool_types::{
        ToolName, ToolRequest, ToolResult, ToolStatus, ToolTerminalSource,
    };

    #[test]
    fn title_from_prompt_normalizes_whitespace_and_truncates() {
        assert_eq!(title_from_prompt(" hello\nworld "), "hello world");
        assert_eq!(title_from_prompt("   "), "(empty prompt)");
        assert!(title_from_prompt(&"x".repeat(100)).ends_with("..."));
    }

    #[test]
    fn test_env_lock_recovers_after_poisoned_test_panic() {
        static LOCAL_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

        let poisoned = std::thread::spawn(|| {
            let _guard = recover_test_lock(&LOCAL_LOCK);
            panic!("poison a test lock");
        })
        .join();
        assert!(poisoned.is_err());

        drop(recover_test_lock(&LOCAL_LOCK));
    }

    #[test]
    fn writer_persists_compaction_records() {
        let result = with_isolated_home(|| {
            let cwd = std::env::current_dir()?;
            let mut writer = SessionWriter::start(&cwd, "mock", None, "compact me")?;
            writer.append_compaction(42, 7)?;
            writer.append_summary(42, 7, "important facts")?;
            let transcript = load_session("latest")?;
            assert_eq!(transcript.compactions.len(), 1);
            assert_eq!(transcript.compactions[0].before_messages, 42);
            assert_eq!(transcript.compactions[0].after_messages, 7);
            assert_eq!(transcript.summaries.len(), 1);
            assert_eq!(transcript.summaries[0].summary, "important facts");
            Ok::<(), io::Error>(())
        });
        result.expect("compaction record persisted");
    }

    #[test]
    fn event_publication_state_survives_rewrite_compression_and_restore() {
        let result = with_isolated_home(|| {
            let cwd = std::env::current_dir()?;
            let writer = SessionWriter::start(&cwd, "mock", None, "durable sequence")?;
            let session_id = load_session("latest")?.meta.session_id;
            writer.reserve_through(EVENT_SEQUENCE_RESERVATION_SIZE)?;
            let semantic_event = EventEnvelope {
                version: deepanvil_core::event_schema::EVENT_SCHEMA_VERSION.to_string(),
                run_id: session_id.clone(),
                seq: 7,
                timestamp_ms: 77,
                event_type: EventType::Error,
                payload: serde_json::json!({ "message": "durable semantic event" }),
            };
            writer.append_semantic_event(&semantic_event)?;

            rename_session(&session_id, "rewritten durable sequence")?;
            let rewritten = load_session(&session_id)?;
            assert_eq!(rewritten.next_event_seq, EVENT_SEQUENCE_RESERVATION_SIZE);
            assert_eq!(
                rewritten.semantic_events.as_slice(),
                std::slice::from_ref(&semantic_event)
            );

            let compressed_path = compress_session(&session_id)?;
            assert_eq!(
                compressed_path
                    .extension()
                    .and_then(|extension| extension.to_str()),
                Some("zst")
            );
            let compressed = load_session(&session_id)?;
            assert_eq!(compressed.next_event_seq, EVENT_SEQUENCE_RESERVATION_SIZE);
            assert_eq!(compressed.meta.title, "rewritten durable sequence");
            assert_eq!(
                compressed.semantic_events.as_slice(),
                std::slice::from_ref(&semantic_event)
            );

            SessionWriter::append_to_existing(compressed.path.clone())?;
            let restored = load_session(&session_id)?;
            assert_eq!(
                restored
                    .path
                    .extension()
                    .and_then(|extension| extension.to_str()),
                Some("jsonl")
            );
            assert_eq!(restored.next_event_seq, EVENT_SEQUENCE_RESERVATION_SIZE);
            assert_eq!(restored.semantic_events, [semantic_event]);
            Ok::<(), io::Error>(())
        });
