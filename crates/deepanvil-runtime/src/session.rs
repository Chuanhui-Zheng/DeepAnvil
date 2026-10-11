use std::time::{SystemTime, UNIX_EPOCH};

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};

use deepanvil_core::config::{HistoryMode, RunConfig};
use deepanvil_core::conversation::{
    Conversation, Message, REPEAT_TOOL_REMINDER_PREFIX, assistant_message_has_payload,
    is_internal_image_analysis,
};
use deepanvil_core::cost_types::UsageTotals;
use deepanvil_core::event_schema::EventFactory;
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::hook_types::HookEvent;
use deepanvil_core::subagent_types::SubagentType;
use deepanvil_core::task_types::TaskStatus;
use deepanvil_core::thread_item_projection::CompletedModelResponse;
use deepanvil_core::tool_types::{
    ToolInvocationStarted, ToolName, ToolRequest, ToolResult, ToolStatus, ToolTerminal,
    ToolTerminalSource,
};
use deepanvil_mcp::McpRegistry;

use crate::agent_common;
use crate::cost::CostTracker;
use crate::hooks::{HookContext, HookRunner, conversation_with_hook_context};
use crate::instructions::{self, ProjectInstructions};
use crate::memory::{self, MemoryBlock};
use crate::tasks::TaskRegistry;
use crate::thread_store::{
    SessionMeta, SessionStore, SessionTranscript, SessionWriter, StoredConversationRecord,
    ThreadStore,
};

const INTERRUPTED_RESUME_HINT: &str = "Previous turn was interrupted; existing workspace edits remain. Inspect git diff before continuing.";

pub fn new_run_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    format!("run-{nanos}-{}", uuid::Uuid::new_v4())
}

/// The logical turn boundary survives provider suspension and generation changes.
#[derive(Clone)]
pub(crate) struct TurnStart {
    pub(crate) message_index: usize,
    pub(crate) file_write_baseline: HashMap<String, u64>,
    pub(crate) workspace_baseline: crate::workspace_observation::Snapshot,
}

pub struct InteractiveSession {
    store: SessionStore,
    pub(crate) workspace_read_root: PathBuf,
    pub(crate) user_workflow_directory: Option<PathBuf>,
    conversation: Conversation,
    writer: Option<SessionWriter>,
    deferred_resume_updates: Option<Vec<Message>>,
    session_id: Option<String>,
    completion_error: Option<String>,
    instructions: ProjectInstructions,
    cost_tracker: CostTracker,
    usage_baseline: UsageTotals,
    mcp_registry: McpRegistry,
    hooks: HookRunner,
    memory: MemoryBlock,
    auto_memory_worker: Option<memory::AutomaticMemoryWorker>,
    turn_starts: HashMap<String, TurnStart>,
    completion_context: Option<serde_json::Value>,
    history_requested: bool,
    task_registry: TaskRegistry,
    last_manual_compaction: Option<ManualCompactionOutcome>,
    runtime_extensions: Option<std::sync::Arc<crate::extension::ExtensionData>>,
}

fn persist_resume_prompt_updates(writer: &mut SessionWriter, updates: &[Message]) {
    for update in updates {
        if let Err(error) = writer.append_message(update) {
            eprintln!("deepanvil: warning: history write failed: {error}");
            writer.mark_degraded();
            break;
        }
    }
}

fn load_resumed_conversation(
    transcript: &SessionTranscript,
    system_prompt: String,
    cwd: &Path,
) -> Conversation {
    let mut conversation =
        crate::history::resume_conversation_in_cwd(transcript, system_prompt, cwd);
    conversation.strip_legacy_pinned_volatile();
    conversation.strip_legacy_summary_messages();
    conversation.unpin_delivered_notices();
    crate::instructions::refresh_nested_instructions(&mut conversation, cwd);
    conversation
}

pub(crate) struct InteractiveSessionRuntimeParts<'a> {
    pub conversation: &'a mut Conversation,
    pub writer: Option<&'a mut SessionWriter>,
    pub recorded: bool,
    pub instructions: &'a ProjectInstructions,
    pub cost_tracker: &'a mut CostTracker,
    pub mcp_registry: &'a McpRegistry,
    pub hooks: &'a HookRunner,
    pub memory: &'a MemoryBlock,
    pub task_registry: &'a TaskRegistry,
}

#[derive(Clone, Debug)]
pub(crate) struct ManualCompactionOutcome {
    pub before: Conversation,
    pub after: Conversation,
    pub strategy: &'static str,
    pub observation: deepanvil_provider::context::CompactionObservation,
    pub usage: Option<UsageTotals>,
}

#[derive(Clone, Debug)]
pub(crate) struct ManualCompactionPersistenceIdentity {
    pub operation_id: crate::runtime_surface::SurfaceOperationId,
    pub snapshot_id: String,
}

pub(crate) fn record_tool_result_for_agent(
    conversation: &mut Conversation,
    history_writer: Option<&mut SessionWriter>,
    result: &ToolResult,
    emit_deltas: bool,
) -> io::Result<bool> {
    let result_content = agent_common::format_tool_result_for_model(result);
    let message = Message::Tool {
        tool_call_id: result.id.clone(),
        content: result_content.clone(),
        images: result.images.clone(),
        terminal: Some(result.terminal().clone()),
        pinned: false,
    };
    conversation.add_tool_result_with_terminal(result, result_content);
    crate::instructions::queue_tool_touches(conversation, result);
    let reminders = settled_repeat_tool_reminders(conversation);
    let reminder_messages = reminders
        .iter()
        .cloned()
        .map(Message::system)
        .collect::<Vec<_>>();
    conversation
        .messages
        .extend(reminder_messages.iter().cloned());
    // Persistence is a durability concern, not an execution concern: a broken
    // transcript must not stop the tool turn. The item is already in memory, so
    // record the failure, mark the writer degraded, and let the turn continue.
    if emit_deltas
        && let Some(writer) = history_writer
        && let Err(error) = writer.append_message(&message).and_then(|()| {
            for reminder in &reminder_messages {
                writer.append_message(reminder)?;
            }
            Ok(())
        })
    {
        tracing::warn!(
            path = %writer.path().display(),
            %error,
            "session history write failed; continuing with an in-memory tool result"
        );
        eprintln!(
            "deepanvil: warning: session history write failed ({}); continuing in degraded mode: {error}",
            writer.path().display()
        );
        writer.mark_degraded();
        return Ok(false);
    }
    Ok(true)
}

fn settled_repeat_tool_reminders(conversation: &mut Conversation) -> Vec<String> {
    fn is_poll(name: &str) -> bool {
        matches!(name, "task_wait" | "task_read_output" | "task_list")
    }

    fn finished(terminal: &ToolTerminal) -> bool {
        terminal.source == ToolTerminalSource::Observed
            && terminal.started != ToolInvocationStarted::No
            && matches!(terminal.status, ToolStatus::Completed | ToolStatus::Failed)
    }

    fn canonical_arguments(arguments: &str) -> String {
        match serde_json::from_str::<serde_json::Value>(arguments) {
            Ok(mut value) => {
                value.sort_all_objects();
                value.to_string()
            }
            Err(_) => arguments.to_owned(),
        }
    }

    // Reconstruct only the streak that can still produce a reminder. The
    // transcript already gives each thread its own call order and user boundary.
    let Some((calls, results)) = settled_tool_group(&conversation.messages) else {
        return Vec::new();
    };
    let mut reminders = Vec::new();
    for call in calls {
        if is_poll(&call.function_name) {
            continue;
        }
        let Some(result) = results
            .iter()
            .find(|(id, _)| id == &call.id)
            .map(|(_, result)| result)
        else {
            continue;
        };
        if !finished(result) {
            continue;
        }
        let arguments = canonical_arguments(&call.arguments);
        let streak = match conversation.repeat_tool_streak.as_mut() {
            Some(streak)
                if streak.tool_name == call.function_name && streak.arguments == arguments =>
            {
                streak.count = streak.count.saturating_add(1);
                streak
            }
            _ => {
                conversation.repeat_tool_streak = Some(deepanvil_core::conversation::RepeatToolStreak {
                    tool_name: call.function_name.clone(),
                    arguments: arguments.clone(),
                    count: 1,
                });
                conversation
                    .repeat_tool_streak
                    .as_mut()
                    .expect("streak set")
            }
        };
        if matches!(streak.count, 3 | 5 | 8) {
            let mut reminder = format!(
                "{REPEAT_TOOL_REMINDER_PREFIX}{} with the same arguments {} times in a row. The result will not change; use what you already have, change the arguments, or try a different approach.",
                streak.tool_name, streak.count
            );
            if streak.count > 3 {
                reminder.push_str(" Arguments: ");
                reminder.extend(streak.arguments.chars().take(300));
            }
            reminders.push(reminder);
        }
    }
    reminders
}

fn settled_tool_group(
    messages: &[Message],
) -> Option<(
    Vec<deepanvil_core::conversation::RawToolCall>,
    Vec<(String, deepanvil_core::tool_types::ToolTerminal)>,
)> {
    let assistant_index = messages.iter().rposition(|message| {
        matches!(message, Message::Assistant { tool_calls, .. } if !tool_calls.is_empty())
    })?;
    let Message::Assistant { tool_calls, .. } = &messages[assistant_index] else {
        unreachable!();
    };
    let mut results = Vec::new();
    for message in &messages[assistant_index + 1..] {
        match message {
            Message::Tool {
                tool_call_id,
                terminal: Some(terminal),
                ..
            } => results.push((tool_call_id.clone(), terminal.clone())),
            _ => break,
        }
    }
    if tool_calls
        .iter()
        .any(|call| !results.iter().any(|(id, _)| id == &call.id))
    {
        return None;
    }
    Some((tool_calls.clone(), results))
}

pub(crate) fn repeat_tool_streak_from_history(
    messages: &[Message],
) -> Option<deepanvil_core::conversation::RepeatToolStreak> {
    fn canonical_arguments(arguments: &str) -> String {
        match serde_json::from_str::<serde_json::Value>(arguments) {
            Ok(mut value) => {
                value.sort_all_objects();
                value.to_string()
            }
            Err(_) => arguments.to_owned(),
        }
    }

    let mut streak: Option<deepanvil_core::conversation::RepeatToolStreak> = None;
    let mut index = 0;
    while index < messages.len() {
        match &messages[index] {
            Message::User {
                content, images, ..
            } if !images.is_empty() || !is_internal_image_analysis(content) => {
                streak = None;
                index += 1;
            }
            Message::Assistant { tool_calls, .. } if !tool_calls.is_empty() => {
                let Some((calls, results)) = settled_tool_group(&messages[index..]) else {
                    break;
                };
                for call in calls {
                    if matches!(
                        call.function_name.as_str(),
                        "task_wait" | "task_read_output" | "task_list"
                    ) {
                        continue;
                    }
                    let Some((_, terminal)) = results.iter().find(|(id, _)| id == &call.id) else {
                        continue;
                    };
                    if terminal.source != ToolTerminalSource::Observed
                        || terminal.started == ToolInvocationStarted::No
                        || !matches!(terminal.status, ToolStatus::Completed | ToolStatus::Failed)
                    {
                        continue;
                    }
                    let arguments = canonical_arguments(&call.arguments);
                    match streak.as_mut() {
                        Some(streak)
                            if streak.tool_name == call.function_name
                                && streak.arguments == arguments =>
                        {
                            streak.count = streak.count.saturating_add(1);
                        }
                        _ => {
                            streak = Some(deepanvil_core::conversation::RepeatToolStreak {
                                tool_name: call.function_name,
                                arguments,
                                count: 1,
                            });
                        }
                    }
                }
                index += 1 + results.len();
            }
            _ => index += 1,
        }
    }
    streak
}

pub(crate) fn record_assistant_response_for_agent<W: io::Write>(
    conversation: &mut Conversation,
    response: &CompletedModelResponse,
    emit_deltas: bool,
    events: &mut EventFactory,
    sink: &mut EventSink<W>,
) -> io::Result<()> {
    if !assistant_message_has_payload(response.assistant_content.as_deref(), &response.tool_calls) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "assistant response did not contain content or tool calls",
        ));
    }
    if emit_deltas && let Err(error) = sink.emit(events.model_response_completed(response)) {
        // As with tool results, the assistant turn is live state first. A
        // failed event/session append must not prevent it from entering the
        // conversation; the caller's semantic persistence boundary still
        // reports its own failures separately.
        tracing::warn!(%error, "assistant response event write failed; keeping the in-memory response");
        eprintln!(
            "deepanvil: warning: assistant response event write failed; keeping the in-memory response: {error}"
        );
    }
    conversation.internal_context.note_assistant_turn();
    conversation.messages.push(response.assistant_message());
    Ok(())
}

pub(crate) fn bootstrap_agent_conversation(
    resumed: Option<&SessionTranscript>,
    system_prompt: Message,
    cwd: &Path,
    prompt: &str,
) -> Conversation {
    let mut conversation = if let Some(resumed) = resumed {
        let mut conv = crate::history::resume_conversation_in_cwd(
            resumed,
            system_prompt.content_str().unwrap_or_default().to_owned(),
            cwd,
        );
        conv.strip_legacy_pinned_volatile();
        conv.strip_legacy_summary_messages();
        conv.unpin_delivered_notices();
        crate::instructions::refresh_nested_instructions(&mut conv, cwd);
        conv
    } else {
        let mut conversation = Conversation::new();
        conversation.messages.push(system_prompt);
        conversation
    };
    if resumed.and_then(|transcript| transcript.completion_status.as_deref()) == Some("interrupted")
        && prompt.trim() != "/exit"
    {
        conversation.replace_runtime_context(Some(INTERRUPTED_RESUME_HINT.to_string()));
    }
    crate::skill_context::refresh_catalog(&mut conversation, cwd);
    conversation.add_user(prompt.to_string());
    crate::skill_context::append_mentions(&mut conversation, None, cwd, prompt, None)
        .expect("appending skill context without a writer cannot fail");
    conversation
}

pub(crate) fn bootstrap_agent_conversation_for_loop(
    cwd: &Path,
    prompt: &str,
    subagent_depth: u32,
    subagent_type: &SubagentType,
    instructions: &ProjectInstructions,
    config: &RunConfig,
    memory: &MemoryBlock,
    allowed_tools: Option<&[String]>,
) -> Conversation {
    let system_prompt = agent_common::build_agent_system_prompt_sections(
        cwd,
        config,
        subagent_depth,
        subagent_type,
        Some(instructions),
        Some(memory),
        allowed_tools,
    );
    bootstrap_agent_conversation(None, system_prompt.into_message(), cwd, prompt)
}

pub(crate) fn record_plan_state_for_agent(
    conversation: &mut Conversation,
    history_writer: Option<&mut SessionWriter>,
    tool_request: &ToolRequest,
    result: &ToolResult,
) {
    if tool_request.name != ToolName::UpdatePlan || result.status != ToolStatus::Completed {
        return;
    }

    if let Ok(update) = deepanvil_tools::update_plan::parse_args(tool_request) {
        conversation.replace_plan_state(deepanvil_tools::update_plan::format_context_message(&update));
        if let Some(writer) = history_writer {
            let _ = writer.append_plan_state(update.explanation, update.plan);
        }
    }
}

impl InteractiveSession {
    /// Shared by hosted threads and the public session turn entry points.
    pub(crate) fn runtime_extensions(
        &mut self,
        id: &str,
    ) -> std::sync::Arc<crate::extension::ExtensionData> {
        self.runtime_extensions
            .get_or_insert_with(|| std::sync::Arc::new(crate::extension::ExtensionData::new(id)))
            .clone()
    }

    pub fn new_with_preloaded(
        config: &RunConfig,
        prompt_for_title: &str,
        preloaded: Option<SessionTranscript>,
    ) -> io::Result<Self> {
        let mcp_registry =
            deepanvil_mcp::initialize_registry(&config.mcp_servers, config.mcp_credentials_path.clone());
        mcp_registry.wait_for_startup(&|| false);
        Self::new_with_preloaded_and_mcp_registry(config, prompt_for_title, preloaded, mcp_registry)
    }

    pub fn new_with_preloaded_and_mcp_registry(
        config: &RunConfig,
        prompt_for_title: &str,
        preloaded: Option<SessionTranscript>,
        mcp_registry: McpRegistry,
    ) -> io::Result<Self> {
        Self::new_with_prepared_history(config, prompt_for_title, preloaded, mcp_registry, None)
    }

    pub(crate) fn new_with_prepared_history(
        config: &RunConfig,
        prompt_for_title: &str,
        preloaded: Option<SessionTranscript>,
        mcp_registry: McpRegistry,
        prepared_record_meta: Option<SessionMeta>,
    ) -> io::Result<Self> {
        Self::new_with_prepared_history_and_runtime_id(
            config,
            prompt_for_title,
            preloaded,
            mcp_registry,
            prepared_record_meta,
            None,
            false,
        )
    }

    pub(crate) fn new_with_prepared_history_and_runtime_id(
        config: &RunConfig,
        prompt_for_title: &str,
        preloaded: Option<SessionTranscript>,
        mcp_registry: McpRegistry,
        prepared_record_meta: Option<SessionMeta>,
        runtime_thread_id: Option<String>,
        defer_resume_writes: bool,
    ) -> io::Result<Self> {
        crate::pricing::refresh::ensure_background_refresh(config.pricing_refresh);
        // Like build_run_config (also used by detached workers), install the
        // user-config map for callers that supply a RunConfig directly.
        crate::pricing::book::set_user_overrides(crate::pricing::rates_from_overrides(
            &config.model.price_overrides(),
        ));
        let cwd = config
            .cwd
            .clone()
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
        let workspace_read_root = match &config.tools.workspace_read_root {
            Some(root) => root.clone(),
            None => cwd.canonicalize()?,
        };
        let user_workflow_directory = config
            .workflows
            .user_directory
            .clone()
            .or_else(crate::command::config::user_workflow_directory);
        let store = SessionStore::new();
        let instructions = instructions::load_for_cwd_or_default(&cwd);
        let memory = memory::load_for_cwd(&cwd, config.agent_memory);
        let hooks = HookRunner::new_with_capabilities(
            config.hooks.clone(),
            deepanvil_core::capability::CapabilitySet::for_approval_mode(config.approval_mode),
        );
        let sections = agent_common::build_agent_system_prompt_sections(
            &cwd,
            config,
            0,
            &SubagentType::General,
            Some(&instructions),
            Some(&memory),
            None,
        );
        let system_prompt = sections.render();
        let current_prompt = sections.into_message();
        let (mut conversation, loaded_transcript) = match &config.history_mode {
            HistoryMode::Resume(selector) | HistoryMode::Fork(selector) => {
                let transcript = match preloaded {
                    Some(t) => t,
                    None => store.load_session(selector)?,
                };
                let conv = load_resumed_conversation(&transcript, system_prompt, &cwd);
                (conv, Some(transcript))
            }
            HistoryMode::ResumeAt {
                selector,
                resume_at,
            } => {
                let transcript = match preloaded {
                    Some(t) => t,
                    None => store.load_session(selector)?,
                };
                // Restore only the durable message boundary: records after the
                // requested conversation item id (including uncommitted tool
                // calls) are not replayed to the model.
                let transcript =
                    crate::thread_store::truncate_transcript_at_boundary(&transcript, resume_at)?;
                let conv = load_resumed_conversation(&transcript, system_prompt, &cwd);
                (conv, Some(transcript))
            }
            HistoryMode::Record | HistoryMode::Disabled => {
                let mut conversation = Conversation::new();
                conversation.messages.push(current_prompt.clone());
                (conversation, None)
            }
        };
        let lead = &mut conversation.messages[0];
        if matches!(config.history_mode, HistoryMode::Fork(_))
            && lead.system_prompt_record().is_none()
        {
            *lead = current_prompt.clone();
        }
        if loaded_transcript.is_some()
            && (lead.content_str() != current_prompt.content_str()
                || lead.system_prompt_record() != current_prompt.system_prompt_record())
        {
            conversation.compaction_system_prompt = Some(current_prompt.clone());
        }
        let resume_boundary = match &config.history_mode {
            HistoryMode::ResumeAt { resume_at, .. } => Some(resume_at.as_str()),
            _ => None,
        };
        let prompt_updates = crate::system_prompt::section_updates(
            &conversation.messages,
            &current_prompt,
            resume_boundary,
        );
        if !defer_resume_writes {
            conversation.messages.extend(prompt_updates.iter().cloned());
        }
        let usage_baseline = if matches!(
            config.history_mode,
            HistoryMode::Resume(_) | HistoryMode::ResumeAt { .. }
        ) {
            loaded_transcript
                .as_ref()
                .and_then(|transcript| transcript.usage)
                .unwrap_or_default()
        } else {
            UsageTotals::default()
        };
        let mut session_id = None;
        let mut deferred_resume_updates = None;
        let writer = match &config.history_mode {
            HistoryMode::Disabled => None,
            // Resume continues the original thread: keep its session id and
            // append future items to the existing transcript file. Only Fork
            // mints a new session id.
            HistoryMode::Resume(_) | HistoryMode::ResumeAt { .. } => match loaded_transcript {
                Some(transcript) => {
                    let thread_session_id = transcript.meta.session_id.clone();
                    let writer = if defer_resume_writes {
                        SessionWriter::open_for_runtime_resume(transcript.path)
                    } else {
                        SessionWriter::append_to_existing(transcript.path)
                    };
                    match writer {
                        Ok(mut writer) => {
                            session_id = Some(thread_session_id);
                            if defer_resume_writes {
                                deferred_resume_updates = Some(prompt_updates);
                            } else {
                                persist_resume_prompt_updates(&mut writer, &prompt_updates);
                            }
                            Some(writer)
                        }
                        Err(error) => {
                            eprintln!("deepanvil: warning: failed to reopen history: {error}");
                            None
                        }
                    }
                }
                None => None,
            },
            HistoryMode::Record => {
                if let Some(meta) = prepared_record_meta {
                    session_id = Some(meta.session_id.clone());
                    start_writer_with_messages(&store, meta, &conversation)
                } else {
                    match store.create_live_thread_with_permissions(
                        &cwd,
                        config.provider.as_str(),
                        config.model.as_history_value(),
                        prompt_for_title,
                        config.active_permission_profile.clone(),
                        config.approval_mode,
                        config.permission_rules.clone(),
                        config.additional_working_directories.clone(),
                    ) {
                        Ok(mut thread) => {
                            if let Err(error) = thread.append_items(&conversation.messages) {
                                eprintln!("deepanvil: warning: history write failed: {error}");
                                None
                            } else {
                                let (thread_id, writer) = thread.into_thread_id_and_writer();
                                session_id = Some(thread_id);
                                Some(writer)
                            }
                        }
                        Err(error) => {
                            eprintln!("deepanvil: warning: failed to initialize history: {error}");
                            None
                        }
                    }
                }
            }
            HistoryMode::Fork(_) => {
                let meta = prepared_record_meta.unwrap_or_else(|| {
                    let parent_id = loaded_transcript
                        .as_ref()
                        .map(|transcript| transcript.meta.session_id.clone())
                        .unwrap_or_default();
                    let mut meta = store.create_fork_meta(
                        &cwd,
                        config.provider.as_str(),
                        config.model.as_history_value(),
                        prompt_for_title,
                        parent_id,
                    );
                    meta.active_permission_profile = config.active_permission_profile.clone();
                    meta.approval_mode = Some(config.approval_mode);
                    meta.permission_rules = config.permission_rules.clone();
                    meta.additional_working_directories =
                        config.additional_working_directories.clone();
                    meta
                });
                let spill = crate::thread_store::spill::directory(&meta.session_id);
                if let Some(parent) = &meta.parent_id {
                    crate::thread_store::spill::carry_into_fork(
                        parent,
                        &meta.session_id,
                        &mut conversation,
                    );
                }
                session_id = Some(meta.session_id.clone());
                let writer = start_writer_with_messages(&store, meta, &conversation);
                if writer.is_none()
                    && let Err(error) = crate::thread_store::spill::remove(spill.as_deref())
                {
                    tracing::warn!(%error, "could not remove incomplete fork's saved tool results");
                }
                writer
            }
        };

        let mcp_registry = crate::mcp_startup::restore_tool_scope(mcp_registry, &conversation);

        let process_local_tasks = session_id.is_none() && runtime_thread_id.is_some();
        let task_session_id = session_id
            .clone()
            .or(runtime_thread_id)
            .unwrap_or_else(new_run_id);
        let task_registry = if process_local_tasks {
            TaskRegistry::new(task_session_id)
        } else if matches!(config.history_mode, HistoryMode::Resume(_)) {
            TaskRegistry::resume_for_cwd(task_session_id, &cwd)
        } else if matches!(config.history_mode, HistoryMode::ResumeAt { .. }) {
            TaskRegistry::attach_for_cwd(task_session_id, &cwd)
        } else {
            TaskRegistry::new_for_cwd(task_session_id, &cwd)
        }
        .with_spill_directory(writer.as_ref().and_then(|writer| {
            writer
                .session_id()
                .as_deref()
                .and_then(crate::thread_store::spill::directory)
        }));

        let auto_memory_worker = (config.auto_memory
            && !matches!(config.history_mode, HistoryMode::Disabled))
        .then(memory::AutomaticMemoryWorker::start)
        .flatten();
        let cost_tracker = CostTracker::new(None);
        let session = Self {
            store,
            workspace_read_root,
            user_workflow_directory,
            conversation,
            writer,
            deferred_resume_updates,
            session_id,
            completion_error: None,
            instructions,
            cost_tracker,
            usage_baseline,
            mcp_registry,
            hooks,
            memory,
            auto_memory_worker,
            turn_starts: HashMap::new(),
            completion_context: None,
            history_requested: !matches!(config.history_mode, HistoryMode::Disabled),
            task_registry,
            last_manual_compaction: None,
            runtime_extensions: None,
        };
        if let (Some(worker), Some(work)) = (
            session.auto_memory_worker.as_ref(),
            memory::automatic_memory_work_for_config(config, &cwd),
        ) {
            worker.wake(work);
        }
        Ok(session)
    }

    pub fn conversation(&self) -> &Conversation {
        &self.conversation
    }

    pub fn conversation_mut(&mut self) -> &mut Conversation {
        &mut self.conversation
    }

    pub(crate) fn take_manual_compaction_outcome(&mut self) -> Option<ManualCompactionOutcome> {
        self.last_manual_compaction.take()
    }

    pub(crate) fn manual_compaction_snapshot(
        &self,
        operation_id: &crate::runtime_surface::SurfaceOperationId,
    ) -> io::Result<Option<crate::thread_store::ManualCompactionDurableSnapshot>> {
        let Some(writer) = &self.writer else {
            return Ok(None);
        };
        crate::thread_store::read_manual_compaction_snapshot(writer.path(), operation_id)
    }

    pub fn writer_mut(&mut self) -> Option<&mut SessionWriter> {
        self.writer.as_mut()
    }

    pub(crate) fn append_runtime_resume_usage(&self) -> io::Result<()> {
        if let Some(writer) = self.writer.as_ref()
            && self.deferred_resume_updates.is_some()
        {
            writer.append_usage_baseline()?;
        }
        Ok(())
    }

    pub(crate) fn finish_runtime_resume(&mut self) -> io::Result<()> {
        if let (Some(writer), Some(updates)) =
            (&mut self.writer, self.deferred_resume_updates.take())
        {
            for update in &updates {
                writer.append_message(update)?;
            }
            self.conversation.messages.extend(updates);
        }
        Ok(())
    }

    pub(crate) fn reload_runtime_resume_history(&mut self, config: &RunConfig) -> io::Result<()> {
        let Some(path) = self.writer_path() else {
            return Ok(());
        };
        let transcript = match &config.history_mode {
            HistoryMode::ResumeAt { resume_at, .. } => {
                crate::thread_store::read_transcript_until(path, resume_at)?
            }
            _ => crate::thread_store::read_transcript(path)?,
        };
        let cwd = config
            .cwd
            .clone()
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
        let prompt = self
            .conversation
            .compaction_system_prompt
            .as_ref()
            .or_else(|| self.conversation.messages.first())
            .and_then(Message::content_str)
            .unwrap_or_default()
            .to_owned();
        let mut conversation = load_resumed_conversation(&transcript, prompt, &cwd);
        conversation.compaction_system_prompt = self.conversation.compaction_system_prompt.take();
        self.replace_conversation(conversation);
        self.mcp_registry =
            crate::mcp_startup::restore_tool_scope(self.mcp_registry.clone(), &self.conversation);
        Ok(())
    }

    /// Path of the live transcript, when this session is being recorded.
    pub(crate) fn writer_path(&self) -> Option<&Path> {
        self.writer.as_ref().map(SessionWriter::path)
    }

    pub(crate) fn unsaved_background_reply_ranges(
        &self,
    ) -> io::Result<Vec<std::ops::Range<usize>>> {
        self.writer.as_ref().map_or_else(
            || Ok(Vec::new()),
            |writer| writer.unsaved_background_reply_ranges(&self.conversation.messages),
        )
    }

    /// Durable session id of the live transcript, when known.
    pub(crate) fn transcript_session_id(&self) -> Option<String> {
        self.writer.as_ref().and_then(SessionWriter::session_id)
    }

    /// Replaces the in-memory conversation wholesale (a conversation rewind
    /// rebuilds it from the truncated transcript).
    pub(crate) fn replace_conversation(&mut self, conversation: Conversation) {
        self.conversation = conversation;
        self.turn_starts.clear();
    }

    /// Lists the rewindable user messages with their checkpoint statistics.
    pub(crate) fn rewind_checkpoints(
        &self,
    ) -> io::Result<Vec<deepanvil_core::rewind::RewindCheckpointView>> {
        crate::rewind::list_checkpoints(self)
    }

    /// Restores files and/or the conversation to the submission boundary of
    /// `target_message_id`. `dry_run` computes and returns the plan only.
    ///
    /// `config` supplies the provider settings the summarize modes use for
    /// their one summarizer request.
    pub(crate) fn rewind_to_checkpoint(
        &mut self,
        config: &RunConfig,
        target_message_id: &str,
        mode: deepanvil_core::rewind::RewindMode,
        dry_run: bool,
    ) -> io::Result<deepanvil_core::rewind::RewindOutcome> {
        crate::rewind::apply_rewind(self, config, target_message_id, mode, dry_run)
    }

    pub(crate) fn conversation_records(&self) -> Option<Vec<StoredConversationRecord>> {
        self.writer
            .as_ref()
            .map(SessionWriter::conversation_records)
    }

    pub(crate) fn history_requested(&self) -> bool {
        self.history_requested
    }

    #[cfg(test)]
    pub(crate) fn history_recording(&self) -> bool {
        self.writer.is_some()
    }

    pub fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    pub(crate) fn event_publication_store(&self) -> Option<(u64, SessionWriter)> {
        self.writer
            .as_ref()
            .cloned()
            .map(|writer| (writer.next_event_seq(), writer))
    }

    pub(crate) fn surface_commit_path(&self) -> Option<std::path::PathBuf> {
        self.writer
            .as_ref()
            .map(|writer| writer.path().to_path_buf())
    }

    pub fn completion_error(&self) -> Option<&str> {
        self.completion_error.as_deref()
    }

    pub fn store(&self) -> &SessionStore {
        &self.store
    }

    pub fn instructions(&self) -> &ProjectInstructions {
        &self.instructions
    }

    pub fn cost_tracker(&self) -> &CostTracker {
        &self.cost_tracker
    }

    pub fn cost_tracker_mut(&mut self) -> &mut CostTracker {
        &mut self.cost_tracker
    }

    pub fn usage_totals(&self) -> UsageTotals {
        self.cost_tracker.totals()
    }

    pub fn aggregate_usage_totals(&self) -> UsageTotals {
        self.usage_baseline.plus(self.cost_tracker.totals())
    }

    pub fn mcp_registry(&self) -> &McpRegistry {
        &self.mcp_registry
    }

    pub fn hooks(&self) -> &HookRunner {
        &self.hooks
    }

    pub fn memory(&self) -> &MemoryBlock {
        &self.memory
    }

    pub(crate) fn enqueue_automatic_memory_turn(
        &mut self,
        config: &RunConfig,
        cwd: &Path,
        memory_start: usize,
        turn_id: &str,
        cancel: &deepanvil_core::cancel::CancelToken,
    ) -> Result<(), String> {
        let Some(session_id) = self.session_id.as_deref() else {
            return Ok(());
        };
        let Some(worker) = self.auto_memory_worker.as_ref() else {
            return Ok(());
        };
        let messages = self.automatic_memory_turn_messages(memory_start, turn_id);
        let Some(work) = memory::enqueue_automatic_memory_turn(
            config, cwd, &messages, turn_id, session_id, cancel,
        )?
        else {
            return Ok(());
        };
        worker.wake(work);
        Ok(())
    }

    fn automatic_memory_turn_messages(&self, memory_start: usize, turn_id: &str) -> Vec<Message> {
        let durable_messages = self
            .writer
            .as_ref()
            .map(SessionWriter::conversation_records)
            .unwrap_or_default()
            .into_iter()
            .filter(|record| {
                record
                    .turn_id
                    .as_ref()
                    .is_some_and(|record_turn_id| record_turn_id.as_str() == turn_id)
            })
            .map(|record| Message::from(record.message))
            .collect::<Vec<_>>();
        if durable_messages
            .iter()
            .any(|message| matches!(message, Message::User { .. }))
        {
            durable_messages
        } else {
            self.conversation
                .messages
                .get(memory_start..)
                .unwrap_or_default()
                .to_vec()
        }
    }

    pub(crate) fn record_completion_context(&mut self, payload: &serde_json::Value) {
        let mut context = serde_json::Map::new();
        for key in [
            "resumable",
            "resume",
            "resume_unavailable_reason",
            "workspace_observation",
            "blockers",
        ] {
            if let Some(value) = payload.get(key) {
                context.insert(key.into(), value.clone());
            }
        }
        self.completion_context = Some(serde_json::Value::Object(context));
    }

    pub(crate) fn apply_completion_context(&self, payload: &mut serde_json::Value) {
        if let (Some(context), Some(payload)) = (
            self.completion_context.as_ref().and_then(|v| v.as_object()),
            payload.as_object_mut(),
        ) {
            for key in [
                "resumable",
                "resume",
                "resume_unavailable_reason",
                "workspace_observation",
                "blockers",
            ] {
                payload.remove(key);
            }
            payload.extend(context.clone());
        }
    }

    pub(crate) fn begin_runtime_turn(
        &mut self,
        turn_id: &str,
        existing_turn: bool,
        cwd: &Path,
        observe_workspace: bool,
    ) -> io::Result<TurnStart> {
        if existing_turn && let Some(start) = self.turn_starts.get(turn_id) {
            return Ok(start.clone());
        }
        self.completion_context = None;
        let start = TurnStart {
            workspace_baseline: if observe_workspace {
                crate::workspace_observation::Snapshot::capture(cwd)
            } else {
                Default::default()
            },
            message_index: self.conversation.messages.len(),
            file_write_baseline: self
                .task_registry
                .file_write_baseline()
                .map_err(io::Error::other)?,
        };
        // Keep one logical turn until another starts. A cancelled generation
        // may still be resumed by the host with this same turn identity.
        self.turn_starts.clear();
        self.turn_starts.insert(turn_id.to_string(), start.clone());
        Ok(start)
    }

    #[cfg(test)]
    pub(crate) fn wait_for_automatic_memory(&self) {
        self.wait_for_automatic_memory_snapshot();
    }

    pub(crate) fn wait_for_automatic_memory_snapshot(&self) {
        if let Some(worker) = self.auto_memory_worker.as_ref() {
            worker.barrier();
        }
    }

    pub(crate) fn set_task_registry(&mut self, registry: TaskRegistry) {
        self.task_registry = registry;
    }

    pub fn task_registry(&self) -> &TaskRegistry {
        &self.task_registry
    }

    pub(crate) fn runtime_parts(&mut self) -> InteractiveSessionRuntimeParts<'_> {
        InteractiveSessionRuntimeParts {
            conversation: &mut self.conversation,
            writer: self.writer.as_mut(),
            recorded: self.session_id.is_some(),
            instructions: &self.instructions,
            cost_tracker: &mut self.cost_tracker,
            mcp_registry: &self.mcp_registry,
            hooks: &self.hooks,
            memory: &self.memory,
            task_registry: &self.task_registry,
        }
    }

    pub fn has_active_workflows(&self) -> bool {
        self.task_registry.list().iter().any(|task| {
            matches!(
                task.status,
                TaskStatus::Queued
                    | TaskStatus::Running
                    | TaskStatus::Paused
                    | TaskStatus::Stopping
            )
        })
    }

    pub fn append_message(&mut self, message: &deepanvil_core::conversation::Message) {
        if let Some(writer) = &mut self.writer {
            if let Err(error) = writer.append_detached_message(message) {
                eprintln!("deepanvil: warning: history write failed: {error}");
                self.writer = None;
            }
        }
    }

    pub(crate) fn append_pending_steer(&mut self, steer: &crate::lifecycle::SteerInput) {
        use deepanvil_core::conversation::UserOrigin;

        let message = Message::user(steer.text.clone()).with_user_origin(UserOrigin::Steer);
        crate::runtime_steer::note_steered_resources(&mut self.conversation, &steer.text);
        self.conversation.messages.push(message.clone());
        if let Some((id, turn)) = &steer.item {
            if let Some(writer) = &self.writer
                && let Err(error) =
                    writer.append_identified_message(id.clone(), turn.clone(), &message)
            {
                eprintln!("deepanvil: warning: history write failed: {error}");
                self.writer = None;
            }
        } else {
            self.append_message(&message);
        }
    }

    pub fn complete(&mut self, status: &str) {
        self.complete_with_error(status, None);
    }

    pub fn complete_with_error(&mut self, status: &str, error: Option<&str>) {
        let _ = self.complete_with_error_durable(status, error);
    }

    pub(crate) fn complete_with_error_durable(
        &mut self,
        status: &str,
        error: Option<&str>,
    ) -> bool {
        self.completion_error = error.map(str::to_string);
        let Some(writer) = &mut self.writer else {
            return false;
        };
        match writer.complete_with_error(status, error) {
            Ok(()) => true,
            Err(error) => {
                eprintln!("deepanvil: warning: history completion write failed: {error}");
                false
            }
        }
    }

    /// Complete the transcript from the typed operation terminal. The status
    /// string is derived from the terminal object, never invented by the
    /// projection.
    pub fn complete_with_terminal(&mut self, terminal: &deepanvil_core::budget::OperationTerminal) {
        let _ = self.complete_with_terminal_durable(terminal);
    }

    pub(crate) fn complete_with_terminal_durable(
        &mut self,
        terminal: &deepanvil_core::budget::OperationTerminal,
    ) -> bool {
        let status = terminal.as_str();
        let error = match terminal {
            deepanvil_core::budget::OperationTerminal::Failed { message, .. } => Some(message.as_str()),
            _ => None,
        };
        self.complete_with_error_durable(status, error)
    }

    /// Takes back the last message the person sent, with everything after
    /// it, and returns what they typed of it, for the composer. A recorded
    /// conversation saves it: see [`crate::rewind::take_back_last_message`].
    pub fn backtrack_last_user(&mut self, config: &RunConfig) -> io::Result<Option<String>> {
        Ok(self
            .take_back_last_message(config)?
            .map(|prompt| prompt.text))
    }

    /// [`Self::backtrack_last_user`], saying when the person typed none of
    /// the message: then it comes back whole, marked untyped.
    pub fn take_back_last_message(
        &mut self,
        config: &RunConfig,
    ) -> io::Result<Option<deepanvil_core::conversation::RestoredPrompt>> {
        crate::rewind::take_back_last_message(self, config)
    }

    pub fn set_model(&mut self, model: Option<&str>) {
        self.cost_tracker.set_model(model);
    }

    pub(crate) fn deliver_idle_reports(
        &mut self,
        store: &crate::schedules::ScheduleStore,
        feed: &crate::schedules::delivery::DeliveryFeed,
        surface_seq: Option<u64>,
    ) -> io::Result<()> {
        let parts = self.runtime_parts();
        if parts.recorded && parts.writer.is_none() {
            return Ok(());
        }
        // Between turns: the next turn reads what is delivered now.
        feed.deliver_reports(
            store,
            parts.conversation,
            parts.writer,
            || surface_seq,
            |_| Ok(()),
            crate::schedules::delivery::NoticeReader::NextTurn,
        )
    }

    pub fn add_pinned_context(&mut self, content: String) {
        self.conversation.add_user_pinned(content);
        // DeepAnvil wrote it: a reload must not take it for a person's prompt.
        if let Some(message) = self.conversation.messages.pop() {
            let message = message.with_user_origin(deepanvil_core::conversation::UserOrigin::DeepAnvil);
            self.conversation.messages.push(message.clone());
            self.append_message(&message);
        }
    }

    pub fn replace_goal_context(&mut self, content: Option<String>) {
        self.conversation.replace_goal_state(content);
    }

    pub fn replace_skill_context(&mut self, content: Option<String>) {
        self.conversation.replace_skill_context(content);
    }

    pub(crate) fn compact<F>(
        &mut self,
        config: &RunConfig,
        cwd: &Path,
        session_tools: &crate::extension::ExtensionData,
        cancel: &deepanvil_core::cancel::CancelToken,
        precommit: F,
    ) -> io::Result<ManualCompactionOutcome>
    where
        F: FnOnce(&ManualCompactionOutcome) -> io::Result<ManualCompactionPersistenceIdentity>,
    {
        let before = self.conversation.clone();
        let before_messages = self.conversation.messages.len();
        let mut candidate = self.conversation.clone();
        if let Ok(outcome) = self.hooks.run_with_cancel(
            HookEvent::OnBudgetWarning,
            HookContext {
                cwd: &cwd.display().to_string(),
                session_status: None,
                tool_request: None,
                tool_result: None,
                before_messages: Some(before_messages),
                after_messages: None,
                usage: None,
            },
            cancel,
        ) && !outcome.injected_context.is_empty()
        {
            candidate = conversation_with_hook_context(&candidate, &outcome);
        }
        let _ = self.hooks.run_with_cancel(
            HookEvent::PreCompact,
            HookContext {
                cwd: &cwd.display().to_string(),
                session_status: None,
                tool_request: None,
                tool_result: None,
                before_messages: Some(before_messages),
                after_messages: None,
                usage: None,
            },
            cancel,
        );
        let mut provider_config = crate::tool_invocation::provider_config_for_agent_loop(
            config,
            cwd,
            0,
            &SubagentType::General,
            crate::tool_invocation::AgentToolPolicyContext::unrestricted(),
            &self.mcp_registry,
            session_tools,
        );
        let model = config.model.route(deepanvil_core::model::ModelRouteContext {
            subagent_type: &SubagentType::General,
            subagent_model: None,
            has_images: false,
        });
        provider_config.model = Some(model.actual_model);
        let mut recorded = false;
        let compaction = deepanvil_provider::context::compact_with_summary_settled(
            config.provider,
            &candidate,
            &deepanvil_provider::context::ContextConfig::for_selection(
                &config.model,
                &config.model_runtime,
                config.reasoning_effort,
            ),
            &provider_config,
            Some(cancel),
            false,
            &mut |model, usage| {
                if let Some(usage) = usage.filter(|usage| !usage.is_empty()) {
                    self.cost_tracker.add_model_usage(model, usage);
                    recorded = true;
                }
                config.budget.max_cost_usd_micros.is_none_or(|limit| {
                    crate::cost::usd_to_micros(self.cost_tracker.totals().estimated_cost_usd)
                        <= limit
                })
            },
        );
        let strategy = match &compaction.kind {
            deepanvil_provider::context::CompactionKind::LocalTruncation => "local_truncation",
            deepanvil_provider::context::CompactionKind::RemoteSummary(_) => "remote_summary",
        };
        let usage = recorded.then(|| self.cost_tracker.totals());
        if let (Some(writer), Some(totals)) = (&mut self.writer, usage) {
            writer.append_usage(totals)?;
        }
        let after = compaction.conversation;
        let after_messages = after.messages.len();
        let outcome = ManualCompactionOutcome {
            before,
            after,
            strategy,
            observation: compaction.observation,
            usage,
        };
        let identity = precommit(&outcome)?;
        if let Some(writer) = &mut self.writer {
            writer.append_manual_compaction_snapshot(
                &identity,
                before_messages,
                outcome.strategy,
                &outcome.after,
            )?;
        }
        self.conversation.adopt(outcome.after.clone());
        self.last_manual_compaction = Some(outcome.clone());
        let _ = self.hooks.run_with_cancel(
            HookEvent::PostCompact,
            HookContext {
                cwd: &cwd.display().to_string(),
                session_status: None,
                tool_request: None,
                tool_result: None,
                before_messages: Some(before_messages),
                after_messages: Some(after_messages),
                usage: None,
            },
            cancel,
        );
        Ok(outcome)
    }
}

fn start_writer_with_messages(
    store: &SessionStore,
    meta: SessionMeta,
    conversation: &Conversation,
) -> Option<SessionWriter> {
    match store.start_writer_from_meta(meta) {
        Ok(mut writer) => {
            // The summary stands for what came before the messages, so it is
            // saved before them: a cut among them keeps it.
            if !conversation.summary.is_empty() {
                let inherited_marker = conversation
                    .summary
                    .latest_rolling()
                    .map(|text| text.to_string())
                    .unwrap_or_default();
                if let Err(error) =
                    writer.append_summary_state(0, 0, inherited_marker, &conversation.summary)
                {
                    eprintln!("deepanvil: warning: history write failed: {error}");
                    return None;
                }
            }
            if let Err(error) = writer.append_copied_messages(&conversation.messages) {
                eprintln!("deepanvil: warning: history write failed: {error}");
                return None;
            }
            for version in conversation.nested_instructions.versions.values() {
                if let Err(error) = writer.append_nested_instruction(version) {
                    eprintln!("deepanvil: warning: history write failed: {error}");
                    return None;
                }
            }
            Some(writer)
        }
        Err(error) => {
            eprintln!("deepanvil: warning: failed to initialize history: {error}");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use deepanvil_core::approval_rules::PermissionRules;
    use deepanvil_core::approval_types::ApprovalMode;
    use deepanvil_core::config::{
        HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind, RunConfig, ThemeName,
        ToolConfig, WorkflowConfig,
    };
    use deepanvil_core::model::ModelSelection;
    use deepanvil_core::subagent_config::SubagentConfig;
    use deepanvil_core::task_types::TaskStatus;
    use deepanvil_core::thread_identity::TurnId;
    use deepanvil_provider::prompt_cache::PromptCacheCheckpoint;
    use tempfile::tempdir;

    use super::*;
    use crate::history;

    fn config(cwd: PathBuf, history_mode: HistoryMode) -> RunConfig {
        RunConfig {
            app_version: "test".to_string(),
            prompt: String::new(),
            cwd: Some(cwd),
            output_format: OutputFormat::Text,
            execution_profile: deepanvil_core::capability::ExecutionProfile::Workspace,
            approval_mode: ApprovalMode::Suggest,
            startup_approval_mode: None,
            provider: ProviderKind::Mock,
            verifier: None,
            model: ModelSelection::parse(None).expect("model"),
            model_runtime: ModelRuntimeConfig::default(),
            reasoning_effort: deepanvil_core::config::ReasoningEffort::Max,
            api_key: None,
            base_url: None,
            mcp_servers: Vec::new(),
            mcp_credentials_path: None,
            hooks: Vec::new(),
            external_tools: Vec::new(),
            history_mode,
            show_session_picker: false,
            active_permission_profile: None,
            permission_profiles: Default::default(),
            runtime_workspace_roots: None,
            permission_rules: PermissionRules::default(),
            additional_working_directories: Vec::new(),
            budget: Default::default(),
            subagents: SubagentConfig::default(),
            computer_use: deepanvil_core::config::ComputerUseConfig::default(),
            alarms: Default::default(),
            tools: ToolConfig::default(),
            workflows: WorkflowConfig::default(),
            theme: ThemeName::Dark,
            vim_mode: false,
            vim_insert_escape: None,
            update_check: false,
            pricing_refresh: false,
            desktop_notifications: false,
            terminal_notifications: false,
            auto_memory: false,
            agent_memory: false,
        }
    }

    fn with_deepanvil_home<T>(f: impl FnOnce(&std::path::Path) -> T) -> T {
        // Provide an exclusive never-removed subdirectory of the process-wide
        // isolated home for repository/trust fixtures, and resolve DEEPANVIL_HOME
        // to it for this thread (a thread-local override; the environment is
        // never mutated), so concurrent tests always resolve the process-wide
        // home.
        let _guard = history::lock_test_env();
        let home = history::isolated_test_deepanvil_home_subdir("with-deepanvil-home");
        history::with_test_deepanvil_home(&home, f)
    }

    #[test]
    fn resume_rebuilds_the_last_appended_state_without_new_messages() {
        with_deepanvil_home(|_| {
            let cwd = tempdir().unwrap();
            let mut writer =
                SessionWriter::start(cwd.path(), "deepseek", None, "read records").unwrap();
            writer
                .append_message(&Message::system("system prompt".into()))
                .unwrap();
            writer.enter_turn(TurnId::new());
            writer
                .append_message(&Message::user("read records".into()))
                .unwrap();
            let content = "Current memory context (this replaces any earlier version):\n[Relevant memory]\nfirst fact";
            let mut original = Conversation::new();
            original.replace_memory_context(Some("first fact".into()));
            let batch = deepanvil_provider::context::pending_context_message(&original).unwrap();
            writer.append_message(&batch).unwrap();
            let transcript = history::load_session("latest").unwrap();
            let mut resumed = history::resume_conversation(&transcript, "system prompt".into());
            assert_eq!(resumed.messages.len(), 3);
            assert_eq!(resumed.messages[2].content_str(), Some(content));
            resumed.replace_memory_context(Some("first fact".into()));
            assert!(deepanvil_provider::context::pending_context_message(&resumed).is_none());
        });
    }

    fn record_prompt_session(cwd: &Path) -> (std::path::PathBuf, String, SessionTranscript) {
        let mut session = InteractiveSession::new_with_preloaded_and_mcp_registry(
            &config(cwd.into(), HistoryMode::Record),
            "read records",
            None,
            McpRegistry::default(),
        )
        .unwrap();
        let prompt = session.conversation.messages[0]
            .content_str()
            .unwrap()
            .to_owned();
        let writer = session.writer_mut().unwrap();
        writer.enter_turn(TurnId::new());
        writer
            .append_message(&Message::user("read records".into()))
            .unwrap();
        let path = writer.path().to_path_buf();
        let transcript = history::load_session("latest").unwrap();
        (path, prompt, transcript)
    }

    fn reopen_prompt_session(
        cwd: &Path,
        mode: HistoryMode,
        transcript: SessionTranscript,
    ) -> InteractiveSession {
        InteractiveSession::new_with_preloaded_and_mcp_registry(
            &config(cwd.into(), mode),
            "continue",
            Some(transcript),
            McpRegistry::default(),
        )
        .unwrap()
    }

    fn prompt_section_notices(session: &InteractiveSession) -> Vec<&str> {
        session
            .conversation
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::System { content, .. } if content.starts_with("The \"") => {
                    Some(content.as_str())
                }
                _ => None,
            })
            .collect()
    }

    fn prompt_wire_record(path: &Path) -> String {
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .find(|line| {
                serde_json::from_str::<serde_json::Value>(line).unwrap()["message"]["role"]
                    == "system"
            })
            .unwrap()
            .to_string()
    }

    #[test]
    fn the_system_prompt_sections_are_recorded_at_session_start() {
        with_deepanvil_home(|_| {
            let cwd = tempdir().unwrap();
            let (path, prompt, _) = record_prompt_session(cwd.path());
            let record: serde_json::Value =
                serde_json::from_str(&prompt_wire_record(&path)).unwrap();
            let sections = record["message"]["system_prompt"]["sections"]
                .as_array()
                .expect("recorded sections");
            assert!(sections.iter().any(|section| {
                section["name"] == "cwd"
                    && section["text"]
                        .as_str()
                        .unwrap()
                        .contains(&cwd.path().display().to_string())
            }));
            let reconstructed = sections
                .iter()
                .map(|section| section["text"].as_str().unwrap())
                .collect::<String>();
            assert_eq!(reconstructed, prompt);
        });
    }

    #[test]
    fn resume_with_an_unchanged_prompt_sends_the_recorded_prompt() {
        with_deepanvil_home(|_| {
            let cwd = tempdir().unwrap();
            let (path, prompt, transcript) = record_prompt_session(cwd.path());
            let id = transcript.meta.session_id.clone();
            let resumed = reopen_prompt_session(cwd.path(), HistoryMode::Resume(id), transcript);
            assert_eq!(
                resumed.conversation.messages[0].content_str(),
                Some(prompt.as_str())
            );
            assert!(prompt_section_notices(&resumed).is_empty());
            let record: serde_json::Value =
                serde_json::from_str(&prompt_wire_record(&path)).unwrap();
            assert!(record["message"]["system_prompt"]["sections"].is_array());
        });
    }

    #[test]
    fn resume_after_a_prompt_change_appends_one_notice() {
        with_deepanvil_home(|deepanvil_home| {
            let cwd = tempdir().unwrap();
            let agents = deepanvil_home.join("AGENTS.md");
            std::fs::write(&agents, "Read the local runbook.").unwrap();
            let (_, prompt, transcript) = record_prompt_session(cwd.path());
            let id = transcript.meta.session_id.clone();
            let mut original = Conversation::new();
            original.add_system(prompt.clone());
            original.add_user("read records".into());
            std::fs::write(&agents, "Use the new local runbook.").unwrap();
            let resumed =
                reopen_prompt_session(cwd.path(), HistoryMode::Resume(id.clone()), transcript);
            assert_eq!(prompt_section_notices(&resumed).len(), 1);
            assert_eq!(
                resumed.conversation.messages[0].content_str(),
                Some(prompt.as_str())
            );
            let notice = prompt_section_notices(&resumed)[0];
            assert!(notice.starts_with(
                "The \"project instructions\" instructions changed; they now read:\n"
            ));
            assert!(notice.contains("Use the new local runbook."));
            let provider = deepanvil_provider::ProviderConfig {
                api_key: None,
                base_url: None,
                model: None,
                reasoning_effort: Default::default(),
                tools_override: Some(Vec::new()),
                mcp_registry: None,
                external_tools: Vec::new(),
                max_output_tokens: None,
            };
            let prior =
                deepanvil_provider::prompt_cache::checkpoint_for_deepseek_request(&original, &provider)
                    .unwrap();
            assert!(
                prior
                    .matches_deepseek_prefix(&resumed.conversation, &provider)
                    .unwrap()
            );
            drop(resumed);
            let reopened = reopen_prompt_session(
                cwd.path(),
                HistoryMode::Resume(id),
                history::load_session("latest").unwrap(),
            );
            assert_eq!(prompt_section_notices(&reopened).len(), 1);
        });
    }

