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
