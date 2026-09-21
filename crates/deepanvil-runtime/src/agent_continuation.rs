//! Runtime-owned continuation boundary for child-agent conversations.
//!
//! This module will host the shared continuation store and child-agent
//! coordinator used by both subagents and workflow child agents. Persistence,
//! checkpoint models, recovery rules, and coordination behavior are added by
//! the follow-up implementation tasks; protocol and surface adapters must not
//! own that state machine.

// T003-T005 intentionally land the shared model before T004-T006 connect its consumers.
#![allow(dead_code)]

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fmt, fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use deepanvil_core::budget::BudgetUsage;
use deepanvil_core::config::{DelegationSnapshot, ReasoningEffort};
use deepanvil_core::conversation::{
    Conversation, DATE_CONTEXT_FRAGMENT_ID, DATE_CONTEXT_MAX_TOKENS, GOAL_CONTEXT_FRAGMENT_ID,
    GOAL_CONTEXT_MAX_TOKENS, ImageInput, InstructionScope, InternalContextFragment,
    InternalContextKind, InternalContextOrigin, MEMORY_CONTEXT_FRAGMENT_ID,
    MEMORY_CONTEXT_MAX_TOKENS, MODE_CONTEXT_FRAGMENT_ID, MODE_CONTEXT_MAX_TOKENS, Message,
    NestedInstructionSource, NestedInstructionVersion, PLAN_CONTEXT_FRAGMENT_ID,
    PLAN_CONTEXT_MAX_TOKENS, ProviderForkPrefix, RUNTIME_CONTEXT_FRAGMENT_ID,
    RUNTIME_CONTEXT_MAX_TOKENS, RawToolCall, SKILL_CONTEXT_FRAGMENT_ID, SKILL_CONTEXT_MAX_TOKENS,
    SKILLS_CONTEXT_FRAGMENT_ID, SummaryState, SystemPromptRecord, UserOrigin,
    normalize_tool_boundaries, repaired_missing_tool_result,
};
use deepanvil_core::external_config::ExternalToolConfig;
use deepanvil_core::subagent_config::FrozenAgentConfig;
use deepanvil_core::subagent_types::SubagentType;
use deepanvil_core::tool_images::RESUMED_TOOL_IMAGE_NOTE;
use deepanvil_core::tool_types::{ToolResultKind, ToolStatus, ToolTerminal, ToolTerminalSource};
use deepanvil_mcp::McpRegistry;
use deepanvil_platform::fs::{AtomicWritePolicy, ExclusiveFileLock, atomic_write, atomic_write_private};
use serde::{Deserialize, Deserializer, Serialize};

use crate::runtime_surface::Sha256Digest;
use crate::subagent::SubagentIsolation;
use crate::tasks::{TaskRegistry, safe_path_component};

/// Persisted schema version for the first continuation record format.
pub(crate) const AGENT_CONTINUATION_SCHEMA_VERSION: u32 = 1;

/// Persisted schema version for child conversation snapshots.
pub(crate) const CHILD_CONVERSATION_SNAPSHOT_SCHEMA_VERSION: u32 = 1;

/// Canonical checkpoint digest payload version.
pub(crate) const AGENT_CHECKPOINT_PAYLOAD_SCHEMA_VERSION: u32 = 1;

/// Fixed execution-lease lifetime used by child continuation attempts.
pub(crate) const CONTINUATION_LEASE_DURATION_MS: i64 = 30_000;
const CONTINUATION_NOT_FOUND_CODE: &str = "continuation_not_found";
const CONTINUATION_PARENT_MISMATCH_CODE: &str = "continuation_parent_mismatch";
const CONTINUATION_ACTIVE_CODE: &str = "continuation_active";
const CONTINUATION_INCOMPATIBLE_CODE: &str = "continuation_incompatible";
const CONTINUATION_CHECKPOINT_MISSING_CODE: &str = "continuation_checkpoint_missing";
const CONTINUATION_CHECKPOINT_CORRUPT_CODE: &str = "continuation_checkpoint_corrupt";
const CONTINUATION_INDETERMINATE_CODE: &str = "continuation_indeterminate";
const CONTINUATION_REVISION_CONFLICT_CODE: &str = "continuation_revision_conflict";
const CONTINUATION_ALREADY_EXISTS_CODE: &str = "continuation_already_exists";
const CONTINUATION_PERSISTENCE_ERROR_CODE: &str = "continuation_persistence_error";

macro_rules! uuid_v7_id {
    ($name:ident, $kind:ident, $label:literal) => {
        #[doc = concat!("Stable UUIDv7 identity for an agent ", $label, ".")]
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
        #[serde(transparent)]
        pub(crate) struct $name(String);

        impl $name {
            #[doc = concat!("Generates a new agent ", $label, " identity.")]
            pub(crate) fn new() -> Self {
                Self(uuid::Uuid::now_v7().hyphenated().to_string())
            }

            #[doc = concat!("Parses an agent ", $label, " identity and rejects non-v7 UUIDs.")]
            pub(crate) fn parse(value: impl Into<String>) -> Result<Self, AgentContinuationError> {
                let value = value.into();
                let parsed = uuid::Uuid::parse_str(&value).map_err(|_| {
                    AgentContinuationError::InvalidUuid {
                        kind: ContinuationIdKind::$kind,
                    }
                })?;
                if parsed.get_version_num() != 7 {
                    return Err(AgentContinuationError::WrongUuidVersion {
                        kind: ContinuationIdKind::$kind,
                        found: parsed.get_version_num(),
                    });
                }
                Ok(Self(value))
            }

            #[doc = concat!("Returns the serialized agent ", $label, " identity.")]
            pub(crate) fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                Self::parse(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(self.as_str())
            }
        }
    };
}

uuid_v7_id!(AgentContinuationId, Continuation, "continuation");
uuid_v7_id!(AgentAttemptId, Attempt, "attempt");
uuid_v7_id!(AgentCheckpointId, Checkpoint, "checkpoint");
uuid_v7_id!(AgentPromptId, Prompt, "prompt");

/// Monotonic compare-and-swap revision for one continuation record.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub(crate) struct ContinuationRevision(u64);

impl ContinuationRevision {
    /// Initial revision before the first committed mutation.
    pub(crate) const ZERO: Self = Self(0);

    /// Creates a typed revision from its persisted integer value.
    pub(crate) const fn from_u64(value: u64) -> Self {
        Self(value)
    }

    /// Returns the persisted integer value.
    pub(crate) const fn get(self) -> u64 {
        self.0
    }

    /// Returns the exact successor revision or fails if the counter is exhausted.
    pub(crate) fn next(self) -> Result<Self, AgentContinuationError> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or(AgentContinuationError::RevisionExhausted)
    }
}

/// Authoritative lifecycle state for a durable child-agent continuation.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ContinuationStatus {
    /// The lineage exists but has not acquired an execution lease.
    #[default]
    Created,
    /// The current attempt is executing.
    Running,
    /// A safe checkpoint has been committed while execution may continue.
    Checkpointed,
    /// Execution stopped at a safe checkpoint and awaits explicit resumption.
    Suspended,
    /// A new attempt is being prepared from a safe checkpoint.
    Resuming,
    /// The latest attempt completed successfully.
    Completed,
    /// The latest attempt failed with a known terminal outcome.
    Failed,
    /// The latest attempt was cancelled.
    Cancelled,
    /// An external side effect may have started without a trustworthy terminal result.
    Indeterminate,
}

impl ContinuationStatus {
    /// Applies a valid continuation state transition and rejects all other edges.
    pub(crate) fn transition_to(&mut self, next: Self) -> Result<(), AgentContinuationError> {
        let allowed = matches!(
            (*self, next),
            (
                Self::Created,
                Self::Running | Self::Failed | Self::Cancelled
            ) | (
                Self::Running,
                Self::Checkpointed
                    | Self::Completed
                    | Self::Failed
                    | Self::Cancelled
                    | Self::Indeterminate
            ) | (
                Self::Checkpointed,
                Self::Running
                    | Self::Suspended
                    | Self::Completed
                    | Self::Failed
                    | Self::Cancelled
                    | Self::Indeterminate
            ) | (Self::Suspended, Self::Resuming | Self::Cancelled)
                | (
                    Self::Resuming,
                    Self::Running | Self::Failed | Self::Cancelled | Self::Indeterminate
                )
                | (
                    Self::Completed | Self::Failed | Self::Cancelled,
                    Self::Resuming
                )
        );
        if !allowed {
            return Err(AgentContinuationError::InvalidTransition {
                from: *self,
                to: next,
            });
        }
        *self = next;
        Ok(())
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Running => "running",
            Self::Checkpointed => "checkpointed",
            Self::Suspended => "suspended",
            Self::Resuming => "resuming",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Indeterminate => "indeterminate",
        }
    }
}

/// Lifecycle state for one concrete execution attempt.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AttemptState {
    /// The attempt is durable but does not yet hold an execution lease.
    #[default]
    Prepared,
    /// The attempt currently owns execution.
    Running,
    /// The attempt stopped at a safe checkpoint.
    Suspended,
    /// The attempt has a durable terminal outcome.
    Terminal,
}

impl AttemptState {
    /// Applies a valid attempt state transition and rejects all other edges.
    pub(crate) fn transition_to(&mut self, next: Self) -> Result<(), AgentContinuationError> {
        let allowed = matches!(
            (*self, next),
            (Self::Prepared, Self::Running | Self::Terminal)
                | (Self::Running, Self::Suspended | Self::Terminal)
                | (Self::Suspended, Self::Running | Self::Terminal)
        );
        if !allowed {
            return Err(AgentContinuationError::InvalidAttemptTransition {
                from: *self,
                to: next,
            });
        }
        *self = next;
        Ok(())
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Running => "running",
            Self::Suspended => "suspended",
            Self::Terminal => "terminal",
        }
    }
}

/// Durable binding for a child-agent worktree that may be resumed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct WorktreeBinding {
    /// Repository root used to create the worktree.
    pub(crate) repo_root: String,
    /// Effective worktree path used by the child agent.
    pub(crate) path: String,
}

/// Current execution and lease metadata for one attempt.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct AgentAttemptRecord {
    /// Stable identity of this execution attempt.
    pub(crate) attempt_id: AgentAttemptId,
    /// Attempt whose checkpoint seeded this attempt, when resuming.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) resumed_from_attempt_id: Option<AgentAttemptId>,
    /// Current runtime owner of the lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) owner_id: Option<String>,
    /// Monotonic lease fencing epoch.
    #[serde(default)]
    pub(crate) lease_epoch: u64,
    /// Diagnostic lease expiry in Unix milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) lease_expires_at_ms: Option<i64>,
    /// Durable lifecycle state for this attempt.
    #[serde(default)]
    pub(crate) state: AttemptState,
    /// Stable idempotency identity for the accepted prompt.
    pub(crate) prompt_id: AgentPromptId,
    /// Start time in Unix milliseconds, if execution began.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) started_at_ms: Option<i64>,
    /// Completion time in Unix milliseconds, if the attempt settled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) completed_at_ms: Option<i64>,
}

/// Versioned, serde-compatible snapshot of one child-agent conversation.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct ChildConversationSnapshot {
    /// Snapshot wire schema version.
    #[serde(default = "default_child_conversation_snapshot_schema_version")]
    pub(crate) schema_version: u32,
    /// Normalized non-system conversation history.
    #[serde(default)]
    pub(crate) messages: Vec<StoredChildMessage>,
    /// Latest rolling summary used by context compaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rolling_summary: Option<String>,
    /// Baseline and delta summary state.
    #[serde(default)]
    pub(crate) summary: StoredChildSummaryState,
    /// Bounded child-loop context fragments with stable runtime meanings.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) internal_context: Vec<StoredChildInternalContextFragment>,
    /// Context kinds added after DeepAnvil 0.5.25, kept outside its fragment enum.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) additional_context: Vec<StoredChildInternalContextFragment>,
    /// Prompt notices already sent by this fork, in their original positions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fork_prompt_updates: Vec<StoredForkPromptUpdate>,
    /// Sources for rebuilding the live nested instruction chain.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) nested_instruction_sources: Vec<NestedInstructionSource>,
    /// Turn cursor to use for the next child-loop iteration.
    #[serde(default)]
    pub(crate) next_turn: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct StoredForkPromptUpdate {
    before_message: usize,
    content: String,
    record: SystemPromptRecord,
}

impl ChildConversationSnapshot {
    fn capture_unchecked(conversation: &Conversation, next_turn: u32) -> Self {
        let mut fork_prompt_updates = Vec::new();
        let mut messages = conversation.messages.clone();
        normalize_tool_boundaries(&mut messages);
        let mut message_count = 0;
        messages.retain(|message| {
            if !matches!(message, Message::System { .. }) {
                message_count += 1;
                return true;
            }
            if conversation.fork_prefix.is_some()
                && let Some(record) = message
                    .system_prompt_record()
                    .filter(|record| record.update)
                && let Some(content) = message.content_str()
            {
                let saved = crate::thread_store::redact_sensitive_text(content);
                let mut record = record.clone();
                crate::thread_store::redact_prompt_record(&mut record, saved != content);
                fork_prompt_updates.push(StoredForkPromptUpdate {
                    before_message: message_count,
                    content: saved,
                    record,
                });
            }
            false
        });
        repair_missing_tool_terminals(&mut messages);

        let (internal_context, additional_context) = conversation
            .internal_context
            .fragments()
            .iter()
            .filter_map(StoredChildInternalContextFragment::from_fragment)
            .partition(StoredChildInternalContextFragment::is_legacy_kind);

        Self {
            schema_version: CHILD_CONVERSATION_SNAPSHOT_SCHEMA_VERSION,
            messages: messages
                .iter()
                .map(StoredChildMessage::from_message)
                .collect(),
            rolling_summary: conversation.rolling_summary.clone(),
            summary: StoredChildSummaryState::from(&conversation.summary),
            internal_context,
            additional_context,
            fork_prompt_updates,
            nested_instruction_sources: conversation
                .nested_instructions
                .versions
                .values()
                .map(|version| {
                    let mut identity = version.identity.clone();
                    identity.digest.clear();
                    identity
                })
                .collect(),
            next_turn,
        }
    }

    /// Captures only a conversation whose tool calls already have trustworthy
    /// terminal facts; it returns the latest settled tool boundary alongside
    /// the snapshot and fails closed before normalization can repair an unsafe
    /// boundary into apparently resumable history.
    pub(crate) fn try_capture_safe(
        conversation: &Conversation,
        next_turn: u32,
    ) -> Result<(Self, Option<ToolBoundary>), AgentContinuationError> {
        let last_tool_boundary = try_last_settled_tool_boundary(conversation)?;
        Ok((
            Self::capture_unchecked(conversation, next_turn),
            last_tool_boundary,
        ))
    }

    /// Restores this snapshot after fresh system prompts have been added by the caller.
    pub(crate) fn restore_into(
        &self,
        conversation: &mut Conversation,
        cwd: &Path,
    ) -> Result<u32, AgentContinuationError> {
        if self.schema_version != CHILD_CONVERSATION_SNAPSHOT_SCHEMA_VERSION {
            return Err(AgentContinuationError::UnsupportedSchemaVersion {
                found: self.schema_version,
            });
        }
        if conversation
            .messages
            .iter()
            .any(|message| !matches!(message, Message::System { .. }))
            || !conversation.internal_context.is_empty()
            || conversation.rolling_summary.is_some()
            || !conversation.summary.is_empty()
        {
            return Err(AgentContinuationError::CorruptRecord {
                message:
                    "child conversation restore target must contain only fresh system messages"
                        .to_string(),
            });
        }

        let mut restored_messages = self
            .messages
            .iter()
            .map(StoredChildMessage::to_message)
            .collect::<Vec<_>>();
        normalize_tool_boundaries(&mut restored_messages);
        repair_missing_tool_terminals(&mut restored_messages);
        if conversation.fork_prefix.is_some() {
            let mut loaded_sources = HashMap::new();
            for update in self.fork_prompt_updates.iter().rev() {
                if crate::history::prompt_sources_can_replay(
                    &update.record,
                    cwd,
                    &mut loaded_sources,
                ) {
                    restored_messages.insert(
                        update.before_message.min(restored_messages.len()),
                        Message::system_with_prompt_record(
                            update.content.clone(),
                            update.record.clone(),
                        ),
                    );
                }
            }
        }
        conversation.messages.extend(restored_messages);
        conversation.rolling_summary = self.rolling_summary.clone();
        conversation.summary = SummaryState::from(&self.summary);
        for stored in self.internal_context.iter().chain(&self.additional_context) {
            let fragment = stored.to_fragment();
            if fragment
                .instruction_scope
                .as_ref()
                .is_none_or(|scope| crate::skill_context::catalog_scope_is_loaded(scope, cwd))
            {
                conversation.internal_context.replace(fragment);
            } else {
                crate::skill_context::refresh_catalog(conversation, cwd);
            }
        }
        if !self.nested_instruction_sources.is_empty() {
            let versions = self
                .nested_instruction_sources
                .iter()
                .cloned()
                .map(|mut identity| {
                    identity.digest.clear();
                    NestedInstructionVersion {
                        identity,
                        content: String::new(),
                    }
                })
                .collect::<Vec<_>>();
            crate::instructions::restore_nested_state(conversation, cwd, &[], &versions, &[]);
        }

        Ok(self.next_turn)
    }
}

pub(crate) fn conversation_has_open_tool_calls(conversation: &Conversation) -> bool {
    let mut open = HashSet::new();
    for message in &conversation.messages {
        match message {
            Message::Assistant { tool_calls, .. } => {
                open.extend(tool_calls.iter().map(|tool_call| tool_call.id.as_str()));
            }
            Message::Tool {
                tool_call_id,
                terminal: Some(_),
                ..
            } => {
                open.remove(tool_call_id.as_str());
            }
            Message::Tool { .. } | Message::System { .. } | Message::User { .. } => {}
        }
    }
    !open.is_empty()
}

/// Validates one conversation as a checkpoint-safe boundary and returns the
/// latest trustworthy terminal tool identity. Open calls, repaired terminals,
/// and indeterminate status/kind fail closed without changing conversation.
pub(crate) fn try_last_settled_tool_boundary(
    conversation: &Conversation,
) -> Result<Option<ToolBoundary>, AgentContinuationError> {
    let mut open = HashSet::new();
    let mut last_tool_boundary = None;

    for message in &conversation.messages {
        match message {
            Message::Assistant { tool_calls, .. } => {
                if tool_calls.is_empty() {
                    last_tool_boundary = None;
                }
                for tool_call in tool_calls {
                    if !open.insert(tool_call.id.as_str()) {
                        return Err(AgentContinuationError::CorruptRecord {
                            message: format!(
                                "child conversation repeats open tool call '{}'",
                                tool_call.id
                            ),
                        });
                    }
                }
            }
            Message::Tool {
                tool_call_id,
                terminal,
                ..
            } => {
                if !open.remove(tool_call_id.as_str()) {
                    return Err(AgentContinuationError::CorruptRecord {
                        message: format!(
                            "child conversation has a tool result without open call '{}'",
                            tool_call_id
                        ),
                    });
                }
                let Some(terminal) = terminal else {
                    return Err(AgentContinuationError::Indeterminate);
                };
                if terminal.status == ToolStatus::Indeterminate
                    || terminal.kind == ToolResultKind::Indeterminate
                    || terminal.source != ToolTerminalSource::Observed
                {
                    return Err(AgentContinuationError::Indeterminate);
                }
                last_tool_boundary = Some(ToolBoundary::Completed {
                    tool_call_id: Some(tool_call_id.clone()),
                });
            }
            Message::User { .. } => last_tool_boundary = None,
            Message::System { .. } => {}
        }
    }

    if !open.is_empty() {
        return Err(AgentContinuationError::Indeterminate);
    }
    Ok(last_tool_boundary)
}

fn repair_missing_tool_terminals(messages: &mut [Message]) {
    let tool_calls = messages
        .iter()
        .filter_map(|message| match message {
            Message::Assistant { tool_calls, .. } => Some(tool_calls.as_slice()),
            _ => None,
        })
        .flatten()
        .map(|tool_call| (tool_call.id.clone(), tool_call.clone()))
        .collect::<HashMap<_, _>>();

    for message in messages {
        let Message::Tool {
            tool_call_id,
            terminal,
            ..
        } = message
        else {
            continue;
        };
        if terminal.is_some() {
            continue;
        }
        let Some(tool_call) = tool_calls.get(tool_call_id) else {
            continue;
        };
        let Message::Tool {
            terminal: repaired_terminal,
            ..
        } = repaired_missing_tool_result(tool_call)
        else {
            unreachable!("tool repair always creates a tool result")
        };
        *terminal = repaired_terminal;
    }
}

/// Persisted child message roles; system prompts are intentionally absent.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "role")]
pub(crate) enum StoredChildMessage {
    /// User-authored child prompt or follow-up.
    User {
        content: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImageInput>,
        #[serde(default)]
        pinned: bool,
    },
    /// Assistant output, reasoning replay data, and raw tool calls.
    Assistant {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reasoning_content: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        tool_calls: Vec<RawToolCall>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cut_short: Option<deepanvil_core::conversation::CutShort>,
        #[serde(default)]
        pinned: bool,
    },
    /// Tool result and its trustworthy or repaired terminal metadata.
    Tool {
        tool_call_id: String,
        content: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal: Option<ToolTerminal>,
        #[serde(default)]
        pinned: bool,
    },
}

impl StoredChildMessage {
    fn from_message(message: &Message) -> Self {
        match message {
            Message::User {
                content,
                images,
                pinned,
                ..
            } => Self::User {
                content: content.clone(),
                images: images.clone(),
                pinned: *pinned,
            },
            Message::Assistant {
                content,
                reasoning_content,
                tool_calls,
                cut_short,
                pinned,
            } => Self::Assistant {
                content: content.clone(),
                reasoning_content: reasoning_content.clone(),
                tool_calls: tool_calls.clone(),
                cut_short: *cut_short,
                pinned: *pinned,
            },
            Message::Tool {
                tool_call_id,
                content,
                images,
                terminal,
                pinned,
            } => {
                // A checkpoint keeps no tool images. Say so in the text, as a
                // resumed session does, so the restored "[N image(s)
                // attached]" marker is not read as an image still present.
                let mut content = content.clone();
                if !images.is_empty() {
                    content.push('\n');
                    content.push_str(RESUMED_TOOL_IMAGE_NOTE);
                }
                Self::Tool {
                    tool_call_id: tool_call_id.clone(),
                    content,
                    terminal: terminal.clone(),
                    pinned: *pinned,
                }
            }
            Message::System { .. } => {
                unreachable!("system messages are filtered before child snapshot conversion")
            }
        }
    }

    fn to_message(&self) -> Message {
        match self {
            Self::User {
                content,
                images,
                pinned,
            } => Message::User {
                content: content.clone(),
                images: images.clone(),
                pinned: *pinned,
                origin: UserOrigin::Unrecorded,
                typed: None,
            },
            Self::Assistant {
                content,
                reasoning_content,
                tool_calls,
                cut_short,
                pinned,
            } => Message::Assistant {
                content: content.clone(),
                reasoning_content: reasoning_content.clone(),
                tool_calls: tool_calls.clone(),
                cut_short: *cut_short,
                pinned: *pinned,
            },
            Self::Tool {
                tool_call_id,
                content,
                terminal,
                pinned,
            } => Message::Tool {
                tool_call_id: tool_call_id.clone(),
                content: content.clone(),
                images: Vec::new(),
                terminal: terminal.clone(),
                pinned: *pinned,
            },
        }
    }
}

/// User-visible projection of a durable child checkpoint.  This intentionally
/// lives next to the persisted message representation so raw reasoning,
/// arguments, images, and internal context cannot accidentally cross the
/// runtime-surface boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ChildTranscriptItem {
    User {
        content: String,
    },
    Assistant {
        content: String,
    },
    ToolCall {
        id: String,
        name: String,
