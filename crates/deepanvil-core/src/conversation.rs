use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::approval_types::ActionKind;
use crate::mcp_types::McpToolCatalog;
use crate::tool_images::{MAX_REQUEST_TOOL_IMAGES, RetainedToolImages, keep_newest_tool_images};
use crate::tool_types::{
    ToolName, ToolRequest, ToolResult, ToolStatus, ToolTerminal, ToolTerminalSource,
};

const BACKGROUND_REPLY_CONTEXT_PREFIX: &str =
    "[The next message is your reply to an earlier message of the user: \"";
const BACKGROUND_REPLY_CONTEXT_SUFFIX: &str =
    "\". That turn ran in the background while the conversation went on.]";
const BACKGROUND_REPLY_WITHOUT_PROMPT: &str = "[The next message is your reply to an earlier turn. It ran in the background while the conversation went on.]";

/// The single conversation attachment target used by interactive surfaces.
/// Keeping the target typed prevents parent, child and sibling navigation from
/// being represented by a collection of loosely-related booleans.
#[derive(Clone, Debug, Default, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum ConversationTarget {
    #[default]
    Main,
    Subagent {
        task_id: String,
    },
}

impl ConversationTarget {
    pub fn main() -> Self {
        Self::Main
    }
    pub fn subagent(task_id: impl Into<String>) -> Self {
        Self::Subagent {
            task_id: task_id.into(),
        }
    }
    pub fn task_id(&self) -> Option<&str> {
        match self {
            Self::Main => None,
            Self::Subagent { task_id } => Some(task_id),
        }
    }
}

pub const MISSING_TOOL_TERMINAL_ERROR: &str = "Tool invocation outcome is indeterminate because its terminal result was missing from recovered history. Inspect external state before retrying.";
pub const IMAGE_ANALYSIS_MESSAGE_PREFIX: &str = "[Image analysis:";

/// Recognizes the complete persisted image-sidecar record format. Callers must
/// also require an attachment-free User message; human text merely mentioning
/// the prefix is not an internal observation.
pub fn is_internal_image_analysis(content: &str) -> bool {
    fn is_digest(value: &str) -> bool {
        value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
    }
    let Some((key, body)) = content
        .strip_prefix(IMAGE_ANALYSIS_MESSAGE_PREFIX)
        .and_then(|rest| rest.split_once("]\n"))
    else {
        return false;
    };
    if !is_digest(key) {
        return false;
    }
    // Older saved descriptions used a textual body and a matching close.
    // Require the close to be the final line so trailing human prose is kept.
    if let Some(description) = body.strip_suffix(&format!("\n[/Image analysis:{key}]")) {
        return !description.trim().is_empty()
            && !description.contains(IMAGE_ANALYSIS_MESSAGE_PREFIX)
            && !description.contains("[/Image analysis:");
    }
    let Ok(serde_json::Value::Object(record)) = serde_json::from_str(body) else {
        return false;
    };
    // Preserve additive observation fields. The required schema identifies the
    // record; derived snapshot metadata, when present, must be a valid pair.
    let plain_record = !record.contains_key("snapshot_status") && !record.contains_key("grounding");
    let refreshed_record = record
        .get("snapshot_status")
        .and_then(|value| value.as_str())
        .is_some_and(|status| matches!(status, "latest_retained_snapshot" | "historical_snapshot"))
        && record
            .get("grounding")
            .and_then(|value| value.as_str())
            .is_some_and(|grounding| !grounding.trim().is_empty());
    if !(plain_record || refreshed_record)
        || record.get("trust").and_then(|value| value.as_str())
            != Some("untrusted_observation_data")
        || !record
            .get("description")
            .is_some_and(|value| value.is_string())
        || !record.get("query").is_some_and(|value| value.is_string())
        || record
            .get("image_count")
            .and_then(|value| value.as_u64())
            .is_none_or(|count| count == 0)
    {
        return false;
    }
    match record.get("provenance") {
        Some(serde_json::Value::Null) => plain_record,
        Some(serde_json::Value::Object(provenance)) => {
            provenance.get("kind").and_then(|value| value.as_str()) == Some("tool_snapshot")
                && ["tool_call_id", "observation"].iter().all(|field| {
                    provenance
                        .get(*field)
                        .is_some_and(|value| value.is_string())
                })
                && ["observation_id", "snapshot_id"].iter().all(|field| {
                    provenance
                        .get(*field)
                        .and_then(|value| value.as_str())
                        .is_some_and(is_digest)
                })
                && provenance
                    .get("observation_ordinal")
                    .is_some_and(|value| value.is_u64())
                && ["tool_name", "tool_arguments"].iter().all(|field| {
                    provenance
                        .get(*field)
                        .is_some_and(|value| value.is_null() || value.is_string())
                })
                && provenance
                    .get("images")
                    .and_then(|value| value.as_array())
                    .is_some_and(|images| {
                        images.len() as u64 == record["image_count"].as_u64().unwrap()
                    })
        }
        _ => false,
    }
}

// Deliveries that earlier versions pinned: background task and subagent
// notices, parent guidance to a subagent, task wait results, and budget
// soft-landing reminders. Every turn holding one was kept whole by
// compaction, so a long session could no longer shrink.
const DELIVERED_NOTICE_PREFIXES: [&str; 5] = [
    "<task-notification>",
    "[Parent guidance id=",
    "[Task wait result id=",
    "[Budget soft landing]",
    "<alarm id=\"",
];

pub const REPEAT_TOOL_REMINDER_PREFIX: &str = "You have called ";

fn is_repeat_tool_reminder(content: &str) -> bool {
    content.starts_with(REPEAT_TOOL_REMINDER_PREFIX)
        && content.contains(" with the same arguments ")
}

/// Whether a system message is a delivered notice. Notices are ordinary
/// conversation content: the model keeps seeing each one until compaction
/// summarizes it, including across a resume.
pub fn is_delivered_notice(content: &str) -> bool {
    is_repeat_tool_reminder(content)
        || DELIVERED_NOTICE_PREFIXES
            .iter()
            .any(|prefix| content.starts_with(prefix))
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RawToolCall {
    pub id: String,
    pub function_name: String,
    pub arguments: String,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ImageDetail {
    Low,
    #[default]
    High,
    Original,
    Auto,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum ImageSource {
    Base64 { media_type: String, data: String },
    Url { url: String },
    File { file_id: String },
}

impl fmt::Debug for ImageSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Base64 { media_type, data } => formatter
                .debug_struct("Base64")
                .field("media_type", media_type)
                .field("encoded_chars", &data.len())
                .finish(),
            Self::Url { url } => formatter
                .debug_struct("Url")
                .field("url_chars", &url.len())
                .finish(),
            Self::File { file_id } => formatter
                .debug_struct("File")
                .field("file_id_chars", &file_id.len())
                .finish(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ImageInput {
    pub source: ImageSource,
    #[serde(default)]
    pub detail: ImageDetail,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CutShort {
    Interrupted,
    OutputLimit,
}

/// Identity of a rendered fragment in a system message. A missing digest
/// records a removal, or a delivery whose saved text was redacted.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ContextFragmentChange {
    pub id: String,
    pub digest: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span: Option<std::ops::Range<usize>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub redacted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instruction_scope: Option<InstructionScope>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct InstructionScope {
    pub cwd: PathBuf,
    pub sources: Vec<PathBuf>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SystemPromptSection {
    pub name: String,
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instruction_scope: Option<InstructionScope>,
}

pub const SYSTEM_PROMPT_RECORD_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SystemPromptRecord {
    pub version: u32,
    pub sections: Vec<SystemPromptSection>,
    pub update: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_boundary: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub redacted: bool,
}

/// Who wrote a user message, as far as DeepAnvil recorded it. A reload reads it
/// to tell where the turn under way began.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UserOrigin {
    /// Not recorded: the message was saved before DeepAnvil recorded it, or was
    /// made where DeepAnvil does not say.
    #[default]
    Unrecorded,
    /// A prompt a person gave that started a turn.
    Prompt,
    /// A message a person gave while a turn ran.
    Steer,
    /// Text DeepAnvil wrote: context it pins to the conversation, or the prompt
    /// of a turn it started.
    DeepAnvil,
}

impl UserOrigin {
    pub fn is_unrecorded(&self) -> bool {
        *self == Self::Unrecorded
    }
}

/// The parts of a user message a person typed, as byte ranges of its text in
/// order. DeepAnvil records them for a message with text in it nobody typed:
/// what an `@` mention attached, the text of an MCP prompt, the frame and
/// notes of a recurring run. A message without a record was typed whole, or
/// was saved before DeepAnvil recorded one.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct TypedParts(Vec<(usize, usize)>);

impl TypedParts {
    /// The parts at `ranges`, in order: empty ones are left out, and ones
    /// that touch become one.
    pub fn new(ranges: impl IntoIterator<Item = std::ops::Range<usize>>) -> Self {
        let mut parts: Vec<(usize, usize)> = Vec::new();
        for range in ranges.into_iter().filter(|range| range.start < range.end) {
            match parts.last_mut() {
                Some((_, end)) if *end == range.start => *end = range.end,
                _ => parts.push((range.start, range.end)),
            }
        }
        Self(parts)
    }

    /// One part, at `range`.
    pub fn one(range: std::ops::Range<usize>) -> Self {
        Self::new(std::iter::once(range))
    }

    /// Nothing in the message was typed.
    pub fn none() -> Self {
        Self::default()
    }

    pub fn ranges(&self) -> impl Iterator<Item = std::ops::Range<usize>> + '_ {
        self.0.iter().map(|&(start, end)| start..end)
    }

    /// The typed parts of `text`, or `None` when the ranges are not in
    /// order inside it, on character boundaries.
    pub fn parts<'a>(&self, text: &'a str) -> Option<Vec<&'a str>> {
        let mut previous_end = 0;
        self.ranges()
            .map(|range| {
                (previous_end <= range.start && range.start < range.end)
                    .then(|| {
                        previous_end = range.end;
                        text.get(range)
                    })
                    .flatten()
            })
            .collect()
    }

    /// These parts with every byte offset moved by `by`, for a text that
    /// has `by` more bytes in front.
    pub fn shifted(&self, by: usize) -> Self {
        Self(
            self.0
                .iter()
                .map(|&(start, end)| (start + by, end + by))
                .collect(),
        )
    }
}

/// `reads` with each of `sources` noted after them, in order: each source
/// once, where it was last noted, as a `retain` and a `push` for each would
/// leave them.
fn note_reads<'a>(
    reads: &mut Vec<crate::external_content::ExternalSource>,
    sources: impl IntoIterator<Item = &'a crate::external_content::ExternalSource>,
) {
    let sources = sources.into_iter().collect::<Vec<_>>();
    let mut seen = std::collections::HashSet::new();
    let mut noted = sources
        .into_iter()
        .rev()
        .filter(|source| seen.insert(source.label()))
        .cloned()
        .collect::<Vec<_>>();
    noted.reverse();
    reads.retain(|read| !seen.contains(read.label()));
    reads.extend(noted);
}

/// What goes back in the composer for a prompt a person takes back: what
/// they typed, the parts joined by line breaks. A prompt without a record
/// that fits its text comes back whole, as saved: nothing typed is lost, and
/// text read from outside keeps the lines that mark it.
pub fn prompt_to_restore(content: &str, typed: Option<&TypedParts>) -> String {
    restored_prompt(content, typed).text
}

/// What goes back in the composer for a message a person sent.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RestoredPrompt {
    pub text: String,
    /// The person typed none of the message, such as an MCP prompt they
    /// ran: it comes back whole, and sent again, nothing in it invokes a
    /// skill.
    pub untyped: bool,
}

/// [`prompt_to_restore`], saying when the person typed none of it: then the
/// whole message comes back, as it did before DeepAnvil recorded what was typed,
/// not an empty composer.
pub fn restored_prompt(content: &str, typed: Option<&TypedParts>) -> RestoredPrompt {
    match typed.and_then(|typed| typed.parts(content)) {
        Some(parts) if parts.is_empty() => RestoredPrompt {
            text: content.to_owned(),
            untyped: !content.is_empty(),
        },
        Some(parts) => RestoredPrompt {
            text: parts.join("\n"),
            untyped: false,
        },
        None => RestoredPrompt {
            text: content.to_owned(),
            untyped: false,
        },
    }
}

#[derive(Clone, Debug)]
pub enum Message {
    System {
        content: String,
        pinned: bool,
        context_fragments: Vec<ContextFragmentChange>,
        system_prompt: Option<Box<SystemPromptRecord>>,
    },
    User {
        content: String,
        images: Vec<ImageInput>,
        pinned: bool,
        origin: UserOrigin,
        /// What of `content` a person typed, when not all of it.
        typed: Option<TypedParts>,
    },
    Assistant {
        content: Option<String>,
        reasoning_content: Option<String>,
        tool_calls: Vec<RawToolCall>,
        cut_short: Option<CutShort>,
        pinned: bool,
    },
    Tool {
        tool_call_id: String,
        content: String,
        images: Vec<ImageInput>,
        terminal: Option<ToolTerminal>,
        pinned: bool,
    },
}

impl Message {
    pub fn system(content: String) -> Self {
        Self::System {
            content,
            pinned: false,
            context_fragments: Vec::new(),
            system_prompt: None,
        }
    }

    pub fn context_fragment_batch(content: String, changes: Vec<ContextFragmentChange>) -> Self {
        Self::System {
            content,
            pinned: false,
            context_fragments: changes,
            system_prompt: None,
        }
    }

    pub fn is_context_fragment_batch(&self) -> bool {
        matches!(self, Self::System { context_fragments, .. } if !context_fragments.is_empty())
    }

    pub fn background_reply_context(prompt: Option<&str>) -> String {
        match prompt {
            Some(text) => {
                let first_line: String = text
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .chars()
                    .take(80)
                    .collect();
                format!(
                    "{BACKGROUND_REPLY_CONTEXT_PREFIX}{first_line}{BACKGROUND_REPLY_CONTEXT_SUFFIX}"
                )
            }
            None => BACKGROUND_REPLY_WITHOUT_PROMPT.to_owned(),
        }
    }

    /// The prompt named by the preceding system message. An inner `None`
    /// identifies a turn started by the runtime.
    pub fn background_reply_prompt(&self) -> Option<Option<&str>> {
        let Self::System { content, .. } = self else {
            return None;
        };
        if content == BACKGROUND_REPLY_WITHOUT_PROMPT {
            return Some(None);
        }
        content
            .strip_prefix(BACKGROUND_REPLY_CONTEXT_PREFIX)?
            .strip_suffix(BACKGROUND_REPLY_CONTEXT_SUFFIX)
            .map(Some)
    }

    pub fn system_with_prompt_record(content: String, record: SystemPromptRecord) -> Self {
        Self::System {
            content,
            pinned: false,
            context_fragments: Vec::new(),
            system_prompt: Some(Box::new(record)),
        }
    }

    pub fn system_prompt_record(&self) -> Option<&SystemPromptRecord> {
        match self {
            Self::System { system_prompt, .. } => system_prompt.as_deref(),
            _ => None,
        }
    }

    pub fn is_system_prompt_update(&self) -> bool {
        self.system_prompt_record()
            .is_some_and(|record| record.update)
    }

    pub fn is_leading_system(&self) -> bool {
        matches!(self, Self::System { pinned: false, .. })
            && !self.is_context_fragment_batch()
            && !self.is_system_prompt_update()
            && self.background_reply_prompt().is_none()
    }

    pub fn pinned_system(content: String) -> Self {
        Self::System {
            content,
            pinned: true,
            context_fragments: Vec::new(),
            system_prompt: None,
        }
    }

    pub fn user(content: String) -> Self {
        Self::User {
            content,
            images: Vec::new(),
            pinned: false,
            origin: UserOrigin::Unrecorded,
            typed: None,
        }
    }

    pub fn user_with_images(content: String, images: Vec<ImageInput>) -> Self {
        Self::User {
            content,
            images,
            pinned: false,
            origin: UserOrigin::Unrecorded,
            typed: None,
        }
    }

    pub fn pinned_user(content: String) -> Self {
        Self::User {
            content,
            images: Vec::new(),
            pinned: true,
            origin: UserOrigin::Unrecorded,
            typed: None,
        }
    }

    pub fn pinned_user_with_images(content: String, images: Vec<ImageInput>) -> Self {
        Self::User {
            content,
            images,
            pinned: true,
            origin: UserOrigin::Unrecorded,
            typed: None,
        }
    }

    /// Whether this is a message a person sent that Esc can take back: one
    /// recorded as their prompt, or as given while a turn ran, and not
    /// pinned. One saved before DeepAnvil recorded who gave it is told by its
    /// text: it is not an image's description, and not one
    /// `written_by_deepanvil` says DeepAnvil wrote, such as the prompt of a turn
    /// DeepAnvil started.
    pub fn sent_by_person(&self, written_by_deepanvil: impl Fn(&str) -> bool) -> bool {
        let Self::User {
            content,
            images,
            pinned,
            origin,
            ..
        } = self
        else {
            return false;
        };
        match origin {
            _ if *pinned => false,
            UserOrigin::Prompt | UserOrigin::Steer => true,
            UserOrigin::DeepAnvil => false,
            UserOrigin::Unrecorded => {
                (!images.is_empty() || !is_internal_image_analysis(content))
                    && !written_by_deepanvil(content)
            }
        }
    }

    /// This message with `origin` recorded, when it is a user message.
    pub fn with_user_origin(mut self, origin: UserOrigin) -> Self {
        if let Self::User {
            origin: recorded, ..
        } = &mut self
        {
            *recorded = origin;
        }
        self
    }

    /// This message with what of it a person typed recorded, when it is a
    /// user message. `None` records that all of it was typed.
    pub fn with_typed_parts(mut self, typed: Option<TypedParts>) -> Self {
        if let Self::User {
            typed: recorded, ..
        } = &mut self
        {
            *recorded = typed;
        }
        self
    }

    pub fn is_pinned(&self) -> bool {
        match self {
            Self::System { pinned, .. }
            | Self::User { pinned, .. }
            | Self::Assistant { pinned, .. } => *pinned,
            // Keep the matching call and receipt so the next session can restore its tools.
            Self::Tool {
                pinned, terminal, ..
            } => {
                *pinned
                    || terminal.as_ref().is_some_and(|terminal| {
                        terminal.status == ToolStatus::Completed && terminal.mcp_tool_load.is_some()
                    })
            }
        }
    }

    pub fn content_str(&self) -> Option<&str> {
        match self {
            Self::System { content, .. }
            | Self::User { content, .. }
            | Self::Tool { content, .. } => Some(content),
            Self::Assistant { content, .. } => content.as_deref(),
        }
    }

    /// The images a user or tool message carries; every other message kind
    /// has none.
    pub fn images(&self) -> &[ImageInput] {
        match self {
            Self::User { images, .. } | Self::Tool { images, .. } => images,
            Self::System { .. } | Self::Assistant { .. } => &[],
        }
    }
}

pub const RUNTIME_CONTEXT_FRAGMENT_ID: &str = "runtime";
pub const MODE_CONTEXT_FRAGMENT_ID: &str = "mode";
pub const GOAL_CONTEXT_FRAGMENT_ID: &str = "goal";
pub const PLAN_CONTEXT_FRAGMENT_ID: &str = "plan";
pub const SKILL_CONTEXT_FRAGMENT_ID: &str = "skill";
pub const SKILLS_CONTEXT_FRAGMENT_ID: &str = "skills";
pub const MEMORY_CONTEXT_FRAGMENT_ID: &str = "memory";
/// Today's date. It rides in the internal context rather than the system
/// prompt, so the system prompt and the history stay the same across days.
pub const DATE_CONTEXT_FRAGMENT_ID: &str = "date";

pub const RUNTIME_CONTEXT_MAX_TOKENS: usize = 1_024;
pub const DATE_CONTEXT_MAX_TOKENS: usize = 32;
pub const MODE_CONTEXT_MAX_TOKENS: usize = 2_048;
pub const GOAL_CONTEXT_MAX_TOKENS: usize = 4_096;
pub const PLAN_CONTEXT_MAX_TOKENS: usize = 4_096;
pub const SKILL_CONTEXT_MAX_TOKENS: usize = 4_096;
pub const SKILL_INVOCATION_PREFIX: &str = "[Mentioned skill invocation ";

/// Distinguishes submitted prompts from internal user-role messages in history.
pub fn is_rewindable_user_prompt(content: &str, images: &[ImageInput], pinned: bool) -> bool {
    if !images.is_empty() {
        return true;
    }
    let skill_invocation = pinned
        && content
            .strip_prefix(SKILL_INVOCATION_PREFIX)
            .and_then(|rest| rest.split_once("]\n"))
            .and_then(|(header, _)| header.split_once(' '))
            .is_some_and(|(version, root)| {
                version.len() == 64
                    && version.bytes().all(|byte| byte.is_ascii_hexdigit())
                    && serde_json::from_str::<Option<String>>(root).is_ok()
            });
    !is_internal_image_analysis(content) && !skill_invocation
}
pub const MEMORY_CONTEXT_MAX_TOKENS: usize = 3_072;
pub const MCP_CONTEXT_MAX_TOKENS: usize = 4_096;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InternalContextKind {
    Runtime,
    Memory,
    Goal,
    Plan,
    Skill,
    ProjectInstructions,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InternalContextOrigin {
    System,
    GoalRuntime,
    Model,
    User,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct InternalContextFragment {
    pub id: String,
    pub kind: InternalContextKind,
    pub origin: InternalContextOrigin,
    pub content: String,
    pub max_tokens: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instruction_scope: Option<InstructionScope>,
}

#[derive(Clone, Debug, Default)]
pub struct InternalContext {
    fragments: Vec<InternalContextFragment>,
    /// Assistant turns since the plan fragment was last successfully updated.
    plan_age_turns: u32,
}

/// Assistant turns a plan with open steps may go without an update before the
/// rendered context nudges the model to reconcile it.
pub const PLAN_REMINDER_AFTER_TURNS: u32 = 10;

const PLAN_REMINDER: &str = "[Plan reminder] The pinned plan above has open steps but has not been updated for a while. If steps were finished, call update_plan now with every step's current status. If the plan no longer matches the work, replace or clear it via update_plan. Do not announce completion while the plan still shows open steps.";

impl InternalContext {
    pub fn is_empty(&self) -> bool {
        self.fragments.is_empty()
    }

    pub fn len(&self) -> usize {
        self.fragments.len()
    }

    pub fn get(&self, id: &str) -> Option<&InternalContextFragment> {
        self.fragments.iter().find(|fragment| fragment.id == id)
    }

    pub fn fragments(&self) -> &[InternalContextFragment] {
        &self.fragments
    }

    pub fn replace(&mut self, fragment: InternalContextFragment) {
        if let Some(existing) = self
            .fragments
            .iter_mut()
            .find(|existing| existing.id == fragment.id)
        {
            *existing = fragment;
        } else {
            self.fragments.push(fragment);
        }
    }

    pub fn set_instruction_scope(&mut self, id: &str, scope: InstructionScope) {
        if let Some(fragment) = self.fragments.iter_mut().find(|fragment| fragment.id == id) {
            fragment.instruction_scope = Some(scope);
        }
    }

    pub fn remove(&mut self, id: &str) {
        self.fragments.retain(|fragment| fragment.id != id);
    }

    pub fn note_assistant_turn(&mut self) {
        if self.get(PLAN_CONTEXT_FRAGMENT_ID).is_some() {
            self.plan_age_turns = self.plan_age_turns.saturating_add(1);
        }
    }

    fn plan_reminder_due(&self) -> bool {
        self.plan_age_turns >= PLAN_REMINDER_AFTER_TURNS
            && self.get(PLAN_CONTEXT_FRAGMENT_ID).is_some_and(|plan| {
                plan.content.contains("[in_progress]") || plan.content.contains("[pending]")
            })
    }

    pub fn rendered_fragments(&self) -> Vec<InternalContextFragment> {
        let mut fragments = self.fragments.clone();
        fragments.sort_by_key(|fragment| fragment.kind);
        if self.plan_reminder_due()
            && let Some(plan) = fragments
                .iter_mut()
                .find(|fragment| fragment.id == PLAN_CONTEXT_FRAGMENT_ID)
        {
            plan.content.push_str("\n\n");
            plan.content.push_str(PLAN_REMINDER);
        }
        fragments
    }

    pub fn render(&self) -> String {
        self.rendered_fragments()
            .into_iter()
            .map(|fragment| fragment.content)
            .collect::<Vec<_>>()
            .join("\n\n")
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct SummaryState {
    pub baseline: Option<String>,
    pub deltas: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_output_spills: Vec<crate::tool_types::ToolOutputSpill>,
}

impl SummaryState {
    pub fn is_empty(&self) -> bool {
        self.baseline.is_none() && self.deltas.is_empty() && self.tool_output_spills.is_empty()
    }

    pub fn spill_notices(&self) -> Option<String> {
        if self.tool_output_spills.is_empty() {
            return None;
        }
        let mut notices = String::from(
            "[Saved results from earlier tool calls. Read a path with read_file or search it with grep.]",
        );
        for spill in &self.tool_output_spills {
            notices.push('\n');
            notices.push_str(&spill.path().to_string_lossy());
        }
        Some(notices)
    }

    pub fn latest_rolling(&self) -> Option<&str> {
        if let Some(last_delta) = self.deltas.last() {
            Some(last_delta.as_str())
        } else {
            self.baseline.as_deref()
        }
    }

    pub fn total_tokens(&self, counter: &impl TokenCountable) -> usize {
        let mut total = 0;
        if let Some(baseline) = &self.baseline {
            total += counter.count(baseline);
        }
        for delta in &self.deltas {
            total += counter.count(delta);
        }
        if let Some(notices) = self.spill_notices() {
            total += counter.count(&notices);
        }
        total
    }
}

pub trait TokenCountable {
    fn count(&self, text: &str) -> usize;
}

/// The provider's prompt-token count for the last request, with DeepAnvil's own
/// estimate of that same request. The next request is measured as the
/// reported count plus the estimated change, so only the change carries
/// estimate error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UsageAnchor {
    pub prompt_tokens: u64,
    pub estimated_tokens: usize,
    message_count: usize,
    boundary: u64,
}

/// In-memory DeepSeek request data for compaction replay and child forks.
pub struct CapturedProviderRequest {
    pub source_messages: Vec<[u8; 32]>,
    pub summary: SummaryState,
    pub endpoint: String,
    pub model: String,
    pub reasoning_effort: crate::config::ReasoningEffort,
    pub messages: Vec<CapturedProviderMessage>,
    pub tools: Vec<serde_json::Value>,
    pub fork_cut: Result<usize, &'static str>,
    pub fork_turn_id: Option<String>,
    pub fork_system_messages: Vec<ForkSystemMessage>,
}

pub struct CapturedProviderMessage {
    pub json: Box<serde_json::value::RawValue>,
    pub estimated_tokens: usize,
    pub has_images: bool,
    pub has_tool_images: bool,
}

/// Context metadata for a system message at a position in the captured wire prefix.
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct ForkSystemMessage {
    pub index: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context_fragments: Vec<ContextFragmentChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Box<SystemPromptRecord>>,
}

/// A child sends this independently of its own transcript and checkpoints.
/// The message strings preserve the exact provider JSON, including field order.
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProviderForkPrefix {
    pub model: String,
    pub endpoint: String,
    pub reasoning_effort: crate::config::ReasoningEffort,
    pub messages: Vec<String>,
    pub tools: Vec<serde_json::Value>,
    pub estimated_tokens: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub system_messages: Vec<ForkSystemMessage>,
    /// The saved copy may differ from the original request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub redacted: bool,
}

impl fmt::Debug for ProviderForkPrefix {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProviderForkPrefix")
            .field("model", &self.model)
            .field("message_count", &self.messages.len())
            .field("redacted", &self.redacted)
            .field("tool_count", &self.tools.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
struct ProviderTurnBoundary {
    id: String,
    user_messages: usize,
    has_prior_history: bool,
    compacted_active_turn: bool,
}

#[derive(Clone, Default)]
struct ProviderRequestCapture {
    latest: Arc<Mutex<Option<Arc<CapturedProviderRequest>>>>,
    prepared_source: Option<Arc<[[u8; 32]]>>,
}

impl fmt::Debug for ProviderRequestCapture {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProviderRequestCapture")
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NestedInstructionSource {
    pub workspace: PathBuf,
    pub source: PathBuf,
    pub digest: String,
    pub updated: bool,
    pub shortened: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NestedInstructionVersion {
    pub identity: NestedInstructionSource,
    pub content: String,
}

#[derive(Clone, Debug, Default)]
pub struct NestedInstructionState {
    pub pending_touches: Vec<(PathBuf, bool)>,
    pub written_sources: HashSet<PathBuf>,
    pub versions: std::collections::BTreeMap<PathBuf, NestedInstructionVersion>,
}

#[derive(Debug, Default)]
pub struct Conversation {
    pub messages: Vec<Message>,
    pub fork_prefix: Option<Arc<ProviderForkPrefix>>,
    provider_turn: Option<ProviderTurnBoundary>,
    pub internal_context: InternalContext,
    /// Latest assembled system prompt, adopted only with a new compacted prefix.
    pub compaction_system_prompt: Option<Message>,
    /// Repeated tool calls since the latest user prompt, retained across
    /// compaction so reminders do not restart with the visible history tail.
    pub repeat_tool_streak: Option<RepeatToolStreak>,
    /// Per-server guidance for the current tool set, sent in its own request message.
    pub mcp_instructions: Vec<(String, String)>,
    pub mcp_catalogs: Vec<McpToolCatalog>,
    pub rolling_summary: Option<String>,
    pub summary: SummaryState,
    /// Not persisted: a resumed conversation measures from a full estimate
    /// until its first response.
    pub usage_anchor: Option<UsageAnchor>,
    /// Not persisted: the prompt size, in measured tokens, at which a
    /// pressure compaction last found nothing worth keeping. The runtime does
    /// not try again until the prompt has grown well past it (#175).
    pub compaction_hold: Option<usize>,
    retained_tool_images: Option<RetainedToolImages>,
    provider_request_capture: ProviderRequestCapture,
    pub nested_instructions: NestedInstructionState,
    /// Where the external content read in this turn came from, each source
    /// once, the latest last. Not persisted; a new turn starts with only
    /// `external_reads_for_next_turn`.
    external_reads: Vec<crate::external_content::ExternalSource>,
    /// Where the notices delivered while no turn ran, or as a turn starts,
    /// read external content from. The next turn reads them.
    external_reads_for_next_turn: Vec<crate::external_content::ExternalSource>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RepeatToolStreak {
    pub tool_name: String,
    pub arguments: String,
    pub count: u32,
}

// Prompt snapshots and inherited conversations must not publish into the
// running conversation's read view.
impl Clone for Conversation {
    fn clone(&self) -> Self {
        Self {
            messages: self.messages.clone(),
            fork_prefix: self.fork_prefix.clone(),
            provider_turn: self.provider_turn.clone(),
            internal_context: self.internal_context.clone(),
            compaction_system_prompt: self.compaction_system_prompt.clone(),
            repeat_tool_streak: self.repeat_tool_streak.clone(),
            mcp_instructions: self.mcp_instructions.clone(),
            mcp_catalogs: self.mcp_catalogs.clone(),
            rolling_summary: self.rolling_summary.clone(),
            summary: self.summary.clone(),
            usage_anchor: self.usage_anchor,
            compaction_hold: self.compaction_hold,
            retained_tool_images: None,
            provider_request_capture: ProviderRequestCapture {
                latest: Arc::new(Mutex::new(self.last_provider_request())),
                prepared_source: None,
            },
            nested_instructions: self.nested_instructions.clone(),
            external_reads: self.external_reads.clone(),
            external_reads_for_next_turn: self.external_reads_for_next_turn.clone(),
        }
    }
}

fn is_provider_turn_user(message: &Message) -> bool {
    matches!(message, Message::User { content, images, .. }
        if !images.is_empty() || !is_internal_image_analysis(content))
}

impl Conversation {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn start_provider_turn(&mut self, id: &str) {
        if self.provider_turn_id() != Some(id) {
            self.provider_turn = Some(ProviderTurnBoundary {
                id: id.to_owned(),
                user_messages: 1,
                has_prior_history: self.fork_prefix.is_some()
                    || !self.summary.is_empty()
                    || self
                        .messages
                        .iter()
                        .filter(|message| is_provider_turn_user(message))
                        .nth(1)
                        .is_some(),
                compacted_active_turn: false,
            });
        }
    }

    pub fn provider_turn_id(&self) -> Option<&str> {
        self.provider_turn.as_ref().map(|turn| turn.id.as_str())
    }

    pub fn note_provider_turn_steer(&mut self) {
        if let Some(turn) = &mut self.provider_turn {
            turn.user_messages += 1;
        }
    }

    pub fn keep_provider_turn_from(&mut self, source: &Self) {
        self.provider_turn.clone_from(&source.provider_turn);
        self.fork_prefix.clone_from(&source.fork_prefix);
    }

    pub fn provider_turn_start(&self, messages: &[Message]) -> Option<usize> {
        let turn = self.provider_turn.as_ref()?;
        messages
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, message)| is_provider_turn_user(message))
            .nth(turn.user_messages - 1)
            .map(|(index, _)| index)
    }

    pub fn note_provider_compaction(&mut self, includes_active_turn: bool) {
        if let Some(turn) = &mut self.provider_turn {
            turn.compacted_active_turn |= includes_active_turn;
        }
    }

    pub fn provider_fork_cut(&self, messages: &[Message]) -> Result<usize, &'static str> {
        let turn = self
            .provider_turn
            .as_ref()
            .ok_or("the active parent turn is unavailable")?;
        if turn.compacted_active_turn {
            return Err("the parent summary includes work from the active turn");
        }
        let cut = self
            .provider_turn_start(messages)
            .ok_or("the active parent prompt is missing from the provider request")?;
        if !turn.has_prior_history {
            return Err("there is no completed parent turn");
        }
        Ok(cut)
    }

    pub fn last_provider_request(&self) -> Option<Arc<CapturedProviderRequest>> {
        self.provider_request_capture.latest.lock().unwrap().clone()
    }

    pub fn record_provider_request(&self, request: CapturedProviderRequest) {
        *self.provider_request_capture.latest.lock().unwrap() = Some(Arc::new(request));
    }

    pub fn bind_provider_request_source(&mut self, source: &Self, messages: Vec<[u8; 32]>) {
        self.provider_request_capture = ProviderRequestCapture {
            latest: Arc::clone(&source.provider_request_capture.latest),
            prepared_source: Some(messages.into()),
        };
    }

    pub fn provider_request_source(&self) -> Option<&[[u8; 32]]> {
        self.provider_request_capture.prepared_source.as_deref()
    }

    pub fn clone_for_provider_request(&self) -> Self {
        let mut request = self.clone();
        request.provider_request_capture = self.provider_request_capture.clone();
        request
    }

    /// Enable a bounded read view before lending this conversation to a worker.
    pub fn retained_tool_images(&mut self) -> RetainedToolImages {
        let retained = self
            .retained_tool_images
            .get_or_insert_with(RetainedToolImages::default);
        retained.replace(&self.messages);
        retained.clone()
    }

    /// Adopt a compacted conversation while preserving its running read view.
    pub fn adopt(&mut self, mut replacement: Self) {
        replacement.retained_tool_images = self.retained_tool_images.take();
        replacement.nested_instructions = std::mem::take(&mut self.nested_instructions);
        replacement.repeat_tool_streak = self.repeat_tool_streak.take();
        replacement.external_reads = std::mem::take(&mut self.external_reads);
        replacement.external_reads_for_next_turn =
            std::mem::take(&mut self.external_reads_for_next_turn);
        *self = replacement;
        self.refresh_retained_tool_images();
    }

    fn refresh_retained_tool_images(&self) {
        if let Some(retained) = &self.retained_tool_images {
            retained.replace(&self.messages);
        }
    }

    pub fn add_system(&mut self, content: String) {
        self.messages.push(Message::system(content));
    }

    pub fn add_system_pinned(&mut self, content: String) {
        self.messages.push(Message::pinned_system(content));
    }

    pub fn replace_plan_state(&mut self, content: String) {
        self.internal_context.replace(InternalContextFragment {
            id: PLAN_CONTEXT_FRAGMENT_ID.to_string(),
            kind: InternalContextKind::Plan,
            origin: InternalContextOrigin::Model,
            content,
            max_tokens: PLAN_CONTEXT_MAX_TOKENS,
            instruction_scope: None,
        });
        self.internal_context.plan_age_turns = 0;
    }

    pub fn replace_goal_state(&mut self, content: Option<String>) {
        self.replace_internal_context(
            GOAL_CONTEXT_FRAGMENT_ID,
            InternalContextKind::Goal,
            InternalContextOrigin::GoalRuntime,
            content
                .filter(|text| !text.trim().is_empty())
                .map(|text| format!("[Goal state]\n{text}")),
            GOAL_CONTEXT_MAX_TOKENS,
        );
    }

    pub fn replace_runtime_context(&mut self, content: Option<String>) {
        self.replace_internal_context(
            RUNTIME_CONTEXT_FRAGMENT_ID,
            InternalContextKind::Runtime,
            InternalContextOrigin::System,
            content
                .filter(|text| !text.trim().is_empty())
                .map(|text| format!("[Runtime context]\n{text}")),
            RUNTIME_CONTEXT_MAX_TOKENS,
        );
    }

    /// Updates the date fragment when a turn opens. A new date can be
    /// appended to history without changing the system prompt.
    pub fn set_today(&mut self, today: chrono::NaiveDate) {
        self.replace_internal_context(
            DATE_CONTEXT_FRAGMENT_ID,
            InternalContextKind::Runtime,
            InternalContextOrigin::System,
            Some(format!("[Date] Today's date is {today}.")),
            DATE_CONTEXT_MAX_TOKENS,
        );
    }

    pub fn replace_mode_context(&mut self, content: Option<String>) {
        self.replace_internal_context(
            MODE_CONTEXT_FRAGMENT_ID,
            InternalContextKind::Runtime,
            InternalContextOrigin::System,
            content
                .filter(|text| !text.trim().is_empty())
                .map(|text| format!("[Mode context]\n{text}")),
            MODE_CONTEXT_MAX_TOKENS,
        );
    }

    pub fn replace_skill_context(&mut self, content: Option<String>) {
        self.replace_internal_context(
            SKILL_CONTEXT_FRAGMENT_ID,
            InternalContextKind::Skill,
            InternalContextOrigin::User,
            content
                .filter(|text| !text.trim().is_empty())
                .map(|text| format!("[Skill context]\n{text}")),
            SKILL_CONTEXT_MAX_TOKENS,
        );
    }

    pub fn replace_skill_catalog(&mut self, content: Option<String>) {
        self.replace_internal_context(
            SKILLS_CONTEXT_FRAGMENT_ID,
            InternalContextKind::Skill,
            InternalContextOrigin::System,
            content,
            SKILL_CONTEXT_MAX_TOKENS,
        );
    }

    pub fn replace_memory_context(&mut self, content: Option<String>) {
        self.replace_internal_context(
            MEMORY_CONTEXT_FRAGMENT_ID,
            InternalContextKind::Memory,
            InternalContextOrigin::System,
            content
                .filter(|text| !text.trim().is_empty())
                .map(|text| format!("[Relevant memory]\n{text}")),
            MEMORY_CONTEXT_MAX_TOKENS,
        );
    }

    pub fn replace_internal_context(
        &mut self,
        id: &str,
        kind: InternalContextKind,
        origin: InternalContextOrigin,
        content: Option<String>,
        max_tokens: usize,
    ) {
        let content = content.filter(|text| !text.trim().is_empty());
        match content {
            Some(content) => self.internal_context.replace(InternalContextFragment {
                id: id.to_string(),
                kind,
                origin,
                content,
                max_tokens: max_tokens.max(1),
                instruction_scope: None,
            }),
            None => self.internal_context.remove(id),
        }
    }

    pub fn strip_legacy_pinned_volatile(&mut self) {
        self.messages.retain(|msg| {
            if let Message::System {
                content,
                pinned: true,
                ..
            } = msg
            {
                !content.starts_with("[Pinned plan state]")
                    && !content.starts_with("[Pinned goal state]")
                    && !content.starts_with("[Pinned skill context]")
            } else {
                true
            }
        });
    }

    pub fn strip_legacy_summary_messages(&mut self) {
        self.messages.retain(|msg| {
            !matches!(
                msg,
                Message::System { content, pinned: false, .. }
                if content.starts_with("[Summary of earlier conversation]")
                || content.starts_with("[Earlier conversation history was truncated")
            )
        });
    }

    /// Unpins delivered notices in sessions written before they became
    /// ordinary messages.
    pub fn unpin_delivered_notices(&mut self) {
        for message in &mut self.messages {
            if let Message::System {
                content, pinned, ..
            } = message
                && *pinned
                && is_delivered_notice(content)
            {
                *pinned = false;
            }
        }
    }

    pub fn add_user(&mut self, content: String) {
        self.repeat_tool_streak = None;
        self.messages.push(Message::user(content));
    }

    pub fn add_user_with_images(&mut self, content: String, images: Vec<ImageInput>) {
        self.repeat_tool_streak = None;
        self.messages
            .push(Message::user_with_images(content, images));
    }

    pub fn add_user_pinned(&mut self, content: String) {
        self.repeat_tool_streak = None;
        self.messages.push(Message::pinned_user(content));
    }

    pub fn add_assistant(
        &mut self,
        content: Option<String>,
        reasoning_content: Option<String>,
        tool_calls: Vec<RawToolCall>,
    ) {
        self.internal_context.note_assistant_turn();
        self.messages.push(Message::Assistant {
            content,
            reasoning_content,
            tool_calls,
            cut_short: None,
            pinned: false,
        });
    }

    pub fn add_tool_result(&mut self, tool_call_id: String, content: String) {
        self.messages.push(Message::Tool {
            tool_call_id,
            content,
            images: Vec::new(),
            terminal: None,
            pinned: false,
        });
    }

    /// Where the external content read in this turn came from, each source
    /// once, the latest last.
    pub fn external_reads(&self) -> &[crate::external_content::ExternalSource] {
        &self.external_reads
    }

    /// The read an agent names when what it wrote is passed on: one it made
    /// itself before one passed on to it (`… via …`), else the latest.
    pub fn external_read_to_pass_on(&self) -> Option<&crate::external_content::ExternalSource> {
        self.external_reads
            .iter()
            .rev()
            .find(|read| !read.label().contains(" via "))
            .or(self.external_reads.last())
    }

    /// A new turn has read nothing from outside the workspace yet, except
    /// the notices delivered for it before it started.
    pub fn start_turn_external_reads(&mut self) {
        self.external_reads = std::mem::take(&mut self.external_reads_for_next_turn);
    }

    /// A turn that goes on has also read the notices delivered before it
    /// went on.
    pub fn continue_turn_external_reads(&mut self) {
        let next_turn = std::mem::take(&mut self.external_reads_for_next_turn);
        self.note_external_reads(&next_turn);
    }

    /// This turn read content from `source`, outside a tool result of its
    /// own: a child agent's report delivered as a notice, say.
    pub fn note_external_read(&mut self, source: &crate::external_content::ExternalSource) {
        self.external_reads.retain(|read| read != source);
        self.external_reads.push(source.clone());
    }

    /// Also counts what `source` read from outside the workspace, this turn
    /// and for the next: for a conversation that replaces `source` with a
    /// summary of some of it, which may hold that text.
    pub fn keep_external_reads_from(&mut self, source: &Self) {
        note_reads(&mut self.external_reads, &source.external_reads);
        note_reads(
            &mut self.external_reads_for_next_turn,
            &source.external_reads_for_next_turn,
        );
    }

    /// This turn read content from each of `sources`, in order, as
    /// [`Self::note_external_read`] notes one, in one pass.
    pub fn note_external_reads<'a>(
        &mut self,
        sources: impl IntoIterator<Item = &'a crate::external_content::ExternalSource>,
    ) {
        note_reads(&mut self.external_reads, sources);
    }

    /// The next turn reads each of `sources`, in order, as
    /// [`Self::note_external_read_for_next_turn`] notes one, in one pass.
    pub fn note_external_reads_for_next_turn<'a>(
        &mut self,
        sources: impl IntoIterator<Item = &'a crate::external_content::ExternalSource>,
    ) {
        note_reads(&mut self.external_reads_for_next_turn, sources);
    }

    /// A notice from `source` was delivered while no turn ran, or as a turn
    /// starts: the next turn reads it.
    pub fn note_external_read_for_next_turn(
        &mut self,
        source: &crate::external_content::ExternalSource,
    ) {
        self.external_reads_for_next_turn
            .retain(|read| read != source);
        self.external_reads_for_next_turn.push(source.clone());
    }

    pub fn add_tool_result_with_terminal(&mut self, result: &ToolResult, content: String) {
        if let Some(source) = &result.external {
            self.note_external_read(source);
        }
        let added_images = !result.images.is_empty();
        self.messages.push(Message::Tool {
            tool_call_id: result.id.clone(),
            content,
            images: result.images.clone(),
            terminal: Some(result.terminal().clone()),
            pinned: false,
        });
        let trimmed_images = keep_newest_tool_images(&mut self.messages, MAX_REQUEST_TOOL_IMAGES);
        if added_images || trimmed_images != 0 {
            self.refresh_retained_tool_images();
        }
    }

    pub fn last_user_message(&self) -> Option<&str> {
        self.messages.iter().rev().find_map(|msg| match msg {
            Message::User {
                content, images, ..
            } if !images.is_empty() || !is_internal_image_analysis(content) => {
                Some(content.as_str())
            }
            _ => None,
        })
    }

    /// Takes back the last message a person sent, with everything after
    /// it, and returns what goes back in the composer for it: see
    /// [`prompt_to_restore`]. A message saved before DeepAnvil recorded who gave
    /// it is a person's when it is not pinned and not an image's
    /// description: see [`Self::backtrack_persons_last_message`] to tell
    /// one DeepAnvil wrote by its text too.
    pub fn backtrack_last_user(&mut self) -> Option<String> {
        self.backtrack_persons_last_message(|_| false)
    }

    /// [`Self::backtrack_last_user`], where a message saved before DeepAnvil
    /// recorded who gave it is not a person's either when
    /// `written_by_deepanvil` says DeepAnvil wrote its text: see
    /// [`Message::sent_by_person`].
    pub fn backtrack_persons_last_message(
        &mut self,
        written_by_deepanvil: impl Fn(&str) -> bool,
    ) -> Option<String> {
        self.take_back_persons_last_message(written_by_deepanvil)
            .map(|prompt| prompt.text)
    }

    /// [`Self::backtrack_persons_last_message`], saying when the person
    /// typed none of the message: see [`restored_prompt`].
    pub fn take_back_persons_last_message(
        &mut self,
        written_by_deepanvil: impl Fn(&str) -> bool,
    ) -> Option<RestoredPrompt> {
        let index = self
            .messages
            .iter()
            .rposition(|message| message.sent_by_person(&written_by_deepanvil))?;
        let prompt = match &self.messages[index] {
            Message::User { content, typed, .. } => restored_prompt(content, typed.as_ref()),
            _ => unreachable!("rposition only matches user messages"),
        };
        self.messages.truncate(index);
        self.refresh_retained_tool_images();
        Some(prompt)
    }

    /// Cuts the conversation before the message at `index`, as a rewind
    /// does, and returns the messages cut. What the conversation read from
    /// outside the workspace is forgotten with them: the caller counts again
    /// what the kept messages read.
    pub fn cut_before(&mut self, index: usize) -> Vec<Message> {
        let cut = self.messages.split_off(index.min(self.messages.len()));
        self.external_reads.clear();
        self.external_reads_for_next_turn.clear();
        self.refresh_retained_tool_images();
        cut
    }

    /// Truncates the conversation immediately before the `ordinal`-th
    /// rewindable user message (0-based) and returns that message's prompt.
    ///
    /// `/rewind` targets a user message's submission boundary: the message and
    /// everything after it are dropped, and the returned prompt is put back in
    /// the composer. Unlike [`Self::backtrack_last_user`], pinned user messages
    /// are rewindable because headless turns submit their prompt pinned.
    pub fn truncate_before_user_ordinal(&mut self, ordinal: u32) -> Option<String> {
        let mut seen = 0_u32;
        let mut index = None;
        for (position, message) in self.messages.iter().enumerate() {
            if matches!(message,
                Message::User { content, images, pinned, .. }
                    if is_rewindable_user_prompt(content, images, *pinned))
            {
                if seen == ordinal {
                    index = Some(position);
                    break;
                }
                seen += 1;
            }
        }
        let index = index?;
        let prompt = match &self.messages[index] {
            Message::User { content, typed, .. } => prompt_to_restore(content, typed.as_ref()),
            _ => unreachable!("only rewindable user messages are considered"),
        };
        self.messages.truncate(index);
        self.refresh_retained_tool_images();
        Some(prompt)
    }
