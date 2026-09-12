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
