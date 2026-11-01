use deepanvil_runtime::mentions::MentionBindings;
use std::collections::{HashMap, VecDeque};

use crate::composer_images::{ComposerImageAttachment, ComposerImageState};
use crate::composer_textarea::{expand_pending_pastes_with_bindings, retain_active_pending_pastes};
use crate::protocol::{ChildQueueEdit, SubmitToken, UserAction};
#[cfg(test)]
use crate::transcript_state::ChatMessage;
use crate::types::AppState;
#[cfg(test)]
use crate::types::AppStatus;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct QueuedUserMessage {
    id: u64,
    visible_text: String,
    submission_text: String,
    composer_bindings: MentionBindings,
    submission_bindings: MentionBindings,
    pending_pastes: Vec<(String, String)>,
    images: Vec<ComposerImageAttachment>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct QueuedComposerState {
    pub(crate) visible_text: String,
    pub(crate) mention_bindings: MentionBindings,
    pub(crate) pending_pastes: Vec<(String, String)>,
    pub(crate) images: Vec<ComposerImageAttachment>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct QueuedPreviewSnapshot {
    pub(crate) len: usize,
    pub(crate) first: String,
    pub(crate) second: Option<String>,
    pub(crate) latest: Option<String>,
}

pub(crate) struct QueuedSubmissionView {
    pub(crate) preview: QueuedPreviewSnapshot,
    pub(crate) error: Option<String>,
}

pub(crate) struct QueuedSubmissionState {
    projection: deepanvil_runtime::prompt_queue::PromptQueueSnapshot,
    pending_composers: VecDeque<PendingQueuedComposer>,
    composers_by_id: HashMap<deepanvil_runtime::prompt_queue::QueuedSubmissionId, QueuedComposerState>,
    pending_edit: Option<PendingQueuedEdit>,
    ready_edit: Option<QueuedComposerState>,
    error: Option<String>,
}

struct PendingQueuedComposer {
    submission_text: String,
    submission_bindings: MentionBindings,
    composer: QueuedComposerState,
}

struct PendingQueuedEdit {
    id: deepanvil_runtime::prompt_queue::QueuedSubmissionId,
    composer: QueuedComposerState,
}

impl Default for QueuedSubmissionState {
    fn default() -> Self {
        Self {
            projection: deepanvil_runtime::prompt_queue::PromptQueueSnapshot::default(),
            pending_composers: VecDeque::new(),
            composers_by_id: HashMap::new(),
            pending_edit: None,
            ready_edit: None,
            error: None,
        }
    }
}

impl QueuedSubmissionState {
    pub(crate) fn snapshot(&self) -> &deepanvil_runtime::prompt_queue::PromptQueueSnapshot {
        &self.projection
    }

    pub(crate) fn replace_runtime_projection(
        &mut self,
        snapshot: deepanvil_runtime::prompt_queue::PromptQueueSnapshot,
        confirmed_delete: Option<&deepanvil_runtime::prompt_queue::QueuedSubmissionId>,
    ) {
        let snapshot = if snapshot.revision < self.projection.revision {
            if confirmed_delete.is_none() {
                return;
            }
            // A late command reply can still confirm an edit already seen
            // by the watcher. Settle that acknowledgement against the newest
            // contents, without restoring the command's older queue.
            self.projection.clone()
        } else {
            snapshot
        };
        for item in &snapshot.items {
            let is_new = !self
                .projection
                .items
                .iter()
                .any(|previous| previous.id == item.id);
            if !is_new || self.composers_by_id.contains_key(&item.id) {
                continue;
            }
            let Some(index) = self.pending_composers.iter().position(|pending| {
                pending.submission_text == item.input.text
                    && pending.submission_bindings == item.input.mention_bindings
                    && ComposerImageState::image_inputs(&pending.composer.images)
                        == item.input.images
            }) else {
                continue;
            };
            let pending = self
                .pending_composers
                .remove(index)
                .expect("matched pending queue composer");
            self.composers_by_id
                .insert(item.id.clone(), pending.composer);
        }
        if let Some(pending) = self.pending_edit.take() {
            if confirmed_delete == Some(&pending.id)
                && !snapshot.items.iter().any(|item| item.id == pending.id)
            {
                self.ready_edit = Some(pending.composer);
            } else {
                self.pending_edit = Some(pending);
            }
        }
        self.composers_by_id
            .retain(|id, _| snapshot.items.iter().any(|item| item.id == *id));
        self.projection = snapshot;
        self.error = None;
    }

    pub(crate) fn apply_child_update(
        &mut self,
        snapshot: deepanvil_runtime::prompt_queue::PromptQueueSnapshot,
        edit: Option<ChildQueueEdit>,
    ) -> Option<String> {
        let deleted_id = match &edit {
            Some(ChildQueueEdit::Deleted(id)) => Some(id),
            _ => None,
        };
        self.replace_runtime_projection(snapshot, deleted_id);
        if let Some(ChildQueueEdit::RevisionConflict { id, message }) = edit
            && self.pending_edit.as_ref().is_some_and(|edit| edit.id == id)
        {
            self.ready_edit = self.pending_edit.take().map(|edit| edit.composer);
            return Some(message);
        }
        None
    }

    fn message_for_turn(&self, turn_id: &str) -> Option<(String, Vec<ComposerImageAttachment>)> {
        let item = self
            .projection
            .items
            .iter()
            .find(|item| item.client_user_message_id.turn_id().as_str() == turn_id)?;
        // People see marked text without the marker lines.
        let unmark = |text: &str| deepanvil_core::external_content::unmark(text).into_owned();
        Some(match self.composers_by_id.get(&item.id) {
            Some(composer) => (unmark(&composer.visible_text), composer.images.clone()),
            None => (unmark(&item.input.text), Vec::new()),
        })
    }

    fn remember_composer(&mut self, message: QueuedUserMessage) {
        self.pending_composers.push_back(PendingQueuedComposer {
            submission_text: message.submission_text,
            submission_bindings: message.submission_bindings,
            composer: QueuedComposerState {
                visible_text: message.visible_text,
                mention_bindings: message.composer_bindings,
                pending_pastes: message.pending_pastes,
                images: message.images,
            },
        });
    }

    #[cfg(test)]
    fn enqueue(
        &mut self,
        message: QueuedUserMessage,
        capacity: usize,
    ) -> Result<(), QueuedUserMessage> {
        if self.projection.items.len() >= capacity {
            return Err(message);
        }
        let input = message.submission_text().to_string();
        let mut state =
            deepanvil_runtime::prompt_queue::PromptQueueState::from_snapshot(self.projection.clone());
        self.projection = state
            .apply(
                deepanvil_runtime::prompt_queue::PromptQueueAction::Add {
                    input: input.into(),
                },
                chrono::Utc::now().timestamp_millis(),
            )
            .expect("test queue input is valid");
        self.error = None;
        Ok(())
    }

    fn begin_latest_edit(&mut self) -> Option<deepanvil_runtime::prompt_queue::PromptQueueAction> {
        if self.pending_edit.is_some() {
            return None;
        }
        // The message the runtime has sent is the turn under way, not one to
        // take back.
        let running = self.projection.running_item().map(|item| &item.id);
        let item = self
            .projection
            .items
            .iter()
            .rev()
            .find(|item| Some(&item.id) != running)?;
        self.pending_edit = Some(PendingQueuedEdit {
            id: item.id.clone(),
            composer: self
                .composers_by_id
                .get(&item.id)
                .cloned()
                .unwrap_or_else(|| queued_composer_from_runtime(item)),
        });
        Some(deepanvil_runtime::prompt_queue::PromptQueueAction::Delete {
            expected_revision: self.projection.revision,
            id: item.id.clone(),
        })
    }

    fn cancel_latest_edit(&mut self) {
        self.pending_edit = None;
    }

    pub(crate) fn take_pending_edit(&mut self) -> Option<QueuedComposerState> {
        self.pending_edit.take().map(|edit| edit.composer)
    }

    fn take_ready_edit(&mut self) -> Option<QueuedComposerState> {
        self.ready_edit.take()
    }

    #[cfg(test)]
    fn pop_latest(&mut self) -> Option<QueuedUserMessage> {
        let item = self.projection.items.pop()?;
        let (visible_text, images) =
            ComposerImageState::restore_from_inputs(&item.input.text, item.input.images.clone());
        Some(QueuedUserMessage {
            id: 0,
            visible_text,
            submission_text: item.input.text,
            composer_bindings: item.input.mention_bindings.clone(),
            submission_bindings: item.input.mention_bindings,
            pending_pastes: Vec::new(),
            images,
        })
    }

    #[cfg(test)]
    fn begin_next(&mut self) -> Option<QueuedUserMessage> {
        None
    }

    #[cfg(test)]
    fn in_flight_prompt(&self) -> Option<String> {
        None
    }

    #[cfg(test)]
    fn take_rejected(&mut self) -> Option<QueuedComposerState> {
        None
    }

    fn suspend(&mut self) {
        self.projection.paused = true;
    }

    fn resume_autosend(&mut self) {
        self.projection.paused = false;
    }

    fn pending_or_in_flight(&self) -> bool {
        !self.projection.items.is_empty() || self.projection.dispatch.is_some()
    }

    #[cfg(test)]
    fn in_flight(&self) -> bool {
        self.projection.dispatch.is_some()
    }

    #[cfg(test)]
    fn fail_dispatch(&mut self, error: String) -> Option<QueuedUserMessage> {
        self.error = Some(error);
        None
    }

    fn report_error(&mut self, error: String) {
        self.error = Some(error);
    }

    fn reset(&mut self) {
        *self = Self::default();
    }

    fn view(&self) -> Option<QueuedSubmissionView> {
        Some(QueuedSubmissionView {
            preview: QueuedPreviewSnapshot::from_projection(&self.projection)?,
            error: self.error.clone(),
        })
    }

    #[cfg(test)]
    fn pending_visible_text(&self) -> Vec<&str> {
        self.projection
            .items
            .iter()
            .map(|item| item.input.text.as_str())
            .collect()
    }

    #[cfg(test)]
    fn pending_submission_binding_count(&self, index: usize) -> Option<usize> {
        self.projection.items.get(index).map(|_| 0)
    }

    #[cfg(test)]
    fn in_flight_id(&self) -> Option<u64> {
        None
    }

    #[cfg(test)]
    fn autosend_enabled(&self) -> bool {
        !self.projection.paused
    }

    #[cfg(test)]
    fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }
}

impl QueuedPreviewSnapshot {
    /// The messages of the runtime's queue that wait to be sent. The one it
    /// has sent stays in its queue until its turn ends, but it is the turn
    /// under way, which the conversation shows as the user's message.
    fn from_projection(
        projection: &deepanvil_runtime::prompt_queue::PromptQueueSnapshot,
    ) -> Option<Self> {
        let running = projection.running_item().map(|item| &item.id);
        let waiting = projection
            .items
            .iter()
            .filter(|item| Some(&item.id) != running)
            .collect::<Vec<_>>();
        let len = waiting.len();
        let preview = |index: usize| {
            waiting
                .get(index)
                .map(|item| compact_preview(&runtime_queue_preview_text(&item.input)))
        };
        Some(Self {
            len,
            first: preview(0)?,
            second: (len == 2).then(|| preview(1)).flatten(),
            latest: (len > 2).then(|| preview(len - 1)).flatten(),
        })
    }

    #[cfg(test)]
    pub(crate) fn from_queue(queue: &VecDeque<QueuedUserMessage>) -> Option<Self> {
        Self::from_queue_with(queue, || {})
    }

    #[cfg(test)]
    fn from_queue_with(
        queue: &VecDeque<QueuedUserMessage>,
        mut on_read: impl FnMut(),
    ) -> Option<Self> {
        let len = queue.len();
        let first = queue.front().map(|message| {
            on_read();
            message.preview_text()
        })?;
        let (second, latest) = if len == 2 {
            let second = queue.get(1).map(|message| {
                on_read();
                message.preview_text()
            });
            (second, None)
        } else if len > 2 {
            let latest = queue.back().map(|message| {
                on_read();
                message.preview_text()
            });
            (None, latest)
        } else {
            (None, None)
        };
        Some(Self {
            len,
            first,
            second,
            latest,
        })
    }

    #[cfg(test)]
    fn from_queue_with_probe(
        queue: &VecDeque<QueuedUserMessage>,
        on_read: impl FnMut(),
    ) -> Option<Self> {
        Self::from_queue_with(queue, on_read)
    }
}

/// The notice for a queued message the runtime gave back: which one, and
/// why it did not start.
pub(crate) fn returned_queue_notice(
    entry: &deepanvil_runtime::prompt_queue::ReturnedSubmission,
) -> String {
    format!(
        "The queued message \"{}\" came back to the composer: {}",
        compact_preview(&runtime_queue_preview_text(&entry.submission.input)),
        entry.reason
    )
}

pub(crate) fn runtime_queue_preview_text(
    input: &deepanvil_runtime::prompt_queue::PromptQueueInput,
) -> String {
    let mut text = deepanvil_core::external_content::unmark(&input.text)
        .trim()
        .to_string();
    for number in 1..=input.images.len() {
        if !text.is_empty() {
            text.push(' ');
        }
        text.push_str(&format!("[Image #{number}]"));
    }
    text
}

fn compact_preview(text: &str) -> String {
    const MAX_PREVIEW_CHARS: usize = 256;
    const MAX_SCANNED_CHARS: usize = MAX_PREVIEW_CHARS * 4;

    let mut output = String::with_capacity(MAX_PREVIEW_CHARS);
    let mut output_chars = 0;
    let mut pending_space = false;
    for (scanned, ch) in text.chars().enumerate() {
        if scanned >= MAX_SCANNED_CHARS {
            append_preview_ellipsis(&mut output, &mut output_chars, MAX_PREVIEW_CHARS);
            return output;
        }
        if ch.is_whitespace() {
            pending_space |= !output.is_empty();
            continue;
        }
        if pending_space {
            if output_chars + 1 >= MAX_PREVIEW_CHARS {
                append_preview_ellipsis(&mut output, &mut output_chars, MAX_PREVIEW_CHARS);
                return output;
            }
            output.push(' ');
            output_chars += 1;
            pending_space = false;
        }
        if output_chars + 1 >= MAX_PREVIEW_CHARS {
            append_preview_ellipsis(&mut output, &mut output_chars, MAX_PREVIEW_CHARS);
            return output;
        }
        output.push(ch);
        output_chars += 1;
    }
    output
}

fn append_preview_ellipsis(output: &mut String, output_chars: &mut usize, limit: usize) {
    if *output_chars >= limit {
        output.pop();
        *output_chars = output_chars.saturating_sub(1);
    }
    output.push('…');
    *output_chars += 1;
}

fn queued_composer_from_runtime(
    item: &deepanvil_runtime::prompt_queue::QueuedSubmission,
) -> QueuedComposerState {
    let (visible_text, images) =
        ComposerImageState::restore_from_inputs(&item.input.text, item.input.images.clone());
    QueuedComposerState {
        visible_text,
        mention_bindings: item.input.mention_bindings.clone(),
        pending_pastes: Vec::new(),
        images,
    }
}

/// A message the user sent before the turn it would follow was under way,
/// with what the submit path was given for it, kept until it can be sent: see
/// [`AppState::holds_submissions`].
pub(crate) enum HeldSubmission {
    /// Sent from the composer while the conversation was idle, or by an MCP
    /// prompt then: a plain submit, which starts a turn of its own.
    Plain {
        target: crate::protocol::SubmissionTarget,
        visible_text: String,
        prompt: String,
        bindings: MentionBindings,
        images: Vec<ComposerImageAttachment>,
        pending_pastes: Vec<(String, String)>,
    },
    /// Queued, or sent now, while a turn was running: a follow-up queued
    /// behind it.
    FollowUp(
        QueuedUserMessage,
        crate::protocol::SubmissionTarget,
        crate::queued_input_actions::FollowUp,
    ),
}

impl HeldSubmission {
    pub(crate) fn target(&self) -> &crate::protocol::SubmissionTarget {
        match self {
            Self::Plain { target, .. } | Self::FollowUp(_, target, _) => target,
        }
    }

    pub(crate) fn follow_up(&self) -> crate::queued_input_actions::FollowUp {
        match self {
            Self::FollowUp(_, target, follow_up) if target.is_agent_view() => *follow_up,
            _ => crate::queued_input_actions::FollowUp::Queue,
        }
    }

    /// What the conversation shows for it.
    pub(crate) fn visible_text(&self) -> &str {
        match self {
            Self::Plain { visible_text, .. } => visible_text,
            Self::FollowUp(message, ..) => message.visible_text(),
        }
    }

    fn preview(&self) -> String {
        compact_preview(self.visible_text())
    }

    /// It as the follow-up the composer queues behind a running turn. `None`
    /// when there is nothing to send: no text, and no image label.
    pub(crate) fn into_follow_up(self) -> Option<QueuedUserMessage> {
        match self {
            Self::Plain {
                visible_text,
                bindings,
                images,
                pending_pastes,
                ..
            } => QueuedUserMessage::from_composer_with_images(
                visible_text,
                pending_pastes,
                bindings,
                images,
            ),
            Self::FollowUp(message, ..) => Some(message),
        }
    }

    /// It as what the composer sends when no turn runs: the text the
    /// conversation shows, the prompt, its mention bindings and its images.
    pub(crate) fn into_plain(
        self,
    ) -> (
        String,
        String,
        MentionBindings,
        Vec<ComposerImageAttachment>,
    ) {
        match self {
            Self::Plain {
                visible_text,
                prompt,
                bindings,
                images,
                ..
            } => (visible_text, prompt, bindings, images),
            Self::FollowUp(message, ..) => (
                message.visible_text().to_string(),
                message.submission_text().to_string(),
                message.submission_bindings().clone(),
                message.images().to_vec(),
            ),
        }
    }
}

impl QueuedUserMessage {
    #[cfg(test)]
    pub(crate) fn from_composer(
        visible_text: String,
        pending_pastes: Vec<(String, String)>,
        mention_bindings: MentionBindings,
    ) -> Option<Self> {
        Self::from_composer_with_images(visible_text, pending_pastes, mention_bindings, Vec::new())
    }

    pub(crate) fn from_composer_with_images(
        visible_text: String,
        pending_pastes: Vec<(String, String)>,
        mut mention_bindings: MentionBindings,
        images: Vec<ComposerImageAttachment>,
    ) -> Option<Self> {
        mention_bindings.reconcile(&visible_text);

        let trimmed_visible = visible_text.trim().to_string();
        if trimmed_visible.is_empty() {
            return None;
        }

        // A trim at each end, each its own edit.
        let mut composer_bindings = mention_bindings.clone();
        composer_bindings.trim();
        debug_assert_eq!(composer_bindings.text(), trimmed_visible);

        let mut submission_bindings = mention_bindings;
        let expanded = expand_pending_pastes_with_bindings(
            &visible_text,
            &pending_pastes,
            &mut submission_bindings,
        );
        let (submission_text, submission_bindings) =
            ComposerImageState::submission_text_and_bindings(
                &expanded,
                &images,
                &submission_bindings,
            );

        let mut pending_pastes = pending_pastes;
        retain_active_pending_pastes(&trimmed_visible, &mut pending_pastes);

        Some(Self {
            id: 0,
            visible_text: trimmed_visible,
            submission_text,
            composer_bindings,
            submission_bindings,
            pending_pastes,
            images,
        })
    }

    pub(crate) fn visible_text(&self) -> &str {
        &self.visible_text
    }

    #[cfg(test)]
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn submission_text(&self) -> &str {
        &self.submission_text
    }

    #[cfg(test)]
    pub(crate) fn composer_bindings(&self) -> &MentionBindings {
        &self.composer_bindings
    }

    pub(crate) fn submission_bindings(&self) -> &MentionBindings {
        &self.submission_bindings
    }

    pub(crate) fn images(&self) -> &[ComposerImageAttachment] {
        &self.images
    }

    #[cfg(test)]
    pub(crate) fn preview_text(&self) -> String {
        self.visible_text
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    }

    #[cfg(test)]
    pub(crate) fn into_composer_state(self) -> QueuedComposerState {
        QueuedComposerState {
            visible_text: self.visible_text,
            mention_bindings: self.composer_bindings,
            pending_pastes: self.pending_pastes,
            images: self.images,
        }
    }
}

impl AppState {
    /// Whether what the user sends is held back, shown above the composer
    /// instead of sent: the conversation resumed at launch has not loaded yet
    /// (its history is about to take the place of the conversation, and the
    /// prompt given with it goes first), or the turn started after it is not
    /// active yet (a message queued now would wait in the controller's own line,
    /// behind that whole turn, where nothing shows it).
    pub(crate) fn holds_submissions(&self) -> bool {
        self.startup_history_pending || self.awaited_turn.is_some()
    }

    /// Whether the held messages wait for the turn of the submit named
    /// `token`. A submit or operation that has no token, or a different one,
    /// is not the one: the events about it come in the controller's own order,
    /// which is not the order the renderer sent its messages in.
    pub(crate) fn waits_for_turn_of(&self, token: Option<SubmitToken>) -> bool {
        token.is_some() && self.awaited_turn == token
    }

    /// A token not given to any submit before.
    pub(crate) fn new_submit_token(&mut self) -> SubmitToken {
        self.next_submit_token += 1;
        SubmitToken::new(self.next_submit_token)
    }

    /// What the strip above the composer shows of the messages held back.
    pub(crate) fn held_submissions_preview(&self) -> Option<QueuedPreviewSnapshot> {
        let len = self.held_submissions.len();
        let preview = |index: usize| {
            self.held_submissions
                .get(index)
                .map(HeldSubmission::preview)
        };
        Some(QueuedPreviewSnapshot {
            len,
            first: preview(0)?,
            second: (len == 2).then(|| preview(1)).flatten(),
            latest: (len > 2).then(|| preview(len - 1)).flatten(),
        })
    }

    pub(crate) fn runtime_queue_revision(&self) -> deepanvil_runtime::prompt_queue::QueueRevision {
        self.queued_submission.projection.revision
    }
    pub(crate) fn replace_runtime_queue_projection(
        &mut self,
        snapshot: deepanvil_runtime::prompt_queue::PromptQueueSnapshot,
    ) {
        self.queued_submission
            .replace_runtime_projection(snapshot, None);
    }

    /// The queued message a turn the runtime started answers, as it was
    /// typed here when this client queued it.
    pub(crate) fn queued_message_for_turn(
        &self,
        turn_id: &str,
    ) -> Option<(String, Vec<ComposerImageAttachment>)> {
        self.queued_submission.message_for_turn(turn_id)
    }

    pub(crate) fn remember_runtime_queued_message(&mut self, message: QueuedUserMessage) {
        self.visible_queue_mut().remember_composer(message);
    }

    pub(crate) fn replace_runtime_queue_control_projection(
        &mut self,
        snapshot: deepanvil_runtime::prompt_queue::PromptQueueSnapshot,
        deleted_id: Option<&deepanvil_runtime::prompt_queue::QueuedSubmissionId>,
    ) {
        self.queued_submission
            .replace_runtime_projection(snapshot, deleted_id);
    }
    #[cfg(test)]
    pub(crate) fn enqueue_user_message(
        &mut self,
        message: QueuedUserMessage,
    ) -> Result<(), QueuedUserMessage> {
        self.queued_submission
            .enqueue(message, crate::channels::USER_ACTION_CAPACITY)
    }

    #[cfg(test)]
    pub(crate) fn pop_latest_queued_message(&mut self) -> Option<QueuedUserMessage> {
        self.queued_submission.pop_latest()
    }

    pub(crate) fn begin_latest_queued_edit(
        &mut self,
    ) -> Option<deepanvil_runtime::prompt_queue::PromptQueueAction> {
        if self.conversation_target().task_id().is_some()
            && (self.child_input.is_none()
                || self.finished_child
                || self.child_queue.snapshot().closed.is_some())
        {
            return None;
        }
        self.visible_queue_mut().begin_latest_edit()
    }

    pub(crate) fn cancel_latest_queued_edit(&mut self) {
        self.visible_queue_mut().cancel_latest_edit();
    }

    pub(crate) fn take_ready_queued_composer_state(&mut self) -> Option<QueuedComposerState> {
        self.visible_queue_mut().take_ready_edit()
    }

    #[cfg(test)]
    pub(crate) fn begin_next_queued_message(&mut self) -> Option<UserAction> {
        if self.status != AppStatus::Idle {
            return None;
        }
        let target = self.submission_target(false);
        let message = self.queued_submission.begin_next()?;
        self.push_user_message_with_images(message.visible_text().to_string(), message.images());
        self.enter_running();
        self.scroll_to_bottom();
        Some(UserAction::SubmitQueued {
            target,
            id: message.id(),
            prompt: message.submission_text().to_string(),
            bindings: message.submission_bindings().clone(),
            images: message.images().to_vec(),
        })
    }

    #[cfg(test)]
    pub(crate) fn commit_queued_submission_admission(&mut self) {
        let Some(prompt) = self.queued_submission.in_flight_prompt() else {
            return;
        };
        self.record_prompt(prompt);
    }

    #[cfg(test)]
    pub(crate) fn take_rejected_queued_composer_state(&mut self) -> Option<QueuedComposerState> {
        self.queued_submission.take_rejected()
    }

    pub(crate) fn suspend_queued_follow_up_autosend(&mut self) {
        self.queued_submission.suspend();
    }

    pub(crate) fn resume_queued_follow_up_autosend(&mut self) {
        self.queued_submission.resume_autosend();
    }

    pub(crate) fn request_runtime_queue_pause(&self) {
        if self.conversation_target().task_id().is_none()
            && self.queued_submission.pending_or_in_flight()
            && !self.queued_submission.projection.paused
        {
            let _ = self.event_tx.send(UserAction::PromptQueueControl(
                deepanvil_runtime::prompt_queue::PromptQueueAction::Pause {
                    expected_revision: self.runtime_queue_revision(),
                },
                self.submission_target(false),
            ));
        }
    }

    /// Restarts a paused runtime queue. An interrupt pauses it even when it
    /// is empty, since the user took over; left paused, every follow-up
    /// queued later would wait for good and finished agents could not wake
    /// the thread, so the user's next message restarts it either way.
    pub(crate) fn request_runtime_queue_start(&self) {
        if self.conversation_target().task_id().is_none()
            && self.queued_submission.projection.paused
        {
            let _ = self.event_tx.send(UserAction::PromptQueueControl(
                deepanvil_runtime::prompt_queue::PromptQueueAction::Start {
                    expected_revision: self.runtime_queue_revision(),
