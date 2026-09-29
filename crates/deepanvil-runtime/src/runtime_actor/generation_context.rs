use std::collections::HashMap;
use std::io;

use deepanvil_tools::registry::ToolRegistry;

use deepanvil_core::proposed_plan::{
    PROPOSED_PLAN_CLOSE, PROPOSED_PLAN_OPEN, ProposedPlanSegment, ProposedPlanStreamParser,
    message_text_before_plan,
};
use deepanvil_core::provider_types::{PartialReply, ProviderStep};
use deepanvil_core::thread_item_projection::{CompletedModelItem, ModelResponseIdentity};

use crate::model_response::RuntimeModelResponse;
use crate::runtime_host::{surface_persisted_display_text, surface_sha256, surface_tool_action};
use crate::runtime_surface as surface;

struct PendingStreamRedaction {
    fence: surface::SurfaceOperationFence,
    raw_tail: String,
}

struct PendingPlanSplit {
    fence: surface::SurfaceOperationFence,
    parser: ProposedPlanStreamParser,
}

pub(crate) struct ProviderStepProjection {
    pub(crate) retries: Vec<Option<deepanvil_core::provider_types::ProviderRetry>>,
    pub(crate) events: Vec<(surface::SurfaceScope, surface::SurfaceEvent)>,
    pub(crate) background_fence: Option<surface::SurfaceBackgroundFence>,
}

pub(crate) fn published_reply_prefix(
    snapshot: &surface::SurfaceSnapshot,
    fence: &surface::SurfaceOperationFence,
    identity: &ModelResponseIdentity,
    raw_content: &str,
) -> PartialReply {
    let published_text = |item_id: &surface::SurfaceItemId| {
        snapshot
            .assistant_streams
            .iter()
            .find(|stream| {
                &stream.fence == fence
                    && &stream.item_id == item_id
                    && stream.state == surface::SurfaceAssistantStreamState::Open
            })
            .map(|stream| stream.text.as_str())
            .filter(|text| !text.is_empty())
    };
    let mut content = published_text(identity.item_ids.agent_message_item_id())
        .unwrap_or_default()
        .to_string();
    if let Some(plan) = published_text(&identity.item_ids.plan_item_id) {
        let before =
            message_text_before_plan(raw_content).map(|text| surface_persisted_display_text(&text));
        let offset = before
            .as_ref()
            .filter(|text| content.starts_with(text.as_str()))
            .map_or(content.len(), |text| text.as_str().len());
        content.insert_str(
            offset,
            &format!("{PROPOSED_PLAN_OPEN}\n{plan}{PROPOSED_PLAN_CLOSE}"),
        );
    }
    PartialReply {
        content,
        reasoning: published_text(&identity.item_ids.reasoning_item_id).map(str::to_owned),
    }
}

#[derive(Default)]
pub(crate) struct GenerationContextController {
    pending_stream_redactions: HashMap<surface::SurfaceItemId, PendingStreamRedaction>,
    /// Per response (keyed by its message item), the streamed reply that may
    /// still open or close a proposed plan.
    pending_plan_splits: HashMap<surface::SurfaceItemId, PendingPlanSplit>,
}

impl GenerationContextController {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Projects one bounded provider stream chunk against a frozen snapshot.
    /// The local offset overlay preserves ordering without cloning or reducing
    /// the complete surface state for every delta in the chunk.
    pub(crate) fn provider_steps_events(
        &mut self,
        snapshot: &surface::SurfaceSnapshot,
        active_generation: bool,
        fence: surface::SurfaceOperationFence,
        identity: &ModelResponseIdentity,
        steps: &[ProviderStep],
    ) -> io::Result<Option<ProviderStepProjection>> {
        let foregrounded_background = snapshot
            .background_operations
            .iter()
            .find(|background| {
                background.fence.operation_fence == fence
                    && background.task_id.as_ref().is_some_and(|task_id| {
                        snapshot.tasks.iter().any(|task| {
                            &task.task_id == task_id
                                && task.status == surface::SurfaceTaskStatus::Running
                                && !task.backgrounded
                                && task.background_fence.is_none()
                        })
                    })
            })
            .map(|background| background.fence.clone());
        let scope = foregrounded_background
            .as_ref()
            .map(|fence| surface::SurfaceScope::Background {
                fence: fence.clone(),
            })
            .unwrap_or_else(|| surface::SurfaceScope::Generation {
                fence: fence.clone(),
            });
        let mut events = Vec::with_capacity(steps.len().saturating_add(2));
        let mut projected_offsets: HashMap<
            surface::SurfaceItemId,
            (
                surface::SurfaceStreamId,
                surface::ByteOffset,
                surface::AssistantChannel,
            ),
        > = HashMap::new();
        let mut generation_validated = false;
        let mut retries = Vec::new();

        for step in steps {
            let pieces = match step {
                ProviderStep::MessageDelta(text) => {
                    self.split_proposed_plan(&fence, identity, text)?
                }
                ProviderStep::ReasoningDelta(text) => vec![(
                    surface::AssistantChannel::Reasoning,
                    identity.item_ids.reasoning_item_id.clone(),
                    text.clone(),
                )],
                ProviderStep::Retry(retry)
                    if active_generation || foregrounded_background.is_some() =>
                {
                    retries.push(retry.clone());
                    continue;
                }
                _ => continue,
            };
            for (channel, item_id, raw_text) in pieces {
                if raw_text.is_empty() {
                    continue;
                }

                if !generation_validated {
                    if !active_generation && foregrounded_background.is_none() {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "provider step generation fence is stale or not foreground-attached",
                        ));
                    }
                    let operation = surface_operation_record(snapshot, &fence.operation_id)
                        .ok_or_else(|| {
                            io::Error::new(io::ErrorKind::NotFound, "surface operation missing")
                        })?;
                    let generation = operation
                        .generations
                        .iter()
                        .find(|generation| generation.fence == fence)
                        .ok_or_else(|| {
                            io::Error::new(io::ErrorKind::NotFound, "surface generation missing")
                        })?;
                    if generation.logical_turn_id != identity.turn_id {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "provider step turn identity differs from active generation",
                        ));
                    }
                    generation_validated = true;
                }

                let Some(text) = self.take_stream_redacted_prefix(&fence, &item_id, &raw_text)?
                else {
                    continue;
                };

                let (stream_id, offset) = if let Some((stream_id, offset, existing_channel)) =
                    projected_offsets.get(&item_id)
                {
                    if *existing_channel != channel {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "provider step changes assistant stream channel",
                        ));
                    }
                    (stream_id.clone(), *offset)
                } else if let Some(stream) = snapshot
                    .assistant_streams
                    .iter()
                    .find(|stream| stream.item_id == item_id && stream.channel == channel)
                {
                    if stream.fence != fence
                        || stream.turn_id != identity.turn_id
                        || stream.state != surface::SurfaceAssistantStreamState::Open
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "provider step targets a closed or foreign assistant stream",
                        ));
                    }
                    (stream.stream_id.clone(), stream.next_offset)
                } else {
                    let raw_id = item_id
                        .as_str()
                        .strip_prefix("item_")
                        .and_then(|value| uuid::Uuid::parse_str(value).ok())
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "provider step item identity is not UUIDv7-backed",
                            )
                        })?;
                    let stream_id = surface::SurfaceStreamId::try_from_bytes(*raw_id.as_bytes())
                        .map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "provider step item identity is not UUIDv7-backed",
                            )
                        })?;
                    events.push((
                        scope.clone(),
                        surface::SurfaceEvent::Assistant(surface::AssistantPatch::StreamOpened {
                            stream: surface::SurfaceAssistantStream {
                                stream_id: stream_id.clone(),
                                fence: fence.clone(),
                                turn_id: identity.turn_id.clone(),
                                item_id: item_id.clone(),
                                channel,
                                next_offset: surface::ByteOffset::new(0),
                                text: surface::DisplayText::new(""),
                                state: surface::SurfaceAssistantStreamState::Open,
                            },
                        }),
                    ));
                    (stream_id, surface::ByteOffset::new(0))
                };
                let next_offset = surface::ByteOffset::new(
                    offset.get().saturating_add(text.as_str().len() as u64),
                );
                projected_offsets.insert(item_id, (stream_id.clone(), next_offset, channel));
                events.push((
                    scope.clone(),
                    surface::SurfaceEvent::Assistant(surface::AssistantPatch::Delta {
                        stream_id,
                        offset,
                        text,
                    }),
                ));
            }
        }
        if events.is_empty() && retries.is_empty() {
            return Ok(None);
        }
        Ok(Some(ProviderStepProjection {
            events,
            retries,
            background_fence: foregrounded_background,
        }))
    }

    /// Builds idempotent foreground provider completion events from a frozen snapshot.
    pub(crate) fn provider_response_events(
        &mut self,
        snapshot: &surface::SurfaceSnapshot,
        fence: &surface::SurfaceOperationFence,
        response: &RuntimeModelResponse,
        registry: &ToolRegistry,
    ) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
        let normalized = normalize_provider_response(response, "provider response", registry)?;
        self.clear_item_ids(normalized.response_item_ids());
        self.pending_plan_splits
            .remove(&response.identity.item_ids.conversation_item_id);
        let scope = surface::SurfaceScope::Generation {
            fence: fence.clone(),
        };

        let response_items_match = response_items_match(snapshot, &normalized.completed_response);
        let has_response_identity = response_items_match.iter().any(Option::is_some)
            || !normalized.tool_requests.is_empty();
        let tools_match = tools_match(snapshot, &normalized);
        if has_response_identity
            && response_items_match
                .into_iter()
                .flatten()
                .all(|matched| matched)
            && tools_match
        {
            // A reply the conversation holds with its calls goes on after
            // it waited for approval: what it read may be older than a
            // count taken while it waited. The context only grows until it
            // is compacted, so a lower count than the one shown is such an
            // older one, and the newest stays.
            let waited = !normalized.tool_requests.is_empty();
            let usage = response.attempt_usage.filter(|usage| {
                !waited
                    || usage.input_tokens.min(snapshot.context.limit_tokens)
                        >= snapshot.context.used_tokens
            });
            return Ok(context_usage_events(snapshot, scope, usage));
        }
        Ok(completion_events(
            snapshot,
            fence,
            scope,
            normalized,
            response.attempt_usage,
            response.cut_short,
        ))
    }

    /// Builds idempotent background provider completion events from a frozen snapshot.
    pub(crate) fn background_provider_response_events(
        &mut self,
        snapshot: &surface::SurfaceSnapshot,
        fence: &surface::SurfaceBackgroundFence,
        response: &RuntimeModelResponse,
        registry: &ToolRegistry,
    ) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
        self.clear_response_items(response);
        build_background_provider_response_events(snapshot, fence, response, registry)
    }

    pub(crate) fn provider_attempt_failure_events(
        &mut self,
        snapshot: &surface::SurfaceSnapshot,
        fence: &surface::SurfaceOperationFence,
        identity: &ModelResponseIdentity,
    ) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
        let operation = surface_operation_record(snapshot, &fence.operation_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "surface operation missing"))?;
        let generation = operation
            .generations
            .iter()
            .find(|generation| generation.fence == *fence)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "surface generation missing"))?;
        if generation.logical_turn_id != identity.turn_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "provider attempt turn identity differs from active generation",
            ));
        }
        let item_ids = [
            &identity.item_ids.conversation_item_id,
            &identity.item_ids.reasoning_item_id,
            &identity.item_ids.plan_item_id,
        ];
        self.clear_item_ids(item_ids.iter().copied());
        let scope = surface::SurfaceScope::Generation {
            fence: fence.clone(),
        };
        Ok(snapshot
            .assistant_streams
            .iter()
            .filter(|stream| {
                stream.fence == *fence
                    && stream.turn_id == identity.turn_id
                    && stream.state == surface::SurfaceAssistantStreamState::Open
                    && item_ids.iter().any(|item_id| **item_id == stream.item_id)
            })
            .map(|stream| {
                (
                    scope.clone(),
                    surface::SurfaceEvent::Assistant(surface::AssistantPatch::StreamDiscarded {
                        stream_id: stream.stream_id.clone(),
                        reason: surface::AssistantDiscardReason::ProviderFailed,
                    }),
                )
            })
            .collect())
    }

    pub(crate) fn manual_compaction_running_events(
        &self,
        snapshot: &surface::SurfaceSnapshot,
        fence: &surface::SurfaceOperationFence,
        before_messages: u64,
    ) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
        let revision = next_context_revision(&snapshot.context)?;
        let mut context = snapshot.context.clone();
        context.revision = revision;
        context.compaction = surface::CompactionState::Running {
            operation_id: fence.operation_id.clone(),
            reason: surface::CompactionReason::Manual,
            before_messages,
        };
        Ok(vec![(
            surface::SurfaceScope::Generation {
                fence: fence.clone(),
            },
            surface::SurfaceEvent::Context(context),
        )])
    }

    pub(crate) fn manual_compaction_completed_events(
        &self,
        snapshot: &surface::SurfaceSnapshot,
        fence: &surface::SurfaceOperationFence,
        before_messages: u64,
        after_messages: u64,
        compaction: Option<&crate::session::ManualCompactionOutcome>,
    ) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
        if !matches!(
            &snapshot.context.compaction,
            surface::CompactionState::Running {
                operation_id,
                before_messages: running_before,
                ..
            } if operation_id == &fence.operation_id && *running_before == before_messages
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "typed manual compaction context is not running",
            ));
        }
        let mut context = snapshot.context.clone();
        context.revision = next_context_revision(&context)?;
        context.window_id =
            surface::ContextWindowId::for_compaction(&context.window_id, &fence.operation_id);
        context.compaction = surface::CompactionState::Completed {
            operation_id: fence.operation_id.clone(),
            // The surface reason describes item treatment. Manual means the
            // historical rebuild. Automatic keeps the transcript items.
            reason: surface::CompactionReason::Automatic,
            strategy: surface::NonEmptyText::try_new(
                compaction.map_or("manual", |outcome| outcome.strategy),
            )
            .expect("manual strategy is non-empty"),
            before_messages,
            after_messages,
            collapsed_messages: before_messages.saturating_sub(after_messages),
            status_text: surface::DisplayText::new("compacted context manually"),
        };
        Ok(vec![(
            surface::SurfaceScope::Generation {
                fence: fence.clone(),
            },
            surface::SurfaceEvent::Context(context),
        )])
    }

    pub(crate) fn manual_compaction_idle_events(
        &self,
        snapshot: &surface::SurfaceSnapshot,
        fence: &surface::SurfaceOperationFence,
    ) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
        if !matches!(
            &snapshot.context.compaction,
            surface::CompactionState::Running { operation_id, .. }
                | surface::CompactionState::Completed { operation_id, .. }
                if operation_id == &fence.operation_id
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "typed manual compaction context belongs to another operation or is idle",
            ));
        }
        let mut context = snapshot.context.clone();
        context.revision = next_context_revision(&context)?;
        context.compaction = surface::CompactionState::Idle;
        Ok(vec![(
            surface::SurfaceScope::Generation {
                fence: fence.clone(),
            },
            surface::SurfaceEvent::Context(context),
        )])
    }

    pub(crate) fn clear_operation(&mut self, operation_id: &surface::SurfaceOperationId) {
        self.pending_stream_redactions
            .retain(|_, pending| &pending.fence.operation_id != operation_id);
        self.pending_plan_splits
            .retain(|_, pending| &pending.fence.operation_id != operation_id);
    }

    pub(crate) fn clear_response_items(&mut self, response: &RuntimeModelResponse) {
        self.clear_item_ids(
            response
                .completed()
                .completed_items()
                .iter()
                .map(CompletedModelItem::id),
        );
        self.pending_plan_splits
            .remove(&response.identity.item_ids.conversation_item_id);
    }

    fn clear_item_ids<'a>(
        &mut self,
        item_ids: impl IntoIterator<Item = &'a surface::SurfaceItemId>,
    ) {
        for item_id in item_ids {
            self.pending_stream_redactions.remove(item_id);
            self.pending_plan_splits.remove(item_id);
        }
    }

    /// Splits a streamed reply delta into the message and the proposed plan
    /// the response completes into (see `CompletedModelResponse::completed_items`),
    /// so each streams on its own channel and the plan shows where it sits in
    /// the reply. A tag split across deltas is held until it completes.
    fn split_proposed_plan(
        &mut self,
        fence: &surface::SurfaceOperationFence,
        identity: &ModelResponseIdentity,
        text: &str,
    ) -> io::Result<Vec<(surface::AssistantChannel, surface::SurfaceItemId, String)>> {
        let message_item_id = &identity.item_ids.conversation_item_id;
        let pending = self
            .pending_plan_splits
            .entry(message_item_id.clone())
            .or_insert_with(|| PendingPlanSplit {
                fence: fence.clone(),
                parser: ProposedPlanStreamParser::default(),
            });
        if pending.fence != *fence {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "provider stream plan split belongs to another generation",
            ));
        }
        Ok(pending
            .parser
            .push(text)
            .into_iter()
            .map(|segment| match segment {
                ProposedPlanSegment::Agent(text) => (
                    surface::AssistantChannel::Message,
                    message_item_id.clone(),
                    text,
                ),
                ProposedPlanSegment::Plan(text) => (
                    surface::AssistantChannel::Plan,
                    identity.item_ids.plan_item_id.clone(),
                    text,
                ),
            })
            .collect())
    }

    fn take_stream_redacted_prefix(
        &mut self,
        fence: &surface::SurfaceOperationFence,
        item_id: &surface::SurfaceItemId,
        text: &str,
    ) -> io::Result<Option<surface::DisplayText>> {
        let pending = self
            .pending_stream_redactions
            .entry(item_id.clone())
            .or_insert_with(|| PendingStreamRedaction {
                fence: fence.clone(),
                raw_tail: String::new(),
            });
        if pending.fence != *fence {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "provider stream redaction tail belongs to another generation",
            ));
        }
        pending.raw_tail.push_str(text);
        let stable_len = stable_surface_stream_prefix_len(&pending.raw_tail);
        if stable_len == 0 {
            return Ok(None);
        }
        let stable = pending.raw_tail.drain(..stable_len).collect::<String>();
        Ok(Some(surface_persisted_display_text(&stable)))
    }
}

fn next_context_revision(
    context: &surface::SurfaceContextSnapshot,
) -> io::Result<surface::ContextRevision> {
    surface::ContextRevision::try_new(
        context.revision.get().checked_add(1).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "context revision exhausted")
        })?,
    )
    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "context revision is invalid"))
}

/// The events that record a provider response of a turn in the background.
///
/// They never include the context count: a background scope may not change
/// the thread's context, so a batch with it is refused for good. The count
/// is brought up to date by the next response in the foreground.
pub(crate) fn build_background_provider_response_events(
    snapshot: &surface::SurfaceSnapshot,
    fence: &surface::SurfaceBackgroundFence,
    response: &RuntimeModelResponse,
    registry: &ToolRegistry,
) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
    validated_response_id(response, "background provider response")?;
    let completed = response.completed();
    let response_item_ids = completed.completed_items();
    let scope = surface::SurfaceScope::Background {
        fence: fence.clone(),
    };
    if snapshot.items.iter().any(|item| {
        surface_item_id(item).is_some_and(|id| {
            response_item_ids
                .iter()
                .any(|response_item| response_item.id() == id)
        })
    }) {
        return Ok(Vec::new());
    }
    let normalized =
        normalize_provider_response(response, "background provider response", registry)?;
    Ok(completion_events(
        snapshot,
        &fence.operation_fence,
        scope,
        normalized,
        None,
        response.cut_short,
    ))
}

struct NormalizedProviderResponse {
    completed_response: surface::SurfaceCompletedModelResponse,
    tool_requests: Vec<surface::SurfaceToolRequest>,
}

impl NormalizedProviderResponse {
    fn response_item_ids(&self) -> impl Iterator<Item = &surface::SurfaceItemId> {
        [
            self.completed_response
                .message_item
                .as_ref()
                .map(|item| &item.id),
            self.completed_response
                .reasoning_item
                .as_ref()
                .map(|item| &item.id),
            self.completed_response
                .plan_item
                .as_ref()
                .map(|item| &item.id),
        ]
        .into_iter()
        .flatten()
    }
}

fn normalize_provider_response(
    response: &RuntimeModelResponse,
    label: &str,
    registry: &ToolRegistry,
) -> io::Result<NormalizedProviderResponse> {
    let completed = response.completed();
    let response_id = validated_response_id(response, label)?;
    let mut message_item = None;
    let mut reasoning_item = None;
    let mut plan_item = None;
    for item in completed.completed_items() {
        match item {
            CompletedModelItem::AgentMessage { id, text } => {
                message_item = Some(surface::SurfaceAssistantMessageItem {
                    id,
                    turn_id: completed.identity.turn_id.clone(),
                    text: surface_persisted_display_text(&text),
                    pinned: false,
                });
            }
            CompletedModelItem::Reasoning {
                id,
                summary,
                content,
            } => {
                let (summary, content) = if content.is_empty() && !summary.is_empty() {
                    (String::new(), summary)
                } else {
                    (summary, content)
                };
                reasoning_item = Some(surface::SurfaceAssistantReasoningItem {
                    id,
                    turn_id: completed.identity.turn_id.clone(),
                    summary: surface_persisted_display_text(&summary),
                    content: surface_persisted_display_text(&content),
                    pinned: false,
                });
            }
            CompletedModelItem::Plan { id, text } => {
                plan_item = Some(surface::SurfaceAssistantPlanItem {
                    id,
                    turn_id: completed.identity.turn_id.clone(),
                    text: surface_persisted_display_text(&text),
                    message_offset: None,
                    pinned: false,
                });
            }
        }
    }

    // A plan cut from the middle of a reply records where it sat, so a
    // resumed transcript can put it back there rather than after the message.
    // A plan that ends the reply records nothing: it already shows last.
    if let (Some(plan), Some(message)) = (plan_item.as_mut(), message_item.as_ref())
        && let Some(before) = completed
            .assistant_content
            .as_deref()
            .and_then(deepanvil_core::proposed_plan::message_text_before_plan)
    {
        let before = surface_persisted_display_text(&before);
        let message = message.text.as_str();
        if message.starts_with(before.as_str()) && before.as_str().len() < message.len() {
            plan.message_offset = Some(surface::ByteOffset::new(before.as_str().len() as u64));
        }
    }

    let mut requests_by_id = HashMap::new();
    for step in &response.response.steps {
        if let ProviderStep::ToolCall(request) = step
            && requests_by_id
                .insert(request.id.clone(), request.clone())
                .is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{label} repeats a tool call id"),
            ));
        }
    }
    if requests_by_id.len() != completed.tool_calls.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{label} tool metadata is incomplete"),
        ));
    }

    let mut raw_tool_calls = Vec::with_capacity(completed.tool_calls.len());
    let mut tool_requests = Vec::with_capacity(completed.tool_calls.len());
    for raw_call in &completed.tool_calls {
        let request = requests_by_id.get(&raw_call.id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{label} lacks the executable tool request"),
            )
        })?;
        let raw_arguments = request.raw_arguments.clone().unwrap_or_default();
        if request.name.as_str() != raw_call.function_name || raw_arguments != raw_call.arguments {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{label} tool identity differs from executable request"),
            ));
        }
        let tool_call_id = surface::SurfaceToolCallId::try_new(raw_call.id.clone())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "empty tool call id"))?;
        let name = surface::NonEmptyText::try_new(raw_call.function_name.clone())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "empty tool name"))?;
        let arguments_digest = surface_sha256(raw_call.arguments.as_bytes());
        raw_tool_calls.push(surface::SurfaceRawToolCall {
            id: tool_call_id.clone(),
            name: name.clone(),
            raw_arguments: surface::DisplayText::new(raw_call.arguments.clone()),
            arguments_digest,
        });
        tool_requests.push(surface::SurfaceToolRequest {
            tool_call_id,
            source_response_id: Some(response_id.clone()),
            turn_id: completed.identity.turn_id.clone(),
            name,
            action: surface_request_action(request, registry),
            target: surface_request_target(request).map(surface::DisplayText::new),
            raw_arguments: surface::DisplayText::new(raw_call.arguments.clone()),
            arguments_digest,
        });
    }

    Ok(NormalizedProviderResponse {
        completed_response: surface::SurfaceCompletedModelResponse {
            response_id,
            turn_id: completed.identity.turn_id.clone(),
            message_item,
            reasoning_item,
            plan_item,
            tool_calls: raw_tool_calls,
        },
        tool_requests,
    })
}

/// The action a committed request records. A provider does not classify its
/// calls (DeepSeek reports each as a read), and the reducer ties a result's
/// exit code and diff to this action, so it comes from the tool.
fn surface_request_action(
    request: &deepanvil_core::tool_types::ToolRequest,
    registry: &ToolRegistry,
) -> surface::SurfaceToolAction {
    surface_tool_action(
        registry
            .resolve(request.name.as_str())
            .map(|resolved| resolved.spec.capabilities.action_kind())
            .unwrap_or(request.action),
    )
}

/// The target a committed request records: the provider's, else the one the
/// arguments name (DeepSeek sends none).
fn surface_request_target(request: &deepanvil_core::tool_types::ToolRequest) -> Option<String> {
    request
        .target
        .clone()
        .or_else(|| deepanvil_tools::schema::tool_request_target(request))
}

/// Whether `tool` records the action and target of the runtime's `request`,
/// which carries them as the provider sent them. This build records what the
/// tool and its arguments say; older builds copied the provider's.
pub(crate) fn records_request_action_and_target(
    tool: &surface::SurfaceToolRequest,
    request: &deepanvil_core::tool_types::ToolRequest,
    registry: &ToolRegistry,
) -> bool {
    let target = tool.target.as_ref().map(surface::DisplayText::as_str);
    (tool.action == surface_request_action(request, registry)
        || tool.action == surface_tool_action(deepanvil_tools::canonical_action_kind(request))
        || tool.action == surface_tool_action(request.action)
        // Computer calls were classified as Shell before a dedicated action
        // existed. Retain that recorded identity when replaying old sessions.
        || (request.name == deepanvil_core::tool_types::ToolName::Computer
            && tool.action == surface::SurfaceToolAction::Shell))
        && (target == surface_request_target(request).as_deref()
            || target == request.target.as_deref())
}

/// Whether `tool` records the runtime's `request` to an MCP tool but for
/// its action: an MCP tool's definition says what kind of call a call to it
/// is, and it may change, and the change be accepted, while the call waits,
/// as while it is parked. The call is the committed one all the same, and
/// the approval it asks for says what kind of call it is now.
pub(crate) fn records_mcp_request_but_for_its_action(
    tool: &surface::SurfaceToolRequest,
    request: &deepanvil_core::tool_types::ToolRequest,
    registry: &ToolRegistry,
) -> bool {
    matches!(request.name, deepanvil_core::tool_types::ToolName::Mcp(_))
        && records_request_action_and_target(
            &surface::SurfaceToolRequest {
                action: surface_request_action(request, registry),
                ..tool.clone()
            },
            request,
            registry,
        )
}

/// Renames the tool calls of `response` whose ids the session already holds
/// from an *earlier* response. A provider only owes id uniqueness within one
/// response (and some derive ids deterministically, or a relay mints them),
/// but the surface keys a tool by its id for the whole session (issue #67).
/// The rename depends only on the tools the snapshot holds, which it never
/// drops, so the same response names its calls the same way on every replay,
/// in the foreground, in a background completion, and in recovery.
pub(crate) fn rename_tool_calls_held_by_earlier_responses(
    snapshot: &surface::SurfaceSnapshot,
    response: &mut RuntimeModelResponse,
) -> io::Result<()> {
    let response_id = validated_response_id(response, "provider response")?;
    let turn_id = response.identity.turn_id.clone();
    response.rename_repeated_tool_call_ids(|id| {
        snapshot.tools.iter().any(|tool| {
            tool.request.tool_call_id.as_str() == id
                && (tool.request.source_response_id.as_ref() != Some(&response_id)
                    || tool.request.turn_id != turn_id)
        })
    });
    Ok(())
}

pub(crate) fn validated_response_id(
    response: &RuntimeModelResponse,
    label: &str,
) -> io::Result<surface::UuidV7> {
    let completed = response.completed();
    let response_uuid = completed
        .identity
        .item_ids
        .conversation_item_id
        .as_str()
        .strip_prefix("item_")
        .and_then(|value| uuid::Uuid::parse_str(value).ok())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{label} identity is not UUIDv7-backed"),
            )
        })?;
    let response_id = surface::UuidV7::try_from_bytes(*response_uuid.as_bytes()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{label} identity is not UUIDv7-backed"),
        )
    })?;
    Ok(response_id)
}

fn completion_events(
    snapshot: &surface::SurfaceSnapshot,
    operation_fence: &surface::SurfaceOperationFence,
