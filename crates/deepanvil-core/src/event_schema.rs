use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::{Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::approval_types::{ApprovalRequest, ApprovalResolution};
use crate::cost_types::UsageTotals;
use crate::goal_runtime::{
    BlockerSummary, EvidenceItem, GoalId, GoalNextAction, GoalOuterTurnId, GoalPauseReason,
    GoalRecord, GoalRunId, GoalState, GoalTurnOrigin, GoalTurnStatus, GoalUpdateAck,
    GoalUpdateIntent, GoalUsage, GoalVerificationResult,
};
use crate::model::ModelRouteDecision;
use crate::plan_types::UpdatePlanArgs;
use crate::provider_types::{ProviderReplayState, ToolCallProgress};
use crate::task_types::BackgroundTaskSummary;
use crate::thread_identity::TurnId;
use crate::thread_item_projection::{CompletedModelResponse, ModelResponseIdentity};
use crate::tool_types::{ToolRequest, ToolResult, ToolTerminalSource};
use crate::verification::VerificationResult;

pub const EVENT_SCHEMA_VERSION: &str = "1";
pub const EVENT_SEQUENCE_RESERVATION_SIZE: u64 = 256;

pub trait EventPublicationStore: Send + Sync {
    fn reserve_through(&self, next_seq_exclusive: u64) -> io::Result<()>;
    fn append_semantic_event(&self, event: &EventEnvelope) -> io::Result<()>;
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct EventEnvelope {
    pub version: String,
    pub run_id: String,
    pub seq: u64,
    pub timestamp_ms: u64,
    #[serde(rename = "type")]
    pub event_type: EventType,
    pub payload: Value,
}

#[derive(Debug)]
pub struct EventDraft {
    pub run_id: String,
    pub event_type: EventType,
    pub payload: Value,
    publication: Arc<EventPublication>,
}

struct EventPublication {
    state: Mutex<EventPublicationState>,
    store: Option<Arc<dyn EventPublicationStore>>,
}

#[derive(Debug, Default)]
struct EventPublicationState {
    next_seq: u64,
    reserved_until: u64,
}

impl Default for EventPublication {
    fn default() -> Self {
        Self {
            state: Mutex::new(EventPublicationState::default()),
            store: None,
        }
    }
}

impl fmt::Debug for EventPublication {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        formatter
            .debug_struct("EventPublication")
            .field("state", &*state)
            .field("has_store", &self.store.is_some())
            .finish()
    }
}

struct EventPublicationGuard<'a> {
    state: MutexGuard<'a, EventPublicationState>,
}

impl Drop for EventPublicationGuard<'_> {
    fn drop(&mut self) {
        self.state.next_seq += 1;
    }
}

impl EventDraft {
    pub(crate) fn publish<R>(
        self,
        publish: impl FnOnce(&EventEnvelope) -> io::Result<R>,
    ) -> io::Result<R> {
        let mut state = self
            .publication
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.next_seq == u64::MAX {
            return Err(io::Error::other("event sequence exhausted"));
        }
        // Live envelopes share the sequence range used to recover this run.
        if let Some(store) = self.publication.store.as_deref()
            && state.next_seq >= state.reserved_until
        {
            let reserved_until = state
                .next_seq
                .checked_add(EVENT_SEQUENCE_RESERVATION_SIZE)
                .ok_or_else(|| io::Error::other("event sequence reservation exhausted"))?;
            store.reserve_through(reserved_until)?;
            state.reserved_until = reserved_until;
        }
        let event = EventEnvelope {
            version: EVENT_SCHEMA_VERSION.to_string(),
            run_id: self.run_id,
            seq: state.next_seq,
            timestamp_ms: timestamp_ms(),
            event_type: self.event_type,
            payload: self.payload,
        };
        let publication = EventPublicationGuard { state };
        let result = (|| {
            if event.event_type.is_journaled()
                && let Some(store) = self.publication.store.as_deref()
            {
                store.append_semantic_event(&event)?;
            }
            publish(&event)
        })();
        drop(publication);
        result
    }

    pub(crate) fn requires_publication_without_observer(&self) -> bool {
        self.event_type.is_journaled() && self.publication.store.is_some()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum EventType {
    #[serde(rename = "session.started")]
    SessionStarted,
    #[serde(rename = "turn.started")]
    TurnStarted,
    #[serde(rename = "assistant.reasoning.delta")]
    AssistantReasoningDelta,
    #[serde(rename = "assistant.message.delta")]
    AssistantMessageDelta,
    #[serde(rename = "model.response.completed")]
    ModelResponseCompleted,
    #[serde(rename = "provider.replay.updated")]
    ProviderReplayUpdated,
    #[serde(rename = "usage.updated")]
    UsageUpdated,
    #[serde(rename = "context.updated")]
    ContextUpdated,
    #[serde(rename = "context.compaction.started")]
    ContextCompactionStarted,
    #[serde(rename = "context.compacted")]
    ContextCompacted,
    #[serde(rename = "model.routed")]
    ModelRouted,
    #[serde(rename = "approval.requested")]
    ApprovalRequested,
    #[serde(rename = "approval.resolved")]
    ApprovalResolved,
    #[serde(rename = "tool.call.progress")]
    ToolCallProgress,
    #[serde(rename = "tool.output.delta")]
    ToolOutputDelta,
    #[serde(rename = "tool.call.requested")]
    ToolCallRequested,
    #[serde(rename = "tool.call.completed")]
    ToolCallCompleted,
    #[serde(rename = "plan.updated")]
    PlanUpdated,
    #[serde(rename = "goal.created")]
    GoalCreated,
    #[serde(rename = "goal.run.started")]
    GoalRunStarted,
    #[serde(rename = "goal.turn.started")]
    GoalTurnStarted,
    #[serde(rename = "goal.intent.requested")]
    GoalIntentRequested,
    #[serde(rename = "goal.intent.acknowledged")]
    GoalIntentAcknowledged,
    #[serde(rename = "goal.turn.finished")]
    GoalTurnFinished,
    #[serde(rename = "goal.verification.completed")]
    GoalVerificationCompleted,
    #[serde(rename = "goal.transitioned")]
    GoalTransitioned,
    #[serde(rename = "goal.continuation.admitted")]
    GoalContinuationAdmitted,
    #[serde(rename = "goal.continuation.rejected")]
    GoalContinuationRejected,
    #[serde(rename = "goal.paused")]
    GoalPaused,
    #[serde(rename = "goal.recovered")]
    GoalRecovered,
    #[serde(rename = "goal.completed")]
    GoalCompleted,
    #[serde(rename = "subagent.started")]
    SubagentStarted,
    #[serde(rename = "subagent.progress")]
    SubagentProgress,
    #[serde(rename = "subagent.completed")]
    SubagentCompleted,
    #[serde(rename = "agent.continuation.checkpointed")]
    AgentContinuationCheckpointed,
    #[serde(rename = "agent.continuation.suspended")]
    AgentContinuationSuspended,
    #[serde(rename = "agent.continuation.resumed")]
    AgentContinuationResumed,
    #[serde(rename = "agent.continuation.orphan_reconciled")]
    AgentContinuationOrphanReconciled,
    #[serde(rename = "agent.continuation.indeterminate")]
    AgentContinuationIndeterminate,
    #[serde(rename = "workflow.started")]
    WorkflowStarted,
    #[serde(rename = "workflow.resumed")]
    WorkflowResumed,
    #[serde(rename = "workflow.phase.started")]
    WorkflowPhaseStarted,
    #[serde(rename = "workflow.phase.completed")]
    WorkflowPhaseCompleted,
    #[serde(rename = "workflow.agent.started")]
    WorkflowAgentStarted,
    #[serde(rename = "workflow.agent.cached")]
    WorkflowAgentCached,
    #[serde(rename = "workflow.agent.completed")]
    WorkflowAgentCompleted,
    #[serde(rename = "workflow.agent.failed")]
    WorkflowAgentFailed,
    #[serde(rename = "workflow.paused")]
    WorkflowPaused,
    #[serde(rename = "workflow.stopped")]
    WorkflowStopped,
    #[serde(rename = "workflow.completed")]
    WorkflowCompleted,
    #[serde(rename = "workflow.failed")]
    WorkflowFailed,
    #[serde(rename = "workflow.result.available")]
    WorkflowResultAvailable,
    #[serde(rename = "workflow.tasks.updated")]
    WorkflowTasksUpdated,
    #[serde(rename = "task.status.updated")]
    TaskStatusUpdated,
    #[serde(rename = "verification.started")]
    VerificationStarted,
    #[serde(rename = "verification.completed")]
    VerificationCompleted,
    #[serde(rename = "error")]
    Error,
    #[serde(rename = "session.completed")]
    SessionCompleted,
    #[serde(rename = "session.rewind")]
    SessionRewind,
    #[serde(rename = "provider.retry")]
    ProviderRetry,
}

impl EventType {
    pub const fn is_semantic(self) -> bool {
        match self {
            Self::SessionStarted
            | Self::TurnStarted
            | Self::ContextCompactionStarted
            | Self::ContextCompacted
            | Self::ModelRouted
            | Self::ApprovalRequested
            | Self::ApprovalResolved
            | Self::ToolCallRequested
            | Self::ToolCallCompleted
            | Self::ModelResponseCompleted
            | Self::PlanUpdated
            | Self::GoalCreated
            | Self::GoalRunStarted
            | Self::GoalTurnStarted
            | Self::GoalIntentRequested
            | Self::GoalIntentAcknowledged
            | Self::GoalTurnFinished
            | Self::GoalVerificationCompleted
            | Self::GoalTransitioned
            | Self::GoalContinuationAdmitted
            | Self::GoalContinuationRejected
            | Self::GoalPaused
            | Self::GoalRecovered
            | Self::GoalCompleted
            | Self::SubagentStarted
            | Self::SubagentCompleted
            | Self::AgentContinuationCheckpointed
            | Self::AgentContinuationSuspended
            | Self::AgentContinuationResumed
            | Self::AgentContinuationOrphanReconciled
            | Self::AgentContinuationIndeterminate
            | Self::WorkflowStarted
            | Self::WorkflowResumed
            | Self::WorkflowPhaseStarted
            | Self::WorkflowPhaseCompleted
            | Self::WorkflowAgentStarted
            | Self::WorkflowAgentCached
            | Self::WorkflowAgentCompleted
            | Self::WorkflowAgentFailed
            | Self::WorkflowPaused
            | Self::WorkflowStopped
            | Self::WorkflowCompleted
            | Self::WorkflowFailed
            | Self::WorkflowResultAvailable
            | Self::VerificationStarted
            | Self::VerificationCompleted
            | Self::Error
            | Self::SessionCompleted => true,
            Self::AssistantReasoningDelta
            | Self::AssistantMessageDelta
            | Self::ProviderReplayUpdated
            | Self::ProviderRetry
            | Self::UsageUpdated
            | Self::ContextUpdated
            | Self::ToolCallProgress
            | Self::ToolOutputDelta
            | Self::SubagentProgress
            | Self::WorkflowTasksUpdated
            | Self::TaskStatusUpdated => false,
            // A rewind is a side effect worth reporting on the live stream, but
            // it must never be replayed into the model context: the durable
            // `session.rewind` transcript record already carries the auditable
            // facts, and folding a rewind back in as a semantic event would
            // make it a conversation message.
            Self::SessionRewind => false,
        }
    }

    /// Whether a publication store journals this event in the durable runtime
    /// event journal. This is not the same question as [`Self::is_semantic`]:
    /// a journaled event may be stream-only, and loading the transcript only
    /// turns `model.response.completed` records into conversation messages.
    /// `session.rewind` is journaled for audit but never becomes a message.
    pub const fn is_journaled(self) -> bool {
        self.is_semantic() || matches!(self, Self::SessionRewind)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Success,
    Failed,
    Cancelled,
    ApprovalRequired,
    VerificationFailed,
    Blocked { blocker: BlockerSummary },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ContextCompactionStartedPayload {
    pub reason: String,
    pub before_messages: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ContextCompactedPayload {
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub strategy: String,
    pub before_messages: usize,
    pub after_messages: usize,
    #[serde(default)]
    pub collapsed_messages: usize,
    #[serde(default)]
    pub status_text: String,
}

impl RunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::ApprovalRequired => "approval_required",
            Self::VerificationFailed => "verification_failed",
            Self::Blocked { .. } => "blocked",
        }
    }

    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Success => 0,
            Self::Failed => 1,
            Self::VerificationFailed => 2,
            Self::ApprovalRequired => 3,
            Self::Cancelled => 130,
            Self::Blocked { .. } => 5,
        }
    }
}

pub struct EventFactory {
    run_id: String,
    publication: Arc<EventPublication>,
}

impl EventFactory {
    pub fn new(run_id: String) -> Self {
        Self {
            run_id,
            publication: Arc::new(EventPublication::default()),
        }
    }

    pub fn with_publication_store(
        run_id: String,
        next_seq: u64,
        store: Arc<dyn EventPublicationStore>,
    ) -> Self {
        Self {
            run_id,
            publication: Arc::new(EventPublication {
                state: Mutex::new(EventPublicationState {
                    next_seq,
                    reserved_until: next_seq,
                }),
                store: Some(store),
            }),
        }
    }

    pub fn has_publication_store(&self) -> bool {
        self.publication.store.is_some()
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// Fork an event producer without creating a second sequence authority.
    pub fn fork(&self) -> Self {
        Self {
            run_id: self.run_id.clone(),
            publication: Arc::clone(&self.publication),
        }
    }

    pub fn session_started(
        &mut self,
        cwd: &str,
        approval_mode: &str,
        provider: &str,
        verifier: Option<&str>,
        warnings: &[String],
    ) -> EventDraft {
        self.make(
            EventType::SessionStarted,
            json!({
                "cwd": cwd,
                "approval_mode": approval_mode,
                "provider": provider,
                "verifier": verifier,
                // Start-up conditions the run cannot fix on its own (untrusted workspace →
                // read-only sandbox, shell unavailable, MCP servers that failed to start).
                // Stream-only consumers previously saw none of them (issue #73).
                "warnings": warnings
            }),
        )
    }

    pub fn turn_started(
        &mut self,
        turn_id: &TurnId,
        turn: u32,
        prompt: Option<&str>,
    ) -> EventDraft {
        let mut payload = json!({
            "turn_id": turn_id,
            "turn": turn
        });
        if let Some(p) = prompt {
            payload["prompt"] = json!(p);
        }
        self.make(EventType::TurnStarted, payload)
    }

    pub fn assistant_reasoning_delta(
        &mut self,
        identity: &ModelResponseIdentity,
        text: &str,
    ) -> EventDraft {
        self.make(
            EventType::AssistantReasoningDelta,
            json!({
                "turn_id": identity.turn_id,
                "item_id": identity.item_ids.reasoning_item_id,
                "text": text
            }),
        )
    }

    pub fn assistant_message_delta(
        &mut self,
        identity: &ModelResponseIdentity,
        text: &str,
    ) -> EventDraft {
        self.make(
            EventType::AssistantMessageDelta,
            json!({
                "turn_id": identity.turn_id,
                "agent_message_item_id": identity.item_ids.agent_message_item_id(),
                "plan_item_id": identity.item_ids.plan_item_id,
                "text": text
            }),
        )
    }

    pub fn model_response_completed(&mut self, response: &CompletedModelResponse) -> EventDraft {
        self.make_serialized(EventType::ModelResponseCompleted, response)
    }

    pub fn provider_replay_updated(&mut self, replay: &ProviderReplayState) -> EventDraft {
        self.make(
            EventType::ProviderReplayUpdated,
            json!({
                "provider": replay.provider,
                "reasoning_content": replay.reasoning_content,
                "tool_call_ids": replay.tool_call_ids
            }),
        )
    }

    pub fn usage_updated(&mut self, usage: UsageTotals) -> EventDraft {
        self.make(EventType::UsageUpdated, usage.event_payload())
    }

    pub fn provider_retry(&mut self, retry: &crate::provider_types::ProviderRetry) -> EventDraft {
        self.make_serialized(EventType::ProviderRetry, retry)
    }

    pub fn context_updated(&mut self, used_tokens: usize, limit_tokens: usize) -> EventDraft {
        self.make(
            EventType::ContextUpdated,
            json!({
                "used_tokens": used_tokens,
                "limit_tokens": limit_tokens
            }),
        )
    }

    pub fn context_compaction_started(
        &mut self,
        reason: &str,
        before_messages: usize,
    ) -> EventDraft {
        self.make_serialized(
            EventType::ContextCompactionStarted,
            ContextCompactionStartedPayload {
                reason: reason.to_string(),
                before_messages,
            },
        )
    }

    pub fn context_compacted(
        &mut self,
        reason: &str,
        strategy: &str,
        before_messages: usize,
        after_messages: usize,
        collapsed_messages: usize,
        status_text: &str,
    ) -> EventDraft {
        self.make_serialized(
            EventType::ContextCompacted,
            ContextCompactedPayload {
                reason: reason.to_string(),
                strategy: strategy.to_string(),
                before_messages,
                after_messages,
                collapsed_messages,
                status_text: status_text.to_string(),
            },
        )
    }

    pub fn model_routed(&mut self, decision: &ModelRouteDecision) -> EventDraft {
        self.make(
            EventType::ModelRouted,
            json!({
                "requested_model": decision.requested_model,
                "actual_model": decision.actual_model,
                "reason": decision.reason,
                "image_route": decision.image_route
            }),
        )
    }

    pub fn approval_requested(&mut self, request: &ApprovalRequest) -> EventDraft {
        self.make(
            EventType::ApprovalRequested,
            json!({
                "id": request.id,
                "action": request.action,
                "description": request.description,
                "tool": request.tool,
                "target": request.target,
                "preview": request.preview
            }),
        )
    }

    pub fn approval_resolved(&mut self, resolution: &ApprovalResolution) -> EventDraft {
        self.make(
            EventType::ApprovalResolved,
            json!({
                "id": resolution.id,
                "decision": resolution.decision,
                "reason": resolution.reason
            }),
        )
    }

    pub fn tool_call_progress(&mut self, progress: &ToolCallProgress) -> EventDraft {
        self.make(
            EventType::ToolCallProgress,
            json!({
                "id": progress.id,
                "name": progress.function_name,
                "arguments_bytes": progress.arguments_bytes
            }),
        )
    }

    pub fn tool_output_delta(&mut self, id: &str, chunk: &str) -> EventDraft {
        self.make(
            EventType::ToolOutputDelta,
            json!({
                "id": id,
                "chunk": chunk
            }),
        )
    }

    pub fn tool_call_requested(&mut self, request: &ToolRequest) -> EventDraft {
        self.make(
            EventType::ToolCallRequested,
            json!({
                "id": request.id,
                "name": request.name,
                "action": request.action,
                "target": request.target,
                "raw_arguments": request.raw_arguments
            }),
        )
    }

    pub fn tool_call_completed(&mut self, result: &ToolResult) -> EventDraft {
        let mut payload = json!({
            "id": result.id,
            "name": result.name,
            "status": result.status,
            "output": result.output_preview(),
            "error": result.error,
            "exit_code": result.exit_code,
            "truncated": result.truncated,
            "kind": result.kind
        });
        if result.terminal().source != ToolTerminalSource::Observed {
            payload["terminal_source"] = json!(result.terminal().source);
        }
        if !result.file_effects.is_empty() {
            payload["file_effects"] = json!(result.file_effects);
        }
        if let Some(preview) = result.file_change_preview.as_deref() {
            payload["diff"] = json!(preview.display_text());
        }
        self.make(EventType::ToolCallCompleted, payload)
    }

    pub fn plan_updated(&mut self, update: &UpdatePlanArgs) -> EventDraft {
        self.make(EventType::PlanUpdated, json!(update))
    }

    pub fn goal_created(&mut self, goal: &GoalRecord) -> EventDraft {
        self.make_serialized(EventType::GoalCreated, goal)
    }

    pub fn goal_run_started(&mut self, goal_id: &GoalId, goal_run_id: &GoalRunId) -> EventDraft {
        self.make(
            EventType::GoalRunStarted,
            json!({ "goal_id": goal_id, "goal_run_id": goal_run_id }),
        )
    }

    pub fn goal_turn_started(
        &mut self,
        goal_id: &GoalId,
        goal_run_id: &GoalRunId,
        outer_turn_id: &GoalOuterTurnId,
        origin: GoalTurnOrigin,
    ) -> EventDraft {
        self.make(
            EventType::GoalTurnStarted,
            json!({
                "goal_id": goal_id,
                "goal_run_id": goal_run_id,
                "outer_turn_id": outer_turn_id,
                "origin": origin
            }),
        )
    }

    pub fn goal_intent_acknowledged(
        &mut self,
        outer_turn_id: &GoalOuterTurnId,
        intent: &GoalUpdateIntent,
        ack: &GoalUpdateAck,
    ) -> EventDraft {
        self.make(
            EventType::GoalIntentAcknowledged,
            json!({
                "outer_turn_id": outer_turn_id,
                "intent": intent,
                "ack": ack
            }),
        )
    }

    pub fn goal_intent_requested(
        &mut self,
        outer_turn_id: &GoalOuterTurnId,
        intent: &GoalUpdateIntent,
    ) -> EventDraft {
        self.make(
            EventType::GoalIntentRequested,
            json!({
                "intent_id": intent.intent_id,
                "requested_state": intent.requested_state,
                "outer_turn_id": outer_turn_id,
                "reason": intent.reason,
                "evidence": intent.evidence,
                "blocker": intent.blocker,
            }),
        )
    }

    pub fn goal_turn_finished(
        &mut self,
        outer_turn_id: &GoalOuterTurnId,
        status: GoalTurnStatus,
        usage: &GoalUsage,
        next_action: &GoalNextAction,
    ) -> EventDraft {
        self.make(
            EventType::GoalTurnFinished,
            json!({
                "outer_turn_id": outer_turn_id,
                "status": status,
                "usage": usage,
                "next_action": next_action
            }),
        )
    }

    pub fn goal_verification_completed(
        &mut self,
        outer_turn_id: &GoalOuterTurnId,
        result: &GoalVerificationResult,
    ) -> EventDraft {
        self.make(
            EventType::GoalVerificationCompleted,
            json!({ "outer_turn_id": outer_turn_id, "result": result }),
        )
    }

    pub fn goal_transitioned(
        &mut self,
        goal_id: &GoalId,
        previous: &GoalState,
        next: &GoalState,
        reason_code: &str,
    ) -> EventDraft {
        self.make(
            EventType::GoalTransitioned,
            json!({
                "goal_id": goal_id,
                "previous_state": previous,
                "next_state": next,
                "reason_code": reason_code
            }),
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Preserve the field-based event API"
    )]
    pub fn goal_continuation_admission(
        &mut self,
        goal_id: &GoalId,
        goal_run_id: Option<&GoalRunId>,
        outer_turn_id: Option<&GoalOuterTurnId>,
        admitted: bool,
        reason: &str,
        current_state: &GoalState,
        continuation_count: u32,
    ) -> EventDraft {
        let event_type = if admitted {
            EventType::GoalContinuationAdmitted
        } else {
            EventType::GoalContinuationRejected
        };
        self.make(
            event_type,
            json!({
                "goal_id": goal_id,
                "goal_run_id": goal_run_id,
                "outer_turn_id": outer_turn_id,
                "admitted": admitted,
                "reason": reason,
                "admission_reason": admitted.then_some(reason),
                "rejection_code": (!admitted).then_some(reason),
                "current_state": current_state,
                "counters": {
                    "continuation_count": continuation_count,
                }
            }),
        )
    }

    pub fn goal_paused(
        &mut self,
        goal_id: &GoalId,
        goal_run_id: Option<&GoalRunId>,
        outer_turn_id: Option<&GoalOuterTurnId>,
        reason: GoalPauseReason,
        message: &str,
    ) -> EventDraft {
        self.make(
            EventType::GoalPaused,
            json!({
                "goal_id": goal_id,
                "goal_run_id": goal_run_id,
                "outer_turn_id": outer_turn_id,
                "reason": reason,
                "message": message,
            }),
        )
    }

    pub fn goal_recovered(
        &mut self,
        goal_id: &GoalId,
        stale_goal_run_id: &GoalRunId,
        outer_turn_id: Option<&GoalOuterTurnId>,
        recovered_state: &GoalState,
    ) -> EventDraft {
        self.make(
            EventType::GoalRecovered,
            json!({
                "goal_id": goal_id,
                "stale_goal_run_id": stale_goal_run_id,
                "outer_turn_id": outer_turn_id,
                "recovered_state": recovered_state,
                "discarded_continuation": true,
            }),
        )
    }

    pub fn goal_completed(
        &mut self,
        goal_id: &GoalId,
        goal_run_id: Option<&GoalRunId>,
        evidence: &[EvidenceItem],
        usage: &GoalUsage,
    ) -> EventDraft {
        self.make(
            EventType::GoalCompleted,
            json!({
                "goal_id": goal_id,
                "goal_run_id": goal_run_id,
                "evidence": evidence,
                "usage": usage,
            }),
        )
    }

    pub fn subagent_started(&mut self, id: &str, description: &str) -> EventDraft {
        self.make(
            EventType::SubagentStarted,
            json!({
                "id": id,
                "description": description
            }),
        )
    }

    pub fn subagent_progress(
        &mut self,
        id: &str,
        description: &str,
        activity: &str,
        turn: Option<u32>,
        usage: Option<UsageTotals>,
    ) -> EventDraft {
        self.make(
            EventType::SubagentProgress,
            json!({
                "id": id,
                "description": description,
                "activity": activity,
                "turn": turn,
                "usage": usage.map(UsageTotals::event_payload)
            }),
        )
    }

    pub fn subagent_completed(
        &mut self,
        id: &str,
        description: &str,
        status: RunStatus,
        output: Option<&str>,
        error: Option<&str>,
    ) -> EventDraft {
        self.make(
            EventType::SubagentCompleted,
            json!({
                "id": id,
                "description": description,
                "status": status,
                "output": output,
                "error": error
            }),
        )
    }

    pub fn workflow_started(
        &mut self,
        task_id: &str,
        run_id: &str,
        workflow_name: &str,
        phases: &[String],
    ) -> EventDraft {
        self.make(
            EventType::WorkflowStarted,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "workflowName": workflow_name,
                "phases": phases
            }),
        )
    }

    pub fn workflow_resumed(
        &mut self,
        task_id: &str,
        run_id: &str,
        workflow_name: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowResumed,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "workflowName": workflow_name
            }),
        )
    }

    pub fn workflow_phase_started(
        &mut self,
        task_id: &str,
        run_id: &str,
        phase: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowPhaseStarted,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "phase": phase
            }),
        )
    }

    pub fn workflow_phase_completed(
        &mut self,
        task_id: &str,
        run_id: &str,
        phase: &str,
        status: RunStatus,
        summary: Option<&str>,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowPhaseCompleted,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "phase": phase,
                "status": status,
                "summary": summary
            }),
        )
    }

    pub fn workflow_agent_started(
        &mut self,
        task_id: &str,
        run_id: &str,
        phase: &str,
        agent_id: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowAgentStarted,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "phase": phase,
                "agentId": agent_id
            }),
        )
    }

    pub fn workflow_agent_cached(
        &mut self,
        task_id: &str,
        run_id: &str,
        phase: &str,
        agent_id: &str,
        output: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowAgentCached,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "phase": phase,
                "agentId": agent_id,
                "output": output
            }),
        )
    }

    pub fn workflow_agent_completed(
        &mut self,
        task_id: &str,
        run_id: &str,
        phase: &str,
        agent_id: &str,
        output: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowAgentCompleted,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "phase": phase,
                "agentId": agent_id,
                "output": output
            }),
        )
    }

    pub fn workflow_agent_failed(
        &mut self,
        task_id: &str,
        run_id: &str,
        phase: &str,
        agent_id: &str,
        error: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowAgentFailed,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "phase": phase,
                "agentId": agent_id,
                "error": error
            }),
        )
    }

    pub fn workflow_paused(
        &mut self,
        task_id: &str,
        run_id: &str,
        workflow_name: &str,
        reason: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowPaused,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "workflowName": workflow_name,
                "reason": reason
            }),
        )
    }

    pub fn workflow_stopped(
        &mut self,
        task_id: &str,
        run_id: &str,
        workflow_name: &str,
        reason: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowStopped,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "workflowName": workflow_name,
                "reason": reason
            }),
        )
    }

    pub fn workflow_completed(
        &mut self,
        task_id: &str,
        run_id: &str,
        workflow_name: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowCompleted,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "workflowName": workflow_name
            }),
        )
    }

    pub fn workflow_result_available(
        &mut self,
        task_id: &str,
        run_id: &str,
        workflow_name: &str,
        tool_use_id: Option<&str>,
        status: &str,
        result: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowResultAvailable,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "workflowName": workflow_name,
                "toolUseId": tool_use_id,
                "status": status,
                "result": result
            }),
        )
    }

    pub fn workflow_failed(
        &mut self,
        task_id: &str,
        run_id: &str,
        workflow_name: &str,
        tool_use_id: Option<&str>,
        error: &str,
    ) -> EventDraft {
        self.make(
            EventType::WorkflowFailed,
            json!({
                "taskId": task_id,
                "runId": run_id,
                "workflowName": workflow_name,
                "toolUseId": tool_use_id,
                "status": "failed",
                "error": error
            }),
        )
    }

    pub fn workflow_tasks_updated(&mut self, tasks: &[BackgroundTaskSummary]) -> EventDraft {
        self.make(
            EventType::WorkflowTasksUpdated,
            json!({
                "tasks": tasks
            }),
        )
    }

    pub fn task_status_updated(&mut self, task: &BackgroundTaskSummary) -> EventDraft {
        self.make(
            EventType::TaskStatusUpdated,
            json!({
                "task": task
            }),
        )
    }

    pub fn agent_continuation_updated(
        &mut self,
        event_type: EventType,
        task_id: &str,
        continuation: &crate::task_types::TaskContinuationSummary,
    ) -> EventDraft {
        debug_assert!(matches!(
            event_type,
            EventType::AgentContinuationCheckpointed
                | EventType::AgentContinuationSuspended
                | EventType::AgentContinuationResumed
                | EventType::AgentContinuationOrphanReconciled
                | EventType::AgentContinuationIndeterminate
        ));
        self.make(
            event_type,
            json!({
                "taskId": task_id,
                "continuation": continuation,
            }),
        )
    }

    pub fn verification_started(&mut self, command: &str) -> EventDraft {
        self.make(
            EventType::VerificationStarted,
            json!({
                "command": command
            }),
        )
    }

    pub fn verification_completed(&mut self, result: &VerificationResult) -> EventDraft {
        self.make(
            EventType::VerificationCompleted,
            json!({
                "command": result.command,
                "success": result.success,
                "exit_code": result.exit_code,
                "stdout": result.stdout,
                "stderr": result.stderr
            }),
        )
    }

    pub fn error(&mut self, message: &str) -> EventDraft {
        self.make(
            EventType::Error,
            json!({
                "message": message
            }),
        )
    }

    pub fn session_completed(
        &mut self,
        status: RunStatus,
        session_id: Option<&str>,
        writes_applied: bool,
    ) -> EventDraft {
        self.session_completed_with_verification(status, session_id, None, writes_applied)
    }

    pub fn session_completed_with_verification(
        &mut self,
        status: RunStatus,
        session_id: Option<&str>,
        verification: Option<&VerificationResult>,
        writes_applied: bool,
    ) -> EventDraft {
        let mut payload = json!({
            "status": status,
            "resumable": false,
            "resume_unavailable_reason": if session_id.is_some() { "history_not_confirmed" } else { "history_disabled" },
            "writes_applied": writes_applied
        });
        insert_completion_proof(&mut payload, verification);
        if let Some(session_id) = session_id {
            payload["session_id"] = json!(session_id);
        }
        self.make(EventType::SessionCompleted, payload)
    }

    /// Terminal-complete session event carrying the typed operation terminal.
    /// The status string is a projection of the terminal (never an invented
    /// fact), and the typed terminal object rides along for adapters.
    pub fn session_completed_terminal(
        &mut self,
        terminal: &crate::budget::OperationTerminal,
        session_id: Option<&str>,
        writes_applied: bool,
    ) -> EventDraft {
        self.session_completed_terminal_with_verification(
            terminal,
            session_id,
            None,
            writes_applied,
        )
    }

    /// Terminal-complete session event carrying the exact verifier result used
    /// by the runtime completion proof. Keeping this on the terminal event
    /// lets JSONL consumers compare the evidence without reconstructing it
    /// from status strings.
    pub fn session_completed_terminal_with_verification(
        &mut self,
        terminal: &crate::budget::OperationTerminal,
        session_id: Option<&str>,
        verification: Option<&VerificationResult>,
        writes_applied: bool,
    ) -> EventDraft {
        let status = match terminal {
            crate::budget::OperationTerminal::Completed { .. } => "success",
            crate::budget::OperationTerminal::Stopped { .. } => "budget_exhausted",
            crate::budget::OperationTerminal::Failed { .. } => "failed",
            crate::budget::OperationTerminal::Cancelled { .. } => "cancelled",
            crate::budget::OperationTerminal::Blocked { .. } => "blocked",
        };
        let mut payload = json!({
            "status": status,
            "terminal": terminal,
            "resumable": false,
            "resume_unavailable_reason": if session_id.is_some() { "history_not_confirmed" } else { "history_disabled" },
            "writes_applied": writes_applied,
        });
        insert_completion_proof(&mut payload, verification);
        if let Some(session_id) = session_id {
            payload["session_id"] = json!(session_id);
        }
        self.make(EventType::SessionCompleted, payload)
    }

    /// Event emitted after `/rewind` actually applied, on the live stream (and
    /// in the recorded event journal when the session records history). It is
    /// never replayed as a conversation message. `dry_run` rewinds never emit
    /// it: a plan that changed nothing is not a run fact. The payload mirrors
    /// [`crate::rewind::RewindReport`].
    pub fn session_rewind(
        &mut self,
        session_id: Option<&str>,
        report: &crate::rewind::RewindReport,
        duration_ms: u64,
    ) -> EventDraft {
        let conversation = report
            .conversation
            .as_ref()
            .map(|conversation| {
                json!({
                    "kind": conversation.kind,
                    "kept_messages": conversation.kept_messages
                })
            })
            .unwrap_or(Value::Null);
        self.make(
            EventType::SessionRewind,
            json!({
                "session_id": session_id,
                "target_message_id": report.target_message_id,
                "ordinal": report.ordinal,
                "mode": report.mode,
                "dry_run": report.dry_run,
                "files": {
                    "changed": report.files.changed,
                    "deleted": report.files.deleted,
                    "unchanged": report.files.unchanged,
                    "skipped": report.files.skipped
                },
                "conversation": conversation,
                "rewind_id": report.rewind_id,
                "duration_ms": duration_ms
            }),
        )
    }

    fn make(&mut self, event_type: EventType, payload: Value) -> EventDraft {
        EventDraft {
            run_id: self.run_id.clone(),
            event_type,
            payload,
            publication: Arc::clone(&self.publication),
        }
    }

    fn make_serialized(&mut self, event_type: EventType, payload: impl Serialize) -> EventDraft {
        self.make(
            event_type,
            serde_json::to_value(payload).expect("runtime event payload serializes"),
        )
    }
}

fn insert_completion_proof(payload: &mut Value, verification: Option<&VerificationResult>) {
    let verification = verification.map_or_else(
        || json!({ "state": "unverified" }),
        |verification| {
            json!({
                "state": if verification.success { "verified" } else { "failed" },
                "result": {
                "command": verification.command,
                "success": verification.success,
                "exit_code": verification.exit_code,
                "stdout": verification.stdout,
                "stderr": verification.stderr,
                }
            })
        },
    );
    payload["completion_proof"] = json!({ "verification": verification });
}

fn timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::OutputFormat;
    use crate::event_sink::{EventObserver, EventSink};
    use crate::task_types::{
        BackgroundTaskSummary, TaskLifetime, TaskStatus, TaskType, WorkflowTaskProgress,
    };
    use crate::tool_types::{ToolName, ToolRequest};

    fn publish(drafts: impl IntoIterator<Item = EventDraft>) -> Vec<EventEnvelope> {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observer = {
            let observed = Arc::clone(&observed);
            Arc::new(move |event: &EventEnvelope| {
                observed.lock().unwrap().push(event.clone());
                Ok(())
            }) as Arc<dyn EventObserver>
        };
        let mut sink = EventSink::new(std::io::sink(), OutputFormat::Jsonl).with_observer(observer);
        for draft in drafts {
            sink.emit(draft).unwrap();
        }
        drop(sink);
        Arc::try_unwrap(observed).unwrap().into_inner().unwrap()
    }

    #[test]
    fn factory_increments_seq() {
        let mut f = EventFactory::new("run-1".to_string());
        let events = publish([f.error("a"), f.error("b"), f.error("c")]);
        assert_eq!(
            events.iter().map(|event| event.seq).collect::<Vec<_>>(),
            [0, 1, 2]
        );
    }

    #[test]
    fn usage_events_carry_the_service_fees() {
        let usage = UsageTotals {
            input_tokens: 10,
            output_tokens: 4,
            cache_tokens: 2,
            estimated_cost_usd: 0.5,
            service: crate::cost_types::ServiceUsageTotals {
                cost_usd: 0.25,
                deepseek_searches: 3,
                deepseek_fetches: 2,
                deepseek_ocr_pages: 7,
            },
        };
        let mut f = EventFactory::new("run-1".to_string());
        let updated = f.usage_updated(usage);
        assert_eq!(UsageTotals::from_event_payload(&updated.payload), usage);
        assert_eq!(updated.payload["service_cost_usd"], 0.25);
        let progress = f.subagent_progress("a", "d", "working", Some(1), Some(usage));
        assert_eq!(
            UsageTotals::from_event_payload(&progress.payload["usage"]),
            usage
        );
        let idle = f.subagent_progress("a", "d", "working", Some(1), None);
