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
