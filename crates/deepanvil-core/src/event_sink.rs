use std::io::{self, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::config::OutputFormat;
use crate::event_schema::{EventDraft, EventEnvelope, EventType};

pub trait EventObserver: Send + Sync {
    fn observe(&self, event: &EventEnvelope) -> io::Result<()>;
}

impl<F> EventObserver for F
where
    F: Fn(&EventEnvelope) -> io::Result<()> + Send + Sync,
{
    fn observe(&self, event: &EventEnvelope) -> io::Result<()> {
        self(event)
    }
}

const DELTA_MAX_AGE: Duration = Duration::from_secs(1);
const DELTA_MAX_BYTES: usize = 64 * 1024;

struct PendingDelta {
    event: EventEnvelope,
    started_at: Instant,
}

pub struct EventSink<W: Write> {
    writer: W,
    format: OutputFormat,
    observer: Option<Arc<dyn EventObserver>>,
    coalesce_jsonl_deltas: bool,
    pending_delta: Option<PendingDelta>,
}

impl<W: Write> EventSink<W> {
    pub fn new(writer: W, format: OutputFormat) -> Self {
        Self {
            writer,
            format,
            observer: None,
            coalesce_jsonl_deltas: false,
            pending_delta: None,
        }
    }

    /// Opt in only for exec stdout. Observers still receive every original event.
    /// The first envelope survives a merge, so written sequence numbers may skip.
    pub fn with_jsonl_delta_coalescing(mut self) -> Self {
        self.coalesce_jsonl_deltas = self.format == OutputFormat::Jsonl;
        self
    }

    /// Flush buffered deltas and report write errors before ending the stream.
    pub fn finish(&mut self) -> io::Result<()> {
        self.flush_pending_delta()?;
        self.writer.flush()
    }

    fn flush_pending_delta(&mut self) -> io::Result<()> {
        if let Some(pending) = self.pending_delta.take() {
            self.write_jsonl(&pending.event)?;
        }
        Ok(())
    }

    fn write_jsonl(&mut self, event: &EventEnvelope) -> io::Result<()> {
        serde_json::to_writer(&mut self.writer, event)?;
        writeln!(self.writer)?;
        self.writer.flush()
    }

    fn emit_jsonl(&mut self, event: &EventEnvelope) -> io::Result<()> {
        let is_delta = matches!(
            event.event_type,
            EventType::AssistantReasoningDelta | EventType::AssistantMessageDelta
        ) && event.payload["text"].is_string();
        if !self.coalesce_jsonl_deltas || !is_delta {
            self.flush_pending_delta()?;
            return self.write_jsonl(event);
        }

        let now = Instant::now();
        if let Some(pending) = &self.pending_delta
            && (!same_delta_identity(&pending.event, event)
                || now.duration_since(pending.started_at) >= DELTA_MAX_AGE)
        {
            self.flush_pending_delta()?;
        }
        if let Some(pending) = &mut self.pending_delta {
            if let serde_json::Value::String(text) = &mut pending.event.payload["text"] {
                text.push_str(event.payload["text"].as_str().unwrap());
            }
        } else {
            self.pending_delta = Some(PendingDelta {
                event: event.clone(),
                started_at: now,
            });
        }
        if self.pending_delta.as_ref().is_some_and(|pending| {
            pending.event.payload["text"].as_str().unwrap().len() >= DELTA_MAX_BYTES
        }) {
            self.flush_pending_delta()?;
        }
        Ok(())
    }

    pub fn with_observer(mut self, observer: Arc<dyn EventObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    pub fn with_optional_observer(mut self, observer: Option<Arc<dyn EventObserver>>) -> Self {
        self.observer = observer;
        self
    }

    pub fn writer_mut(&mut self) -> &mut W {
        &mut self.writer
    }

    pub fn emit(&mut self, event: EventDraft) -> io::Result<()> {
        event.publish(|event| {
            if let Some(observer) = &self.observer {
                observer.observe(event)?;
            }
            match self.format {
                OutputFormat::Jsonl => self.emit_jsonl(event),
                OutputFormat::Text => {
                    self.emit_text(event)?;
                    self.writer.flush()
                }
            }
        })
    }

    fn emit_text(&mut self, event: &EventEnvelope) -> io::Result<()> {
        match event.event_type {
            EventType::SessionStarted => writeln!(self.writer, "session started"),
            EventType::TurnStarted => writeln!(self.writer, "turn started"),
            EventType::AssistantReasoningDelta => {
                writeln!(
                    self.writer,
                    "thinking: {}",
                    event.payload["text"].as_str().unwrap_or("")
                )
            }
            EventType::AssistantMessageDelta => {
                writeln!(
                    self.writer,
                    "assistant: {}",
                    event.payload["text"].as_str().unwrap_or("")
                )
            }
            EventType::ModelResponseCompleted | EventType::ProviderRetry => Ok(()),
            EventType::ProviderReplayUpdated => writeln!(self.writer, "provider replay updated"),
            EventType::ModelRouted => {
                let actual = event.payload["actual_model"].as_str().unwrap_or("unknown");
                let reason = event.payload["reason"].as_str().unwrap_or("unknown");
                writeln!(self.writer, "model routed: {actual} ({reason})")
            }
            EventType::UsageUpdated => {
                let total = event.payload["total_tokens"].as_u64().unwrap_or(0);
                let cost = event.payload["estimated_cost_usd"].as_f64().unwrap_or(0.0);
                let fees = event.payload["service_cost_usd"].as_f64().unwrap_or(0.0);
                if fees > 0.0 {
                    writeln!(
                        self.writer,
                        "usage: {total} tokens (${cost:.6}, tool fees ${fees:.6})"
                    )
                } else {
                    writeln!(self.writer, "usage: {total} tokens (${cost:.6})")
                }
            }
            EventType::ContextUpdated => {
                let used = event.payload["used_tokens"].as_u64().unwrap_or_default();
                let limit = event.payload["limit_tokens"].as_u64().unwrap_or_default();
                writeln!(self.writer, "context: {used}/{limit} tokens")
            }
            EventType::ContextCompactionStarted => {
                writeln!(self.writer, "context compaction started")
            }
            EventType::ContextCompacted => {
                let before = event.payload["before_messages"].as_u64().unwrap_or(0);
                let after = event.payload["after_messages"].as_u64().unwrap_or(0);
                // Strategy "none": the result did not shrink and was discarded.
                if event.payload["strategy"] == "none" {
                    writeln!(
                        self.writer,
                        "context compaction could not shrink the conversation \
                         ({before} messages unchanged)"
                    )
                } else {
                    writeln!(
                        self.writer,
                        "context compacted: {before} -> {after} messages"
                    )
                }
            }
            EventType::ApprovalRequested => writeln!(self.writer, "approval requested"),
            EventType::ApprovalResolved => writeln!(self.writer, "approval resolved"),
            EventType::ToolCallProgress => {
                let name = event.payload["name"].as_str().unwrap_or("tool");
                let bytes = event.payload["arguments_bytes"].as_u64().unwrap_or(0);
                writeln!(
                    self.writer,
                    "tool receiving arguments: {name} ({bytes} bytes)"
                )
            }
            EventType::ToolOutputDelta => write!(
                self.writer,
                "{}",
                event.payload["chunk"].as_str().unwrap_or_default()
            ),
            EventType::ToolCallRequested => {
                let name = event.payload["name"].as_str().unwrap_or("tool");
                writeln!(self.writer, "tool requested: {name}")
            }
            EventType::ToolCallCompleted => {
                let name = event.payload["name"].as_str().unwrap_or("tool");
                let status = event.payload["status"].as_str().unwrap_or("unknown");
                writeln!(self.writer, "tool completed: {name} ({status})")
            }
            EventType::PlanUpdated => {
                if let Some(explanation) = event.payload["explanation"].as_str() {
                    writeln!(self.writer, "{explanation}")?;
                }
                if let Some(plan) = event.payload["plan"].as_array() {
                    for item in plan {
                        let step = item["step"].as_str().unwrap_or("");
                        let icon = match item["status"].as_str().unwrap_or("") {
                            "completed" => "\u{2713}",
                            "in_progress" => "\u{2192}",
                            "pending" => "\u{2022}",
                            _ => "\u{00b7}",
                        };
                        writeln!(self.writer, "  {icon} {step}")?;
                    }
                }
                Ok(())
            }
            EventType::GoalCreated => writeln!(self.writer, "goal created"),
            EventType::GoalRunStarted => writeln!(self.writer, "goal run started"),
            EventType::GoalTurnStarted => writeln!(self.writer, "goal turn started"),
            EventType::GoalIntentRequested => writeln!(self.writer, "goal intent requested"),
            EventType::GoalIntentAcknowledged => {
                writeln!(self.writer, "goal intent acknowledged")
            }
            EventType::GoalTurnFinished => writeln!(self.writer, "goal turn finished"),
            EventType::GoalVerificationCompleted => {
                writeln!(self.writer, "goal verification completed")
            }
            EventType::GoalTransitioned => writeln!(self.writer, "goal transitioned"),
            EventType::GoalContinuationAdmitted => {
                writeln!(self.writer, "goal continuation admitted")
            }
            EventType::GoalContinuationRejected => {
                writeln!(self.writer, "goal continuation rejected")
            }
            EventType::GoalPaused => writeln!(self.writer, "goal paused"),
            EventType::GoalRecovered => writeln!(self.writer, "goal recovered"),
            EventType::GoalCompleted => writeln!(self.writer, "goal completed"),
            EventType::SubagentStarted => {
                let description = event.payload["description"].as_str().unwrap_or("subagent");
                writeln!(self.writer, "subagent started: {description}")
            }
            EventType::SubagentProgress => {
                let description = event.payload["description"].as_str().unwrap_or("subagent");
                let activity = event.payload["activity"].as_str().unwrap_or("running");
                writeln!(self.writer, "subagent progress: {description} ({activity})")
            }
            EventType::SubagentCompleted => {
                let description = event.payload["description"].as_str().unwrap_or("subagent");
                let status = event.payload["status"].as_str().unwrap_or("unknown");
                writeln!(self.writer, "subagent completed: {description} ({status})")
            }
            EventType::AgentContinuationCheckpointed => {
                writeln!(self.writer, "agent continuation checkpointed")
            }
            EventType::AgentContinuationSuspended => {
                writeln!(self.writer, "agent continuation suspended")
            }
            EventType::AgentContinuationResumed => {
                writeln!(self.writer, "agent continuation resumed")
            }
            EventType::AgentContinuationOrphanReconciled => {
                writeln!(self.writer, "agent continuation orphan reconciled")
            }
            EventType::AgentContinuationIndeterminate => {
                writeln!(self.writer, "agent continuation indeterminate")
            }
            EventType::WorkflowStarted => {
                let workflow_name = event.payload["workflowName"].as_str().unwrap_or("workflow");
                writeln!(self.writer, "workflow started: {workflow_name}")
            }
            EventType::WorkflowResumed => writeln!(self.writer, "workflow resumed"),
            EventType::WorkflowPhaseStarted => writeln!(self.writer, "workflow phase started"),
            EventType::WorkflowPhaseCompleted => {
                writeln!(self.writer, "workflow phase completed")
            }
            EventType::WorkflowAgentStarted => writeln!(self.writer, "workflow agent started"),
            EventType::WorkflowAgentCached => writeln!(self.writer, "workflow agent cached"),
            EventType::WorkflowAgentCompleted => {
                writeln!(self.writer, "workflow agent completed")
            }
            EventType::WorkflowAgentFailed => writeln!(self.writer, "workflow agent failed"),
            EventType::WorkflowPaused => writeln!(self.writer, "workflow paused"),
            EventType::WorkflowStopped => writeln!(self.writer, "workflow stopped"),
            EventType::WorkflowCompleted => writeln!(self.writer, "workflow completed"),
            EventType::WorkflowFailed => writeln!(self.writer, "workflow failed"),
            EventType::WorkflowResultAvailable => {
                writeln!(self.writer, "workflow result available")
            }
            EventType::WorkflowTasksUpdated => writeln!(self.writer, "workflow tasks updated"),
            EventType::TaskStatusUpdated => writeln!(self.writer, "task status updated"),
            EventType::VerificationStarted => writeln!(self.writer, "verification started"),
            EventType::VerificationCompleted => writeln!(self.writer, "verification completed"),
            EventType::Error => writeln!(
                self.writer,
                "error: {}",
                event.payload["message"].as_str().unwrap_or("unknown")
            ),
            EventType::SessionCompleted => {
                let status = event.payload["status"].as_str().unwrap_or("unknown");
                writeln!(self.writer, "status: {status}")?;
                if status == "blocked" {
                    let blocker = &event.payload["terminal"]["blocked"]["blocker"];
                    writeln!(
                        self.writer,
                        "blocked: {} — {}",
                        blocker["kind"].as_str().unwrap_or("unknown"),
                        escape_blocker_text(blocker["summary"].as_str().unwrap_or("unknown"))
                    )?;
                    if let Some(question) = blocker["question"].as_str() {
                        writeln!(self.writer, "Question: {}", escape_blocker_text(question))?;
                    }
                }
                Ok(())
            }
            EventType::SessionRewind => {
                let target = event.payload["target_message_id"]
                    .as_str()
                    .unwrap_or("unknown");
                let mode = event.payload["mode"].as_str().unwrap_or("unknown");
                let changed = event.payload["files"]["changed"].as_u64().unwrap_or(0);
                let deleted = event.payload["files"]["deleted"].as_u64().unwrap_or(0);
                writeln!(
                    self.writer,
                    "rewound to {target} ({mode}): {changed} changed, {deleted} deleted"
                )
            }
        }
    }
}

/// Keep blocker fields on one display line without emitting terminal controls.
pub fn escape_blocker_text(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            ch if ch.is_control() => {
                use std::fmt::Write;
                write!(escaped, "\\u{{{:04X}}}", ch as u32).expect("write to string");
            }
            ch => escaped.push(ch),
        }
    }
    escaped
}

impl<W: Write> Drop for EventSink<W> {
    fn drop(&mut self) {
        if self.coalesce_jsonl_deltas {
            // Best effort on early return/unwind; normal completion uses finish
            // so a broken writer is reported to the caller.
            let _ = self.finish();
        }
    }
}

fn same_delta_identity(first: &EventEnvelope, next: &EventEnvelope) -> bool {
    if first.run_id != next.run_id || first.event_type != next.event_type {
        return false;
    }
    let fields: &[&str] = match first.event_type {
        EventType::AssistantReasoningDelta => &["turn_id", "item_id"],
        EventType::AssistantMessageDelta => &["turn_id", "agent_message_item_id", "plan_item_id"],
        _ => return false,
    };
    fields
        .iter()
        .all(|field| first.payload.get(field) == next.payload.get(field))
}

pub fn observe_event(observer: Option<&dyn EventObserver>, event: EventDraft) -> io::Result<()> {
    if observer.is_none() && !event.requires_publication_without_observer() {
        return Ok(());
    }
    event.publish(|event| match observer {
        Some(observer) => observer.observe(event),
        None => Ok(()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_schema::{
        EVENT_SEQUENCE_RESERVATION_SIZE, EventFactory, EventPublicationStore,
    };
    use crate::thread_identity::TurnId;
    use crate::thread_item_projection::ModelResponseIdentity;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    #[derive(Debug, Default)]
    struct RecordingPublicationStore {
        fail_reservation: AtomicBool,
        fail_journal: AtomicBool,
        reservations: Mutex<Vec<u64>>,
        semantic_events: Mutex<Vec<EventEnvelope>>,
    }

    impl EventPublicationStore for RecordingPublicationStore {
        fn reserve_through(&self, next_seq_exclusive: u64) -> io::Result<()> {
            if self.fail_reservation.load(Ordering::SeqCst) {
                return Err(io::Error::other("sequence reservation failed"));
            }
            self.reservations.lock().unwrap().push(next_seq_exclusive);
            Ok(())
        }

        fn append_semantic_event(&self, event: &EventEnvelope) -> io::Result<()> {
            if self.fail_journal.load(Ordering::SeqCst) {
                return Err(io::Error::other("semantic journal failed"));
            }
            self.semantic_events.lock().unwrap().push(event.clone());
            Ok(())
        }
    }

    fn model_response_identity() -> ModelResponseIdentity {
        ModelResponseIdentity::new(TurnId::new())
    }

    fn human_usage_line(usage: crate::cost_types::UsageTotals) -> String {
        let mut written = Vec::new();
        let mut events = EventFactory::new("run-1".to_string());
        let mut sink = EventSink::new(&mut written, OutputFormat::Text);
        sink.emit(events.usage_updated(usage)).unwrap();
        drop(sink);
        String::from_utf8(written).unwrap()
    }

    #[test]
    fn human_usage_line_names_tool_fees_only_when_there_are_some() {
        let tokens_only = crate::cost_types::UsageTotals {
            input_tokens: 10,
            output_tokens: 4,
            cache_tokens: 0,
            estimated_cost_usd: 0.5,
            service: crate::cost_types::ServiceUsageTotals::default(),
        };
        assert_eq!(
            human_usage_line(tokens_only),
            "usage: 14 tokens ($0.500000)\n"
        );
        let with_fees = crate::cost_types::UsageTotals {
            service: crate::cost_types::ServiceUsageTotals {
                cost_usd: 0.00075,
                deepseek_searches: 1,
                ..Default::default()
            },
            ..tokens_only
        };
        assert_eq!(
            human_usage_line(with_fees),
            "usage: 14 tokens ($0.500000, tool fees $0.000750)\n"
        );
    }

    fn coalescing_sink(writer: &mut Vec<u8>) -> EventSink<&mut Vec<u8>> {
        EventSink::new(writer, OutputFormat::Jsonl).with_jsonl_delta_coalescing()
    }

    fn jsonl_events(bytes: &[u8]) -> Vec<serde_json::Value> {
        String::from_utf8_lossy(bytes)
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    #[test]
    fn coalescing_merges_both_delta_kinds_byte_exactly_and_keeps_first_envelope() {
        for message in [false, true] {
            let mut buf = Vec::new();
            let observed = Arc::new(Mutex::new(Vec::new()));
            let recorded = observed.clone();
            let mut sink =
                coalescing_sink(&mut buf).with_observer(Arc::new(move |event: &EventEnvelope| {
                    recorded.lock().unwrap().push(event.clone());
                    Ok(())
                }));
            let mut events = EventFactory::new("coalesced".into());
            let identity = model_response_identity();
            for text in [" ", "思考", "\n\t", "🦀", " tail "] {
                let mut event = if message {
                    events.assistant_message_delta(&identity, text)
                } else {
                    events.assistant_reasoning_delta(&identity, text)
                };
                event.payload["extra"] = serde_json::json!("keep first payload");
                sink.emit(event).unwrap();
            }
            drop(sink);
            let written = jsonl_events(&buf);
            assert_eq!(written.len(), 1, "{written:?}");
            let mut expected = serde_json::to_value(&observed.lock().unwrap()[0]).unwrap();
            expected["payload"]["text"] = serde_json::json!(" 思考\n\t🦀 tail ");
            assert_eq!(written[0], expected);
            assert_eq!(observed.lock().unwrap().len(), 5);
        }
    }

    #[test]
    fn coalescing_flushes_before_other_events_without_reusing_absorbed_sequences() {
        let mut buf = Vec::new();
        let mut sink = coalescing_sink(&mut buf);
        let mut events = EventFactory::new("ordered".into());
        let identity = model_response_identity();
        sink.emit(events.assistant_reasoning_delta(&identity, "a"))
            .unwrap();
        sink.emit(events.assistant_reasoning_delta(&identity, "b"))
            .unwrap();
        sink.emit(events.error("boundary")).unwrap();
        sink.emit(events.assistant_reasoning_delta(&identity, "c"))
            .unwrap();
        drop(sink);
        let written = jsonl_events(&buf);
        assert_eq!(written.len(), 3);
        assert_eq!(written[0]["payload"]["text"], "ab");
        assert_eq!(written[1]["type"], "error");
        assert_eq!(written[1]["seq"], 2);
        assert_eq!(written[2]["payload"]["text"], "c");
        assert_eq!(written[2]["seq"], 3);
    }

    #[test]
    fn coalescing_never_merges_across_any_identity_field_or_delta_kind() {
        for (message, field) in [
            (false, "turn_id"),
            (false, "item_id"),
            (true, "turn_id"),
            (true, "agent_message_item_id"),
            (true, "plan_item_id"),
        ] {
            let mut buf = Vec::new();
            let mut sink = coalescing_sink(&mut buf);
            let mut events = EventFactory::new("identities".into());
            let identity = model_response_identity();
            let draft = |events: &mut EventFactory, text| {
                if message {
                    events.assistant_message_delta(&identity, text)
                } else {
                    events.assistant_reasoning_delta(&identity, text)
                }
            };
            sink.emit(draft(&mut events, "a")).unwrap();
            sink.emit(draft(&mut events, "b")).unwrap();
            let mut changed = draft(&mut events, "c");
            changed.payload[field] = serde_json::json!("different");
            sink.emit(changed).unwrap();
            // A different kind must also close the pending delta.
            sink.emit(events.assistant_reasoning_delta(&identity, "d"))
                .unwrap();
            sink.emit(events.assistant_message_delta(&identity, "e"))
                .unwrap();
            drop(sink);
            let written = jsonl_events(&buf);
            assert_eq!(written.len(), 4, "{field}: {written:?}");
            assert_eq!(written[0]["payload"]["text"], "ab");
            assert_eq!(written[1]["payload"]["text"], "c");
            assert_eq!(written[2]["payload"]["text"], "d");
            assert_eq!(written[3]["payload"]["text"], "e");
        }
    }

    #[test]
    fn coalescing_flushes_on_age_limit_without_a_timer() {
        let mut buf = Vec::new();
        let mut sink = coalescing_sink(&mut buf);
        let mut events = EventFactory::new("age".into());
        let identity = model_response_identity();
        sink.emit(events.assistant_reasoning_delta(&identity, "a"))
            .unwrap();
        assert!(sink.writer_mut().is_empty());
        sink.pending_delta.as_mut().unwrap().started_at -= Duration::from_secs(1);
        sink.emit(events.assistant_reasoning_delta(&identity, "b"))
            .unwrap();
        assert_eq!(jsonl_events(sink.writer_mut())[0]["payload"]["text"], "a");
        sink.finish().unwrap();
        drop(sink);
        assert_eq!(jsonl_events(&buf)[1]["payload"]["text"], "b");
    }

    #[test]
    fn coalescing_caps_utf8_bytes_and_flushes_an_oversized_delta() {
        let mut buf = Vec::new();
        let mut sink = coalescing_sink(&mut buf);
        let mut events = EventFactory::new("size".into());
        let identity = model_response_identity();
        let text = "🦀".repeat(8192); // 32 KiB, not 8 KiB.
        sink.emit(events.assistant_message_delta(&identity, &text))
            .unwrap();
        assert!(sink.writer_mut().is_empty());
        sink.emit(events.assistant_message_delta(&identity, &text))
            .unwrap();
        assert_eq!(jsonl_events(sink.writer_mut()).len(), 1);
        sink.emit(events.assistant_message_delta(&identity, &"x".repeat(65537)))
            .unwrap();
        assert_eq!(jsonl_events(sink.writer_mut()).len(), 2);
        sink.emit(events.assistant_message_delta(&identity, "tail"))
            .unwrap();
        sink.finish().unwrap();
        drop(sink);
        let written = jsonl_events(&buf);
        assert_eq!(written.len(), 3);
        assert_eq!(written[0]["payload"]["text"], text.repeat(2));
        assert_eq!(written[1]["payload"]["text"], "x".repeat(65537));
        assert_eq!(written[2]["payload"]["text"], "tail");
    }

    #[test]
    fn coalescing_finish_flushes_once_and_drop_flushes_pending_text() {
        let mut events = EventFactory::new("finish".into());
        let identity = model_response_identity();
        let mut buf = Vec::new();
        {
            let mut sink = coalescing_sink(&mut buf);
            sink.emit(events.assistant_reasoning_delta(&identity, "pending"))
                .unwrap();
            assert!(sink.writer_mut().is_empty());
            sink.finish().unwrap();
            assert_eq!(jsonl_events(sink.writer_mut()).len(), 1);
            sink.finish().unwrap();
            sink.emit(events.assistant_reasoning_delta(&identity, "on drop"))
                .unwrap();
