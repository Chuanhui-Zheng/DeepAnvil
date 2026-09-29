// Mechanical ThreadActor method boundary; state ownership lives in runtime_actor controllers.
use super::*;
use crate::subagent_event_relay::{RelayError, RelayRecord, SubagentEventRelayReader};

/// Why the actor could not commit a batch.
pub(super) enum ActorCommitFailure {
    /// A manual compaction holds the surface until it settles.
    ManualCompactionPending,
    Commit(surface::SurfaceCommitError),
}

impl std::fmt::Display for ActorCommitFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ManualCompactionPending => f.write_str("a manual compaction is pending"),
            Self::Commit(error) => write!(f, "{error:?}"),
        }
    }
}

fn validate_relay_activity_envelope(
    reader: &SubagentEventRelayReader,
    record: &RelayRecord,
    event: &SubagentActivityEvent,
    task_id: &str,
    attempt_id: &str,
    after_sequence: u64,
) -> io::Result<()> {
    let reason = if record.task_id != task_id
        || record.attempt_id != attempt_id
        || record.source_sequence <= after_sequence
    {
        Some("detached relay record identity or sequence is invalid")
    } else if event.surface_commit_id != record.surface_commit_id
        || event.source_sequence != record.source_sequence
        || event.task_id.as_str() != task_id
        || event.attempt_id.as_str() != attempt_id
    {
        Some("detached relay payload does not match its frame")
    } else if event.schema_version != SubagentActivityEvent::SCHEMA_VERSION
        || !event.verify_digest()
    {
        Some("subagent activity envelope failed schema or digest validation")
    } else {
        None
    };
    let Some(reason) = reason else {
        return Ok(());
    };
    let relay_error = RelayError::Corrupt {
        offset: 0,
        reason: reason.to_string(),
    };
    reader.quarantine_corrupt(&relay_error);
    Err(io::Error::new(io::ErrorKind::InvalidData, relay_error))
}

/// Whether a detached child's surface task can take the outcome the task
/// registry settled it with, along the transitions the reducer allows.
fn registry_outcome_settles(task_status: surface::SurfaceTaskStatus, outcome: TaskStatus) -> bool {
    match task_status {
        surface::SurfaceTaskStatus::Running => true,
        // A task waiting on an approval, paused, or stopping can still end
        // stopped, failed or cancelled, but not completed.
        surface::SurfaceTaskStatus::ApprovalRequired
        | surface::SurfaceTaskStatus::Paused
        | surface::SurfaceTaskStatus::Stopping => outcome != TaskStatus::Completed,
        _ => false,
    }
}

/// The task and subagent patches that settle a child the way the
/// task registry recorded its end. The registry's result is the payload the
/// worker handed its parent; the surface shows the text inside it.
/// `continuation` is the registry's as it stands after the child ended,
/// which resume and retry read.
fn settled_subagent_batch(
    task: &surface::SurfaceTask,
    subagent: &surface::SurfaceSubagent,
    record: Option<&crate::tasks::TaskRecord>,
    continuation: Option<surface::SurfaceSubagentContinuation>,
    settled_at: surface::UnixMillis,
) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
    let kept = matches!(
        subagent.owner,
        surface::SurfaceSubagentOwner::Generation { .. }
    );
    let person_stopped = kept
        && record.is_some_and(|record| {
            record.status == TaskStatus::Stopped
                && match record.control.stopped_by_person() {
                    Some(origin) => {
                        crate::tasks::is_a_persons_stop(Some(origin), record.result.as_deref())
                    }
                    None => matches!(
                        record.result.as_deref(),
                        Some(
                            crate::tasks::SUBAGENT_STOPPED_BY_PERSON
                                | crate::tasks::SUBAGENT_STOPPED_BY_PERSON_IN_CONVERSATION
                                | crate::tasks::LEGACY_SUBAGENT_STOPPED_BY_PERSON
                                | crate::tasks::LEGACY_SUBAGENT_STOPPED_BY_PERSON_IN_CONVERSATION
                        )
                    ),
                }
        });
    let (task_status, status, activity) =
        match record.map_or(TaskStatus::Failed, |record| record.status) {
            TaskStatus::Completed => (
                surface::SurfaceTaskStatus::Completed,
                surface::SurfaceSubagentTerminalStatus::Completed,
                "completed",
            ),
            TaskStatus::Blocked => (
                surface::SurfaceTaskStatus::Blocked,
                surface::SurfaceSubagentTerminalStatus::Blocked,
                "blocked",
            ),
            TaskStatus::Failed => (
                surface::SurfaceTaskStatus::Failed,
                surface::SurfaceSubagentTerminalStatus::Failed,
                "failed",
            ),
            TaskStatus::Cancelled => (
                surface::SurfaceTaskStatus::Cancelled,
                surface::SurfaceSubagentTerminalStatus::Cancelled,
                "cancelled",
            ),
            TaskStatus::Stopped if kept && !person_stopped => (
                surface::SurfaceTaskStatus::Cancelled,
                surface::SurfaceSubagentTerminalStatus::Cancelled,
                "cancelled",
            ),
            TaskStatus::Stopped => (
                surface::SurfaceTaskStatus::Stopped,
                surface::SurfaceSubagentTerminalStatus::Cancelled,
                if person_stopped {
                    "stopped by user"
                } else {
                    "stopped"
                },
            ),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "only a settled task can settle its subagent",
                ));
            }
        };
    let revision_overflow = || io::Error::new(io::ErrorKind::InvalidData, "revision overflow");
    let next_task_revision = task
        .revision
        .get()
        .checked_add(1)
        .and_then(|revision| surface::TaskRevision::try_new(revision).ok())
        .ok_or_else(revision_overflow)?;
    let next_subagent_revision = subagent
        .revision
        .get()
        .checked_add(1)
        .and_then(|revision| surface::SubagentRevision::try_new(revision).ok())
        .ok_or_else(revision_overflow)?;
    let text = |value: &str| {
        surface::DisplayText::new(crate::subagent_async_worker::async_subagent_result_text(
            value,
        ))
    };
    let output = record.and_then(|record| record.result.as_deref()).map(text);
    let error = match record {
        Some(record) => record.error.as_deref().map(text),
        None => Some(surface::DisplayText::new(
            "subagent task record is missing; execution remains indeterminate",
        )),
    };
    let (output, error) = if person_stopped {
        (None, error_after_a_persons_stop(error))
    } else {
        (output, error)
    };
    let mut activity_history = subagent.subagent_activity_history.clone();
    deepanvil_core::task_types::append_subagent_activity_history(
        &mut activity_history,
        activity.to_string(),
        subagent.turn,
        settled_at.get(),
    );
    Ok(vec![
        (
            surface::SurfaceScope::Thread,
            surface::SurfaceEvent::Task(surface::TaskPatch::StatusChanged {
                task_id: task.task_id.clone(),
                expected_revision: task.revision,
                next_revision: next_task_revision,
                status: task_status,
                completed_at: Some(settled_at),
                result: output.clone(),
                error: error.clone(),
            }),
        ),
        (
            match &subagent.owner {
                surface::SurfaceSubagentOwner::Generation { fence } => {
                    surface::SurfaceScope::Generation {
                        fence: fence.clone(),
                    }
                }
                surface::SurfaceSubagentOwner::DetachedTask { .. } => surface::SurfaceScope::Thread,
            },
            surface::SurfaceEvent::Subagent(surface::SubagentPatch::Settled {
                subagent_id: subagent.subagent_id.clone(),
                expected_revision: subagent.revision,
                next_revision: next_subagent_revision,
                owner: subagent.owner.clone(),
                status,
                output,
                error,
                usage: record
                    .and_then(|record| record.usage)
                    .map(surface_usage_totals)
                    .or_else(|| subagent.usage.clone()),
                subagent_activity_history: activity_history,
                continuation,
            }),
        ),
    ])
}

fn relay_health_issue_commit_id(task_id: &str, attempt_id: &str) -> surface::SurfaceCommitId {
    let mut hasher = Sha256::new();
    hasher.update(b"deepanvil.subagent-relay.health.v1\0");
    hasher.update((task_id.len() as u64).to_be_bytes());
    hasher.update(task_id.as_bytes());
    hasher.update((attempt_id.len() as u64).to_be_bytes());
    hasher.update(attempt_id.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    surface::SurfaceCommitId::try_from_bytes(bytes)
        .expect("domain-separated relay health identity is UUIDv7-shaped")
}

fn relay_lifecycle_surface_events(
    previous_revision: surface::SessionHealthRevision,
    issue_commit_id: surface::SurfaceCommitId,
    task_id: &str,
    attempt_id: &str,
    reason: &str,
    class: surface::FailureClass,
    causative_generation: Option<surface::SurfaceOperationFence>,
) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
    let next_revision = surface::SessionHealthRevision::try_new(
        previous_revision
            .get()
            .checked_add(1)
            .ok_or_else(|| io::Error::other("session health revision exhausted"))?,
    )
    .map_err(|_| io::Error::other("session health revision is invalid"))?;
    let message = surface::DisplayText::new(format!(
        "subagent relay for task {task_id} attempt {attempt_id} stopped syncing: {reason}"
    ));
    Ok(vec![
        (
            surface::SurfaceScope::Thread,
            surface::SurfaceEvent::Session(surface::SessionPatch::HealthIssueAdded {
                previous_revision,
                next_revision,
                id: surface::SurfaceHealthIssueId::Projection(issue_commit_id.clone()),
                issue: surface::SurfaceHealthIssue::ProjectionDegraded {
                    commit_id: issue_commit_id,
                    fact_family: surface::SurfaceFactFamily::Subagent,
                },
            }),
        ),
        (
            surface::SurfaceScope::Thread,
            surface::SurfaceEvent::Session(surface::SessionPatch::RuntimeFault {
                class,
                message,
                causative_generation,
            }),
        ),
    ])
}

fn relay_error_is_corruption(error: &RelayError) -> bool {
    matches!(
        error,
        RelayError::Quarantined(_)
            | RelayError::Corrupt { .. }
            | RelayError::RecordTooLarge { .. }
            | RelayError::AttemptTooLarge { .. }
    )
}

fn relay_corruption_surface_events(
    previous_revision: surface::SessionHealthRevision,
    issue_commit_id: surface::SurfaceCommitId,
    task_id: &str,
    reason: &str,
    causative_generation: Option<surface::SurfaceOperationFence>,
) -> io::Result<Vec<(surface::SurfaceScope, surface::SurfaceEvent)>> {
    let next_revision = surface::SessionHealthRevision::try_new(
        previous_revision
            .get()
            .checked_add(1)
            .ok_or_else(|| io::Error::other("session health revision exhausted"))?,
    )
    .map_err(|_| io::Error::other("session health revision is invalid"))?;
    let message = surface::DisplayText::new(format!(
        "subagent relay for task {task_id} is quarantined: {reason}"
    ));
    Ok(vec![
        (
            surface::SurfaceScope::Thread,
            surface::SurfaceEvent::Session(surface::SessionPatch::HealthIssueAdded {
                previous_revision,
                next_revision,
                id: surface::SurfaceHealthIssueId::Projection(issue_commit_id.clone()),
                issue: surface::SurfaceHealthIssue::ProjectionDegraded {
                    commit_id: issue_commit_id,
                    fact_family: surface::SurfaceFactFamily::Subagent,
                },
            }),
        ),
        (
            surface::SurfaceScope::Thread,
            surface::SurfaceEvent::Session(surface::SessionPatch::RuntimeFault {
                class: surface::FailureClass::Persistence,
                message,
                causative_generation,
            }),
        ),
    ])
}

fn subagent_activity_projection(
    payload: &SubagentActivityPayload,
) -> (surface::DisplayText, Option<u32>, Option<UsageTotals>) {
    match payload {
        SubagentActivityPayload::Started { description, .. } => (description.clone(), None, None),
        SubagentActivityPayload::ChildThreadBound { thread_id } => (
            surface::DisplayText::new(format!(
                "child thread: {}",
                uuid::Uuid::from_bytes(*thread_id.as_bytes())
            )),
            None,
            None,
        ),
        SubagentActivityPayload::PhaseChanged { phase, turn } => (
            surface::DisplayText::new(match phase {
                surface::SurfaceSubagentPhase::Starting => "starting",
                surface::SurfaceSubagentPhase::Thinking => "thinking",
                surface::SurfaceSubagentPhase::Tool => "running a tool",
                surface::SurfaceSubagentPhase::Checkpointing => "saving a checkpoint",
                surface::SurfaceSubagentPhase::Completed => "completed",
                surface::SurfaceSubagentPhase::Failed => "failed",
                surface::SurfaceSubagentPhase::Cancelled => "cancelled",
            }),
            *turn,
            None,
        ),
        SubagentActivityPayload::ToolStarted { name, target, .. } => (
            target
                .as_ref()
                .map(|target| surface::DisplayText::new(format!("{name}: {}", target.as_str())))
                .unwrap_or_else(|| surface::DisplayText::new(name)),
            None,
            None,
        ),
        SubagentActivityPayload::ToolCompleted {
            status, summary, ..
        } => (
            summary.clone().unwrap_or_else(|| {
                surface::DisplayText::new(format!("tool completed: {status:?}"))
            }),
            None,
            None,
        ),
        SubagentActivityPayload::Usage { totals } => (
            surface::DisplayText::new("usage updated"),
            None,
            Some(totals.clone()),
        ),
        SubagentActivityPayload::CheckpointPublished {
            checkpoint_revision,
        } => (
            surface::DisplayText::new(format!("checkpoint {checkpoint_revision}")),
            None,
            None,
        ),
        SubagentActivityPayload::Completed { status, .. } => {
            use surface::SurfaceSubagentTerminalStatus as End;
            let word = match status {
                End::Completed => "completed",
                End::Failed => "failed",
                End::Cancelled => "cancelled",
                End::Blocked => "blocked",
            };
            (surface::DisplayText::new(word), None, None)
        }
    }
}

fn task_transcript_not_found(
    request_id: surface::SurfaceRequestId,
) -> surface::SurfaceReadResult<surface::TaskTranscriptSnapshot> {
    surface::SurfaceReadResult::NotFound {
        request_id,
        error: surface::SurfaceReadError {
            class: surface::SurfaceReadErrorClass::NotFound,
            code: surface::SurfaceReadErrorCode::NotFound,
            message: surface::DisplayText::new("task transcript was not found"),
            current_revision: None,
        },
    }
}

fn task_transcript_binding_error(
    request_id: surface::SurfaceRequestId,
    current_revision: Option<surface::SurfaceReadRevision>,
) -> surface::SurfaceReadResult<surface::TaskTranscriptSnapshot> {
    surface::SurfaceReadResult::Invalid {
        request_id,
        error: surface::SurfaceReadError {
            class: surface::SurfaceReadErrorClass::Invalid,
            code: surface::SurfaceReadErrorCode::BindingMismatch,
            message: surface::DisplayText::new("task transcript binding is invalid"),
            current_revision,
        },
    }
}

fn task_transcript_unavailable(
    request_id: surface::SurfaceRequestId,
) -> surface::SurfaceReadResult<surface::TaskTranscriptSnapshot> {
    surface::SurfaceReadResult::Unavailable {
        request_id,
        error: surface::SurfaceReadError {
            class: surface::SurfaceReadErrorClass::Unavailable,
            code: surface::SurfaceReadErrorCode::StoreUnavailable,
            message: surface::DisplayText::new("task transcript has no safe durable checkpoint"),
            current_revision: None,
        },
    }
}

fn surface_task_transcript_item(
    item: crate::agent_continuation::ChildTranscriptItem,
) -> Result<surface::TaskTranscriptItem, ()> {
    let item = match item {
        crate::agent_continuation::ChildTranscriptItem::User { content } => {
            surface::TaskTranscriptItem::User {
                content: surface_persisted_display_text(&deepanvil_core::external_content::unmark(
                    &content,
                )),
            }
        }
        crate::agent_continuation::ChildTranscriptItem::Assistant { content } => {
            surface::TaskTranscriptItem::Assistant {
                content: surface_persisted_display_text(&content),
            }
        }
        crate::agent_continuation::ChildTranscriptItem::ToolCall { id, name } => {
            surface::TaskTranscriptItem::ToolCall {
                id: surface::SurfaceHistoryId::try_new(id).map_err(|_| ())?,
                name: surface::NonEmptyText::try_new(name).map_err(|_| ())?,
            }
        }
        crate::agent_continuation::ChildTranscriptItem::ToolResult {
            id,
            content,
            status,
        } => surface::TaskTranscriptItem::ToolResult {
            id: surface::SurfaceHistoryId::try_new(id).map_err(|_| ())?,
            // The child read external text marked as data; people see it as it came.
            content: surface_persisted_display_text(&deepanvil_core::external_content::unmark(&content)),
            status: match status {
                // A tool call that returned while its side effect is still
                // running is presented like any other returned call; the
                // authoritative running state lives on the task record.
                deepanvil_core::tool_types::ToolStatus::Running => {
                    surface::TaskTranscriptToolStatus::Completed
                }
                deepanvil_core::tool_types::ToolStatus::Completed => {
                    surface::TaskTranscriptToolStatus::Completed
                }
                deepanvil_core::tool_types::ToolStatus::Failed => {
                    surface::TaskTranscriptToolStatus::Failed
                }
                deepanvil_core::tool_types::ToolStatus::Denied => {
                    surface::TaskTranscriptToolStatus::Denied
                }
                deepanvil_core::tool_types::ToolStatus::NotImplemented => {
                    surface::TaskTranscriptToolStatus::NotImplemented
                }
                deepanvil_core::tool_types::ToolStatus::Cancelled => {
                    surface::TaskTranscriptToolStatus::Cancelled
                }
                deepanvil_core::tool_types::ToolStatus::Indeterminate => {
                    surface::TaskTranscriptToolStatus::Indeterminate
                }
            },
        },
    };
    Ok(item)
}

fn task_transcript_record_matches_surface_task(
    task_id: &surface::SurfaceTaskId,
    task: &surface::SurfaceTask,
    record: &crate::tasks::TaskTranscriptRecord,
) -> bool {
    // The surface task is the authority for the public fence.  The registry
    // publication revision is a separate repairable-mirror counter and is
    // intentionally not part of this comparison.  The surface leaves a child
    // un-nested while its parent is not one of its tasks (see
    // `resolve_subagent_parent_task_id`); a parent it does name must match.
    task.task_id == *task_id
        && record.task_id == task_id.as_str()
        && task
            .parent_task_id
            .as_ref()
            .is_none_or(|parent| record.parent_task_id.as_deref() == Some(parent.as_str()))
}

/// Resolves the child hierarchy from the repairable task mirror. A child may
/// publish its first activity before the parent task is materialized in the
/// current surface snapshot, so an absent parent is represented as an
/// un-nested task until a later projection can reconcile it.
fn resolve_subagent_parent_task_id(
    task_registry: &crate::tasks::TaskRegistry,
    task_id: &str,
    surface_tasks: &[surface::SurfaceTask],
) -> io::Result<Option<surface::SurfaceTaskId>> {
    let task = task_registry.get(task_id).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "subagent activity task is missing from the task registry",
        )
    })?;
    let parent_task_id = task.parent_task_id.as_deref().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "subagent activity task is missing its parent_task_id",
        )
    })?;
    let parent_task_id =
        surface::SurfaceTaskId::try_new(parent_task_id.to_string()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "subagent activity parent_task_id is invalid",
            )
        })?;
    Ok(surface_tasks
        .iter()
        .any(|task| task.task_id == parent_task_id)
        .then_some(parent_task_id))
}

impl ThreadActor {
    fn surface_subagent_relay_corruption(
        &mut self,
        task_id: &str,
        attempt_id: &str,
        error: impl fmt::Display,
        causative_generation: Option<surface::SurfaceOperationFence>,
    ) -> io::Result<()> {
        let reason = crate::thread_store::redact_sensitive_text(&error.to_string());
        let message = format!("subagent relay for task {task_id} is quarantined: {reason}");
        let issue_commit_id = relay_health_issue_commit_id(task_id, attempt_id);
        let issue_id = surface::SurfaceHealthIssueId::Projection(issue_commit_id.clone());
        let snapshot = self.resident_surface.coordinator.state().snapshot();
        let already_surfaced = snapshot
            .session_health
            .issues
            .iter()
            .any(|(current, _)| current == &issue_id);
        if !already_surfaced {
            let events = relay_corruption_surface_events(
                snapshot.session_health.revision,
                issue_commit_id.clone(),
                task_id,
                &reason,
                causative_generation,
            )?;
            let batch = self.surface_event_batch_with_commit_id(events, Some(issue_commit_id));
            self.commit_surface_actor_batch_with_retry(&batch)
                .map_err(|commit_error| {
                    io::Error::other(format!(
                        "failed to surface quarantined subagent relay: {commit_error:?}"
                    ))
                })?;
        }
        if already_surfaced {
            // A quarantined relay is sticky. Subsequent actor ticks should be
            // quiet no-ops once the typed health issue is already durable.
            return Ok(());
        }
        Err(io::Error::new(io::ErrorKind::InvalidData, message))
    }

    fn surface_subagent_relay_lifecycle_failure(
        &mut self,
        task_id: &str,
        attempt_id: &str,
        error: &io::Error,
        causative_generation: Option<surface::SurfaceOperationFence>,
    ) -> io::Result<bool> {
        let issue_commit_id = relay_health_issue_commit_id(task_id, attempt_id);
        let issue_id = surface::SurfaceHealthIssueId::Projection(issue_commit_id.clone());
        let Some(resident) = self.resident_surface.0.as_ref() else {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "typed surface is unavailable while recording relay failure",
            ));
        };
        let snapshot = resident.coordinator.state().snapshot();
        if snapshot
            .session_health
            .issues
            .iter()
            .any(|(current, _)| current == &issue_id)
        {
            return Ok(false);
        }
        let reason = crate::thread_store::redact_sensitive_text(&error.to_string());
        let class = match error.kind() {
            io::ErrorKind::NotFound
            | io::ErrorKind::NotConnected
            | io::ErrorKind::PermissionDenied => surface::FailureClass::RuntimeInvariant,
            _ => surface::FailureClass::Persistence,
        };
        let events = relay_lifecycle_surface_events(
            snapshot.session_health.revision,
            issue_commit_id.clone(),
            task_id,
            attempt_id,
            &reason,
            class,
            causative_generation,
        )?;
        let batch = self.surface_event_batch_with_commit_id(events, Some(issue_commit_id));
        self.commit_surface_actor_batch_with_retry(&batch)
            .map_err(|commit_error| {
                io::Error::other(format!(
                    "failed to surface subagent relay lifecycle fault: {commit_error:?}"
                ))
            })?;
        Ok(true)
    }

    pub(super) fn record_subagent_relay_failure(
        &mut self,
        task_id: &str,
        attempt_id: &str,
        error: &io::Error,
        causative_generation: Option<surface::SurfaceOperationFence>,
    ) {
        match self.surface_subagent_relay_lifecycle_failure(
            task_id,
            attempt_id,
            error,
            causative_generation,
        ) {
            Ok(true) => eprintln!(
                "deepanvil: subagent relay lifecycle fault recorded for {task_id} ({:?}): {error}",
                error.kind()
            ),
            Ok(false) => {}
            Err(record_error) => eprintln!(
                "deepanvil: subagent relay lifecycle fault for {task_id} ({:?}): {error}; \
                 diagnostic persistence failed: {record_error}",
                error.kind()
            ),
        }
    }

    pub(super) fn record_subagent_relay_poll_failure(
        &mut self,
        task_id: &str,
        attempt_id: &str,
        error: &io::Error,
        causative_generation: Option<surface::SurfaceOperationFence>,
    ) {
        let (tracked_attempt, failures) = self
            .subagent_relay_failure_counts
            .entry(task_id.to_string())
            .or_insert_with(|| (attempt_id.to_string(), 0));
        if tracked_attempt != attempt_id {
            *tracked_attempt = attempt_id.to_string();
            *failures = 0;
        }
        *failures = failures.saturating_add(1);
        if *failures < SUBAGENT_RELAY_FAILURE_POLL_LIMIT {
            return;
        }
        self.record_subagent_relay_failure(task_id, attempt_id, error, causative_generation);
    }

    pub(super) fn clear_subagent_relay_poll_failure(&mut self, task_id: &str, attempt_id: &str) {
        if self
            .subagent_relay_failure_counts
            .get(task_id)
            .is_some_and(|(tracked_attempt, _)| tracked_attempt == attempt_id)
        {
            self.subagent_relay_failure_counts.remove(task_id);
        }
    }

    pub(super) fn admits_surface_client(
        &self,
        client: &surface::RuntimeSurfaceClientHandle,
        capability: surface::SurfaceCapability,
    ) -> bool {
        self.resident_surface.0.as_ref().is_some_and(|resident| {
            let admitted = resident.hub.admits_client(client);
            let capability_granted = client.grant().capabilities.as_set().contains(&capability);
            admitted && capability_granted
        })
    }

    /// `task_registry` is the session's: a running operation holds the
    /// thread state, so the caller passes the operation's handle to the same
    /// registry, and a transcript stays readable while its agent runs.
    pub(super) fn read_surface_task_transcript(
        &self,
        task_registry: Option<&crate::tasks::TaskRegistry>,
        request_id: surface::SurfaceRequestId,
        task_id: surface::SurfaceTaskId,
        expected_revision: surface::TaskRevision,
    ) -> Result<
        surface::SurfaceReadResult<surface::TaskTranscriptSnapshot>,
        surface::SurfaceClientCommandError,
    > {
        let Some(resident) = self.resident_surface.0.as_ref() else {
            return Err(surface::SurfaceClientCommandError::RuntimeUnavailable);
        };
        let snapshot = resident.coordinator.state().snapshot();
        let current_task = snapshot.tasks.iter().find(|task| task.task_id == task_id);
        let Some(current_task) = current_task else {
            return Ok(task_transcript_not_found(request_id));
        };
        let current_revision = surface::SurfaceReadRevision::Task {
            task_id: current_task.task_id.clone(),
            revision: current_task.revision,
        };
        if current_task.revision != expected_revision {
            return Ok(surface::SurfaceReadResult::Stale {
                request_id,
                error: surface::SurfaceReadError {
                    class: surface::SurfaceReadErrorClass::Stale,
                    code: surface::SurfaceReadErrorCode::StaleRevision,
                    message: surface::DisplayText::new("task transcript revision is stale"),
                    current_revision: Some(current_revision),
                },
            });
        }
        if current_task.task_type != surface::SurfaceTaskType::Subagent {
            return Ok(task_transcript_binding_error(
                request_id,
                Some(current_revision),
            ));
        }

        let Some(task_registry) = task_registry else {
            return Ok(task_transcript_unavailable(request_id));
        };
        let record = match task_registry.read_task_transcript(task_id.as_str()) {
            Ok(record) => record,
            Err(crate::tasks::TaskTranscriptReadError::NotFound) => {
                return Ok(task_transcript_not_found(request_id));
            }
            Err(crate::tasks::TaskTranscriptReadError::BindingMismatch) => {
                return Ok(task_transcript_binding_error(
                    request_id,
                    Some(current_revision),
                ));
            }
            Err(
                crate::tasks::TaskTranscriptReadError::Unavailable
                | crate::tasks::TaskTranscriptReadError::Corrupt,
            ) => return Ok(task_transcript_unavailable(request_id)),
        };
        if !task_transcript_record_matches_surface_task(&task_id, current_task, &record) {
            return Ok(task_transcript_binding_error(
                request_id,
                Some(current_revision),
            ));
        }
        let items = match record
            .items
            .into_iter()
            .map(surface_task_transcript_item)
            .collect::<Result<Vec<_>, _>>()
