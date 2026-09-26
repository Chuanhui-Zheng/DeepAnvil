use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread;
use std::time::Duration;

use deepanvil_core::goal_runtime::{
    GoalGap, GoalId, GoalNextAction, GoalOuterTurnId, GoalRecord, GoalState, GoalTurnOrigin,
    GoalTurnStatus, GoalUpdateAck, GoalUpdateIntent, GoalUsage, GoalVerificationResult,
};
use deepanvil_core::goal_types::ThreadGoal;
use deepanvil_platform::fs::ExclusiveFileLock;
use sha2::{Digest, Sha256};

use crate::goal_store::{
    BeginGoalOuterTurnForSurfaceInput, BeginGoalRunInput, BeginOuterTurnInput,
    CreateGoalAndPrepareRunForSurfaceInput, CreateGoalInput, EditGoalAndPrepareRunForSurfaceInput,
    FinishGoalOuterTurnForSurfaceInput, FinishOuterTurnInput, GoalIntentRecord, GoalRecoveryRecord,
    GoalStore, GoalStoreError, GoalSurfaceMutationContext, GoalSurfaceMutationRecord,
    GoalSurfaceRowState, GoalSurfaceTokenBudgetUpdate, GoalSurfaceTurnProgress, GoalUsageEvent,
    PauseGoalForSurfaceInput, PauseQuiescentGoalForSurfaceInput, PrepareGoalRunForSurfaceInput,
    RecoverGoalRunForSurfaceInput, ReplaceGoalContinuationForSurfaceInput,
};
use crate::goal_tracker::{GoalTracker, GoalTurnResult, SAME_GAP_STREAK_LIMIT};

const ACTOR_MAILBOX_CAPACITY: usize = 32;
const GOAL_ACTOR_REQUEST_TIMEOUT: Duration = Duration::from_secs(6);
static GOAL_RUNTIME_LEASES: OnceLock<Mutex<HashMap<PathBuf, Weak<GoalRuntimeLeaseInner>>>> =
    OnceLock::new();
#[cfg(test)]
static SURFACE_OUTER_TURN_FINISH_FAILURES: OnceLock<Mutex<HashMap<String, usize>>> =
    OnceLock::new();

#[cfg(test)]
pub(crate) fn inject_surface_outer_turn_finish_failure_once(session_id: &str) {
    SURFACE_OUTER_TURN_FINISH_FAILURES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(session_id.to_string(), 1);
}

#[cfg(test)]
fn take_surface_outer_turn_finish_failure(session_id: &str) -> bool {
    let mut failures = SURFACE_OUTER_TURN_FINISH_FAILURES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(remaining) = failures.get_mut(session_id) else {
        return false;
    };
    *remaining -= 1;
    if *remaining == 0 {
        failures.remove(session_id);
    }
    true
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GoalTurnContext {
    pub session_id: String,
    pub goal_id: GoalId,
    pub goal_run_id: deepanvil_core::goal_runtime::GoalRunId,
    pub outer_turn_id: GoalOuterTurnId,
    pub origin: GoalTurnOrigin,
    pub run_started: bool,
}

#[derive(Clone, Debug)]
pub struct GoalRuntimeBinding {
    pub handle: GoalRuntimeHandle,
    pub turn: Option<GoalTurnContext>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GoalContinuationStatus {
    Ready,
    OuterTurnInFlight,
    PendingVerification,
    Inactive,
}

#[derive(Clone, Debug)]
pub struct GoalContinuationSnapshot {
    pub record: GoalRecord,
    pub status: GoalContinuationStatus,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GoalActorError {
    Closed,
    Timeout { timeout: Duration },
    Store(String),
    Invalid(String),
    OwnerActive { path: String, message: String },
}

impl fmt::Display for GoalActorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => formatter.write_str("goal actor mailbox is closed"),
            Self::Timeout { timeout } => {
                write!(formatter, "goal actor reply timed out after {timeout:?}")
            }
            Self::Store(error) => write!(formatter, "goal actor store error: {error}"),
            Self::Invalid(error) => formatter.write_str(error),
            Self::OwnerActive { path, message } => {
                write!(
                    formatter,
                    "goal runtime is already owned for {path}: {message}"
                )
            }
        }
    }
}

impl std::error::Error for GoalActorError {}

impl From<GoalStoreError> for GoalActorError {
    fn from(error: GoalStoreError) -> Self {
        Self::Store(error.to_string())
    }
}

#[derive(Clone)]
pub struct GoalRuntimeHandle {
    sender: SyncSender<GoalActorCommand>,
    request_timeout: Duration,
}

impl fmt::Debug for GoalRuntimeHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("GoalRuntimeHandle(..)")
    }
}

pub struct GoalActor {
    store: GoalStore,
    sender: Receiver<GoalActorCommand>,
    active: HashMap<String, ActiveGoalTurn>,
    trackers: HashMap<String, GoalTracker>,
    pending_verification: HashMap<String, PendingVerification>,
    pending_surface_decisions: HashMap<String, PendingSurfaceDecision>,
    pending_recoveries: HashMap<String, Vec<GoalRecoveryRecord>>,
    surface_owner_epoch: Option<u64>,
    _runtime_lease: Option<GoalRuntimeLease>,
}

struct GoalRuntimeLease {
    _inner: Arc<GoalRuntimeLeaseInner>,
}

struct GoalRuntimeLeaseInner {
    _lock: ExclusiveFileLock,
    owner_epoch: u64,
}

impl GoalRuntimeLease {
    fn acquire(store: &GoalStore) -> Result<(Self, bool), GoalActorError> {
        let database_path = store.path();
        let database_path =
            absolute_path(database_path).map_err(|error| GoalActorError::OwnerActive {
                path: database_path.display().to_string(),
                message: error.to_string(),
            })?;
        let registry = GOAL_RUNTIME_LEASES.get_or_init(|| Mutex::new(HashMap::new()));
        let mut registry = registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(inner) = registry.get(&database_path).and_then(Weak::upgrade) {
            return Ok((Self { _inner: inner }, false));
        }

        let lock_path = database_path.with_extension("runtime.lock");
        let lock = ExclusiveFileLock::try_acquire(&lock_path).map_err(|error| {
            GoalActorError::OwnerActive {
                path: lock_path.display().to_string(),
                message: error.to_string(),
            }
        })?;
        let owner_epoch = store.claim_surface_owner_epoch()?;
        let inner = Arc::new(GoalRuntimeLeaseInner {
            _lock: lock,
            owner_epoch,
        });
        registry.insert(database_path, Arc::downgrade(&inner));
        Ok((Self { _inner: inner }, true))
    }

    fn owner_epoch(&self) -> u64 {
        self._inner.owner_epoch
    }
}

fn absolute_path(path: &Path) -> std::io::Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

struct ActiveGoalTurn {
    context: GoalTurnContext,
    tracker: GoalTracker,
    pending_pause: Option<PendingGoalPause>,
    surface_result: Option<RecordedSurfaceTurnResult>,
    surface_owned: bool,
    surface_identity: Option<Box<crate::runtime_surface::SurfaceGoalGenerationIdentity>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct RecordedSurfaceTurnResult {
    result: GoalTurnResult,
    progress: GoalSurfaceTurnProgress,
}

struct PendingGoalPause {
    reason: deepanvil_core::goal_runtime::GoalPauseReason,
    message: String,
}

struct PendingVerification {
    context: GoalTurnContext,
    tracker: GoalTracker,
}

struct PendingSurfaceDecision {
    identity: Box<crate::runtime_surface::SurfaceGoalGenerationIdentity>,
    status: GoalTurnStatus,
    usage: GoalUsage,
    verification: Option<GoalVerificationResult>,
    action: GoalNextAction,
    tracker: GoalTracker,
    progress: GoalSurfaceTurnProgress,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct GoalSurfaceDecisionPreview {
    pub(crate) action: GoalNextAction,
    pub(crate) progress: GoalSurfaceTurnProgress,
    pub(crate) usage: GoalUsage,
}

fn surface_evidence_matches(
    core: &deepanvil_core::goal_runtime::EvidenceItem,
    surface: &crate::runtime_surface::SurfaceEvidenceItem,
) -> bool {
    let kind_matches = matches!(
        (core.kind, surface.kind),
        (
            deepanvil_core::goal_runtime::EvidenceKind::Test,
            crate::runtime_surface::SurfaceEvidenceKind::Test
        ) | (
            deepanvil_core::goal_runtime::EvidenceKind::File,
            crate::runtime_surface::SurfaceEvidenceKind::File
        ) | (
            deepanvil_core::goal_runtime::EvidenceKind::Command,
            crate::runtime_surface::SurfaceEvidenceKind::Command
        ) | (
            deepanvil_core::goal_runtime::EvidenceKind::Observation,
            crate::runtime_surface::SurfaceEvidenceKind::Observation
        ) | (
            deepanvil_core::goal_runtime::EvidenceKind::External,
            crate::runtime_surface::SurfaceEvidenceKind::External
        )
    );
    kind_matches
        && core.summary == surface.summary.as_str()
        && core.target.as_deref() == surface.target.as_ref().map(|target| target.as_str())
}

fn surface_evidence_list_matches(
    core: &[deepanvil_core::goal_runtime::EvidenceItem],
    surface: &[crate::runtime_surface::SurfaceEvidenceItem],
) -> bool {
    core.len() == surface.len()
        && core
            .iter()
            .zip(surface)
            .all(|(core, surface)| surface_evidence_matches(core, surface))
}

fn surface_blocker_matches(
    core: &deepanvil_core::goal_runtime::BlockerSummary,
    surface: &crate::runtime_surface::SurfaceBlocker,
) -> bool {
    let kind_matches = matches!(
        (core.kind, surface.kind),
        (
            deepanvil_core::goal_runtime::BlockerKind::UserDecision,
            crate::runtime_surface::SurfaceBlockerKind::UserDecision
        ) | (
            deepanvil_core::goal_runtime::BlockerKind::MissingAuthority,
            crate::runtime_surface::SurfaceBlockerKind::MissingAuthority
        ) | (
            deepanvil_core::goal_runtime::BlockerKind::ExternalState,
            crate::runtime_surface::SurfaceBlockerKind::ExternalState
        ) | (
            deepanvil_core::goal_runtime::BlockerKind::EnvironmentContradiction,
            crate::runtime_surface::SurfaceBlockerKind::EnvironmentContradiction
        ) | (
            deepanvil_core::goal_runtime::BlockerKind::UnverifiableRequirement,
            crate::runtime_surface::SurfaceBlockerKind::UnverifiableRequirement
        )
    );
    kind_matches
        && core.summary == surface.summary.as_str()
        && core.fingerprint == surface.fingerprint.as_str()
        && surface_evidence_list_matches(&core.evidence, &surface.evidence)
}

fn surface_verification_matches(
    core: &GoalVerificationResult,
    surface: &crate::runtime_surface::SurfaceGoalVerification,
) -> bool {
    match (core, surface) {
        (
            GoalVerificationResult::Achieved { evidence: core },
            crate::runtime_surface::SurfaceGoalVerification::Achieved { evidence: surface },
        ) => surface_evidence_list_matches(core, surface),
        (
            GoalVerificationResult::NotAchieved { gaps: core },
            crate::runtime_surface::SurfaceGoalVerification::NotAchieved { gaps: surface },
        ) => {
            core.len() == surface.len()
                && core.iter().zip(surface).all(|(core, surface)| {
                    core.summary == surface.summary.as_str()
                        && core.fingerprint == surface.fingerprint.as_str()
                        && core.model_fixable == surface.model_fixable
                })
        }
        (
            GoalVerificationResult::Blocked { blocker: core },
            crate::runtime_surface::SurfaceGoalVerification::Blocked { blocker: surface },
        ) => surface_blocker_matches(core, surface),
        (
            GoalVerificationResult::Indeterminate { message: core },
            crate::runtime_surface::SurfaceGoalVerification::Indeterminate { message: surface },
        ) => core == surface.as_str(),
        _ => false,
    }
}

fn surface_finish_matches_pending(
    input: &FinishGoalOuterTurnForSurfaceInput,
    pending: &PendingSurfaceDecision,
) -> bool {
    let status_matches = matches!(
        (pending.status, input.status),
        (
            GoalTurnStatus::Success,
            crate::runtime_surface::GoalOuterTurnStatus::Success
        ) | (
            GoalTurnStatus::Failed,
            crate::runtime_surface::GoalOuterTurnStatus::Failed
        ) | (
            GoalTurnStatus::Cancelled,
            crate::runtime_surface::GoalOuterTurnStatus::Cancelled
        ) | (
            GoalTurnStatus::ApprovalRequired,
            crate::runtime_surface::GoalOuterTurnStatus::ApprovalRequired
        ) | (
            GoalTurnStatus::BudgetExhausted,
            crate::runtime_surface::GoalOuterTurnStatus::BudgetExhausted
        )
    );
    let usage_matches = pending.usage.charged_input_tokens == input.usage.charged_input_tokens
        && pending.usage.output_tokens == input.usage.output_tokens
        && pending.usage.cache_tokens == input.usage.cache_tokens
        && pending.usage.verifier_tokens == input.usage.verifier_tokens
        && pending.usage.cost_micros == input.usage.cost_micros
        && pending.usage.elapsed_seconds == input.usage.elapsed_seconds;
    // Finalization can fail after a successful continuation preview. Its
    // terminal cause supersedes the previewed action, but the charge survives.
    if !status_matches
        && pending.verification.is_some()
        && !matches!(
            input.status,
            crate::runtime_surface::GoalOuterTurnStatus::Success
                | crate::runtime_surface::GoalOuterTurnStatus::BudgetExhausted
        )
        && !matches!(
            input.terminal,
            crate::runtime_surface::OperationTerminal::Succeeded { .. }
                | crate::runtime_surface::OperationTerminal::BudgetExhausted { .. }
        )
    {
        return usage_matches
            && input.next_action == crate::runtime_surface::GoalOuterTurnNextAction::Pause
            && input.continuation.is_none()
            && input.verification.is_none();
    }
    let action_matches = match (&pending.action, input.next_action) {
        (
            GoalNextAction::Continue { reason },
            crate::runtime_surface::GoalOuterTurnNextAction::Continue,
        ) => input.continuation.as_ref().is_some_and(|continuation| {
            matches!(
                (reason, continuation.reason),
                (
                    deepanvil_core::goal_runtime::GoalContinuationReason::Progress,
                    crate::runtime_surface::GoalContinuationAdmitReason::Progress
                ) | (
                    deepanvil_core::goal_runtime::GoalContinuationReason::GapFeedback,
                    crate::runtime_surface::GoalContinuationAdmitReason::GapFeedback
                )
            )
        }),
        (
            GoalNextAction::Verify { .. },
            crate::runtime_surface::GoalOuterTurnNextAction::Verify,
        ) => input.continuation.is_none(),
        (
            GoalNextAction::Pause { reason, message },
            crate::runtime_surface::GoalOuterTurnNextAction::Pause,
        ) => {
            let reason_matches = matches!(
                (reason, &input.stop_reason),
                (
                    deepanvil_core::goal_runtime::GoalPauseReason::User,
                    crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                        state: crate::runtime_surface::SurfaceGoalState::Paused {
                            reason: crate::runtime_surface::SurfaceGoalPauseReason::User,
                            ..
                        },
                    }
                ) | (
                    deepanvil_core::goal_runtime::GoalPauseReason::NoProgress,
                    crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                        state: crate::runtime_surface::SurfaceGoalState::Paused {
                            reason: crate::runtime_surface::SurfaceGoalPauseReason::NoProgress,
                            ..
                        },
                    }
                ) | (
                    deepanvil_core::goal_runtime::GoalPauseReason::Backoff,
                    crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                        state: crate::runtime_surface::SurfaceGoalState::Paused {
                            reason: crate::runtime_surface::SurfaceGoalPauseReason::Backoff,
                            ..
                        },
                    }
                ) | (
                    deepanvil_core::goal_runtime::GoalPauseReason::Infrastructure,
                    crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                        state: crate::runtime_surface::SurfaceGoalState::Paused {
                            reason: crate::runtime_surface::SurfaceGoalPauseReason::Infrastructure,
                            ..
                        },
                    }
                ) | (
                    deepanvil_core::goal_runtime::GoalPauseReason::WaitingForWorkflow,
                    crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                        state: crate::runtime_surface::SurfaceGoalState::Paused {
                            reason:
                                crate::runtime_surface::SurfaceGoalPauseReason::WaitingForWorkflow,
                            ..
                        },
                    }
                ) | (
                    deepanvil_core::goal_runtime::GoalPauseReason::Recovery,
                    crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                        state: crate::runtime_surface::SurfaceGoalState::Paused {
                            reason: crate::runtime_surface::SurfaceGoalPauseReason::Recovery,
                            ..
                        },
                    }
                ) | (
                    deepanvil_core::goal_runtime::GoalPauseReason::UsageLimit,
                    crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                        state: crate::runtime_surface::SurfaceGoalState::Paused {
                            reason: crate::runtime_surface::SurfaceGoalPauseReason::UsageLimit,
                            ..
                        },
                    }
                )
            );
            let state_message_matches = matches!(
                &input.stop_reason,
                crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                    state: crate::runtime_surface::SurfaceGoalState::Paused {
                        message: surface,
                        ..
                    },
                } if surface.as_str() == message
            );
            input.continuation.is_none()
                && input.pause_message == *message
                && reason_matches
                && state_message_matches
        }
        (
            GoalNextAction::Blocked { blocker },
            crate::runtime_surface::GoalOuterTurnNextAction::Blocked,
        ) => {
            input.continuation.is_none()
                && matches!(
                    &input.stop_reason,
                    crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                        state: crate::runtime_surface::SurfaceGoalState::Blocked {
                            blocker: surface,
                        },
                    } if surface_blocker_matches(blocker, surface)
                )
        }
        (
            GoalNextAction::BudgetLimited,
            crate::runtime_surface::GoalOuterTurnNextAction::BudgetLimited,
        ) => {
            input.continuation.is_none()
                && matches!(
                    input.stop_reason,
                    crate::runtime_surface::GoalContinuationStopReason::BudgetLimited { .. }
                        | crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                            state: crate::runtime_surface::SurfaceGoalState::BudgetLimited,
                        }
                )
        }
        (
            GoalNextAction::Complete { evidence },
            crate::runtime_surface::GoalOuterTurnNextAction::Complete,
        ) => {
            input.continuation.is_none()
                && matches!(
                    &input.stop_reason,
                    crate::runtime_surface::GoalContinuationStopReason::GoalInactive {
                        state: crate::runtime_surface::SurfaceGoalState::Complete {
                            evidence: surface,
                        },
                    } if surface_evidence_list_matches(evidence, surface)
                )
        }
        _ => false,
    };
    let verification_matches = match (&pending.verification, &input.verification) {
        (None, None) => true,
        (Some(core), Some(surface)) => surface_verification_matches(core, surface),
        _ => false,
    };
    status_matches
        && usage_matches
        && input.progress == pending.progress
        && action_matches
        && verification_matches
}

enum GoalActorCommand {
    Read {
        session_id: String,
        reply: Reply,
    },
    Project {
        session_id: String,
        reply: Reply,
    },
    ContinuationState {
        session_id: String,
        reply: Reply,
    },
    RecentGapFingerprints {
        goal_id: GoalId,
        limit: u32,
        reply: Reply,
    },
    TakeRecoveries {
        session_id: String,
        reply: Reply,
    },
    Create {
        input: CreateGoalInput,
        reply: Reply,
    },
    CreateForSurface {
        input: CreateGoalInput,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    CreateAndPrepareRunForSurface {
        input: CreateGoalAndPrepareRunForSurfaceInput,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    AdoptForSurface {
        session_id: String,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    EditForSurface {
        session_id: String,
        expected_goal_id: GoalId,
        expected_goal_revision: u32,
        objective: String,
        token_budget_update: GoalSurfaceTokenBudgetUpdate,
        at: i64,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    ClearForSurface {
        session_id: String,
        expected_goal_id: GoalId,
        expected_goal_revision: u32,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    PrepareRunForSurface {
        input: PrepareGoalRunForSurfaceInput,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    EditAndPrepareRunForSurface {
        input: EditGoalAndPrepareRunForSurfaceInput,
        contexts: [GoalSurfaceMutationContext; 2],
        reply: Reply,
    },
    BeginOuterTurnForSurface {
        input: BeginGoalOuterTurnForSurfaceInput,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    RestoreOuterTurnForSurface {
        session_id: String,
        identity: Box<crate::runtime_surface::SurfaceGoalGenerationIdentity>,
        reply: Reply,
    },
    ReleaseOuterTurnForSurface {
        session_id: String,
        identity: Box<crate::runtime_surface::SurfaceGoalGenerationIdentity>,
        reply: Reply,
    },
    RecordTurnResultForSurface {
        session_id: String,
        result: RecordedSurfaceTurnResult,
        reply: Reply,
    },
    PauseForSurface {
        input: PauseGoalForSurfaceInput,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    PauseQuiescentForSurface {
        input: PauseQuiescentGoalForSurfaceInput,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    FinishOuterTurnForSurface {
        input: FinishGoalOuterTurnForSurfaceInput,
        contexts: Vec<GoalSurfaceMutationContext>,
        reply: Reply,
    },
    DecideOuterTurnForSurface {
        session_id: String,
        status: GoalTurnStatus,
        usage: GoalUsage,
        verification: Option<crate::goal_verifier::GoalVerifierOutput>,
        reply: Reply,
    },
    RecoverRunForSurface {
        input: RecoverGoalRunForSurfaceInput,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    ReplaceContinuationWithRecoveryForSurface {
        input: ReplaceGoalContinuationForSurfaceInput,
        context: GoalSurfaceMutationContext,
        reply: Reply,
    },
    PendingSurfaceMutations {
        session_id: String,
        reply: Reply,
    },
    AcknowledgeSurfaceMutation {
        store_commit_id: String,
        receipt_digest: [u8; 32],
        reply: Reply,
    },
    RecordVerifierUsage {
        outer_turn_id: GoalOuterTurnId,
        event: GoalUsageEvent,
        reply: Reply,
    },
    Edit {
        session_id: String,
        objective: String,
        token_budget: Option<i64>,
        at: i64,
        reply: Reply,
    },
    LatestActive {
        reply: Reply,
    },
    ResumeInto {
        source_session_id: String,
        resumed_session_id: String,
        at: i64,
        reply: Reply,
    },
    Clear {
        session_id: String,
        reply: Reply,
    },
    BeginOuterTurn {
        session_id: String,
        origin: GoalTurnOrigin,
        provider_turn_id: String,
        started_at: i64,
        reply: Reply,
    },
    SubmitIntent {
        session_id: String,
        intent: GoalUpdateIntent,
        created_at: i64,
        reply: Reply,
    },
    FinishOuterTurn {
        session_id: String,
        status: GoalTurnStatus,
        end_reason: crate::lifecycle::TurnEndReason,
        terminal: Option<deepanvil_core::budget::OperationTerminal>,
        usage: GoalUsage,
        tool_count: u32,
        model_response_count: u32,
        has_substantive_progress: bool,
        gap_fingerprint: Option<String>,
        finished_at: i64,
        reply: Reply,
    },
    Verify {
        session_id: String,
        result: GoalVerificationResult,
        at: i64,
        reply: Reply,
    },
    Pause {
        session_id: String,
        reason: deepanvil_core::goal_runtime::GoalPauseReason,
        message: String,
        at: i64,
        reply: Reply,
    },
    Resume {
        session_id: String,
        origin: GoalTurnOrigin,
        at: i64,
        reply: Reply,
    },
    #[cfg(test)]
    DelayForTest {
        duration: Duration,
        started: SyncSender<()>,
        reply: Reply,
    },
    Shutdown,
}

impl GoalActorCommand {
    fn is_read_only(&self) -> bool {
        match self {
            Self::Read { .. }
            | Self::Project { .. }
            | Self::ContinuationState { .. }
            | Self::RecentGapFingerprints { .. }
            | Self::PendingSurfaceMutations { .. }
            | Self::LatestActive { .. } => true,
            #[cfg(test)]
            Self::DelayForTest { .. } => true,
            _ => false,
        }
    }
}

type Reply = SyncSender<Result<GoalActorReply, GoalActorError>>;

enum GoalActorReply {
    None,
    Record(Option<GoalRecord>),
    Projected(Option<ThreadGoal>),
    Continuation(Option<GoalContinuationSnapshot>),
    GapFingerprints(Vec<Option<String>>),
    Recoveries(Vec<GoalRecoveryRecord>),
    Created(GoalRecord),
    SurfaceMutation(GoalSurfaceMutationRecord),
    SurfaceMutations(Vec<GoalSurfaceMutationRecord>),
    Bool(bool),
    Usage(GoalUsage),
    Edited(Option<GoalRecord>),
    Latest(Option<ThreadGoal>),
    Turn(GoalTurnContext),
    Ack(GoalUpdateAck),
    Action(GoalNextAction),
    SurfaceDecisionPreview(GoalSurfaceDecisionPreview),
}

impl GoalRuntimeHandle {
    pub fn spawn(store: GoalStore) -> (Self, thread::JoinHandle<()>) {
        Self::spawn_with_owner(store, None, None, Vec::new())
    }

    fn spawn_with_lease(
        store: GoalStore,
        runtime_lease: Option<GoalRuntimeLease>,
        recoveries: Vec<GoalRecoveryRecord>,
    ) -> (Self, thread::JoinHandle<()>) {
        let surface_owner_epoch = runtime_lease.as_ref().map(GoalRuntimeLease::owner_epoch);
        Self::spawn_with_owner(store, runtime_lease, surface_owner_epoch, recoveries)
    }

    fn spawn_with_owner(
        store: GoalStore,
        runtime_lease: Option<GoalRuntimeLease>,
        surface_owner_epoch: Option<u64>,
        recoveries: Vec<GoalRecoveryRecord>,
    ) -> (Self, thread::JoinHandle<()>) {
        let (sender, receiver) = mpsc::sync_channel(ACTOR_MAILBOX_CAPACITY);
        let mut pending_recoveries = HashMap::<String, Vec<GoalRecoveryRecord>>::new();
        for recovery in recoveries {
            pending_recoveries
                .entry(recovery.session_id.clone())
                .or_default()
                .push(recovery);
        }
        let actor = GoalActor {
            store,
            sender: receiver,
            active: HashMap::new(),
            trackers: HashMap::new(),
            pending_verification: HashMap::new(),
            pending_surface_decisions: HashMap::new(),
            pending_recoveries,
            surface_owner_epoch,
            _runtime_lease: runtime_lease,
        };
        let join = thread::Builder::new()
            .name("deepanvil-goal-actor".to_string())
            .spawn(move || actor.run())
            .expect("goal actor thread must start");
        (
            Self {
                sender,
                request_timeout: GOAL_ACTOR_REQUEST_TIMEOUT,
            },
            join,
        )
    }

    #[cfg(test)]
    fn spawn_with_request_timeout_for_test(
        store: GoalStore,
        request_timeout: Duration,
    ) -> (Self, thread::JoinHandle<()>) {
        let (mut handle, join) = Self::spawn(store);
        handle.request_timeout = request_timeout;
        (handle, join)
    }

    #[cfg(test)]
    fn spawn_surface_owned_for_test(store: GoalStore) -> (Self, thread::JoinHandle<()>) {
        let surface_owner_epoch = store
            .claim_surface_owner_epoch()
            .expect("test Goal surface owner epoch");
        Self::spawn_with_owner(store, None, Some(surface_owner_epoch), Vec::new())
    }

    pub fn open_default() -> Result<(Self, thread::JoinHandle<()>), GoalActorError> {
        let store = GoalStore::load_default()?;
        let (lease, first_owner_in_process) = GoalRuntimeLease::acquire(&store)?;
        let recoveries = if first_owner_in_process {
            store.recover_in_flight_runs()?
        } else {
            Vec::new()
        };
        Ok(Self::spawn_with_lease(store, Some(lease), recoveries))
    }

    #[cfg(test)]
    pub(crate) fn delay_for_test(
        &self,
        duration: Duration,
    ) -> Result<thread::JoinHandle<()>, GoalActorError> {
        let (started_tx, started_rx) = mpsc::sync_channel(1);
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.sender
            .send(GoalActorCommand::DelayForTest {
                duration,
                started: started_tx,
                reply: reply_tx,
            })
            .map_err(|_| GoalActorError::Closed)?;
        started_rx.recv().map_err(|_| GoalActorError::Closed)?;
        Ok(thread::spawn(move || {
            let _ = reply_rx.recv();
        }))
    }

    pub fn read(&self, session_id: &str) -> Result<Option<GoalRecord>, GoalActorError> {
        self.request(|reply| GoalActorCommand::Read {
            session_id: session_id.to_string(),
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Record(record) => Ok(record),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong reply".to_string(),
            )),
        })
    }

    pub fn project_thread_goal(
        &self,
        session_id: &str,
    ) -> Result<Option<ThreadGoal>, GoalActorError> {
        self.request(|reply| GoalActorCommand::Project {
            session_id: session_id.to_string(),
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Projected(goal) => Ok(goal),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong projection reply".to_string(),
            )),
        })
    }

    pub fn continuation_state(
        &self,
        session_id: &str,
    ) -> Result<Option<GoalContinuationSnapshot>, GoalActorError> {
        self.request(|reply| GoalActorCommand::ContinuationState {
            session_id: session_id.to_string(),
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Continuation(state) => Ok(state),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong continuation reply".to_string(),
            )),
        })
    }

    /// Most recent gap fingerprint for the session's goal, if any.
    pub fn recent_gap_fingerprint(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, GoalActorError> {
        let Some(record) = self.read(session_id)? else {
            return Ok(None);
        };
        let history = self
            .request(|reply| GoalActorCommand::RecentGapFingerprints {
                goal_id: record.goal_id,
                limit: 1,
                reply,
            })
            .and_then(|reply| match reply {
                GoalActorReply::GapFingerprints(history) => Ok(history),
                _ => Err(GoalActorError::Invalid(
                    "goal actor returned wrong gap history reply".to_string(),
                )),
            })?;
        Ok(history.into_iter().next().flatten())
    }

    pub fn take_recoveries(
        &self,
        session_id: &str,
    ) -> Result<Vec<GoalRecoveryRecord>, GoalActorError> {
        self.request(|reply| GoalActorCommand::TakeRecoveries {
            session_id: session_id.to_string(),
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Recoveries(recoveries) => Ok(recoveries),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong recovery reply".to_string(),
            )),
        })
    }

    pub fn create(&self, input: CreateGoalInput) -> Result<GoalRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::Create { input, reply })
            .and_then(|reply| match reply {
                GoalActorReply::Created(goal) => Ok(goal),
                _ => Err(GoalActorError::Invalid(
                    "goal actor returned wrong create reply".to_string(),
                )),
            })
    }

    pub(crate) fn create_for_surface(
        &self,
        input: CreateGoalInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::CreateForSurface {
            input,
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface-create reply".to_string(),
            )),
        })
    }

    pub(crate) fn create_and_prepare_run_for_surface(
        &self,
        input: CreateGoalAndPrepareRunForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::CreateAndPrepareRunForSurface {
            input,
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface create-and-run reply".to_string(),
            )),
        })
    }

    pub(crate) fn adopt_for_surface(
        &self,
        session_id: &str,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::AdoptForSurface {
            session_id: session_id.to_string(),
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface-adoption reply".to_string(),
            )),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn edit_for_surface(
        &self,
        session_id: &str,
        expected_goal_id: GoalId,
        expected_goal_revision: u32,
        objective: impl Into<String>,
        token_budget_update: GoalSurfaceTokenBudgetUpdate,
        at: i64,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::EditForSurface {
            session_id: session_id.to_string(),
            expected_goal_id,
            expected_goal_revision,
            objective: objective.into(),
            token_budget_update,
            at,
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface-edit reply".to_string(),
            )),
        })
    }

    pub(crate) fn clear_for_surface(
        &self,
        session_id: &str,
        expected_goal_id: GoalId,
        expected_goal_revision: u32,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::ClearForSurface {
            session_id: session_id.to_string(),
            expected_goal_id,
            expected_goal_revision,
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface-clear reply".to_string(),
            )),
        })
    }

    pub(crate) fn prepare_run_for_surface(
        &self,
        input: PrepareGoalRunForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::PrepareRunForSurface {
            input,
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface run-preparation reply".to_string(),
            )),
        })
    }

    pub(crate) fn edit_and_prepare_run_for_surface(
        &self,
        input: EditGoalAndPrepareRunForSurfaceInput,
        contexts: [GoalSurfaceMutationContext; 2],
    ) -> Result<Vec<GoalSurfaceMutationRecord>, GoalActorError> {
        self.request(|reply| GoalActorCommand::EditAndPrepareRunForSurface {
            input,
            contexts,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutations(mutations) => Ok(mutations),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface edit-and-run reply".to_string(),
            )),
        })
    }

    pub(crate) fn begin_outer_turn_for_surface(
        &self,
        input: BeginGoalOuterTurnForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::BeginOuterTurnForSurface {
            input,
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface outer-turn reply".to_string(),
            )),
        })
    }

    pub(crate) fn restore_outer_turn_for_surface(
        &self,
        session_id: &str,
        identity: crate::runtime_surface::SurfaceGoalGenerationIdentity,
    ) -> Result<GoalTurnContext, GoalActorError> {
        self.request(|reply| GoalActorCommand::RestoreOuterTurnForSurface {
            session_id: session_id.to_string(),
            identity: Box::new(identity),
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Turn(context) => Ok(context),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface restoration reply".to_string(),
            )),
        })
    }

    pub(crate) fn release_outer_turn_for_surface(
        &self,
        session_id: &str,
        identity: crate::runtime_surface::SurfaceGoalGenerationIdentity,
    ) -> Result<bool, GoalActorError> {
        self.request(|reply| GoalActorCommand::ReleaseOuterTurnForSurface {
            session_id: session_id.to_string(),
            identity: Box::new(identity),
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Bool(released) => Ok(released),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface release reply".to_string(),
            )),
        })
    }

    pub(crate) fn finish_outer_turn_for_surface(
        &self,
        input: FinishGoalOuterTurnForSurfaceInput,
        contexts: Vec<GoalSurfaceMutationContext>,
    ) -> Result<Vec<GoalSurfaceMutationRecord>, GoalActorError> {
        self.request(|reply| GoalActorCommand::FinishOuterTurnForSurface {
            input,
            contexts,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutations(mutations) => Ok(mutations),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface outer-turn settlement reply".to_string(),
            )),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_turn_result_for_surface(
        &self,
        session_id: &str,
        status: GoalTurnStatus,
        end_reason: crate::lifecycle::TurnEndReason,
        terminal: Option<deepanvil_core::budget::OperationTerminal>,
        usage: GoalUsage,
        tool_count: u32,
        model_response_count: u32,
        has_substantive_progress: bool,
        gap_fingerprint: Option<String>,
    ) -> Result<(), GoalActorError> {
        let progress = GoalSurfaceTurnProgress {
            tool_count,
            model_response_count,
            gap_fingerprint: gap_fingerprint.clone(),
        };
        let result = build_turn_result(
            status,
            end_reason,
            terminal,
            tool_count,
            model_response_count,
            has_substantive_progress,
            gap_fingerprint,
        );
        self.request(|reply| GoalActorCommand::RecordTurnResultForSurface {
            session_id: session_id.to_string(),
            result: RecordedSurfaceTurnResult {
                result: GoalTurnResult { usage, ..result },
                progress,
            },
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Bool(true) => Ok(()),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface turn-result reply".to_string(),
            )),
        })
    }

    pub(crate) fn preview_outer_turn_for_surface(
        &self,
        session_id: &str,
        status: GoalTurnStatus,
        usage: GoalUsage,
        verification: Option<crate::goal_verifier::GoalVerifierOutput>,
    ) -> Result<GoalSurfaceDecisionPreview, GoalActorError> {
        self.request(|reply| GoalActorCommand::DecideOuterTurnForSurface {
            session_id: session_id.to_string(),
            status,
            usage,
            verification,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceDecisionPreview(preview) => Ok(preview),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface decision preview reply".to_string(),
            )),
        })
    }

    pub(crate) fn pause_for_surface(
        &self,
        input: PauseGoalForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::PauseForSurface {
            input,
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface pause reply".to_string(),
            )),
        })
    }

    pub(crate) fn pause_quiescent_for_surface(
        &self,
        input: PauseQuiescentGoalForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::PauseQuiescentForSurface {
            input,
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface quiescent pause reply".to_string(),
            )),
        })
    }

    pub(crate) fn recover_run_for_surface(
        &self,
        input: RecoverGoalRunForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(|reply| GoalActorCommand::RecoverRunForSurface {
            input,
            context,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface recovery reply".to_string(),
            )),
        })
    }

    pub(crate) fn replace_continuation_with_recovery_for_surface(
        &self,
        input: ReplaceGoalContinuationForSurfaceInput,
        context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationRecord, GoalActorError> {
        self.request(
            |reply| GoalActorCommand::ReplaceContinuationWithRecoveryForSurface {
                input,
                context,
                reply,
            },
        )
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutation(mutation) => Ok(mutation),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong continuation-recovery reply".to_string(),
            )),
        })
    }

    pub fn pending_surface_mutations(
        &self,
        session_id: &str,
    ) -> Result<Vec<GoalSurfaceMutationRecord>, GoalActorError> {
        self.request(|reply| GoalActorCommand::PendingSurfaceMutations {
            session_id: session_id.to_string(),
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::SurfaceMutations(mutations) => Ok(mutations),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong pending surface-mutation reply".to_string(),
            )),
        })
    }

    pub(crate) fn acknowledge_surface_mutation(
        &self,
        store_commit_id: &str,
        receipt_digest: &[u8; 32],
    ) -> Result<bool, GoalActorError> {
        self.request(|reply| GoalActorCommand::AcknowledgeSurfaceMutation {
            store_commit_id: store_commit_id.to_string(),
            receipt_digest: *receipt_digest,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Bool(acknowledged) => Ok(acknowledged),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong surface acknowledgement reply".to_string(),
            )),
        })
    }

    pub fn record_verifier_usage_once(
        &self,
        outer_turn_id: &GoalOuterTurnId,
        event: GoalUsageEvent,
    ) -> Result<GoalUsage, GoalActorError> {
        self.request(|reply| GoalActorCommand::RecordVerifierUsage {
            outer_turn_id: outer_turn_id.clone(),
            event,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Usage(usage) => Ok(usage),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong verifier usage reply".to_string(),
            )),
        })
    }

    pub fn clear(&self, session_id: &str) -> Result<(), GoalActorError> {
        self.request(|reply| GoalActorCommand::Clear {
            session_id: session_id.to_string(),
            reply,
        })
        .map(|_| ())
    }

    pub fn edit(
        &self,
        session_id: &str,
        objective: impl Into<String>,
        token_budget: Option<i64>,
        at: i64,
    ) -> Result<Option<GoalRecord>, GoalActorError> {
        self.request(|reply| GoalActorCommand::Edit {
            session_id: session_id.to_string(),
            objective: objective.into(),
            token_budget,
            at,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Edited(goal) => Ok(goal),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong edit reply".to_string(),
            )),
        })
    }

    pub fn latest_active(&self) -> Result<Option<ThreadGoal>, GoalActorError> {
        self.request(|reply| GoalActorCommand::LatestActive { reply })
            .and_then(|reply| match reply {
                GoalActorReply::Latest(goal) => Ok(goal),
                _ => Err(GoalActorError::Invalid(
                    "goal actor returned wrong latest-goal reply".to_string(),
                )),
            })
    }

    pub fn resume_into(
        &self,
        source_session_id: &str,
        resumed_session_id: &str,
        at: i64,
    ) -> Result<Option<GoalRecord>, GoalActorError> {
        self.request(|reply| GoalActorCommand::ResumeInto {
            source_session_id: source_session_id.to_string(),
            resumed_session_id: resumed_session_id.to_string(),
            at,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Record(goal) => Ok(goal),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong resume reply".to_string(),
            )),
        })
    }

    pub fn begin_outer_turn(
        &self,
        session_id: &str,
        origin: GoalTurnOrigin,
        provider_turn_id: impl Into<String>,
        started_at: i64,
    ) -> Result<GoalTurnContext, GoalActorError> {
        self.request(|reply| GoalActorCommand::BeginOuterTurn {
            session_id: session_id.to_string(),
            origin,
            provider_turn_id: provider_turn_id.into(),
            started_at,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Turn(context) => Ok(context),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong turn reply".to_string(),
            )),
        })
    }

    pub fn submit_intent(
        &self,
        session_id: &str,
        intent: GoalUpdateIntent,
        created_at: i64,
    ) -> Result<GoalUpdateAck, GoalActorError> {
        self.request(|reply| GoalActorCommand::SubmitIntent {
            session_id: session_id.to_string(),
            intent,
            created_at,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Ack(ack) => Ok(ack),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong intent reply".to_string(),
            )),
        })
    }

    pub fn finish_outer_turn(
        &self,
        session_id: &str,
        status: GoalTurnStatus,
        end_reason: crate::lifecycle::TurnEndReason,
        terminal: Option<deepanvil_core::budget::OperationTerminal>,
        usage: GoalUsage,
        tool_count: u32,
        model_response_count: u32,
        gap_fingerprint: Option<String>,
        finished_at: i64,
    ) -> Result<GoalNextAction, GoalActorError> {
        let has_substantive_progress =
            gap_fingerprint.is_none() && (tool_count != 0 || model_response_count != 0);
        self.finish_outer_turn_with_progress(
            session_id,
            status,
            end_reason,
            terminal,
            usage,
            tool_count,
            model_response_count,
            has_substantive_progress,
            gap_fingerprint,
            finished_at,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn finish_outer_turn_with_progress(
        &self,
        session_id: &str,
        status: GoalTurnStatus,
        end_reason: crate::lifecycle::TurnEndReason,
        terminal: Option<deepanvil_core::budget::OperationTerminal>,
        usage: GoalUsage,
        tool_count: u32,
        model_response_count: u32,
        has_substantive_progress: bool,
        gap_fingerprint: Option<String>,
        finished_at: i64,
    ) -> Result<GoalNextAction, GoalActorError> {
        self.request(|reply| GoalActorCommand::FinishOuterTurn {
            session_id: session_id.to_string(),
            status,
            end_reason,
            terminal,
            usage,
            tool_count,
            model_response_count,
            has_substantive_progress,
            gap_fingerprint,
            finished_at,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Action(action) => Ok(action),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong finish reply".to_string(),
            )),
        })
    }

    pub fn verify(
        &self,
        session_id: &str,
        result: GoalVerificationResult,
        at: i64,
    ) -> Result<GoalNextAction, GoalActorError> {
        self.request(|reply| GoalActorCommand::Verify {
            session_id: session_id.to_string(),
            result,
            at,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Action(action) => Ok(action),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong verifier reply".to_string(),
            )),
        })
    }

    pub fn pause(
        &self,
        session_id: &str,
        reason: deepanvil_core::goal_runtime::GoalPauseReason,
        message: impl Into<String>,
        at: i64,
    ) -> Result<GoalNextAction, GoalActorError> {
        self.request(|reply| GoalActorCommand::Pause {
            session_id: session_id.to_string(),
            reason,
            message: message.into(),
            at,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Action(action) => Ok(action),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong pause reply".to_string(),
            )),
        })
    }

    pub fn resume(
        &self,
        session_id: &str,
        origin: GoalTurnOrigin,
        at: i64,
    ) -> Result<GoalNextAction, GoalActorError> {
        self.request(|reply| GoalActorCommand::Resume {
            session_id: session_id.to_string(),
            origin,
            at,
            reply,
        })
        .and_then(|reply| match reply {
            GoalActorReply::Action(action) => Ok(action),
            _ => Err(GoalActorError::Invalid(
                "goal actor returned wrong resume reply".to_string(),
            )),
        })
    }

    pub fn shutdown(&self) -> Result<(), GoalActorError> {
        self.sender
            .send(GoalActorCommand::Shutdown)
            .map_err(|_| GoalActorError::Closed)
    }

    fn request(
        &self,
        command: impl FnOnce(Reply) -> GoalActorCommand,
    ) -> Result<GoalActorReply, GoalActorError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        let deadline = std::time::Instant::now() + self.request_timeout;
        let command = command(reply_tx);
        let read_only = command.is_read_only();
        let mut pending = Some(command);
        loop {
            match self
                .sender
                .try_send(pending.take().expect("pending Goal command"))
            {
                Ok(()) => break,
                Err(mpsc::TrySendError::Full(command)) => {
                    pending = Some(command);
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(GoalActorError::Timeout {
                            timeout: self.request_timeout,
                        });
                    }
                    thread::sleep(remaining.min(Duration::from_millis(1)));
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    return Err(GoalActorError::Closed);
                }
            }
        }

        if !read_only {
            return reply_rx.recv().map_err(|_| GoalActorError::Closed)?;
        }

        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        match reply_rx.recv_timeout(remaining) {
            Ok(reply) => reply,
            Err(mpsc::RecvTimeoutError::Timeout) => Err(GoalActorError::Timeout {
                timeout: self.request_timeout,
            }),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(GoalActorError::Closed),
        }
    }
}

impl GoalActor {
    fn authorize_surface_context(
        &self,
        mut context: GoalSurfaceMutationContext,
    ) -> Result<GoalSurfaceMutationContext, GoalActorError> {
